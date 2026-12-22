// Copyright 2023-present The Sekas Authors.
// Copyright 2022 The Engula Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
mod helper;

use std::time::Duration;

use futures::StreamExt;
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::{QueryIntentRequest, ShardKey, ShardScanRequest};
use sekas_client::{Range, RangeRequest, WriteBuilder};
use sekas_rock::fn_name;
use vaelo::http::BodyExt;

use crate::helper::client::ClusterClient;
use crate::helper::context::TestContext;
use crate::helper::init::setup_panic_hook;

#[ctor::ctor(unsafe)]
fn init() {
    setup_panic_hook();
    tracing_subscriber::fmt::init();
}

#[sekas_macro::test]
async fn dashboard_metrics_follow_logical_operations_and_txn_paths() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    ctx.set_num_cpus(1);
    ctx.enable_group_balance();
    let nodes = ctx.bootstrap_servers(1).await;
    let addr = nodes[&0].parse().unwrap();
    let cluster = ClusterClient::new(nodes).await;
    let client = cluster.app_client().await;
    let db = client.create_database("metrics_db".into()).await.unwrap();
    let table_id = db.create_table("metrics_table".into()).await.unwrap().id;
    cluster.assert_table_ready_with_voters(table_id, 1).await;

    let key = b"key";
    let mut watch = db.watch(table_id, key).await.unwrap();
    db.put(table_id, key.to_vec(), b"value".to_vec()).await.unwrap();
    let update =
        tokio::time::timeout(Duration::from_secs(5), watch.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(update.content.as_deref(), Some(b"value".as_slice()));
    assert!(prometheus::gather().iter().any(|family| {
        family.name() == "node_service_watch_streams_active"
            && family.get_metric()[0].get_gauge().value() == 1.0
    }));
    drop(watch);
    assert_eq!(db.get(table_id, key.to_vec()).await.unwrap().as_deref(), Some(b"value".as_slice()));
    let shard_id = cluster.get_shard_desc(table_id, key).await.unwrap().id;
    let scan = db
        .scan(ShardScanRequest { shard_id, prefix: Some(key.to_vec()), ..Default::default() })
        .await
        .unwrap();
    assert_eq!(scan.data.len(), 1);
    let mut range = db
        .range(RangeRequest { table_id, range: Range::Prefix(key.to_vec()), ..Default::default() })
        .await
        .unwrap();
    assert_eq!(range.next().await.unwrap().unwrap().len(), 1);
    assert!(range.next().await.is_none());
    let group = cluster.find_router_group_state_by_key(table_id, key).await.unwrap();
    let mut group_client = cluster.group(group.id);
    group_client.get_split_key(shard_id, None, None).await.unwrap();
    group_client
        .request(&Request::QueryIntent(QueryIntentRequest {
            start_version: 1,
            shard_keys: vec![ShardKey { shard_id, user_key: key.to_vec() }],
        }))
        .await
        .unwrap();
    db.delete(table_id, key.to_vec()).await.unwrap();

    let mut txn = db.begin_txn();
    txn.start_version().await.unwrap();
    txn.put(table_id, WriteBuilder::new(b"a".to_vec()).ensure_put(b"abc".to_vec()));
    txn.put(table_id, WriteBuilder::new(b"b".to_vec()).ensure_put(b"de".to_vec()));
    txn.commit().await.unwrap();

    let families = prometheus::gather();
    let metric = |family, labels: &[(&str, &str)]| {
        families
            .iter()
            .find(|f| f.name() == family)
            .unwrap()
            .get_metric()
            .iter()
            .find(|m| {
                labels.iter().all(|&(name, value)| {
                    m.get_label().iter().any(|label| label.name() == name && label.value() == value)
                })
            })
            .unwrap()
    };
    for (operation, input, output) in [
        ("put", 8.0, 0.0),
        ("get", 3.0, 5.0),
        ("scan", 3.0, 8.0),
        ("range", 3.0, 8.0),
        ("delete", 3.0, 0.0),
        ("commit", 7.0, 0.0),
    ] {
        let labels = [("type", operation)];
        assert_eq!(metric("client_database_request_total", &labels).get_counter().value(), 1.0);
        assert_eq!(
            metric("client_database_request_duration_seconds", &labels)
                .get_histogram()
                .sample_count(),
            1,
        );
        for (direction, bytes) in [("input", input), ("output", output)] {
            assert_eq!(
                metric(
                    "client_database_operation_bytes_total",
                    &[("type", operation), ("direction", direction)]
                )
                .get_counter()
                .value(),
                bytes,
            );
        }
    }
    for (path, count, bytes) in [("local", 2, 11.0), ("distributed", 1, 7.0), ("commit", 3, 18.0)] {
        let labels = [("path", path)];
        assert_eq!(
            metric("client_txn_duration_seconds", &labels).get_histogram().sample_count(),
            count
        );
        assert_eq!(
            metric("client_txn_committed_bytes_total", &labels).get_counter().value(),
            bytes
        );
    }
    for phase in ["begin", "prepare", "commit", "dispatch_commit_intents"] {
        assert_eq!(
            metric("client_txn_phase_duration_seconds", &[("phase", phase)])
                .get_histogram()
                .sample_count(),
            1,
        );
    }
    for phase in ["begin", "commit"] {
        let bytes = metric(
            "client_txn_record_payload_bytes_total",
            &[("phase", phase), ("direction", "sent")],
        );
        assert!(bytes.get_counter().value() > 0.0);
    }
    let keys = metric("client_txn_commit_keys", &[]).get_histogram();
    assert_eq!(keys.sample_count(), 3);
    assert_eq!(keys.get_sample_sum(), 4.0);
    for (family, watch_label) in [
        ("group_client_group_request_bytes_total", "watch"),
        ("node_service_group_request_bytes_total", "watch_key"),
    ] {
        for operation in ["get", watch_label] {
            for direction in ["sent", "received"] {
                assert!(
                    metric(family, &[("type", operation), ("direction", direction)])
                        .get_counter()
                        .value()
                        > 0.0
                );
            }
        }
    }
    for family in ["group_client_group_request_total", "node_service_group_request_total"] {
        for operation in ["get_split_key", "query_intent"] {
            assert!(metric(family, &[("type", operation)]).get_counter().value() > 0.0);
        }
    }
    assert!(metric("raftgroup_propose_bytes_total", &[]).get_counter().value() > 0.0);
    assert!(metric("raftgroup_proposal_size_bytes", &[]).get_histogram().sample_count() > 0);
    assert!(
        metric("raftgroup_proposal_queue_duration_seconds", &[]).get_histogram().sample_count() > 0
    );
    for family in [
        "raftgroup_worker_consume_requests_duration_seconds",
        "raftgroup_worker_advance_duration_seconds",
        "raftgroup_worker_apply_duration_seconds",
        "raftgroup_worker_write_duration_seconds",
        "raftgroup_worker_post_advance_duration_seconds",
    ] {
        let histogram = metric(family, &[]).get_histogram();
        assert!(histogram.sample_count() > 0, "{family}");
    }
    for method in ["locate", "alloc_txn_id"] {
        let count =
            metric("root_client_rpc_attempts_total", &[("method", method)]).get_counter().value();
        assert!(count > 0.0, "{method}");
        assert!(
            metric("root_client_rpc_attempt_duration_seconds", &[("method", method)])
                .get_histogram()
                .sample_count()
                > 0
        );
        for family in
            ["root_client_rpc_payload_bytes_total", "root_service_rpc_payload_bytes_total"]
        {
            for direction in ["sent", "received"] {
                assert!(
                    metric(family, &[("method", method), ("direction", direction)])
                        .get_counter()
                        .value()
                        > 0.0,
                    "{family} {method} {direction}"
                );
            }
        }
    }
    for (lock, phase) in
        [("metadata_read", "wait"), ("metadata_read", "hold"), ("row_latch", "hold")]
    {
        let histogram =
            metric("replica_group_lock_duration_seconds", &[("lock", lock), ("phase", phase)])
                .get_histogram();
        assert!(histogram.sample_count() > 0, "{lock} {phase}");
    }
    for stage in [
        "request",
        "evaluate",
        "mvcc_read",
        "proposal_prepare",
        "raft_result",
        "overlay_resident",
        "overlay_cleanup",
        "local_txn_finalize",
    ] {
        let histogram = metric(
            "replica_write_stage_duration_seconds",
            &[("type", "local_txn_write"), ("stage", stage)],
        )
        .get_histogram();
        assert!(histogram.sample_count() > 0, "{stage}");
    }
    for kind in ["get", "write_input", "scan"] {
        assert!(
            metric("replica_read_io_workers_busy", &[("type", kind)]).get_gauge().value() >= 0.0
        );
        for queue in ["short", "long"] {
            assert!(
                metric("replica_read_io_tasks_queued", &[("type", kind), ("queue", queue)])
                    .get_gauge()
                    .value()
                    >= 0.0
            );
        }
        for phase in ["queue", "read", "finish", "total"] {
            let histogram =
                metric("replica_read_io_duration_seconds", &[("type", kind), ("phase", phase)])
                    .get_histogram();
            assert!(histogram.sample_count() > 0, "{kind} {phase}");
        }
    }

    let http = vaelo::http::Client::http1(addr).build().unwrap();
    let request = vaelo::http::Request::builder()
        .uri("/admin/metrics")
        .body(vaelo::http::Empty::new())
        .unwrap();
    let response = http.request(request).timeout(Duration::from_secs(5)).await.unwrap();
    assert!(response.status().is_success());
    let body = response.into_body().collect().await.unwrap();
    let bytes = body.chunks().flatten().copied().collect::<Vec<_>>();
    let metrics = std::str::from_utf8(&bytes).unwrap();
    for metric in [
        "cluster_node_status_info{",
        "root_balancer_value{policy=\"group_count\",stat=\"target\"} ",
        "root_balancer_state{policy=\"group_count\"} ",
        "root_scheduler_tasks{",
        "root_heartbeat_due_nodes ",
        "root_heartbeat_oldest_due_seconds ",
        "rocksdb_block_cache_capacity_bytes ",
        "rocksdb_block_cache_accesses_total{",
        "rocksdb_pending_compaction_bytes ",
        "rocksdb_write_stall_seconds_total ",
        "replica_read_io_workers_busy{",
        "replica_read_io_tasks_queued{",
        "replica_read_io_duration_seconds_bucket{",
    ] {
        assert!(metrics.lines().any(|line| line.starts_with(metric)), "missing {metric}");
    }
}
