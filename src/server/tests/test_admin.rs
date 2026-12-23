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

use log::info;
use sekas_api::server::v1::*;
use sekas_client::{ClientOptions, NodeClient, SekasClient};
use sekas_rock::fn_name;
use sekas_server::admin::*;
use sekas_server::diagnosis;

use crate::helper::admin::{Admin, Status as HttpStatus};
use crate::helper::client::{ClusterClient, node_client_with_retry};
use crate::helper::context::*;
use crate::helper::init::setup_panic_hook;

#[ctor::ctor(unsafe)]
fn init() {
    setup_panic_hook();
    tracing_subscriber::fmt::init();
}

#[sekas_macro::test]
async fn admin_http_catalog_from_follower() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    let nodes = ctx.bootstrap_servers(2).await;
    let admin = Admin::new(vec![nodes[&1].clone()]);
    let db = CreateDatabase { name: "http & catalog".into(), if_not_exists: true };
    assert!(admin.post::<CreateResult>(path::DATABASES, &db).await.unwrap().created);
    assert!(!admin.post::<CreateResult>(path::DATABASES, &db).await.unwrap().created);
    let table = CreateTable { database: db.name.clone(), name: "kv".into(), if_not_exists: true };
    assert!(admin.post::<CreateResult>(path::TABLES, &table).await.unwrap().created);
    assert!(!admin.post::<CreateResult>(path::TABLES, &table).await.unwrap().created);
    let catalog =
        admin.get::<Catalog<TableInfo>>(path::TABLES, &[("database", &db.name)]).await.unwrap();
    assert_eq!(catalog.entries[0].name, table.name);
    assert!(catalog.stats.contains_key(&catalog.entries[0].id));
    let cluster = ClusterClient::new(nodes).await;
    let mut key = KeyInspection {
        database: table.database.clone(),
        table: table.name.clone(),
        key: b"key\x00".to_vec(),
        start_version: None,
    };
    let location = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            match admin.post::<KeyLocation>(path::KEY_INSPECTION, &key).await {
                Ok(location) => break location,
                Err(error) if error.to_string().contains("unable to resolve key route") => {}
                Err(error) => panic!("{error}"),
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(location.table_id, catalog.entries[0].id);
    let db = cluster.app_client().await.open_database(key.database.clone()).await.unwrap();
    let start_version = db.begin_txn().start_version().await.unwrap();
    key.start_version = Some(start_version);
    let missing: KeyLocation = admin.post(path::KEY_INSPECTION, &key).await.unwrap();
    assert!(!missing.intent.unwrap().found);

    let write =
        sekas_api::server::v1::group_request_union::Request::WriteIntent(WriteIntentRequest {
            start_version,
            writes: vec![ShardWriteRequest {
                shard_id: location.shard_id,
                puts: vec![
                    sekas_client::WriteBuilder::new(key.key.clone()).ensure_put(b"value".to_vec()),
                ],
                ..Default::default()
            }],
            ..Default::default()
        });
    cluster.group(location.group_id).request(&write).await.unwrap();
    let found: KeyLocation = admin.post(path::KEY_INSPECTION, &key).await.unwrap();
    assert!(found.intent.unwrap().found);
}

#[sekas_macro::test]
async fn admin_scheduler_status() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_num_cpus(2);
    ctx.set_replicas_per_group(1);
    ctx.enable_group_balance();
    ctx.enable_replica_balance();
    ctx.enable_shard_balance();
    ctx.set_schedule_interval_sec(1);
    let nodes = ctx.bootstrap_servers(1).await;
    let root = Admin::new(nodes.into_values().collect());
    use BalanceStatus as Status;
    root.get::<SchedulerStatus>(path::SCHEDULER, &[]).await.unwrap();
    let balancer = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let policies =
                root.get::<Vec<BalancerPolicyStatus>>(path::BALANCER, &[]).await.unwrap();
            if ["group_count", "shard_count"].into_iter().all(|name| {
                policies
                    .iter()
                    .any(|policy| policy.policy == name && policy.status == Status::NoAction)
            }) {
                break policies;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("scheduler must complete a poll");
    assert_eq!(balancer.len(), 10);
    let groups = &balancer[0];
    assert_eq!(groups.policy, "group_count");
    assert_eq!(groups.status, Status::NoAction);
    assert_eq!(groups.priority, Some(0));
    assert_eq!(groups.deadline, None);
    assert_eq!(
        groups.detail.as_deref(),
        Some("nodes=1, min_nodes=1, cpus=2, groups=2, desired_groups=2")
    );
    let replicas = &balancer[1];
    assert_eq!(replicas.policy, "replica_count");
    assert_eq!(replicas.priority, Some(1));
    let shards = &balancer[2];
    assert_eq!(shards.policy, "shard_count");
    assert_eq!(shards.status, Status::NoAction);
    assert_eq!(shards.priority, Some(2));
    let decision = shards.detail.as_deref().unwrap();
    assert!(decision.contains("no eligible move"), "{decision}");
    assert_eq!(
        shards.thresholds,
        Some(BalancePolicyThresholds { avg: 0., low: 0., high: 0.5, max: 0., tolerance: 0.5 })
    );
    assert_eq!(balancer[4].policy, "shard_size");
    assert!(
        balancer[3..]
            .iter()
            .all(|policy| policy.status == Status::Disabled && policy.priority.is_none())
    );

    configure(&root, "priority", "leader_count,shard_count").await.unwrap();
    let balancer = root.get::<Vec<BalancerPolicyStatus>>(path::BALANCER, &[]).await.unwrap();
    for (priority, policy) in
        ["group_count", "shard_count", "replica_count"].into_iter().enumerate()
    {
        assert_eq!(balancer[priority].policy, policy);
        assert_eq!(balancer[priority].priority, Some(priority as u64));
    }
    assert!(balancer[3..].iter().all(|policy| policy.priority.is_none()));
    assert!(
        root.get::<Vec<SchedulerTaskStatus>>(path::SCHEDULER_TASKS, &[]).await.unwrap().is_empty()
    );
}

#[sekas_macro::test]
async fn admin_traffic_stats() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    ctx.set_heartbeat_interval_sec(1);
    ctx.set_schedule_interval_sec(1);
    let nodes = ctx.bootstrap_servers(1).await;
    let node_id = *nodes.keys().next().unwrap();
    let cluster = ClusterClient::new(nodes).await;
    let client = cluster.app_client().await;
    let empty = client.create_database("empty".into()).await.unwrap();
    let db = client.create_database("traffic".into()).await.unwrap();
    let table = db.create_table("data".into()).await.unwrap();
    cluster.assert_table_ready_with_voters(table.id, 1).await;
    let group = cluster.find_router_group_state_by_key(table.id, b"key").await.unwrap();
    let shard = cluster.get_shard_desc(table.id, b"key").await.unwrap();

    let root = cluster.admin_client();
    assert!(
        root.get::<Catalog<DatabaseInfo>>(path::DATABASES, &[("include_stats", "false")])
            .await
            .unwrap()
            .stats
            .is_empty()
    );
    assert!(
        root.get::<Catalog<TableInfo>>(
            path::TABLES,
            &[("database", "traffic"), ("include_stats", "false")]
        )
        .await
        .unwrap()
        .stats
        .is_empty()
    );
    let databases = root.get::<Catalog<DatabaseInfo>>(path::DATABASES, &[]).await.unwrap();
    let empty_stats = &databases.stats[&empty.desc().id];
    assert_eq!(empty_stats.size_bytes, Some(0));
    assert_eq!(empty_stats.num_shards, 0);
    assert_eq!(
        empty_stats.traffic,
        Some(AdminTrafficRates {
            read_units_per_sec: Some(0.),
            write_units_per_sec: Some(0.),
            ..Default::default()
        })
    );
    assert!(root.get::<Vec<BadReplicaSummary>>(path::BAD_REPLICAS, &[]).await.unwrap().is_empty());

    #[derive(Debug)]
    enum Target {
        Table,
        Database,
        Group,
        Node,
        Shard,
    }

    for target in [Target::Table, Target::Database, Target::Group, Target::Node, Target::Shard] {
        let mut last_traffic = None;
        let (catalog_stats, node) = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                db.put(table.id, b"key".to_vec(), b"value".to_vec()).await.unwrap();
                assert_eq!(
                    db.get(table.id, b"key".to_vec()).await.unwrap(),
                    Some(b"value".to_vec())
                );
                let stats = match target {
                    Target::Table => root
                        .get::<Catalog<TableInfo>>(path::TABLES, &[("database", "traffic")])
                        .await
                        .unwrap()
                        .stats
                        .remove(&table.id),
                    Target::Database => root
                        .get::<Catalog<DatabaseInfo>>(path::DATABASES, &[])
                        .await
                        .unwrap()
                        .stats
                        .remove(&db.desc().id),
                    Target::Group => {
                        root.get::<Vec<GroupSummary>>(path::GROUPS, &[])
                            .await
                            .unwrap()
                            .into_iter()
                            .find(|g| g.id == group.id)
                            .unwrap()
                            .stats
                    }
                    Target::Shard => root
                        .get::<Vec<ShardSummary>>(
                            path::SHARDS,
                            &[("group_id", &group.id.to_string())],
                        )
                        .await
                        .unwrap()
                        .into_iter()
                        .find(|s| s.shard.id == shard.id)
                        .unwrap()
                        .stats
                        .into(),
                    Target::Node => None,
                };
                let node = if matches!(target, Target::Node) {
                    root.get::<Vec<NodeSummary>>(path::NODES, &[])
                        .await
                        .unwrap()
                        .into_iter()
                        .find(|n| n.node.id == node_id)
                } else {
                    None
                };
                let traffic = stats
                    .as_ref()
                    .and_then(|s| s.traffic)
                    .or_else(|| node.as_ref().and_then(|n| n.traffic));
                last_traffic = traffic;
                // Heartbeats sample the counters independently. An operation
                // in flight can make one interval report only part of its traffic.
                if let Some(traffic) = traffic
                    && traffic.read_qps > 0.
                    && traffic.write_qps > 0.
                    && (traffic.read_bytes_per_sec - traffic.read_qps * 5.).abs() < 0.0001
                    && (traffic.write_bytes_per_sec - traffic.write_qps * 8.).abs() < 0.0001
                    && (!matches!(target, Target::Table | Target::Database)
                        || traffic.read_units_per_sec == Some(traffic.read_qps)
                            && traffic.write_units_per_sec == Some(traffic.write_qps))
                    && node.as_ref().is_none_or(|node| {
                        node.read_units_per_sec.is_some_and(|units| units > 0.)
                            && node.write_units_per_sec.is_some_and(|units| units > 0.)
                    })
                {
                    break (stats, node);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("{target:?} must report consistent read and write traffic, got {last_traffic:?}")
        });
        match target {
            Target::Table | Target::Database => {
                assert_eq!(catalog_stats.unwrap().num_shards, 1);
            }
            Target::Node => {
                let node = node.unwrap();
                assert_eq!(node.request_weight, 1.);
            }
            Target::Group | Target::Shard => {}
        }
    }
    let summary = root
        .get::<Vec<GroupSummary>>(path::GROUPS, &[])
        .await
        .unwrap()
        .into_iter()
        .find(|g| g.id == group.id)
        .unwrap();
    assert_eq!(summary.leader_node, Some(node_id));
    assert_eq!(summary.status, GroupStatus::Normal);
    assert_eq!(summary.detail, None);
}

#[sekas_macro::test]
async fn admin_configure_balancer() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    ctx.set_heartbeat_interval_sec(1);
    ctx.set_schedule_interval_sec(1);
    ctx.enable_traffic_balance();
    let nodes = ctx.bootstrap_servers(1).await;
    let root = Admin::new(nodes.into_values().collect());
    for (key, value) in [
        ("priority", "write_units,read_units"),
        ("deadline.write_units", "25"),
        ("deadline.shard_size", "8388608"),
        ("max_concurrent_tasks", "2"),
    ] {
        configure(&root, key, value).await.unwrap();
    }
    assert!(configure(&root, "deadline.write_units", "-1").await.is_err());
    assert!(configure(&root, "max_concurrent_tasks", "0").await.is_err());
    let status = root.get::<Vec<BalancerPolicyStatus>>(path::BALANCER, &[]).await.unwrap();
    let policy = |name| status.iter().find(|policy| policy.policy == name).unwrap();
    assert_eq!(policy("write_units").priority, Some(1));
    assert_eq!(policy("write_units").deadline, Some(25.));
    assert_eq!(policy("read_units").priority, Some(2));
    assert_eq!(policy("read_units").deadline, None);
    assert_eq!(policy("disk").deadline, Some(90.));
    assert_eq!(policy("shard_size").deadline, Some(8_388_608.));

    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let nodes = root.get::<Vec<NodeSummary>>(path::NODES, &[]).await.unwrap();
            if let Some(usage) = nodes[0].resources
                && let Some(cpu) = usage.cpu_used
            {
                assert!(usage.cpu_capacity > 0. && (0. ..=usage.cpu_capacity).contains(&cpu));
                assert!(usage.memory_capacity > 0 && usage.memory_used <= usage.memory_capacity);
                assert!(usage.disk_capacity > 0 && usage.disk_used <= usage.disk_capacity);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
}

#[sekas_macro::test]
async fn admin_balances_read_units_by_moving_a_shard() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_num_cpus(3);
    ctx.set_replicas_per_group(1);
    ctx.set_heartbeat_interval_sec(1);
    ctx.set_schedule_interval_sec(1);
    ctx.enable_group_balance();
    ctx.enable_traffic_balance();
    let nodes = ctx.bootstrap_servers(1).await;
    let addresses = nodes.values().cloned().collect::<Vec<_>>();
    let cluster = ClusterClient::new(nodes).await;
    let client = cluster.app_client().await;
    let admin = cluster.admin_client();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if admin.get::<Vec<GroupSummary>>(path::GROUPS, &[]).await.is_ok() {
                let metadata = current_metadata(addresses.clone()).await;
                if metadata.groups.len() == 4 && metadata.groups_ready {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();

    let db = client.create_database("db".into()).await.unwrap();
    let mut tables_by_group = std::collections::HashMap::<_, Vec<_>>::new();
    for name in ["first", "second", "third", "fourth"] {
        let table = db.create_table(name.into()).await.unwrap();
        cluster.assert_table_ready_with_voters(table.id, 1).await;
        db.put(table.id, b"key".to_vec(), b"value".to_vec()).await.unwrap();
        let group = cluster.find_router_group_state_by_key(table.id, b"key").await.unwrap();
        tables_by_group.entry(group.id).or_default().push(table.id);
    }
    let tables = tables_by_group.values().find(|tables| tables.len() >= 2).unwrap();
    let [first, second] = [tables[0], tables[1]];
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            for _ in 0..10 {
                for table in [first, second] {
                    let value = db.get(table, b"key".to_vec()).await.unwrap();
                    assert_eq!(value.as_deref(), Some(b"value".as_slice()));
                }
            }
            let first_group = cluster.find_router_group_state_by_key(first, b"key").await;
            let second_group = cluster.find_router_group_state_by_key(second, b"key").await;
            // Locate can briefly return no route while the shard moves.
            if let (Some(first_group), Some(second_group)) = (first_group, second_group)
                && first_group.id != second_group.id
            {
                break;
            }
        }
    })
    .await
    .expect("read traffic must be distributed between shard groups");
}

#[sekas_macro::test]
async fn admin_replica_progress() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(3);
    ctx.set_heartbeat_interval_sec(1);
    let nodes = ctx.bootstrap_servers(3).await;
    let cluster = ClusterClient::new(nodes).await;
    cluster.assert_root_group_has_promoted().await;
    let root = cluster.admin_client();
    let missing_scope = root.get::<Vec<ReplicaSummary>>(path::REPLICAS, &[]).await;
    assert_eq!(
        missing_scope.unwrap_err().downcast::<HttpStatus>().unwrap().status,
        vaelo::http::StatusCode::BAD_REQUEST
    );

    let replicas = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let replicas = root
                .get::<Vec<ReplicaSummary>>(path::REPLICAS, &[("group_id", "0")])
                .await
                .unwrap();
            if replicas.len() == 3
                && replicas.iter().all(|replica| {
                    replica.progress.is_some_and(|progress| {
                        progress.applied_index > 0
                            && progress.applied_index <= progress.committed_index
                            && progress.applied_index <= progress.wal_index
                    })
                })
            {
                break replicas;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("all replicas must report progress");

    let offline = replicas.iter().find(|r| r.replica.node_id == 2).unwrap();
    let offline_id = offline.replica.id;
    ctx.stop_server(2).await;
    let replicas =
        root.get::<Vec<ReplicaSummary>>(path::REPLICAS, &[("group_id", "0")]).await.unwrap();
    assert_eq!(replicas.len(), 3);
    assert!(replicas.iter().all(|r| r.progress.is_some()));
    assert_eq!(
        replicas.iter().find(|r| r.replica.id == offline_id).unwrap().progress,
        offline.progress
    );

    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let bad_replicas =
                root.get::<Vec<BadReplicaSummary>>(path::BAD_REPLICAS, &[]).await.unwrap();
            if bad_replicas.iter().any(|summary| {
                let issue = &summary.issue;
                let replica = &issue.replica;
                summary.group_id == 0
                    && replica.id == offline_id
                    && replica.node_id == 2
                    && replica.role == ReplicaRole::Voter.as_str_name()
                    && issue.reason == "node unreachable"
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the offline replica must be listed");
    let groups = root.get::<Vec<GroupSummary>>(path::GROUPS, &[]).await.unwrap();
    assert_eq!(groups.iter().find(|g| g.id == 0).unwrap().status, GroupStatus::Unhealthy);
    let nodes = root.get::<Vec<NodeSummary>>(path::NODES, &[]).await.unwrap();
    let offline = nodes.iter().find(|node| node.node.id == 2).unwrap();
    assert!(offline.bad_replica_count >= 1);
    assert!(offline.traffic.is_none());
}

#[sekas_macro::test]
async fn admin_unsplittable_shard_does_not_leave_a_retry_task() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    ctx.enable_proactive_shard_split();
    ctx.set_move_shard_size_limit(1024);
    ctx.set_schedule_interval_sec(1);
    let addr = ctx.next_listen_address();
    let ready = ctx.spawn_server_with_handle(0, &addr, true, vec![]);
    let server = ready.await.unwrap();
    let cluster = ClusterClient::new([(0, addr)].into_iter().collect()).await;
    let client = cluster.app_client().await;
    let admin = cluster.admin_client();
    let db = client.create_database("db".into()).await.unwrap();
    let table = db.create_table("table".into()).await.unwrap();
    cluster.assert_table_ready_with_voters(table.id, 1).await;
    let attempts = || {
        prometheus::gather()
            .iter()
            .find(|family| family.name() == "root_reconcile_scheduler_task_handle_total")
            .and_then(|family| {
                family
                    .get_metric()
                    .iter()
                    .find(|metric| {
                        metric
                            .get_label()
                            .iter()
                            .any(|label| label.name() == "type" && label.value() == "split_shard")
                    })
                    .map(|metric| metric.get_counter().value())
            })
            .unwrap_or(0.0)
    };
    let before = attempts();
    // Above the split threshold, but a single user key has no split point.
    db.put(table.id, b"key".to_vec(), vec![b'v'; 8 * 1024]).await.unwrap();
    // Seed a current leader report independently of RocksDB's size estimate.
    let group = cluster.find_router_group_state_by_key(table.id, b"key").await.unwrap();
    let shard = cluster.get_shard_desc(table.id, b"key").await.unwrap();
    let (replica_id, term) = group.leader_state.unwrap();
    let stats = vec![sekas_api::server::v1::GroupStats {
        group_id: group.id,
        shard_count: 1,
        sample: Some(GroupStatsSample {
            group_epoch: group.epoch,
            replica_id,
            term,
            elapsed_nanos: u64::MAX,
            ..Default::default()
        }),
        shard_stats: vec![sekas_api::server::v1::ShardStats {
            shard_id: shard.id,
            table_id: table.id,
            shard_size: 8 * 1024,
            traffic: None,
            range: None,
        }],
        ..Default::default()
    }];
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            sekas_server::testutil::drive_scheduling(&server, stats.clone()).await.unwrap();
            if attempts() > before
                && admin
                    .get::<Vec<SchedulerTaskStatus>>(path::SCHEDULER_TASKS, &[])
                    .await
                    .unwrap()
                    .is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("an empty split result must complete the durable task");
    db.put(table.id, b"key".to_vec(), b"updated".to_vec()).await.unwrap();
    assert_eq!(db.get(table.id, b"key".to_vec()).await.unwrap(), Some(b"updated".to_vec()));
}

#[sekas_macro::test]
async fn admin_cancels_a_pending_leader_transfer_after_its_target_stops() {
    use sekas_runtime::time::{sleep, timeout};

    let mut ctx = TestContext::new(fn_name!());
    ctx.set_heartbeat_interval_sec(1);
    ctx.set_schedule_interval_sec(1);
    let [addr0, addr1, addr2]: [String; 3] = ctx.next_n_listen_addrs(3).try_into().unwrap();
    let servers = [
        ctx.spawn_server_with_handle(0, &addr0, true, vec![]).await.unwrap(),
        ctx.spawn_server_with_handle(1, &addr1, false, vec![addr0.clone()]).await.unwrap(),
        ctx.spawn_server_with_handle(2, &addr2, false, vec![addr0.clone()]).await.unwrap(),
    ];
    let cluster = ClusterClient::new([(0, addr0), (1, addr1), (2, addr2)].into()).await;
    cluster.assert_root_group_has_promoted().await;

    let root_group = cluster.group(0).inspect_group().await.unwrap();
    let root_node = root_group
        .group
        .unwrap()
        .replicas
        .into_iter()
        .find(|replica| replica.id == root_group.leader_id)
        .unwrap()
        .node_id;
    let server = &servers[root_node as usize];
    let admin = cluster.admin_client();

    let group = GroupTopology {
        id: 42,
        replicas: (0..3)
            .map(|node_id| ReplicaDesc {
                id: 420 + node_id,
                node_id,
                role: ReplicaRole::Voter as i32,
            })
            .collect(),
        ..Default::default()
    };
    for replica in &group.replicas {
        cluster.create_replica(replica.node_id, replica.id, group.clone()).await;
    }
    let mut client = cluster.group(group.id);
    let before = timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(state) = client.inspect_group().await
                && group.replicas.iter().any(|replica| replica.id == state.leader_id)
            {
                break state;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the test group should elect a leader");
    let target = group
        .replicas
        .iter()
        .find(|replica| replica.id != before.leader_id && replica.node_id != root_node)
        .unwrap();
    let successor = group
        .replicas
        .iter()
        .find(|replica| replica.id != before.leader_id && replica.id != target.id)
        .unwrap();

    // Cordon holds execution while the intent is persisted. Release that
    // gate after stopping the target so the transfer observes an offline target.
    server.root.cordon_node(target.node_id).await.unwrap();
    sekas_server::testutil::enqueue_leader_transfer(server, &before, target.id).await.unwrap();
    let job_state = || async {
        serde_json::from_str::<serde_json::Value>(&server.root.job_state().await.unwrap()).unwrap()
    };
    let queued = job_state().await;
    let [job] = queued["ongoing"].as_array().unwrap().as_slice() else {
        panic!("expected the persisted leader transfer, got {queued}");
    };
    let job_id = job["id"].as_u64().unwrap();
    ctx.stop_server(target.node_id).await;
    server.root.uncordon_node(target.node_id).await.unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            let tasks =
                admin.get::<Vec<SchedulerTaskStatus>>(path::SCHEDULER_TASKS, &[]).await.unwrap();
            if tasks.iter().any(|task| {
                matches!(task.target, Some(TaskTarget::Placement { job_id: id, .. }) if id == job_id)
                    && task.reason.as_deref().is_some_and(|reason| reason.contains("confirm leader transfer") || reason.contains("Leader declined transfer"))
            }) {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the transfer should remain active while the target is offline");

    // Let Raft finish the first attempt before submitting a different target.
    ctx.wait_election_timeout().await;
    client.transfer_leader(successor.id).await.unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            let state = job_state().await;
            if let Some(job) =
                state["history"].as_array().unwrap().iter().find(|job| job["id"] == job_id)
            {
                assert_eq!(job["status"], "Cancelled");
                assert_eq!(job["outcome"], "Group leadership or membership changed");
                assert!(state["ongoing"].as_array().unwrap().iter().all(|job| job["id"] != job_id));
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the scheduler should retire the stale job after the new election");
    let after = client.inspect_group().await.unwrap();
    assert_eq!(after.leader_id, successor.id);
    assert!(after.term > before.term);
}

#[sekas_macro::test]
async fn admin_node_request_balance_spreads_serving_leaders() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_num_cpus(1);
    ctx.set_heartbeat_interval_sec(1);
    ctx.set_schedule_interval_sec(1);
    ctx.enable_group_balance();
    ctx.enable_node_request_balance();
    let nodes = ctx.bootstrap_servers(3).await;
    let cluster = ClusterClient::new(nodes.clone()).await;
    cluster.assert_root_group_has_promoted().await;
    let app = cluster.app_client().await;
    let admin = cluster.admin_client();
    let balance = admin.get::<Vec<BalancerPolicyStatus>>(path::BALANCER, &[]).await.unwrap();
    for name in ["read_units", "write_units"] {
        let policy = balance.iter().find(|policy| policy.policy == name).unwrap();
        assert_eq!(policy.priority, Some(1));
    }
    let addresses: Vec<_> = nodes.into_values().collect();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let metadata = current_metadata(addresses.clone()).await;
            if metadata.groups.len() == 4 && metadata.groups_ready && metadata.ongoing_jobs == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let db = app.create_database("requests".into()).await.unwrap();
    for name in ["first", "second"] {
        let table = db.create_table(name.into()).await.unwrap();
        cluster.assert_table_ready_with_voters(table.id, 3).await;
    }
    let tables = [
        db.open_table("first".into()).await.unwrap(),
        db.open_table("second".into()).await.unwrap(),
    ];
    let metadata = current_metadata(addresses).await;
    let groups = tables.each_ref().map(|table| {
        metadata
            .groups
            .iter()
            .find(|group| group.shards.iter().any(|shard| shard.table == table.id))
            .unwrap()
            .id
    });
    assert_ne!(groups[0], groups[1]);
    for group in groups {
        let mut client = cluster.group(group);
        let current = client.inspect_group().await.unwrap();
        let target = current
            .group
            .unwrap()
            .replicas
            .into_iter()
            .find(|replica| replica.node_id == 0)
            .unwrap();
        if current.leader_id != target.id {
            client.transfer_leader(target.id).await.unwrap();
        }
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let mut both_on_zero = true;
            for group in groups {
                let inspected = cluster.group(group).inspect_group().await.unwrap();
                both_on_zero &= inspected
                    .group
                    .unwrap()
                    .replicas
                    .iter()
                    .any(|replica| replica.id == inspected.leader_id && replica.node_id == 0);
            }
            if both_on_zero {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();

    let workload = async {
        loop {
            for table in &tables {
                db.get(table.id, b"key".to_vec()).await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let balanced = async {
        tokio::time::timeout(Duration::from_secs(25), async {
            loop {
                let view = admin.get::<Vec<GroupSummary>>(path::GROUPS, &[]).await.unwrap();
                let leaders =
                    groups.map(|id| view.iter().find(|group| group.id == id).unwrap().leader_node);
                let nodes = admin.get::<Vec<NodeSummary>>(path::NODES, &[]).await.unwrap();
                if leaders[0] != leaders[1]
                    && leaders.iter().all(|leader| {
                        nodes.iter().any(|node| {
                            Some(node.node.id) == *leader
                                && node.read_units_per_sec.is_some_and(|rate| rate > 0.)
                        })
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("node request placement should move a serving leader and observe fresh requests");
    };
    tokio::select! {
        _ = workload => unreachable!(),
        _ = balanced => {},
    }
}

#[sekas_macro::test]
async fn admin_size_balance_splits_moves_and_merges_a_piece() {
    let mut ctx = TestContext::new(fn_name!());
    let migration_barrier = std::sync::Arc::new(sekas_server::TestingBarrier::new());
    ctx.mut_replica_testing_knobs().after_moving_shard_setup = Some(migration_barrier.clone());
    ctx.set_num_cpus(1);
    ctx.set_replicas_per_group(3);
    ctx.enable_group_balance();
    ctx.enable_shard_size_balance(0);
    ctx.set_move_shard_size_limit(512);
    ctx.set_schedule_interval_sec(60);
    ctx.set_heartbeat_interval_sec(1);
    let addr = ctx.next_listen_address();
    let server = ctx.spawn_server_with_handle(0, &addr, true, vec![]).await.unwrap();
    let addr1 = ctx.next_listen_address();
    let server1 = ctx.spawn_server_with_handle(1, &addr1, false, vec![addr.clone()]).await.unwrap();
    let addr2 = ctx.next_listen_address();
    let server2 = ctx.spawn_server_with_handle(2, &addr2, false, vec![addr.clone()]).await.unwrap();
    let cluster =
        ClusterClient::new([(0, addr.clone()), (1, addr1.clone()), (2, addr2.clone())].into())
            .await;
    cluster.assert_root_group_has_promoted().await;
    let client = cluster.app_client().await;
    let admin = cluster.admin_client();
    let metadata = || current_metadata(vec![addr.clone(), addr1.clone(), addr2.clone()]);
    let await_groups = async {
        loop {
            sekas_server::testutil::drive_scheduling(&server, vec![]).await.unwrap();
            if admin.get::<Vec<BalancerPolicyStatus>>(path::BALANCER, &[]).await.is_ok() {
                let current = metadata().await;
                if current.groups.len() == 4 && current.groups_ready && current.ongoing_jobs == 0 {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(15), await_groups).await.unwrap();

    let db = client.create_database("db".into()).await.unwrap();
    let left = db.create_table("source".into()).await.unwrap();
    cluster.assert_table_ready_with_voters(left.id, 3).await;
    let right = db.create_table("destination".into()).await.unwrap();
    cluster.assert_table_ready_with_voters(right.id, 3).await;
    let other = db.create_table("other".into()).await.unwrap();
    cluster.assert_table_ready_with_voters(other.id, 3).await;
    let value = vec![b'v'; 512];
    for i in 0..16 {
        db.put(left.id, format!("key-{i:02}").into_bytes(), value.clone()).await.unwrap();
    }
    let group_for_table = |metadata: &diagnosis::Metadata, table| {
        metadata
            .groups
            .iter()
            .find(|group| group.shards.iter().any(|shard| shard.table == table))
            .map(|group| group.id)
            .unwrap()
    };
    let initial = metadata().await;
    let source_id = group_for_table(&initial, left.id);
    let destination_id = group_for_table(&initial, right.id);
    let other_id = group_for_table(&initial, other.id);
    assert_ne!(source_id, destination_id);
    assert_ne!(other_id, source_id);
    assert_ne!(other_id, destination_id);

    // Place an empty neighboring range at the destination before the allocator
    // splits the data.
    let range = cluster.get_shard_desc(left.id, b"key-00").await.unwrap();
    let mut source_client = cluster.group(source_id);
    source_client
        .split_shard(range.id, range.id + 1_000_000, Some(b"key-00".to_vec()))
        .await
        .unwrap();
    let split_source = source_client.inspect_group().await.unwrap().group.unwrap();
    let neighbor = split_source.shard(range.id).unwrap();
    cluster
        .group(destination_id)
        .accept_shard(source_id, split_source.epoch, neighbor)
        .await
        .unwrap();
    let initial = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = metadata().await;
            if current.groups.iter().any(|group| {
                group.id == source_id && group.shards.iter().all(|shard| shard.id != neighbor.id)
            }) && current.groups.iter().any(|group| {
                group.id == destination_id
                    && group.shards.iter().any(|shard| shard.id == neighbor.id)
            }) {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let group = |id| initial.groups.iter().find(|group| group.id == id).unwrap();
    let (source, destination, other) = (group(source_id), group(destination_id), group(other_id));
    let sample = |group: &diagnosis::Group, elapsed, sizes: &[u64]| {
        assert_eq!(group.shards.len(), sizes.len());
        let replica = group
            .replicas
            .iter()
            .find(|replica| replica.raft_role == RaftRole::Leader as i32)
            .unwrap();
        GroupStats {
            group_id: group.id,
            shard_count: sizes.len() as u64,
            sample: Some(GroupStatsSample {
                group_epoch: group.epoch,
                replica_id: replica.id,
                term: replica.term,
                elapsed_nanos: elapsed,
                ..Default::default()
            }),
            shard_stats: group
                .shards
                .iter()
                .zip(sizes)
                .map(|(shard, size)| ShardStats {
                    shard_id: shard.id,
                    table_id: shard.table,
                    shard_size: *size,
                    traffic: None,
                    range: None,
                })
                .collect(),
            ..Default::default()
        }
    };

    let poll = |stats| sekas_server::testutil::drive_scheduling(&server, stats);
    let mut sample_at = u64::MAX - 10_000;
    poll(vec![
        sample(source, sample_at, &[2048]),
        sample(destination, sample_at, &[2048, 0]),
        sample(other, sample_at, &[2048]),
    ])
    .await
    .unwrap();
    let status = admin.get::<Vec<BalancerPolicyStatus>>(path::BALANCER, &[]).await.unwrap();
    let size_status = status.iter().find(|status| status.policy == "shard_size").unwrap();
    assert_eq!(size_status.status, BalanceStatus::NoAction, "{size_status:?}");
    assert_eq!(
        metadata().await.groups.iter().find(|group| group.id == source.id).unwrap().shards.len(),
        1
    );

    let split = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            // Repeated reports must advance the clock to stay fresh during repair.
            sample_at += 1;
            poll(vec![
                sample(source, sample_at, &[2048]),
                sample(destination, sample_at, &[0, 0]),
                sample(other, sample_at, &[2048]),
            ])
            .await
            .unwrap();
            let current = metadata().await;
            if current.groups.iter().any(|group| group.id == source.id && group.shards.len() == 2) {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let after_split = match split {
        Ok(metadata) => metadata,
        Err(_) => {
            let jobs = server.root.job_state().await;
            let balancer =
                admin.get::<Vec<BalancerPolicyStatus>>(path::BALANCER, &[]).await.unwrap();
            let tasks =
                admin.get::<Vec<SchedulerTaskStatus>>(path::SCHEDULER_TASKS, &[]).await.unwrap();
            panic!("the oversized shard must split; {jobs:?} {balancer:?} {tasks:?}");
        }
    };
    let source_after_split = after_split.groups.iter().find(|group| group.id == source.id).unwrap();
    let piece = cluster.get_shard_desc(left.id, b"key-00").await.unwrap();
    let piece_sizes: Vec<_> = source_after_split
        .shards
        .iter()
        .map(|shard| if shard.id == piece.id { 500 } else { 1548 })
        .collect();
    let observed = migration_barrier.arm();
    let reached = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            sample_at += 1;
            poll(vec![
                sample(source_after_split, sample_at, &piece_sizes),
                sample(destination, sample_at, &[0, 0]),
                sample(other, sample_at, &[2048]),
            ])
            .await
            .unwrap();
            if tokio::time::timeout(
                Duration::from_millis(100),
                migration_barrier.wait_reached(observed),
            )
            .await
            .is_ok()
            {
                break;
            }
        }
    })
    .await;
    if reached.is_err() {
        migration_barrier.release();
        let jobs = server.root.job_state().await;
        let balancer = admin.get::<Vec<BalancerPolicyStatus>>(path::BALANCER, &[]).await.unwrap();
        let tasks =
            admin.get::<Vec<SchedulerTaskStatus>>(path::SCHEDULER_TASKS, &[]).await.unwrap();
        panic!("migration must reach the pulling step; {jobs:?} {balancer:?} {tasks:?}");
    }
    let tasks = admin.get::<Vec<SchedulerTaskStatus>>(path::SCHEDULER_TASKS, &[]).await.unwrap();
    let task = tasks.iter().find(|task| task.kind == "migrate_shard").unwrap();
    assert!(matches!(task.state, TaskState::Waiting | TaskState::Running | TaskState::Ready));
    assert_eq!(task.policy.as_deref(), Some("shard_size"));
    assert!(task.reason.as_deref().unwrap().contains("reduces load imbalance"));
    let Some(TaskTarget::Placement { job_id, .. }) = &task.target else {
        panic!("migration must describe its placement target");
    };
    let mut root = cluster.group(0);
    let old_root = root.inspect_group().await.unwrap();
    let root_epoch = old_root.group.as_ref().unwrap().epoch;
    let target = old_root
        .group
        .unwrap()
        .replicas
        .into_iter()
        .find(|replica| replica.role() == ReplicaRole::Voter && replica.id != old_root.leader_id)
        .unwrap();
    root.transfer_leader(target.id).await.unwrap();
    let (new_server, new_root_addr) = match target.node_id {
        0 => (&server, &addr),
        1 => (&server1, &addr1),
        2 => (&server2, &addr2),
        node => panic!("unexpected Root transfer target n{node}"),
    };
    let new_root = &new_server.root;
    let new_root_admin = Admin::new(vec![new_root_addr.clone()]);
    let recovered = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            // Admin follows redirects, so the old Root can still return this
            // job before Raft finishes transferring leadership.
            if let Ok(current) = root.inspect_group().await
                && current.leader_id == target.id
                && current.term > old_root.term
                && new_root.schema().is_ok()
                && let Ok(tasks) =
                    new_root_admin.get::<Vec<SchedulerTaskStatus>>(path::SCHEDULER_TASKS, &[]).await
                && tasks.iter().any(|other| other.target == task.target)
            {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let Ok(current) = recovered else {
        migration_barrier.release();
        let jobs = new_root.job_state().await;
        let tasks =
            new_root_admin.get::<Vec<SchedulerTaskStatus>>(path::SCHEDULER_TASKS, &[]).await;
        panic!(
            "new Root r{} must take over and recover job {}; {jobs:?} {tasks:?}",
            target.id, *job_id
        );
    };
    let late = GroupRequest::transfer_leader(0, root_epoch, old_root.leader_id);
    let stale = root.execute_scheduled(late.clone(), old_root.term).await;
    migration_barrier.release();
    assert!(matches!(
        stale,
        Err(sekas_client::Error::EpochNotMatch(group)) if group.epoch == root_epoch
    ));
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if cluster.group_contains_shard(destination.id, piece.id).await
                && !cluster.group_contains_shard(source.id, piece.id).await
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the selected piece should finish migrating");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state: serde_json::Value =
                serde_json::from_str(&new_root.job_state().await.unwrap()).unwrap();
            if let Some(job) = state["history"]
                .as_array()
                .unwrap()
                .iter()
                .find(|job| job["id"].as_u64() == Some(*job_id))
            {
                assert_eq!(job["outcome"], "Shard moved and merged");
                break;
            }
            let target = cluster.group(destination_id).inspect_group().await.unwrap();
            let group = target.group.unwrap();
            sample_at += 1;
            let report = GroupStats {
                group_id: group.id,
                shard_count: group.shards.len() as u64,
                sample: Some(GroupStatsSample {
                    group_epoch: group.epoch,
                    replica_id: target.leader_id,
                    term: target.term,
                    elapsed_nanos: sample_at,
                    ..Default::default()
                }),
                shard_stats: group
                    .shards
                    .into_iter()
                    .map(|shard| ShardStats {
                        shard_id: shard.id,
                        table_id: shard.table_id,
                        range: shard.range,
                        shard_size: 64,
                        traffic: Some(ShardTraffic {
                            read_units: Some(0),
                            write_units: Some(0),
                            ..Default::default()
                        }),
                    })
                    .collect(),
                ..Default::default()
            };
            sekas_server::testutil::drive_scheduling(new_server, vec![report]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("new Root should complete the merge in the same job");
    assert!(!cluster.group_contains_shard(destination.id, piece.id).await);
    assert_eq!(cluster.get_shard_desc(left.id, b"key-00").await.unwrap().id, neighbor.id);
    assert_eq!(db.get(left.id, b"key-00".to_vec()).await.unwrap(), Some(value));
    // The payload and epoch are valid. Changing only the term admits the command.
    root.execute_scheduled(late, current.term).await.unwrap();
}

#[sekas_macro::test]
async fn admin_replica_move_uses_raft_membership_to_finish() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_schedule_interval_sec(1);
    ctx.set_heartbeat_interval_sec(1);
    ctx.enable_replica_balance();
    let addr = ctx.next_listen_address();
    let server = ctx.spawn_server_with_handle(0, &addr, true, vec![]).await.unwrap();
    let mut nodes = std::collections::HashMap::from([(0, addr.clone())]);
    for node in 1..4 {
        nodes.insert(node, ctx.add_server(vec![addr.clone()], node).await);
    }
    let cluster = ClusterClient::new(nodes).await;
    cluster.assert_root_group_has_promoted().await;
    let group_id = 100;
    let replicas: Vec<_> = (0..3)
        .map(|node_id| ReplicaDesc {
            id: 10 * group_id + node_id,
            node_id,
            role: ReplicaRole::Voter as i32,
        })
        .collect();
    let group = GroupTopology { id: group_id, replicas, ..Default::default() };
    for replica in &group.replicas {
        cluster.create_replica(replica.node_id, replica.id, group.clone()).await;
    }
    cluster.assert_group_leader(group_id).await;
    let inspected = cluster.group(group_id).inspect_group().await.unwrap();
    let outgoing = group.replicas.iter().find(|replica| replica.id != inspected.leader_id).unwrap();
    sekas_server::testutil::enqueue_replica_move(&server, group_id, outgoing.id, 3).await.unwrap();
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let state: serde_json::Value =
                serde_json::from_str(&server.root.job_state().await.unwrap()).unwrap();
            if state["history"].as_array().unwrap().iter().any(|job| {
                job["outcome"] == "Replica membership has changed"
                    && job["action"].as_str().is_some_and(|action| action.contains("MoveReplica"))
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("Root should finish a replica move through the committed learner and voter roles");
}

#[sekas_macro::test]
async fn admin_balance_init_cluster() {
    let node_count = 4;
    let mut ctx = TestContext::new(fn_name!());
    let start = tokio::time::Instant::now();
    let nodes = ctx.bootstrap_servers(node_count).await;
    let addrs = nodes.values().cloned().collect::<Vec<_>>();
    tokio::time::sleep(Duration::from_secs(10)).await;

    loop {
        let m = current_metadata(addrs.to_owned()).await;
        if m.stable {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    let m = current_metadata(addrs.to_owned()).await;
    assert!(m.balanced);
    assert!(m.groups_ready);
    assert_eq!(m.scheduler_tasks, 0);
    assert_eq!(m.ongoing_jobs, 0);
    assert!(m.stable);
    let stats = m
        .nodes
        .iter()
        .map(|n| {
            let replies = n.replicas.iter().filter(|r| r.group != 0);
            let leaders = replies.to_owned().filter(|r| r.raft_role == 2);
            (n.id, replies.count(), leaders.count())
        })
        .collect::<Vec<_>>();
    info!("{stats:?}, balanced: {}", m.balanced);
    info!("init cluster balance takes {:?}", start.elapsed());
}

#[sekas_macro::test]
async fn admin_update_database_and_table() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    let nodes = ctx.bootstrap_servers(1).await;
    let addrs = nodes.values().cloned().collect::<Vec<_>>();
    let c = SekasClient::new(ClientOptions::default(), addrs).await.unwrap();

    let db = c.create_database("update_db".into()).await.unwrap();
    let updated_db = c.update_database(db.desc()).await.unwrap();
    assert_eq!(updated_db.desc().id, db.desc().id);
    assert_eq!(updated_db.desc().name, db.desc().name);

    let mut table = updated_db.create_table("update_table".into()).await.unwrap();
    table.properties.insert("owner".to_owned(), "admin_update_database_and_table".to_owned());
    table.properties.insert("retention".to_owned(), "7d".to_owned());
    table.properties.insert("definition".to_owned(), "x".repeat(2 * sekas_api::MAX_VALUE_SIZE));

    let updated_table = updated_db.update_table(table.clone()).await.unwrap();
    assert_eq!(updated_table.id, table.id);
    assert_eq!(
        updated_table.properties.get("owner").map(String::as_str),
        Some("admin_update_database_and_table")
    );

    let reopened = updated_db.open_table("update_table".into()).await.unwrap();
    assert_eq!(reopened, table);

    let mut shortened = reopened;
    shortened.properties.remove("definition");
    updated_db.update_table(shortened.clone()).await.unwrap();
    assert_eq!(updated_db.open_table("update_table".into()).await.unwrap(), shortened);
}

#[sekas_macro::test]
async fn admin_delete() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    ctx.mut_replica_testing_knobs().disable_scheduler_orphan_replica_detecting_intervals = true;
    let nodes = ctx.bootstrap_servers(1).await;
    let addrs = nodes.values().cloned().collect::<Vec<_>>();
    let c = SekasClient::new(ClientOptions::default(), addrs.to_owned()).await.unwrap();
    {
        let db = c.create_database("test1".into()).await.unwrap();
        let c1 = db.create_table("test_co1".into()).await.unwrap();
        db.put(c1.id, "k1".into(), "v1".into()).await.unwrap();
        db.delete_table("test_co1".into()).await.unwrap();
        assert!(db.open_table("test_co1".into()).await.is_err());
        db.create_table("test_co1".into()).await.unwrap();
        let oc2 = db.open_table("test_co1".into()).await.unwrap();
        assert!(db.get(oc2.id, "k1".into()).await.unwrap().is_none())
    }
    {
        c.create_database("test_db1".into()).await.unwrap();
        let db1 = c.open_database("test_db1".into()).await.unwrap();
        db1.create_table("co1".into()).await.unwrap();
        assert!(db1.list_table().await.unwrap().len() == 1);
        c.delete_database("test_db1".into()).await.unwrap();
        assert!(c.open_database("test_db1".into()).await.is_err());
        c.create_database("test_db1".into()).await.unwrap();
        let od2 = c.open_database("test_db1".into()).await.unwrap();
        assert!(od2.list_table().await.unwrap().is_empty());
    }
}

#[sekas_macro::test]
async fn admin_delete_purges_table_shards() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    ctx.mut_replica_testing_knobs().disable_scheduler_orphan_replica_detecting_intervals = true;
    let nodes = ctx.bootstrap_servers(1).await;
    let c = ClusterClient::new(nodes.clone()).await;
    let app = c.app_client().await;

    let db = app.create_database("purge_db".into()).await.unwrap();
    let table = db.create_table("purge_table".into()).await.unwrap();
    db.put(table.id, b"key".to_vec(), b"value".to_vec()).await.unwrap();

    let shard = c.get_shard_desc(table.id, b"key").await.expect("table shard exists");
    let group =
        c.find_router_group_state_by_key(table.id, b"key").await.expect("table group exists");
    assert!(c.group_contains_shard(group.id, shard.id).await);

    db.delete_table("purge_table".into()).await.unwrap();
    assert!(db.open_table("purge_table".into()).await.is_err());
    wait_shard_removed(&c, group.id, shard.id).await;

    ctx.stop_server(0).await;
    let restarted_addr = nodes.get(&0).unwrap().clone();
    ctx.spawn_server(0, &restarted_addr, false, vec![restarted_addr.clone()]);
    node_client_with_retry(&restarted_addr).await;
    let restarted = ClusterClient::new(nodes.clone()).await;
    wait_shard_removed(&restarted, group.id, shard.id).await;
    let app = restarted.app_client().await;
    let db = app.open_database("purge_db".into()).await.unwrap();

    let recreated = db.create_table("purge_table".into()).await.unwrap();
    assert_ne!(recreated.id, table.id);
    assert!(db.get(recreated.id, b"key".to_vec()).await.unwrap().is_none());

    let db2 = app.create_database("purge_db_all".into()).await.unwrap();
    let table2 = db2.create_table("purge_table".into()).await.unwrap();
    let table3 = db2.create_table("purge_table_extra".into()).await.unwrap();
    db2.put(table2.id, b"key".to_vec(), b"value".to_vec()).await.unwrap();
    db2.put(table3.id, b"key".to_vec(), b"value".to_vec()).await.unwrap();
    let shard2 =
        restarted.get_shard_desc(table2.id, b"key").await.expect("database table shard exists");
    let group2 = restarted
        .find_router_group_state_by_key(table2.id, b"key")
        .await
        .expect("database table group exists");
    let shard3 = restarted
        .get_shard_desc(table3.id, b"key")
        .await
        .expect("database extra table shard exists");
    let group3 = restarted
        .find_router_group_state_by_key(table3.id, b"key")
        .await
        .expect("database extra table group exists");

    app.delete_database("purge_db_all".into()).await.unwrap();
    assert!(app.open_database("purge_db_all".into()).await.is_err());
    wait_shard_removed(&restarted, group2.id, shard2.id).await;
    wait_shard_removed(&restarted, group3.id, shard3.id).await;
}

#[sekas_macro::test]
async fn admin_basic() {
    let node_count = 4;
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(node_count).await;
    let addrs = nodes.values().cloned().collect::<Vec<_>>();

    let c = SekasClient::new(ClientOptions::default(), addrs.to_owned()).await.unwrap();
    // test create database.
    let new_db_name = "db1".to_owned();
    let new_db_id = 2;
    let new_db = {
        let cnt = c.list_database().await.unwrap().len();

        assert!(c.open_database(new_db_name.clone()).await.is_err());

        let new_db = c.create_database(new_db_name.to_owned()).await.unwrap();

        assert!(c.list_database().await.unwrap().len() == cnt + 1);

        let opened = c.open_database(new_db_name.clone()).await.unwrap();
        assert_eq!(opened.desc().id, new_db_id);

        new_db
    };

    // test create table.
    let new_table_name = "col1".to_owned();
    let cnt = new_db.list_table().await.unwrap().len();
    assert!(new_db.open_table(new_table_name.clone()).await.is_err());

    new_db.create_table(new_table_name.to_owned()).await.unwrap();
    assert!(new_db.list_table().await.unwrap().len() == cnt + 1);

    let col_desc = new_db.open_table(new_table_name.clone()).await.unwrap();
    assert_eq!(col_desc.name, new_table_name);

    // check meta data api.
    let m = current_metadata(addrs).await;
    let d = m.databases.iter().find(|d| d.name == new_db_name).expect("created database not found");
    d.tables.iter().find(|c| c.name == new_table_name).expect("created table not found");
    assert!(m.nodes.len() == node_count);
}

async fn wait_shard_removed(c: &ClusterClient, group_id: u64, shard_id: u64) {
    for _ in 0..10000 {
        if !c.group_contains_shard(group_id, shard_id).await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("group {group_id} still contains shard {shard_id}");
}

async fn current_metadata(nodes: Vec<String>) -> diagnosis::Metadata {
    use vaelo::http::BodyExt as _;

    let root_addr = find_root(nodes).await;
    let remote = root_addr.parse().unwrap();
    let client = vaelo::http::Client::http1(remote).build().unwrap();
    let request = vaelo::http::Request::builder()
        .method(vaelo::http::Method::GET)
        .uri("/admin/metadata")
        .body(vaelo::http::Empty::new())
        .unwrap();
    let response = client.request(request).timeout(Duration::from_secs(30)).await.unwrap();
    assert!(response.status().is_success(), "GET /admin/metadata returned {}", response.status());
    let content = response.into_body().collect().await.unwrap();
    let content = content.chunks().flatten().copied().collect::<Vec<_>>();
    let json_res = serde_json::from_slice(&content);
    json_res.unwrap_or_else(|_| panic!("decode json fail: {:?}", content))
}

async fn find_root(nodes: Vec<String>) -> String {
    for node in nodes {
        let n_cli = NodeClient::connect(node).await;
        if n_cli.is_err() {
            continue;
        }
        let n_cli = n_cli.unwrap();
        let roots = n_cli.get_root().await.unwrap();
        return roots.root_nodes[0].addr.to_owned();
    }
    panic!("no avaliable root")
}

async fn configure(
    admin: &Admin,
    key: &str,
    value: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    admin.post(path::BALANCER, &BalanceConfig { key: key.into(), value: value.into() }).await
}
