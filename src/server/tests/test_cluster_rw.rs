// Copyright 2023-resent The Sekas Authors.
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

use std::time::Instant;

use fastrace::collector::{Config, TestReporter};
use futures::StreamExt;
use log::info;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use sekas_api::server::v1::ReplicaRole;
use sekas_client::trace::{TraceFutureExt, span_name};
use sekas_client::{AppError, ClientOptions, RangeRequest, SekasClient, WriteBuilder};
use sekas_rock::fn_name;

use crate::helper::client::*;
use crate::helper::context::*;
use crate::helper::init::setup_panic_hook;
use crate::helper::runtime::*;

#[ctor::ctor(unsafe)]
fn init() {
    setup_panic_hook();
    tracing_subscriber::fmt::init();
}

#[sekas_macro::test]
async fn cluster_split_retry_preserves_epoch_and_reports_completed_split() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    let nodes = ctx.bootstrap_servers(1).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client_with_options(ClientOptions::default()).await;
    let db = app.create_database("db".to_owned()).await.unwrap();
    let table = db.create_table("table".to_owned()).await.unwrap();
    c.assert_table_ready_with_voters(table.id, 1).await;
    db.put(table.id, b"z".to_vec(), b"before split".to_vec()).await.unwrap();

    let state = c.find_router_group_state_by_key(table.id, b"a").await.unwrap();
    let old_shard_id = sekas_schema::FIRST_USER_SHARD_ID;
    let new_shard_id = old_shard_id + 1024;
    let mut client = c.group(state.id);
    client.apply_group_state(state.clone());
    client.split_shard(old_shard_id, new_shard_id, Some(b"m".to_vec())).await.unwrap();
    c.assert_large_group_epoch(state.id, state.epoch).await;

    // Simulate losing the success response: retry with the same epoch and ID.
    // The response carries the completed split instead of applying it again.
    let err =
        client.split_shard(old_shard_id, new_shard_id, Some(b"m".to_vec())).await.unwrap_err();
    let sekas_client::Error::EpochNotMatch(desc) = err else {
        panic!("expected epoch mismatch, got {err:?}");
    };
    assert_eq!(desc.shards.len(), 2);
    assert_eq!(desc.shard(old_shard_id).unwrap().range.as_ref().unwrap().end, b"m");
    assert_eq!(desc.shard(new_shard_id).unwrap().range.as_ref().unwrap().start, b"m");

    // A change after task validation must fail against the pinned epoch,
    // even if the router has already learned the newer metadata.
    let mut stale = c.group(state.id);
    stale.apply_group_state(state);
    assert!(matches!(
        stale.split_shard(new_shard_id + 1, new_shard_id + 2, Some(b"n".to_vec())).await,
        Err(sekas_client::Error::EpochNotMatch(_))
    ));
    assert_eq!(db.get(table.id, b"z".to_vec()).await.unwrap(), Some(b"before split".to_vec()));
    db.put(table.id, b"a".to_vec(), b"left".to_vec()).await.unwrap();
    db.put(table.id, b"z".to_vec(), b"right".to_vec()).await.unwrap();
    assert_eq!(db.get(table.id, b"a".to_vec()).await.unwrap(), Some(b"left".to_vec()));
    assert_eq!(db.get(table.id, b"z".to_vec()).await.unwrap(), Some(b"right".to_vec()));

    let cold = c.app_client_with_options(ClientOptions::default()).await;
    let reopened = cold.open_database("db".into()).await.unwrap();
    let data = reopened
        .begin_txn()
        .scan(sekas_api::server::v1::ShardScanRequest {
            shard_id: new_shard_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .data;
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].user_key, b"z");
}

#[sekas_macro::test]
async fn cluster_rw_with_single_node() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    let node_1_addr = ctx.next_listen_address();
    ctx.spawn_server(1, &node_1_addr, true, vec![]);

    node_client_with_retry(&node_1_addr).await;

    let addrs = vec![node_1_addr];
    let client = SekasClient::new(ClientOptions::default(), addrs).await.unwrap();
    let db = client.create_database("test_db".to_string()).await.unwrap();
    let co = db.create_table("test_co".to_string()).await.unwrap();

    let k = "book_name".as_bytes().to_vec();
    let v = "rust_in_actions".as_bytes().to_vec();
    db.put(co.id, k.clone(), v).await.unwrap();
    let r = db.get(co.id, k).await.unwrap();
    let r = r.map(String::from_utf8);
    assert!(matches!(r, Some(Ok(v)) if v == "rust_in_actions"));
}

#[sekas_macro::test]
async fn cluster_rw_put_and_get() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("test_db".to_string()).await.unwrap();
    let co = db.create_table("test_co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    let k = "book_name".as_bytes().to_vec();
    let v = "rust_in_actions".as_bytes().to_vec();
    db.put(co.id, k.clone(), v).await.unwrap();
    let r = db.get(co.id, k).await.unwrap();
    let r = r.map(String::from_utf8);
    assert!(matches!(r, Some(Ok(v)) if v == "rust_in_actions"));
}

#[sekas_macro::test]
async fn cluster_rw_put_many_keys() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("test_db".to_string()).await.unwrap();
    let co = db.create_table("test_co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    for i in 0..100 {
        let k = format!("key-{i}").as_bytes().to_vec();
        let v = format!("value-{i}").as_bytes().to_vec();
        db.put(co.id, k.clone(), v).await.unwrap();
        let r = db.get(co.id, k).await.unwrap();
        let r = r.map(String::from_utf8);
        assert!(matches!(r, Some(Ok(v)) if v == format!("value-{i}")));
    }
}

#[sekas_macro::test]
async fn cluster_rw_with_config_change() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let root_addr = nodes.get(&0).unwrap().clone();
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("test_db".to_string()).await.unwrap();
    let co = db.create_table("test_co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;
    c.assert_root_group_has_promoted().await;

    for i in 0..300 {
        if i == 20 {
            ctx.stop_server(2).await;
            ctx.add_server(vec![root_addr.clone()], 3).await;
        }

        let k = format!("key-{i}").as_bytes().to_vec();
        let v = format!("value-{i}").as_bytes().to_vec();
        db.put(co.id, k.clone(), v).await.unwrap();
        let r = db.get(co.id, k).await.unwrap();
        let r = r.map(String::from_utf8);
        assert!(matches!(r, Some(Ok(v)) if v == format!("value-{i}")));
    }
}

#[sekas_macro::test]
async fn cluster_rw_with_leader_transfer() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("test_db".to_string()).await.unwrap();
    let co = db.create_table("test_co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    for i in 0..100 {
        let k = format!("key-{i}").as_bytes().to_vec();
        let v = format!("value-{i}").as_bytes().to_vec();
        db.put(co.id, k.clone(), v).await.unwrap();
        let r = db.get(co.id, k.clone()).await.unwrap();
        let r = r.map(String::from_utf8);
        assert!(matches!(r, Some(Ok(v)) if v == format!("value-{i}")));

        if i % 10 == 0 {
            let state = c.find_router_group_state_by_key(co.id, k.as_slice()).await.unwrap();
            let leader_id = state.leader_state.unwrap().0;
            for (id, replica) in state.replicas {
                if id != leader_id && replica.role == ReplicaRole::Voter as i32 {
                    info!("transfer leadership of group {} from {} to {}", state.id, leader_id, id);
                    let mut client = c.group(state.id);
                    client.transfer_leader(id).await.unwrap();
                    break;
                }
            }
        }
    }
}

#[sekas_macro::test]
async fn cluster_rw_with_shard_moving() {
    let barrier = std::sync::Arc::new(sekas_server::TestingBarrier::new());
    let mut ctx = TestContext::new(fn_name!());
    ctx.mut_replica_testing_knobs().after_moving_shard_setup = Some(barrier.clone());
    ctx.set_num_cpus(3); // Add another group to accept shards.
    ctx.enable_group_balance();

    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("test_db".to_string()).await.unwrap();
    let co = db.create_table("test_co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    let source_state = c.find_router_group_state_by_key(co.id, &[0]).await.unwrap();
    let target_group_id = if source_state.id == 2 { 1 } else { 2 };
    c.assert_num_group_voters(target_group_id, 3).await;
    let shard = c.get_shard_desc(co.id, &[0]).await.unwrap();
    let source_epoch = c.must_group_epoch(source_state.id).await;

    for i in 0..100 {
        let k = format!("key-{i}").as_bytes().to_vec();
        let v = format!("value-{i}").as_bytes().to_vec();
        db.put(co.id, k.clone(), v).await.unwrap();
        let r = db.get(co.id, k.clone()).await.unwrap();
        let r = r.map(String::from_utf8);
        assert!(matches!(&r, Some(Ok(v)) if v == &format!("value-{i}")), "index {i}: {r:?}");

        if i == 0 {
            let observed = barrier.arm();
            c.group(target_group_id)
                .accept_shard(source_state.id, source_epoch, &shard)
                .await
                .unwrap();
            sekas_runtime::time::timeout(
                std::time::Duration::from_secs(10),
                barrier.wait_reached(observed),
            )
            .await
            .expect("destination must start pulling");
        }
    }
    barrier.release();
    c.assert_group_contains_shard(target_group_id, shard.id).await;

    for i in [0, 99] {
        let value = db.get(co.id, format!("key-{i}").into_bytes()).await.unwrap();
        assert_eq!(value, Some(format!("value-{i}").into_bytes()));
    }
}

#[test]
#[ignore]
fn cluster_rw_single_server_large_read_write() {
    const DEFAULT_KEY_COUNT: usize = 655_350;

    fn next_bytes(rng: &mut StdRng, range: std::ops::Range<usize>) -> Vec<u8> {
        const BYTES: &[u8; 62] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        let len = rng.random_range(range);
        let mut buf = vec![0u8; len];
        rng.fill(buf.as_mut_slice());
        buf.iter_mut().for_each(|v| *v = BYTES[(*v % 62) as usize]);
        buf
    }

    block_on_current(async move {
        let key_count = std::env::var("SEKAS_LARGE_RW_KEYS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(DEFAULT_KEY_COUNT);
        let progress_interval = std::env::var("SEKAS_LARGE_RW_PROGRESS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(key_count.max(1));
        let write_batch_size = std::env::var("SEKAS_LARGE_RW_WRITE_BATCH_SIZE")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(1)
            .max(1);
        let read_one_txn = std::env::var("SEKAS_LARGE_RW_READ_ONE_TXN")
            .ok()
            .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "TRUE"));
        let started_at = Instant::now();
        let mut ctx = TestContext::new("rw_test__single_server_large_read_write");
        ctx.set_replicas_per_group(1);
        let nodes = ctx.bootstrap_servers(1).await;
        let c = ClusterClient::new(nodes).await;
        let app = c.app_client().await;

        let db = app.create_database("test_db".to_string()).await.unwrap();
        let co = db.create_table("test_co".to_string()).await.unwrap();
        c.assert_table_ready_with_voters(co.id, 1).await;
        let setup_elapsed = started_at.elapsed();
        println!(
            "large_rw setup: {setup_elapsed:?}, keys: {key_count}, write_batch_size: {write_batch_size}, read_one_txn: {read_one_txn}"
        );

        let mut rng = StdRng::seed_from_u64(0);
        let leading = 10;
        let write_started_at = Instant::now();
        for batch_start in (0..key_count).step_by(write_batch_size) {
            let batch_end = (batch_start + write_batch_size).min(key_count);
            if write_batch_size == 1 {
                let key = format!("user{batch_start:0leading$}").into_bytes();
                let value = next_bytes(&mut rng, 1024..1025);
                db.put(co.id, key, value).await.unwrap();
            } else {
                let mut txn = db.begin_txn();
                for id in batch_start..batch_end {
                    let key = format!("user{id:0leading$}").into_bytes();
                    let value = next_bytes(&mut rng, 1024..1025);
                    txn.put(co.id, WriteBuilder::new(key).ensure_put(value));
                }
                txn.commit().await.unwrap();
            }
            let done = batch_end;
            if progress_interval > 0 && done.is_multiple_of(progress_interval) {
                let elapsed = write_started_at.elapsed();
                println!("large_rw write progress: {done}/{key_count}, elapsed: {elapsed:?}");
            }
        }
        let write_elapsed = write_started_at.elapsed();
        println!("large_rw write done: {key_count} keys, elapsed: {write_elapsed:?}");

        let read_started_at = Instant::now();
        if read_one_txn {
            let txn = db.begin_txn();
            for id in 0..key_count {
                let key = format!("user{id:0leading$}").into_bytes();
                assert!(txn.get(co.id, key).await.unwrap().is_some());
                let done = id + 1;
                if progress_interval > 0 && done % progress_interval == 0 {
                    let elapsed = read_started_at.elapsed();
                    println!("large_rw read progress: {done}/{key_count}, elapsed: {elapsed:?}");
                }
            }
        } else {
            for id in 0..key_count {
                let key = format!("user{id:0leading$}").into_bytes();
                assert!(db.get(co.id, key).await.unwrap().is_some());
                let done = id + 1;
                if progress_interval > 0 && done % progress_interval == 0 {
                    let elapsed = read_started_at.elapsed();
                    println!("large_rw read progress: {done}/{key_count}, elapsed: {elapsed:?}");
                }
            }
        }
        let read_elapsed = read_started_at.elapsed();
        println!("large_rw read done: {key_count} keys, elapsed: {read_elapsed:?}");
        println!("large_rw total: {:?}", started_at.elapsed());
    });
}

#[sekas_macro::test]
async fn cluster_rw_put_with_condition() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("test_db".to_string()).await.unwrap();
    let co = db.create_table("test_co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    let k = "book_name".as_bytes().to_vec();
    let v = "rust_in_actions".as_bytes().to_vec();

    // 1. Put if exists failed
    let mut txn = db.begin_txn();
    txn.put(co.id, WriteBuilder::new(k.clone()).expect_exists().ensure_put(v.clone()));
    let r = txn.commit().await;
    info!("put if exists failed: {r:?}");
    assert!(matches!(r, Err(AppError::CasFailed(0, 0, _))));

    // 2. Put if not exists success
    let mut txn = db.begin_txn();
    txn.put(co.id, WriteBuilder::new(k.clone()).expect_not_exists().ensure_put(v.clone()));
    txn.commit().await.unwrap();
    let r = db.get(co.id, k.clone()).await.unwrap();
    let r = r.map(String::from_utf8);
    assert!(matches!(r, Some(Ok(v)) if v == "rust_in_actions"));

    // 3. Put if not exists failed
    let mut txn = db.begin_txn();
    txn.put(co.id, WriteBuilder::new(k.clone()).expect_not_exists().ensure_put(v.clone()));
    let r = txn.commit().await;
    assert!(matches!(r, Err(AppError::CasFailed(0, 0, _))));

    // 4. Put if exists success
    let mut txn = db.begin_txn();
    txn.put(co.id, WriteBuilder::new(k.clone()).expect_exists().ensure_put(v.clone()));
    let r = txn.commit().await;
    assert!(r.is_ok());

    // 5.Put with expected value failed
    let mut txn = db.begin_txn();
    txn.put(
        co.id,
        WriteBuilder::new(k.clone()).expect_value(b"rust".to_vec()).ensure_put(v.clone()),
    );
    let r = txn.commit().await;
    assert!(matches!(r, Err(AppError::CasFailed(0, 0, _))));

    // 6.Put with expected value success
    let mut txn = db.begin_txn();
    txn.put(
        co.id,
        WriteBuilder::new(k.clone())
            .expect_value(b"rust_in_actions".to_vec())
            .ensure_put(v.clone()),
    );
    let r = txn.commit().await;
    assert!(r.is_ok());
}

#[sekas_macro::test]
async fn cluster_rw_concurrent_inc() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("test_db".to_string()).await.unwrap();
    let co = db.create_table("test_co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    let k = "book_name".as_bytes().to_vec();

    let cloned_co = co.clone();
    let cloned_db = db.clone();
    let handle_1 = spawn(async move {
        let k = "book_name".as_bytes().to_vec();
        for _ in 0..1000 {
            let mut txn = cloned_db.begin_txn();
            txn.put(cloned_co.id, WriteBuilder::new(k.clone()).ensure_add(1));
            txn.commit().await.unwrap();
        }
    });

    let cloned_co = co.clone();
    let cloned_db = db.clone();
    let handle_2 = spawn(async move {
        let k = "book_name".as_bytes().to_vec();
        for _ in 0..1000 {
            let mut txn = cloned_db.begin_txn();
            txn.put(cloned_co.id, WriteBuilder::new(k.clone()).ensure_add(1));
            txn.commit().await.unwrap();
        }
    });

    handle_1.await.unwrap();
    handle_2.await.unwrap();

    let expect = 2000i64.to_be_bytes().to_vec();
    let r = db.get(co.id, k.clone()).await.unwrap().unwrap();
    assert_eq!(r, expect);
}

#[sekas_macro::test]
async fn cluster_rw_write_two_table_in_batch() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co1 = db.create_table("co1".to_string()).await.unwrap();
    let co2 = db.create_table("co2".to_string()).await.unwrap();
    c.assert_table_ready(co1.id).await;
    c.assert_table_ready(co2.id).await;

    let k = "book_name".as_bytes().to_vec();
    let v = "rust_in_actions".as_bytes().to_vec();

    let mut txn = db.begin_txn();
    txn.put(co1.id, WriteBuilder::new(k.clone()).ensure_put(v.clone()));
    txn.put(co2.id, WriteBuilder::new(k.clone()).ensure_put(v.clone()));
    txn.commit().await.unwrap();

    let r1 = db.get_raw_value(co1.id, k.clone()).await.unwrap().unwrap();
    let value = r1.content.map(String::from_utf8);
    assert!(matches!(value, Some(Ok(v)) if v == "rust_in_actions"));

    let r2 = db.get_raw_value(co2.id, k).await.unwrap().unwrap();
    let value = r2.content.map(String::from_utf8);
    assert!(matches!(value, Some(Ok(v)) if v == "rust_in_actions"));

    assert_eq!(r1.version, r2.version);
}

#[sekas_macro::test]
async fn cluster_rw_entire_range() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    for i in 0..100 {
        let k = format!("key {i:010}").into_bytes();
        let v = format!("value {i}").into_bytes();
        println!("write key {:?}", k);

        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(k.clone()).ensure_put(v.clone()));
        txn.commit().await.unwrap();
    }

    let range_request = RangeRequest {
        table_id: co.id,
        version: None,
        range: sekas_client::Range::all(),
        limit: 10,
        total_limit: 0,
        limit_bytes: 0,
        buffered_requests: 1,
    };
    let mut range_stream = db.range(range_request).await.unwrap();

    let mut index = 0;
    while let Some(values) = range_stream.next().await {
        for value_set in values.unwrap() {
            assert_eq!(
                value_set.user_key,
                format!("key {index:010}").into_bytes(),
                "current index {index}"
            );
            assert_eq!(value_set.values.len(), 1, "current index {index}");
            assert!(
                matches!(&value_set.values[0].content,
                Some(bytes) if bytes == &format!("value {index}").into_bytes()),
                "current index {index}"
            );
            index += 1;
        }
    }
    assert_eq!(index, 100);

    let (reporter, spans) = TestReporter::new();
    fastrace::set_reporter(reporter, Config::default());
    let limited_count = async {
        let mut stream = db
            .range(RangeRequest {
                table_id: co.id,
                limit: 10,
                total_limit: 25,
                ..Default::default()
            })
            .await
            .unwrap();
        let mut count = 0;
        while let Some(values) = stream.next().await {
            count += values.unwrap().len();
        }
        count
    }
    .trace("test.range")
    .await;
    assert_eq!(limited_count, 25);

    fastrace::flush();
    let spans = spans.lock();
    let root = spans.iter().find(|span| span.name == "test.range").unwrap();
    for name in [
        span_name::CLIENT_RANGE_SCAN,
        span_name::CLIENT_GROUP_REQUEST_SCAN,
        span_name::GRPC_NODE_UNARY_GROUP,
        span_name::ENGINE_SCAN_MVCC,
    ] {
        assert!(
            spans.iter().any(|span| span.name == name && span.trace_id == root.trace_id),
            "missing {name} span for trace {}",
            root.trace_id
        );
    }
}

#[sekas_macro::test]
async fn cluster_rw_range_with_many_shard() {
    // FIXME(walter) feature split shard is required.
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    for i in 0..100 {
        let k = format!("key {i:010}").into_bytes();
        let v = format!("value {i}").into_bytes();
        println!("write key {:?}", k);

        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(k.clone()).ensure_put(v.clone()));
        txn.commit().await.unwrap();
    }

    let range_request = RangeRequest {
        table_id: co.id,
        version: None,
        range: sekas_client::Range::all(),
        limit: 10,
        total_limit: 0,
        limit_bytes: 0,
        buffered_requests: 1,
    };
    let mut range_stream = db.range(range_request).await.unwrap();

    let mut index = 0;
    while let Some(values) = range_stream.next().await {
        for value_set in values.unwrap() {
            assert_eq!(
                value_set.user_key,
                format!("key {index:010}").into_bytes(),
                "current index {index}"
            );
            assert_eq!(value_set.values.len(), 1, "current index {index}");
            assert!(
                matches!(&value_set.values[0].content,
                Some(bytes) if bytes == &format!("value {index}").into_bytes()),
                "current index {index}"
            );
            index += 1;
        }
    }
    assert_eq!(index, 100);
}

// Watch the updation of a key
#[sekas_macro::test]
async fn cluster_rw_watch_key() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    const KEY: &str = "KEY";

    // watch the key.
    let mut receiver = db.watch(co.id, KEY.as_bytes()).await.unwrap();
    let handle = spawn(async move {
        for i in 1..101 {
            let value = receiver.next().await.unwrap().unwrap();
            let content = value.content.unwrap();
            assert_eq!(content.len(), core::mem::size_of::<i64>());
            let mut buf = [0u8; 8];
            buf[..].copy_from_slice(&content);
            let count = i64::from_be_bytes(buf);
            assert_eq!(count, i);
            info!("receive update for count {i}");
        }
    });

    // update
    for _ in 0..100 {
        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
        txn.commit().await.unwrap();
    }

    handle.await.unwrap();
}

/// Watch a key but ignore the versions lower than the target version.
#[sekas_macro::test]
async fn cluster_rw_watch_key_with_version() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    const KEY: &str = "KEY";
    let mut txn = db.begin_txn();
    txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
    txn.commit().await.unwrap();
    let version = db.get_raw_value(co.id, KEY.as_bytes().to_vec()).await.unwrap().unwrap().version;

    let watch_version = version + 1;
    info!("watch with version {}", watch_version);
    let mut receiver = db.watch_with_version(co.id, KEY.as_bytes(), watch_version).await.unwrap();

    let handle = spawn(async move {
        // watch the key.
        for i in 1..101 {
            let value = receiver.next().await.unwrap().unwrap();
            let content = value.content.unwrap();
            assert_eq!(content.len(), core::mem::size_of::<i64>());
            let mut buf = [0u8; 8];
            buf[..].copy_from_slice(&content);
            let count = i64::from_be_bytes(buf);
            assert_eq!(count, i + 1); // the target version should be skipped.
        }
    });

    // update
    for _ in 0..100 {
        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
        txn.commit().await.unwrap();
    }
    handle.await.unwrap();
}

/// Watch a key without ignore any existed version
#[sekas_macro::test]
async fn cluster_rw_watch_key_without_ignore_version() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    const KEY: &str = "KEY";
    let mut txn = db.begin_txn();
    txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
    txn.commit().await.unwrap();

    let mut receiver = db.watch(co.id, KEY.as_bytes()).await.unwrap();

    let handle = spawn(async move {
        // watch the key.
        for i in 1..101 {
            let value = receiver.next().await.unwrap().unwrap();
            let content = value.content.unwrap();
            assert_eq!(content.len(), core::mem::size_of::<i64>());
            let mut buf = [0u8; 8];
            buf[..].copy_from_slice(&content);
            let count = i64::from_be_bytes(buf);
            info!("receive count {count}");
            assert_eq!(count, i);
        }
    });

    // update
    for _ in 0..100 {
        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
        txn.commit().await.unwrap();
    }

    handle.await.unwrap();
}

/// Watch a key history
#[sekas_macro::test]
async fn cluster_rw_watch_key_history() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    const KEY: &str = "KEY";

    // update
    for _ in 0..10 {
        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
        txn.commit().await.unwrap();
    }

    let mut receiver = db.watch(co.id, KEY.as_bytes()).await.unwrap();
    for i in 1..11 {
        let value = receiver.next().await.unwrap().unwrap();
        let content = value.content.unwrap();
        assert_eq!(content.len(), core::mem::size_of::<i64>());
        let mut buf = [0u8; 8];
        buf[..].copy_from_slice(&content);
        let count = i64::from_be_bytes(buf);
        info!("receive count {count}");
        assert_eq!(count, i);
    }
}

/// Watch a key but shard moved.
#[sekas_macro::test]
async fn cluster_rw_watch_key_with_moving_shard() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_num_cpus(3);
    ctx.enable_group_balance();
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();

    let target_group_id = 2;
    c.assert_table_ready(co.id).await;
    c.assert_num_group_voters(target_group_id, 3).await;

    const KEY: &str = "KEY";

    let mut receiver = db.watch(co.id, KEY.as_bytes()).await.unwrap();
    let handle = spawn(async move {
        // watch the key.
        for i in 1..101 {
            let value = receiver.next().await.unwrap().unwrap();
            let content = value.content.unwrap();
            assert_eq!(content.len(), core::mem::size_of::<i64>());
            let mut buf = [0u8; 8];
            buf[..].copy_from_slice(&content);
            let count = i64::from_be_bytes(buf);
            assert_eq!(count, i);
            info!("watch receive count {count}");
        }
    });

    // update
    for i in 0..100 {
        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
        txn.commit().await.unwrap();

        // Move the shard to the target group.
        if i % 10 == 0 {
            let source_state = c.find_router_group_state_by_key(co.id, &[0]).await.unwrap();
            if source_state.id == target_group_id {
                continue;
            }
            let shard_desc = c.get_shard_desc(co.id, &[0]).await.unwrap();
            let mut client = c.group(target_group_id);
            spawn(async move {
                client
                    .accept_shard(source_state.id, source_state.epoch, &shard_desc)
                    .await
                    .unwrap();
            });
        }
    }

    handle.await.unwrap();
}

/// Watch a key during shard spliting
#[sekas_macro::test]
async fn cluster_rw_watch_key_with_spliting_shard_left() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    const KEY: &str = "KEY";
    let mut receiver = db.watch(co.id, KEY.as_bytes()).await.unwrap();

    let handle = spawn(async move {
        // watch the key.
        for i in 1..101 {
            let value = receiver.next().await.unwrap().unwrap();
            let content = value.content.unwrap();
            assert_eq!(content.len(), core::mem::size_of::<i64>());
            let mut buf = [0u8; 8];
            buf[..].copy_from_slice(&content);
            let count = i64::from_be_bytes(buf);
            info!("receive count {count}");
            assert_eq!(count, i);
        }
    });

    // update
    let old_shard_id = sekas_schema::FIRST_USER_SHARD_ID;
    let new_shard_id = old_shard_id + 1024;
    for i in 0..100 {
        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
        txn.commit().await.unwrap();
        if i == 50 {
            let group_state = c.find_router_group_state_by_key(co.id, &[0]).await.unwrap();
            let mut group_client = c.group(group_state.id);
            let split_key = sekas_rock::lexical::lexical_next(KEY.as_bytes());
            info!(
                "split from {} to {} at {}",
                old_shard_id,
                new_shard_id,
                sekas_rock::ascii::escape_bytes(&split_key)
            );
            group_client.split_shard(old_shard_id, new_shard_id, Some(split_key)).await.unwrap();
        }
    }

    handle.await.unwrap();
}

/// Watch a key during shard spliting
#[sekas_macro::test]
async fn cluster_rw_watch_key_with_spliting_shard_right() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    const KEY: &str = "KEY";
    let mut receiver = db.watch(co.id, KEY.as_bytes()).await.unwrap();

    let handle = spawn(async move {
        // watch the key.
        for i in 1..101 {
            let value = receiver.next().await.unwrap().unwrap();
            let content = value.content.unwrap();
            assert_eq!(content.len(), core::mem::size_of::<i64>());
            let mut buf = [0u8; 8];
            buf[..].copy_from_slice(&content);
            let count = i64::from_be_bytes(buf);
            info!("receive count {count}");
            assert_eq!(count, i);
        }
    });

    // update
    let old_shard_id = sekas_schema::FIRST_USER_SHARD_ID;
    let new_shard_id = old_shard_id + 1024;
    for i in 0..100 {
        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
        txn.commit().await.unwrap();
        if i == 50 {
            let group_state = c.find_router_group_state_by_key(co.id, &[0]).await.unwrap();
            let mut group_client = c.group(group_state.id);
            let split_key = "KEA".as_bytes().to_vec();
            info!(
                "split from {} to {} at {}",
                old_shard_id,
                new_shard_id,
                sekas_rock::ascii::escape_bytes(&split_key)
            );
            group_client.split_shard(old_shard_id, new_shard_id, Some(split_key)).await.unwrap();
        }
    }

    handle.await.unwrap();
}

/// Watch a key during shard merge
#[sekas_macro::test]
async fn cluster_rw_watch_key_with_merge_shard() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    const KEY: &str = "KEY";
    let group_state = c.find_router_group_state_by_key(co.id, &[0]).await.unwrap();
    let mut group_client = c.group(group_state.id);
    let left_shard_id = sekas_schema::FIRST_USER_SHARD_ID;
    let right_shard_id = left_shard_id + 1024;
    group_client
        .split_shard(left_shard_id, right_shard_id, Some(KEY.as_bytes().to_owned()))
        .await
        .unwrap();
    info!(
        "split from {} to {} at {}",
        left_shard_id,
        right_shard_id,
        sekas_rock::ascii::escape_bytes(KEY.as_bytes())
    );

    let mut receiver = db.watch(co.id, KEY.as_bytes()).await.unwrap();

    let handle = spawn(async move {
        // watch the key.
        for i in 1..101 {
            let value = receiver.next().await.unwrap().unwrap();
            let content = value.content.unwrap();
            assert_eq!(content.len(), core::mem::size_of::<i64>());
            let mut buf = [0u8; 8];
            buf[..].copy_from_slice(&content);
            let count = i64::from_be_bytes(buf);
            info!("receive count {count}");
            assert_eq!(count, i);
        }
    });

    // update
    for i in 0..100 {
        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
        txn.commit().await.unwrap();
        if i == 50 {
            let group_state = c.find_router_group_state_by_key(co.id, &[0]).await.unwrap();
            let mut group_client = c.group(group_state.id);
            info!("merge shard [{}, {})", left_shard_id, right_shard_id);
            group_client.merge_shard(left_shard_id, right_shard_id).await.unwrap();
        }
    }

    handle.await.unwrap();
}

/// Watch a key with leader transfering
#[sekas_macro::test]
async fn cluster_rw_watch_key_with_leader_transfering() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let app = c.app_client().await;

    let db = app.create_database("db".to_string()).await.unwrap();
    let co = db.create_table("co".to_string()).await.unwrap();
    c.assert_table_ready(co.id).await;

    const KEY: &str = "KEY";
    let mut receiver = db.watch(co.id, KEY.as_bytes()).await.unwrap();

    let handle = spawn(async move {
        // watch the key.
        for i in 1..101 {
            let value = receiver.next().await.unwrap().unwrap();
            let content = value.content.unwrap();
            assert_eq!(content.len(), core::mem::size_of::<i64>());
            let mut buf = [0u8; 8];
            buf[..].copy_from_slice(&content);
            let count = i64::from_be_bytes(buf);
            info!("receive count ${count}");
            assert_eq!(count, i);
        }
    });

    // update
    for i in 0..100 {
        let mut txn = db.begin_txn();
        txn.put(co.id, WriteBuilder::new(KEY.as_bytes().to_vec()).ensure_add(1));
        txn.commit().await.unwrap();
        if i % 10 == 0 {
            let group_state = c.find_router_group_state_by_key(co.id, &[0]).await.unwrap();
            c.transfer_group_leader_randomly(group_state.id).await.unwrap();
        }
    }

    handle.await.unwrap();
}
