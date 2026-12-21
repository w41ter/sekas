// Copyright 2026-present The Sekas Authors.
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

use std::sync::Arc;
use std::time::Duration;

use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::*;
use sekas_client::{GroupClient, SekasClient, TxnStateTable, WriteBuilder};
use sekas_rock::fn_name;
use sekas_server::testutil::{resolve_txn_intents, try_group_request, wait_for_txn_decision};
use sekas_server::{Error, Server, TestingBarrier};

use crate::helper::client::ClusterClient;
use crate::helper::context::TestContext;
use crate::helper::init::setup_panic_hook;

#[ctor::ctor(unsafe)]
fn init() {
    setup_panic_hook();
    tracing_subscriber::fmt::init();
}

struct OverlayTestCluster {
    _ctx: TestContext,
    server: Server,
    barrier: Arc<TestingBarrier>,
    overlay_barrier: Arc<TestingBarrier>,
    cluster: ClusterClient,
    client: SekasClient,
    addr: String,
}

impl OverlayTestCluster {
    async fn new(name: &str) -> Self {
        let barrier = Arc::new(TestingBarrier::new());
        let overlay_barrier = Arc::new(TestingBarrier::new());
        let mut ctx = TestContext::new(name);
        ctx.set_replicas_per_group(1);
        ctx.mut_raft_testing_knobs().before_proposal_advance = Some(barrier.clone());
        ctx.mut_replica_testing_knobs().after_overlay_insert = Some(overlay_barrier.clone());
        let node_addr = ctx.next_listen_address();
        let server = ctx.spawn_server_with_handle(1, &node_addr, true, vec![]).await.unwrap();
        let cluster = ClusterClient::new([(1, node_addr.clone())].into()).await;
        let client = cluster.app_client().await;
        OverlayTestCluster {
            _ctx: ctx,
            server,
            barrier,
            overlay_barrier,
            cluster,
            client,
            addr: node_addr,
        }
    }

    async fn create_table(&self) -> (sekas_client::Database, TableDesc) {
        let db = self.client.create_database("test_db".to_string()).await.unwrap();
        let table = db.create_table("test_table".to_string()).await.unwrap();
        (db, table)
    }

    async fn wait_key_routed(&self, table_id: u64, key: &[u8]) {
        for _ in 0..1000 {
            if self.cluster.find_router_group_state_by_key(table_id, key).await.is_some()
                && self.cluster.get_shard_desc(table_id, key).await.is_some()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("key {key:?} is not routed for table {table_id}");
    }
}

fn raw_write(shard_id: u64, put: PutRequest) -> Request {
    Request::Write(ShardWriteRequest { shard_id, puts: vec![put], ..Default::default() })
}

async fn request_in_group(
    client: &SekasClient,
    group: sekas_client::RouterGroupState,
    request: &Request,
) -> Response {
    let mut group_client = GroupClient::new(group, client.clone());
    group_client.request(request).await.unwrap()
}

async fn raw_put_in_group(
    client: &SekasClient,
    group: sekas_client::RouterGroupState,
    shard_id: u64,
    key: Vec<u8>,
    value: Vec<u8>,
) -> ShardWriteResponse {
    let request = raw_write(shard_id, PutRequest { key, value, ..Default::default() });
    let Response::Write(resp) = request_in_group(client, group, &request).await else {
        unreachable!()
    };
    resp
}

async fn assert_pending_task<T>(handle: &tokio::task::JoinHandle<T>) {
    tokio::time::timeout(Duration::from_millis(50), async {
        while !handle.is_finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect_err("task should wait for overlay fence");
}

async fn wait_barrier(barrier: &TestingBarrier, observed: u64) {
    tokio::time::timeout(Duration::from_secs(5), barrier.wait_reached(observed))
        .await
        .expect("proposal hook was not reached");
}

async fn prepare_committed_intent(
    client: &SekasClient,
    group: &sekas_client::RouterGroupState,
    key: &ShardKey,
    start_version: u64,
    commit_version: u64,
) {
    let txn_table = TxnStateTable::new(client.clone(), Some(Duration::from_secs(5)));
    txn_table.begin_txn(start_version).await.unwrap();
    let prepare = Request::WriteIntent(WriteIntentRequest {
        start_version,
        writes: vec![ShardWriteRequest {
            shard_id: key.shard_id,
            puts: vec![WriteBuilder::new(key.user_key.clone()).ensure_put(b"txn".to_vec())],
            ..Default::default()
        }],
        ..Default::default()
    });
    let Response::WriteIntent(prepared) = request_in_group(client, group.clone(), &prepare).await
    else {
        panic!("expected prepare response");
    };
    prepared.writes.into_iter().next().unwrap().into_result().unwrap();
    txn_table.commit_txn(start_version, commit_version).await.unwrap();
}

#[sekas_macro::test]
async fn raw_write_reads_pending_overlay_before_returning_cas_failed() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (db, table) = cluster.create_table().await;
    let key = b"overlay-cas".to_vec();
    cluster.wait_key_routed(table.id, &key).await;
    let group = cluster.cluster.find_router_group_state_by_key(table.id, &key).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &key).await.unwrap();

    let observed = cluster.barrier.arm();
    let client = cluster.client.clone();
    let group_for_write1 = group.clone();
    let key_for_write1 = key.clone();
    let barrier = cluster.barrier.clone();
    let write1 = tokio::spawn(async move {
        raw_put_in_group(&client, group_for_write1, shard.id, key_for_write1, b"pending".to_vec())
            .await
    });
    wait_barrier(&barrier, observed).await;

    assert!(db.get(table.id, key.clone()).await.unwrap().is_none());

    let client = cluster.client.clone();
    let group_for_write2 = group.clone();
    let key_for_write2 = key.clone();
    let write2 = tokio::spawn(async move {
        let put = WriteBuilder::new(key_for_write2)
            .expect_not_exists()
            .ensure_put(b"should-not-write".to_vec());
        let request = raw_write(shard.id, put);
        let Response::Write(resp) = request_in_group(&client, group_for_write2, &request).await
        else {
            unreachable!()
        };
        resp
    });

    assert_pending_task(&write2).await;
    cluster.barrier.release();

    let write1_resp = write1.await.unwrap();
    write1_resp.puts.into_iter().next().unwrap().into_result().unwrap();

    let write2_resp = write2.await.unwrap();
    let err = write2_resp.puts.into_iter().next().unwrap().into_result().unwrap_err();
    assert!(matches!(sekas_client::Error::from(err), sekas_client::Error::CasFailed(0, 0, _)));
    assert_eq!(db.get(table.id, key).await.unwrap(), Some(b"pending".to_vec()));
}

#[sekas_macro::test]
async fn get_and_query_intent_do_not_read_pending_overlay() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (db, table) = cluster.create_table().await;
    let key = b"overlay-read-boundary".to_vec();
    cluster.wait_key_routed(table.id, &key).await;
    db.put(table.id, key.clone(), b"old".to_vec()).await.unwrap();
    let group = cluster.cluster.find_router_group_state_by_key(table.id, &key).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &key).await.unwrap();

    let observed = cluster.barrier.arm();
    let client = cluster.client.clone();
    let group_for_write = group.clone();
    let key_for_write = key.clone();
    let barrier = cluster.barrier.clone();
    let write = tokio::spawn(async move {
        raw_put_in_group(&client, group_for_write, shard.id, key_for_write, b"pending".to_vec())
            .await
    });
    wait_barrier(&barrier, observed).await;

    assert_eq!(db.get(table.id, key.clone()).await.unwrap(), Some(b"old".to_vec()));

    let mut group_client = GroupClient::new(group, cluster.client.clone());
    let query = Request::QueryIntent(QueryIntentRequest {
        start_version: 1,
        shard_keys: vec![ShardKey { shard_id: shard.id, user_key: key.clone() }],
    });
    let Response::QueryIntent(resp) = group_client.request(&query).await.unwrap() else {
        unreachable!()
    };
    assert!(resp.shard_keys[0].clone().into_result().is_ok());
    assert!(resp.shard_keys[0].clone().into_result().unwrap().is_none());

    cluster.barrier.release();
    write.await.unwrap().puts.into_iter().next().unwrap().into_result().unwrap();
}

#[sekas_macro::test]
async fn write_intent_reads_pending_overlay_value() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (db, table) = cluster.create_table().await;
    let key = b"overlay-intent".to_vec();
    cluster.wait_key_routed(table.id, &key).await;
    let group = cluster.cluster.find_router_group_state_by_key(table.id, &key).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &key).await.unwrap();

    let observed = cluster.barrier.arm();
    let client = cluster.client.clone();
    let group_for_write = group.clone();
    let key_for_write = key.clone();
    let barrier = cluster.barrier.clone();
    let write = tokio::spawn(async move {
        raw_put_in_group(&client, group_for_write, shard.id, key_for_write, b"pending".to_vec())
            .await
    });
    wait_barrier(&barrier, observed).await;

    let mut txn = db.begin_txn();
    txn.put(
        table.id,
        WriteBuilder::new(key.clone())
            .expect_value(b"pending".to_vec())
            .ensure_put(b"txn".to_vec()),
    );
    let commit = tokio::spawn(async move { txn.commit().await });
    assert_pending_task(&commit).await;

    cluster.barrier.release();
    write.await.unwrap().puts.into_iter().next().unwrap().into_result().unwrap();
    commit.await.unwrap().unwrap();
    assert_eq!(db.get(table.id, key).await.unwrap(), Some(b"txn".to_vec()));
}

#[sekas_macro::test]
async fn pending_clear_intent_hides_engine_intent_from_following_write() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (db, table) = cluster.create_table().await;
    let key = b"overlay-clear-intent".to_vec();
    cluster.wait_key_routed(table.id, &key).await;

    let start_version = db.begin_txn().start_version().await.unwrap();
    let txn_table =
        sekas_client::TxnStateTable::new(cluster.client.clone(), Some(Duration::from_secs(5)));
    txn_table.begin_txn(start_version).await.unwrap();

    let group = cluster.cluster.find_router_group_state_by_key(table.id, &key).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &key).await.unwrap();
    let write_intent = Request::WriteIntent(WriteIntentRequest {
        start_version,
        writes: vec![ShardWriteRequest {
            shard_id: shard.id,
            puts: vec![WriteBuilder::new(key.clone()).ensure_put(b"intent".to_vec())],
            deletes: Vec::new(),
        }],
        check_write_conflict: false,
        async_commit: false,
        deadline_ms: 0,
    });
    let mut group_client = GroupClient::new(group.clone(), cluster.client.clone());
    let Response::WriteIntent(resp) = group_client.request(&write_intent).await.unwrap() else {
        unreachable!()
    };
    resp.writes.into_iter().next().unwrap().into_result().unwrap();

    txn_table.abort_txn(start_version).await.unwrap();
    let observed = cluster.barrier.arm();
    let clear = Request::ClearIntent(ClearIntentRequest {
        start_version,
        shard_keys: vec![ShardKey { shard_id: shard.id, user_key: key.clone() }],
    });
    let client = cluster.client.clone();
    let group_for_clear = group.clone();
    let barrier = cluster.barrier.clone();
    let clear_task =
        tokio::spawn(async move { request_in_group(&client, group_for_clear, &clear).await });
    wait_barrier(&barrier, observed).await;

    let mut txn = db.begin_txn();
    txn.put(
        table.id,
        WriteBuilder::new(key.clone()).expect_not_exists().ensure_put(b"after-clear".to_vec()),
    );
    let commit = tokio::spawn(async move { txn.commit().await });
    assert_pending_task(&commit).await;

    cluster.barrier.release();
    let Response::ClearIntent(resp) = clear_task.await.unwrap() else { unreachable!() };
    resp.shard_keys.into_iter().next().unwrap().into_result().unwrap();
    commit.await.unwrap().unwrap();

    assert_eq!(db.get(table.id, key).await.unwrap(), Some(b"after-clear".to_vec()));
}

#[sekas_macro::test]
async fn resolver_returns_at_append_and_later_write_uses_cleanup_overlay() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (db, table) = cluster.create_table().await;
    let key = b"resolver-cleanup".to_vec();
    cluster.wait_key_routed(table.id, &key).await;
    let group = cluster.cluster.find_router_group_state_by_key(table.id, &key).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &key).await.unwrap();
    let shard_key = ShardKey { shard_id: shard.id, user_key: key.clone() };

    let start_version = db.begin_txn().start_version().await.unwrap();
    let commit_version = db.begin_txn().start_version().await.unwrap();
    prepare_committed_intent(&cluster.client, &group, &shard_key, start_version, commit_version)
        .await;

    let stale_key = ShardKey { shard_id: u64::MAX, user_key: key.clone() };
    let read_decisions = resolve_txn_intents(
        &cluster.server,
        group.id,
        vec![(start_version, stale_key.clone())],
        false,
    )
    .await
    .unwrap();
    assert_eq!(read_decisions.get(&start_version), Some(&Some(commit_version)));
    assert!(matches!(
        resolve_txn_intents(&cluster.server, group.id, vec![(start_version, stale_key)], true)
            .await,
        Err(Error::ServiceIsBusy(reason)) if reason.to_string() == "in shard migrating"
    ));

    let before_advance = cluster.barrier.arm();
    let after_insert = cluster.overlay_barrier.arm();
    let resolved = tokio::time::timeout(
        Duration::from_secs(5),
        resolve_txn_intents(
            &cluster.server,
            group.id,
            vec![(start_version, shard_key.clone()), (start_version, shard_key)],
            true,
        ),
    )
    .await;
    wait_barrier(&cluster.barrier, before_advance).await;
    cluster.barrier.release();
    assert_eq!(resolved.unwrap().unwrap().get(&start_version), Some(&Some(commit_version)));
    wait_barrier(&cluster.overlay_barrier, after_insert).await;

    let next = raw_write(
        shard.id,
        WriteBuilder::new(key.clone()).expect_value(b"txn".to_vec()).ensure_put(b"next".to_vec()),
    );
    let written = tokio::time::timeout(
        Duration::from_secs(5),
        request_in_group(&cluster.client, group.clone(), &next),
    )
    .await;
    cluster.overlay_barrier.release();
    let Response::Write(written) = written.unwrap() else { panic!("expected write response") };
    written.puts.into_iter().next().unwrap().into_result().unwrap();

    let read = Request::Get(ShardGetRequest {
        shard_id: shard.id,
        start_version: commit_version,
        user_key: key,
    });
    let Response::Get(read) = request_in_group(&cluster.client, group, &read).await else {
        panic!("expected get response");
    };
    let committed = read.value.unwrap();
    assert_eq!(committed.version, commit_version);
    assert_eq!(committed.content.as_deref(), Some(b"txn".as_slice()));
}

#[sekas_macro::test]
async fn rejected_cleanup_can_retry_in_the_same_term() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    ctx.disable_all_node_scheduler();
    let [addr0, addr1, addr2]: [String; 3] = ctx.next_n_listen_addrs(3).try_into().unwrap();
    let servers = [
        ctx.spawn_server_with_handle(0, &addr0, true, vec![]).await.unwrap(),
        ctx.spawn_server_with_handle(1, &addr1, false, vec![addr0.clone()]).await.unwrap(),
        ctx.spawn_server_with_handle(2, &addr2, false, vec![addr0.clone()]).await.unwrap(),
    ];
    let cluster = ClusterClient::new([(0, addr0), (1, addr1), (2, addr2)].into()).await;
    let client = cluster.app_client().await;
    let db = client.create_database("test_db".to_string()).await.unwrap();
    let shard = ShardDesc::with_range(4200, 424242, vec![], vec![]);
    let group = GroupTopology {
        id: 42,
        shards: vec![shard.clone()],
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
    cluster.assert_group_leader(group.id).await;
    let route = cluster.get_router_group_state(group.id).await.unwrap();
    let (leader_id, term) = route.leader_state.unwrap();
    let leader = &servers[route.replicas[&leader_id].node_id as usize];
    let target = group.replicas.iter().find(|r| r.id != leader_id && r.node_id != 0).unwrap();
    let replica = leader.node.replica_table().find(group.id).unwrap();

    let key = ShardKey { shard_id: shard.id, user_key: b"transfer-cleanup".to_vec() };
    let start_version = db.begin_txn().start_version().await.unwrap();
    let commit_version = db.begin_txn().start_version().await.unwrap();
    prepare_committed_intent(&client, &route, &key, start_version, commit_version).await;
    assert_eq!(
        wait_for_txn_decision(leader, start_version, None).await.unwrap(),
        Some(commit_version)
    );

    ctx.stop_server(target.node_id).await;
    assert!(replica.raft_node().transfer_leader(target.id, term, false).await.unwrap());
    let resolve =
        || resolve_txn_intents(leader, group.id, vec![(start_version, key.clone())], true);
    assert!(matches!(
        resolve().await,
        Err(Error::ServiceIsBusy(reason)) if reason.to_string() == "leader transfering"
    ));

    let next = raw_write(
        shard.id,
        WriteBuilder::new(key.user_key.clone())
            .expect_value(b"txn".to_vec())
            .ensure_put(b"next".to_vec()),
    );
    assert!(matches!(
        try_group_request(leader, group.id, replica.epoch(), &next).await,
        Err(Error::ServiceIsBusy(reason)) if reason.to_string() == "leader transfering"
    ));

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match resolve().await {
                Err(Error::ServiceIsBusy(reason)) if reason.to_string() == "leader transfering" => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                result => break result.unwrap(),
            }
        }
    })
    .await
    .expect("leader transfer should expire");
    let Response::Write(written) = request_in_group(&client, route.clone(), &next).await else {
        panic!("expected write response");
    };
    written.puts.into_iter().next().unwrap().into_result().unwrap();
    assert_eq!(replica.raft_node().raft_group_state().await.unwrap().hs.term, term);
    let read = Request::Get(ShardGetRequest {
        shard_id: shard.id,
        start_version: commit_version,
        user_key: key.user_key,
    });
    let Response::Get(read) = request_in_group(&client, route, &read).await else {
        panic!("expected get response");
    };
    let committed = read.value.unwrap();
    assert_eq!(committed.version, commit_version);
    assert_eq!(committed.content.as_deref(), Some(b"txn".as_slice()));
}

#[sekas_macro::test]
async fn write_with_its_own_batch_does_not_wait_for_the_earlier_watcher() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (db, table) = cluster.create_table().await;
    let key = b"overlay-pipeline".to_vec();
    cluster.wait_key_routed(table.id, &key).await;
    let group = cluster.cluster.find_router_group_state_by_key(table.id, &key).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &key).await.unwrap();

    let observed = cluster.overlay_barrier.arm();
    let client = cluster.client.clone();
    let earlier_group = group.clone();
    let earlier_key = key.clone();
    let earlier = tokio::spawn(async move {
        raw_put_in_group(&client, earlier_group, shard.id, earlier_key, b"first".to_vec()).await
    });
    wait_barrier(&cluster.overlay_barrier, observed).await;

    let write = raw_write(
        shard.id,
        WriteBuilder::new(key.clone()).expect_value(b"first".to_vec()).ensure_put(b"next".to_vec()),
    );
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        request_in_group(&cluster.client, group, &write),
    )
    .await;
    cluster.overlay_barrier.release();
    let Response::Write(response) = response.expect("the second write should finish independently")
    else {
        panic!("expected write response");
    };
    response.puts.into_iter().next().unwrap().into_result().unwrap();
    earlier.await.unwrap().puts.into_iter().next().unwrap().into_result().unwrap();
    assert_eq!(db.get(table.id, key).await.unwrap(), Some(b"next".to_vec()));
}

#[sekas_macro::test]
async fn dropping_a_legacy_write_stream_does_not_leave_the_overlay_watcher_pending() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (_db, table) = cluster.create_table().await;
    let key = b"overlay-stream-cancel".to_vec();
    cluster.wait_key_routed(table.id, &key).await;
    let group = cluster.cluster.find_router_group_state_by_key(table.id, &key).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &key).await.unwrap();
    let node = sekas_client::NodeClient::connect(cluster.addr.clone()).await.unwrap();

    let observed = cluster.overlay_barrier.arm();
    let stream = node
        .group_request(GroupRequest {
            group_id: group.id,
            epoch: group.epoch,
            request: Some(GroupRequestUnion {
                request: Some(raw_write(
                    shard.id,
                    PutRequest { key: key.clone(), value: b"first".to_vec(), ..Default::default() },
                )),
            }),
            expected_term: None,
        })
        .await
        .unwrap();
    wait_barrier(&cluster.overlay_barrier, observed).await;
    drop(stream);

    let client = cluster.client.clone();
    let later = tokio::spawn(async move {
        let write = raw_write(
            shard.id,
            WriteBuilder::new(key).expect_not_exists().ensure_put(b"should not write".to_vec()),
        );
        request_in_group(&client, group, &write).await
    });
    assert_pending_task(&later).await;
    cluster.overlay_barrier.release();
    let Response::Write(response) = tokio::time::timeout(Duration::from_secs(5), later)
        .await
        .expect("the earlier watcher should complete after stream cancellation")
        .unwrap()
    else {
        panic!("expected write response");
    };
    let err = response.puts.into_iter().next().unwrap().into_result().unwrap_err();
    assert!(matches!(sekas_client::Error::from(err), sekas_client::Error::CasFailed(0, 0, _)));
}

#[sekas_macro::test]
async fn background_cleanup_resolves_the_owner_when_the_original_group_is_gone() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (db, table) = cluster.create_table().await;
    let user_key = b"cleanup-reroute".to_vec();
    cluster.wait_key_routed(table.id, &user_key).await;
    let group = cluster.cluster.find_router_group_state_by_key(table.id, &user_key).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &user_key).await.unwrap();
    let key = ShardKey { shard_id: shard.id, user_key };
    let start = db.begin_txn().start_version().await.unwrap();
    let commit = start + 1;
    prepare_committed_intent(&cluster.client, &group, &key, start, commit).await;

    let decisions =
        resolve_txn_intents(&cluster.server, u64::MAX, vec![(start, key.clone())], false)
            .await
            .unwrap();
    assert_eq!(decisions[&start], Some(commit));
    let query =
        Request::QueryIntent(QueryIntentRequest { start_version: start, shard_keys: vec![key] });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Response::QueryIntent(response) =
                request_in_group(&cluster.client, group.clone(), &query).await
            else {
                panic!("expected query intent response")
            };
            if response.shard_keys.into_iter().next().unwrap().into_result().unwrap().is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("background cleanup should reach the current owner");
}

#[sekas_macro::test]
async fn get_and_scan_use_decisions_while_cleanup_is_paused() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (db, table) = cluster.create_table().await;
    let user_key = b"read-before-cleanup".to_vec();
    cluster.wait_key_routed(table.id, &user_key).await;
    let group = cluster.cluster.find_router_group_state_by_key(table.id, &user_key).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &user_key).await.unwrap();
    let key = ShardKey { shard_id: shard.id, user_key: user_key.clone() };
    let start = db.begin_txn().start_version().await.unwrap();
    let commit = start + 2;
    prepare_committed_intent(&cluster.client, &group, &key, start, commit).await;

    let paused = cluster.barrier.arm();
    let read = |start_version| {
        Request::Get(ShardGetRequest {
            shard_id: shard.id,
            start_version,
            user_key: user_key.clone(),
        })
    };
    let scan = Request::Scan(ShardScanRequest {
        shard_id: shard.id,
        start_version: commit,
        start_key: Some(user_key.clone()),
        end_key: Some(user_key.clone()),
        ..Default::default()
    });
    let responses = tokio::time::timeout(Duration::from_secs(5), async {
        let at_start = request_in_group(&cluster.client, group.clone(), &read(start)).await;
        let before_commit =
            request_in_group(&cluster.client, group.clone(), &read(start + 1)).await;
        wait_barrier(&cluster.barrier, paused).await;
        let at_commit = request_in_group(&cluster.client, group.clone(), &read(commit)).await;
        let scanned = request_in_group(&cluster.client, group.clone(), &scan).await;
        (at_start, before_commit, at_commit, scanned)
    })
    .await;
    cluster.barrier.release();
    let (
        Response::Get(at_start),
        Response::Get(before_commit),
        Response::Get(at_commit),
        Response::Scan(scanned),
    ) = responses.expect("reads during cleanup")
    else {
        panic!("expected Get and Scan responses")
    };
    assert!(at_start.value.is_none());
    assert!(before_commit.value.is_none());
    let value = Value::with_value(b"txn".to_vec(), commit);
    assert_eq!(at_commit.value, Some(value.clone()));
    assert_eq!(scanned.data, vec![ValueSet { user_key, values: vec![value] }]);
}

#[sekas_macro::test]
async fn local_write_resumes_with_multiple_cleanup_overlays() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (db, table) = cluster.create_table().await;
    let keys = [b"blocker-a".to_vec(), b"blocker-b".to_vec()];
    cluster.wait_key_routed(table.id, &keys[0]).await;
    let group = cluster.cluster.find_router_group_state_by_key(table.id, &keys[0]).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &keys[0]).await.unwrap();
    let mut highest = 0;
    for user_key in &keys {
        let key = ShardKey { shard_id: shard.id, user_key: user_key.clone() };
        let start = db.begin_txn().start_version().await.unwrap();
        let commit = start + 1;
        prepare_committed_intent(&cluster.client, &group, &key, start, commit).await;
        highest = highest.max(commit);
    }

    let observed = cluster.overlay_barrier.arm();
    let write = Request::LocalTxnWrite(LocalTxnWriteRequest {
        commit_version: highest - 1,
        writes: vec![ShardWriteRequest {
            shard_id: shard.id,
            puts: keys
                .iter()
                .map(|key| {
                    WriteBuilder::new(key.clone())
                        .expect_value(b"txn".to_vec())
                        .take_prev_value()
                        .ensure_put(b"next".to_vec())
                })
                .collect(),
            ..Default::default()
        }],
    });
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            request_in_group(&cluster.client, group, &write),
            cluster.overlay_barrier.wait_reached(observed),
        )
        .0
    })
    .await;
    cluster.overlay_barrier.release();
    let Response::LocalTxnWrite(response) = result.expect("write before cleanup receipt") else {
        panic!("expected local write response");
    };
    assert!(response.commit_version > highest);
    assert_eq!(response.writes.len(), keys.len());
    for write in response.writes {
        let previous = write.into_result().unwrap().prev_value.unwrap();
        assert_eq!(previous.content.as_deref(), Some(b"txn".as_slice()));
    }
}

#[sekas_macro::test]
async fn async_prepare_queues_behind_an_intent() {
    let cluster = OverlayTestCluster::new(fn_name!()).await;
    let (db, table) = cluster.create_table().await;
    let user_key = b"async-after-blocker".to_vec();
    cluster.wait_key_routed(table.id, &user_key).await;
    let group = cluster.cluster.find_router_group_state_by_key(table.id, &user_key).await.unwrap();
    let shard = cluster.cluster.get_shard_desc(table.id, &user_key).await.unwrap();
    let key = ShardKey { shard_id: shard.id, user_key: user_key.clone() };
    let txn_table = TxnStateTable::new(cluster.client.clone(), Some(Duration::from_secs(5)));
    let blocking = db.begin_txn().start_version().await.unwrap();
    txn_table.begin_txn(blocking).await.unwrap();
    let prepare = |start_version, deadline_ms| {
        Request::WriteIntent(WriteIntentRequest {
            start_version,
            async_commit: deadline_ms != 0,
            deadline_ms,
            writes: vec![ShardWriteRequest {
                shard_id: shard.id,
                puts: vec![WriteBuilder::new(user_key.clone()).ensure_put(b"txn".to_vec())],
                ..Default::default()
            }],
            ..Default::default()
        })
    };
    request_in_group(&cluster.client, group.clone(), &prepare(blocking, 0)).await;

    let queued = db.begin_txn().start_version().await.unwrap();
    let deadline = sekas_rock::time::timestamp_millis() + 5000;
    txn_table
        .begin_async_txn(
            queued,
            deadline,
            vec![AsyncTxnKey {
                table_id: table.id,
                shard_id: key.shard_id,
                user_key: key.user_key,
            }],
            3,
        )
        .await
        .unwrap();
    let task = {
        let client = cluster.client.clone();
        let group = group.clone();
        let request = prepare(queued, deadline);
        tokio::spawn(async move { request_in_group(&client, group, &request).await })
    };
    assert_pending_task(&task).await;
    let unrelated = raw_write(
        shard.id,
        WriteBuilder::new(b"independent-row".to_vec()).ensure_put(b"independent".to_vec()),
    );
    let Response::Write(response) = tokio::time::timeout(
        Duration::from_secs(1),
        request_in_group(&cluster.client, group, &unrelated),
    )
    .await
    .expect("the waiting prepare must not delay a different key") else {
        panic!("expected write response");
    };
    response.puts.into_iter().next().unwrap().into_result().unwrap();
    let committed = queued + 1;
    txn_table.commit_txn(blocking, committed).await.unwrap();

    let Response::WriteIntent(response) =
        tokio::time::timeout(Duration::from_secs(5), task).await.unwrap().unwrap()
    else {
        panic!("expected async prepare response")
    };
    let prepared = response.writes.into_iter().next().unwrap().into_result().unwrap();
    assert_eq!(prepared.candidate_version, committed + 1);
    txn_table.commit_async_txn(queued, prepared.candidate_version).await.unwrap();
}
