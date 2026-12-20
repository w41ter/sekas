// Copyright 2023-present The Sekas Authors.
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

use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::{
    AsyncTxnKey, CommitIntentRequest, GroupRequest, GroupRequestUnion, ShardKey, ShardWriteRequest,
    TxnState, WriteIntentRequest,
};
use sekas_client::{ClientOptions, GroupClient, TxnStateTable, WriteBuilder};
use sekas_rock::fn_name;
use sekas_rock::time::timestamp_millis;
use sekas_runtime::time::timeout;
use sekas_schema::system::table;
use sekas_server::testutil::wait_for_txn_decision;

use crate::helper::client::*;
use crate::helper::context::*;
use crate::helper::init::setup_panic_hook;

#[ctor::ctor(unsafe)]
fn init() {
    setup_panic_hook();
    tracing_subscriber::fmt::init();
}

#[sekas_macro::test]
async fn node_waits_for_the_table_decision_and_aborts_an_expired_lease() {
    let mut ctx = TestContext::new(fn_name!());
    let addr = ctx.next_listen_address();
    let server = ctx.spawn_server_with_handle(0, &addr, true, vec![]).await.unwrap();
    let cluster = ClusterClient::new([(0, addr)].into_iter().collect()).await;
    let table = TxnStateTable::new(cluster.app_client().await, Some(Duration::from_secs(5)));

    let start_version = 123321;
    let commit_version = start_version + 1;
    // Warm up the resolver's routing before measuring the running lease.
    assert_eq!(wait_for_txn_decision(&server, start_version - 1, Some(1)).await.unwrap(), None);
    table.begin_txn(start_version).await.unwrap();
    let mut decision = Box::pin(wait_for_txn_decision(&server, start_version, None));
    timeout(Duration::from_millis(20), &mut decision)
        .await
        .expect_err("transaction should still be running");
    table.heartbeat(start_version).await.unwrap();
    table.commit_txn(start_version, commit_version).await.unwrap();
    let replica = server.node.replica_table().current_root_replica(None).unwrap();
    let commit_intent = GroupRequest {
        group_id: replica.replica_info().group_id,
        epoch: replica.epoch(),
        request: Some(GroupRequestUnion {
            request: Some(Request::CommitIntent(CommitIntentRequest {
                start_version,
                commit_version,
                shard_keys: vec![ShardKey {
                    shard_id: table::shard_id(table::DATABASE_ID),
                    user_key: b"resolver-test".to_vec(),
                }],
            })),
        }),
        expected_term: None,
    };
    let response = server.node.execute_request(&Default::default(), &commit_intent).await.unwrap();
    assert!(matches!(response.response.unwrap().response, Some(Response::CommitIntent(_))));
    assert_eq!(
        timeout(Duration::from_secs(5), decision).await.unwrap().unwrap(),
        Some(commit_version)
    );

    let start_version = start_version + 2;
    table.begin_txn(start_version).await.unwrap();
    let mut decision = Box::pin(wait_for_txn_decision(&server, start_version, None));
    timeout(Duration::from_millis(300), &mut decision)
        .await
        .expect_err("transaction should still be running");
    table.heartbeat(start_version).await.unwrap();
    // The first lease has expired, but the renewed lease is still active.
    assert!(timeout(Duration::from_millis(220), &mut decision).await.is_err());
    assert_eq!(
        table.get_txn_record(start_version).await.unwrap().unwrap().state,
        TxnState::Running
    );
    assert_eq!(timeout(Duration::from_secs(5), decision).await.unwrap().unwrap(), None);
    assert_eq!(
        table.get_txn_record(start_version).await.unwrap().unwrap().state,
        TxnState::Aborted
    );

    let start_version = start_version + 1;
    table.begin_txn(start_version).await.unwrap();
    table.commit_txn(start_version, u64::MAX).await.unwrap();
    assert!(matches!(
        wait_for_txn_decision(&server, start_version, None).await,
        Err(sekas_server::Error::InvalidData(_))
    ));
}

#[sekas_macro::test]
async fn node_recovers_async_intents_and_preserves_the_record_on_query_error() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    ctx.set_heartbeat_interval_sec(1);
    ctx.set_schedule_interval_sec(1);
    let [addr0, addr1, addr2]: [String; 3] = ctx.next_n_listen_addrs(3).try_into().unwrap();
    let servers = [
        ctx.spawn_server_with_handle(0, &addr0, true, vec![]).await.unwrap(),
        ctx.spawn_server_with_handle(1, &addr1, false, vec![addr0.clone()]).await.unwrap(),
        ctx.spawn_server_with_handle(2, &addr2, false, vec![addr0.clone()]).await.unwrap(),
    ];
    let server = &servers[0];
    let cluster = ClusterClient::new([(0, addr0), (1, addr1), (2, addr2)].into()).await;
    let client = cluster.app_client().await;
    let table = TxnStateTable::new(client.clone(), Some(Duration::from_secs(5)));
    let db = client.create_database("resolver".into()).await.unwrap();
    let data = db.create_table("data".into()).await.unwrap();
    cluster.assert_table_ready(data.id).await;

    let key = b"prepared".to_vec();
    let other_key = b"other-prepared".to_vec();
    let shard = cluster.get_shard_desc(data.id, &key).await.unwrap();
    let other_shard = cluster.get_shard_desc(data.id, &other_key).await.unwrap();
    assert_eq!(other_shard.id, shard.id);
    let group = cluster.find_router_group_state_by_key(data.id, &key).await.unwrap();
    let group_id = group.id;
    let mut group_client = GroupClient::new(group, client);
    let participant = AsyncTxnKey { table_id: data.id, shard_id: shard.id, user_key: key.clone() };
    let other_participant =
        AsyncTxnKey { table_id: data.id, shard_id: shard.id, user_key: other_key.clone() };

    db.put(data.id, other_key.clone(), b"previous".to_vec()).await.unwrap();
    let deadline = timestamp_millis() + 5_000;
    let start_version = 123321;
    table
        .begin_async_txn(start_version, deadline, vec![participant.clone(), other_participant], 2)
        .await
        .unwrap();
    let response = group_client
        .request(&Request::WriteIntent(WriteIntentRequest {
            start_version,
            writes: [key, other_key]
                .into_iter()
                .map(|key| ShardWriteRequest {
                    shard_id: shard.id,
                    puts: vec![WriteBuilder::new(key).ensure_put(b"value".to_vec())],
                    ..Default::default()
                })
                .collect(),
            async_commit: true,
            deadline_ms: deadline,
            ..Default::default()
        }))
        .await
        .unwrap();
    let Response::WriteIntent(response) = response else {
        panic!("expected a WriteIntent response");
    };
    let candidates: Vec<_> = response
        .writes
        .into_iter()
        .map(|result| result.into_result().unwrap().candidate_version)
        .collect();
    assert!(candidates[1] > candidates[0]);
    assert_eq!(
        wait_for_txn_decision(server, start_version, Some(deadline)).await.unwrap(),
        Some(candidates[1])
    );

    let start_version = start_version + 1;
    table.begin_async_txn(start_version, 1, vec![participant.clone()], 1).await.unwrap();
    assert_eq!(wait_for_txn_decision(server, start_version, Some(1)).await.unwrap(), None);
    assert_eq!(
        table.get_txn_record(start_version).await.unwrap().unwrap().state,
        TxnState::Aborted
    );

    let start_version = start_version + 1;
    assert_eq!(wait_for_txn_decision(server, start_version, Some(1)).await.unwrap(), None);
    assert_eq!(
        table.get_txn_record(start_version).await.unwrap().unwrap().state,
        TxnState::Aborted
    );

    let start_version = start_version + 1;
    table.begin_async_txn(start_version, 1, vec![participant], 1).await.unwrap();
    // The participant still has a route, but it can no longer serve QueryIntent.
    for server in &servers {
        if let Some(replica) = server.node.replica_table().find(group_id) {
            replica.shutdown(&replica.topology()).await.unwrap();
        }
    }
    assert!(
        timeout(Duration::from_secs(10), wait_for_txn_decision(server, start_version, Some(1)))
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(
        table.get_txn_record(start_version).await.unwrap().unwrap().state,
        TxnState::AsyncCommitting
    );
}

#[sekas_macro::test]
async fn txn_table_begin_txn_idempotent() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(1).await;
    let c = ClusterClient::new(nodes).await;
    let opts = ClientOptions {
        connect_timeout: Some(Duration::from_millis(50)),
        timeout: Some(Duration::from_millis(200)),
    };
    let client = c.app_client_with_options(opts).await;

    let ts_table = sekas_client::TxnStateTable::new(client, Some(Duration::from_secs(5)));

    let start_version = 123321;
    let before = timestamp_millis();
    ts_table.begin_txn(start_version).await.unwrap();
    let after = timestamp_millis();
    let record = ts_table.get_txn_record(start_version).await.unwrap().unwrap();
    assert_eq!(record.start_version, start_version);
    assert_eq!(record.state, TxnState::Running);
    assert!((before..=after).contains(&record.heartbeat));

    ts_table.begin_txn(start_version).await.unwrap();
    let txn_record_opt = ts_table.get_txn_record(start_version).await.unwrap();
    assert!(matches!(txn_record_opt, Some(txn_record)
        if txn_record.start_version == start_version && txn_record.state == TxnState::Running));
}

#[sekas_macro::test]
async fn txn_table_commit_txn_idempotent() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(1).await;
    let c = ClusterClient::new(nodes).await;
    let opts = ClientOptions {
        connect_timeout: Some(Duration::from_millis(50)),
        timeout: Some(Duration::from_millis(200)),
    };
    let client = c.app_client_with_options(opts).await;

    let ts_table = sekas_client::TxnStateTable::new(client, Some(Duration::from_secs(5)));

    let start_version = 123321;
    ts_table.begin_txn(start_version).await.unwrap();
    let txn_record_opt = ts_table.get_txn_record(start_version).await.unwrap();
    assert!(matches!(txn_record_opt, Some(txn_record)
        if txn_record.start_version == start_version && txn_record.state == TxnState::Running && txn_record.commit_version.is_none()));

    let commit_version = start_version + 1;
    ts_table.commit_txn(start_version, commit_version).await.unwrap();
    let txn_record_opt = ts_table.get_txn_record(start_version).await.unwrap();
    assert!(matches!(txn_record_opt, Some(txn_record)
        if txn_record.start_version == start_version && txn_record.state == TxnState::Committed && txn_record.commit_version == Some(commit_version)));

    // Commit txn is idempotent.
    ts_table.commit_txn(start_version, commit_version).await.unwrap();
    let txn_record_opt = ts_table.get_txn_record(start_version).await.unwrap();
    assert!(matches!(txn_record_opt, Some(txn_record)
        if txn_record.start_version == start_version && txn_record.state == TxnState::Committed && txn_record.commit_version == Some(commit_version)));
}

#[sekas_macro::test]
async fn txn_table_abort_txn_idempotent() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(1).await;
    let c = ClusterClient::new(nodes).await;
    let opts = ClientOptions {
        connect_timeout: Some(Duration::from_millis(50)),
        timeout: Some(Duration::from_millis(200)),
    };
    let client = c.app_client_with_options(opts).await;

    let ts_table = sekas_client::TxnStateTable::new(client, Some(Duration::from_secs(5)));

    let start_version = 123321;
    ts_table.begin_txn(start_version).await.unwrap();
    let record = ts_table.get_txn_record(start_version).await.unwrap().unwrap();
    assert_eq!(record.state, TxnState::Running);
    assert_eq!(record.commit_version, None);

    sekas_runtime::time::sleep(Duration::from_millis(2)).await;
    ts_table.heartbeat(start_version).await.unwrap();
    let refreshed = ts_table.get_txn_record(start_version).await.unwrap().unwrap();
    assert_ne!(refreshed.heartbeat, record.heartbeat);

    assert!(
        !ts_table.abort_txn_if_heartbeat_unchanged(start_version, record.heartbeat).await.unwrap()
    );
    let unchanged = ts_table.get_txn_record(start_version).await.unwrap().unwrap();
    assert_eq!(unchanged.state, TxnState::Running);
    assert_eq!(unchanged.heartbeat, refreshed.heartbeat);
    assert!(
        ts_table
            .abort_txn_if_heartbeat_unchanged(start_version, refreshed.heartbeat)
            .await
            .unwrap()
    );
    let txn_record_opt = ts_table.get_txn_record(start_version).await.unwrap();
    assert!(matches!(txn_record_opt, Some(txn_record)
        if txn_record.start_version == start_version && txn_record.state == TxnState::Aborted && txn_record.commit_version.is_none()));

    // Abort txn is idempotent.
    ts_table.abort_txn(start_version).await.unwrap();
    let txn_record_opt = ts_table.get_txn_record(start_version).await.unwrap();
    assert!(matches!(txn_record_opt, Some(txn_record)
        if txn_record.start_version == start_version && txn_record.state == TxnState::Aborted && txn_record.commit_version.is_none()));
}

#[sekas_macro::test]
async fn txn_table_normal_case() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(1).await;
    let c = ClusterClient::new(nodes).await;
    let opts = ClientOptions {
        connect_timeout: Some(Duration::from_millis(50)),
        timeout: Some(Duration::from_millis(200)),
    };
    let client = c.app_client_with_options(opts).await;

    let ts_table = sekas_client::TxnStateTable::new(client, Some(Duration::from_secs(5)));

    let start_version = 123321;
    ts_table.begin_txn(start_version).await.unwrap();
    let txn_record_opt = ts_table.get_txn_record(start_version).await.unwrap();
    assert!(matches!(txn_record_opt, Some(txn_record)
        if txn_record.start_version == start_version && txn_record.state == TxnState::Running && txn_record.commit_version.is_none()));

    // Some heartbeats
    ts_table.heartbeat(start_version).await.unwrap();
    let txn_record_opt = ts_table.get_txn_record(start_version).await.unwrap();
    assert!(matches!(txn_record_opt, Some(txn_record)
        if txn_record.start_version == start_version && txn_record.state == TxnState::Running && txn_record.commit_version.is_none()));

    ts_table.heartbeat(start_version).await.unwrap();
    let txn_record_opt = ts_table.get_txn_record(start_version).await.unwrap();
    assert!(matches!(txn_record_opt, Some(txn_record)
        if txn_record.start_version == start_version && txn_record.state == TxnState::Running && txn_record.commit_version.is_none()));

    let commit_version = start_version + 123;
    ts_table.commit_txn(start_version, commit_version).await.unwrap();
    let txn_record_opt = ts_table.get_txn_record(start_version).await.unwrap();
    assert!(matches!(txn_record_opt, Some(txn_record)
        if txn_record.start_version == start_version && txn_record.state == TxnState::Committed && txn_record.commit_version == Some(commit_version)));
}
