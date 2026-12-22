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

use std::pin::pin;
use std::time::Duration;

use futures::channel::oneshot;
use futures::poll;
use sekas_client::{ClientOptions, SekasClient, WriteBuilder};
use sekas_rock::fn_name;
use sekas_runtime::time::timeout;

use super::*;
use crate::engine::create_group_engine;
use crate::testutil::TempDir;

const SHARD_ID: u64 = 4;

async fn replica(dir: &TempDir) -> Replica {
    let engine = create_group_engine(dir.path(), 3, SHARD_ID, 1).await;
    let mut state = LeaseState::new(engine.group_desc(), None, mpsc::unbounded().0);
    state.replica_state =
        ReplicaState { term: 1, role: RaftRole::Leader.into(), ..Default::default() };
    state.applied_term = 1;
    let client = SekasClient::new(ClientOptions::default(), vec!["127.0.0.1:12345".to_owned()])
        .await
        .unwrap();
    Replica::new(
        Arc::new(ReplicaInfo::new(
            &ReplicaDesc { id: 1, ..Default::default() },
            engine.group_desc().id,
            ReplicaLocalState::Normal,
        )),
        Arc::new(Mutex::new(state)),
        RaftGroup::open(mpsc::channel(1).0, oneshot::channel().1),
        engine,
        crate::read_io::ReadIo::for_test().clone(),
        client.clone(),
        Arc::new(TxnResolver::new(client, None)),
        Arc::new(MoveReplicasProvider::new()),
        std::sync::mpsc::channel().0,
        Default::default(),
    )
}

fn write(key: &[u8]) -> Request {
    Request::Write(ShardWriteRequest {
        shard_id: SHARD_ID,
        puts: vec![WriteBuilder::new(key.to_vec()).expect_exists().ensure_put(b"value".to_vec())],
        ..Default::default()
    })
}

fn hold_row<'a>(replica: &'a Replica, key: &[u8]) -> RowLatchGuard<'a> {
    let keys = vec![ShardKey { shard_id: SHARD_ID, user_key: key.to_vec() }];
    let RowLatchAcquisition::Granted(latch) = replica.latch_mgr.register(keys, LatchMode::Write)
    else {
        panic!("the row should be free");
    };
    latch
}

#[sekas_macro::test]
async fn queued_write_allows_metadata_and_cleanup_to_finish() {
    let dir = TempDir::new(fn_name!()).unwrap();
    let replica = replica(&dir).await;
    let first_acl = replica.take_read_acl_guard().await;
    let first = hold_row(&replica, b"key");
    let write = write(b"key");
    let mut ctx = ExecCtx::with_epoch(replica.epoch());
    let mut second = pin!(replica.execute(&mut ctx, &write));
    assert!(poll!(&mut second).is_pending());

    let mut metadata = pin!(replica.take_write_acl_guard());
    assert!(poll!(&mut metadata).is_pending());
    drop(first_acl);
    let parked = first.park();
    let Poll::Ready(metadata_guard) = poll!(&mut metadata) else {
        panic!("the queued write still holds metadata ACL");
    };

    let cleanup = Request::ClearIntent(ClearIntentRequest {
        start_version: 1,
        shard_keys: vec![ShardKey { shard_id: SHARD_ID, user_key: b"key".to_vec() }],
    });
    let mut cleanup_ctx = ExecCtx::with_epoch(replica.epoch());
    let mut cleanup = pin!(replica.execute(&mut cleanup_ctx, &cleanup));
    assert!(poll!(&mut cleanup).is_pending());
    drop(metadata_guard);
    let cleanup = timeout(Duration::from_secs(5), cleanup).await.expect("cleanup should finish");
    assert!(matches!(cleanup, Ok(Response::ClearIntent(_))));
    assert!(poll!(&mut second).is_pending());

    drop(parked.resume().await);
    let Ok(Ok(Response::Write(response))) = timeout(Duration::from_secs(5), second).await else {
        panic!("the queued write should resume after the first writer");
    };
    let err = response.puts.into_iter().next().unwrap().into_result().unwrap_err();
    assert!(matches!(sekas_client::Error::from(err), sekas_client::Error::CasFailed(0, 0, _)));
}

#[sekas_macro::test]
async fn queued_writes_revalidate_shard_range_after_metadata_changes() {
    let dir = TempDir::new(fn_name!()).unwrap();
    let replica = replica(&dir).await;
    let held = hold_row(&replica, b"z");
    let request = write(b"z");
    let mut ctx = ExecCtx::with_epoch(replica.epoch());
    let mut forwarded_ctx = ExecCtx::forward(SHARD_ID, replica.epoch());
    let mut local = pin!(replica.execute(&mut ctx, &request));
    let mut forwarded = pin!(replica.execute(&mut forwarded_ctx, &request));
    assert!(poll!(&mut local).is_pending());
    assert!(poll!(&mut forwarded).is_pending());

    let metadata_guard = replica.try_take_acl_guard(true).expect("latch waiters released ACL");
    let mut topology = replica.topology();
    topology.epoch = Epoch(topology.epoch).apply_shard_delta().0;
    let table_id = topology.shards[0].table_id;
    topology.shards[0].range.as_mut().unwrap().end = b"m".to_vec();
    topology.shards.push(ShardDesc::with_range(SHARD_ID + 1, table_id, b"m".to_vec(), vec![]));
    let descriptor = topology.group();
    let states = replica.group_engine.replace_topology(topology);
    replica.group_engine.commit(WriteBatch::default(), states, false).unwrap();
    replica.lease_state.lock().unwrap().descriptor = descriptor;
    drop(metadata_guard);
    drop(held);

    assert!(matches!(poll!(&mut local), Poll::Ready(Err(Error::EpochNotMatch(_)))));
    assert!(matches!(poll!(&mut forwarded), Poll::Ready(Err(Error::EpochNotMatch(_)))));
}

#[sekas_macro::test]
async fn failed_acl_reacquisition_releases_granted_rows() {
    let dir = TempDir::new(fn_name!()).unwrap();
    let replica = replica(&dir).await;
    let held = hold_row(&replica, b"key");
    let request = write(b"key");
    let mut queued = pin!(replica.try_execute(ExecCtx::with_epoch(replica.epoch()), &request));
    assert!(poll!(&mut queued).is_pending());

    let metadata_guard = replica.try_take_acl_guard(true).expect("latch waiter released ACL");
    drop(held);
    assert!(matches!(
        poll!(&mut queued),
        Poll::Ready(Err(Error::ServiceIsBusy(BusyReason::AclGuard)))
    ));
    drop(hold_row(&replica, b"key"));
    drop(metadata_guard);
}
