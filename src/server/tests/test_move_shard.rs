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

use log::{info, warn};
use sekas_api::server::v1::acquire_shard_response::Outcome as AcquireOutcome;
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::*;
use sekas_client::{Error, GroupClient, RetryState};
use sekas_rock::fn_name;
use sekas_runtime::time::{sleep, timeout};

use crate::helper::client::*;
use crate::helper::context::*;
use crate::helper::init::setup_panic_hook;
use crate::helper::runtime::*;

#[ctor::ctor(unsafe)]
fn init() {
    setup_panic_hook();
    tracing_subscriber::fmt::init();
}

async fn is_not_in_shard_moving(c: &ClusterClient, dest_group_id: u64) -> bool {
    matches!(c.moving_shard_phase(dest_group_id).await, Ok(None))
}

async fn move_shard(
    c: &ClusterClient,
    shard_desc: &ShardDesc,
    dest_group_id: u64,
    src_group_id: u64,
) {
    'OUTER: for _ in 0..16 {
        let src_group_epoch = c.must_group_epoch(src_group_id).await;

        // Shard moving is finished.
        if c.group_contains_shard(dest_group_id, shard_desc.id).await {
            return;
        }

        let mut g = c.group(dest_group_id);
        if let Err(e) = g.accept_shard(src_group_id, src_group_epoch, shard_desc).await {
            warn!(
                "accept shard {} from {src_group_id} to {dest_group_id} with src epoch {src_group_epoch}: {e:?}",
                shard_desc.id
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        }

        tokio::time::sleep(Duration::from_millis(10)).await;
        for _ in 0..1000 {
            if is_not_in_shard_moving(c, dest_group_id).await {
                continue 'OUTER;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        panic!("move shard task is timeout");
    }

    panic!("move shard is failed after 16 retries");
}

async fn accept_shard(
    c: &ClusterClient,
    shard_desc: &ShardDesc,
    dest_group_id: u64,
    src_group_id: u64,
) {
    for _ in 0..16 {
        let src_group_epoch = c.must_group_epoch(src_group_id).await;
        let mut g = c.group(dest_group_id);
        match g.accept_shard(src_group_id, src_group_epoch, shard_desc).await {
            Ok(()) => return,
            Err(e) => {
                warn!(
                    "accept shard {} from {src_group_id} to {dest_group_id} with src epoch {src_group_epoch}: {e:?}",
                    shard_desc.id
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
    panic!("accept shard is failed after 16 retries");
}

async fn validate(c: &ClusterClient, group_id: u64, shard_id: u64, range: std::ops::Range<u64>) {
    let mut c = c.group(group_id);
    for i in range {
        let key = format!("key-{i}");
        let expected_value = format!("value-{i}").as_bytes().to_vec();
        let req = Request::Get(ShardGetRequest {
            shard_id,
            start_version: u64::MAX,
            user_key: key.as_bytes().to_vec(),
        });

        let mut retry_state = RetryState::default();
        loop {
            match c.request(&req).await {
                Ok(resp) => {
                    let Response::Get(resp) = resp else { panic!("Invalid response type") };
                    assert!(matches!(resp.value, Some(Value { content: Some(content), version: _})
                            if content == expected_value));
                    break;
                }
                Err(err) => {
                    retry_state.retry(err).await.unwrap();
                }
            }
        }
    }
}

async fn insert(c: &ClusterClient, group_id: u64, shard_id: u64, range: std::ops::Range<u64>) {
    let mut c = c.group(group_id);
    for i in range {
        let key = format!("key-{}", i);
        let value = format!("value-{}", i);
        let put = PutRequest {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
            ..Default::default()
        };
        let req =
            Request::Write(ShardWriteRequest { shard_id, puts: vec![put], ..Default::default() });

        let mut retry_state = RetryState::default();
        loop {
            match c.request(&req).await {
                Ok(_) => break,
                Err(err) => {
                    retry_state.retry(err).await.unwrap();
                }
            }
        }
    }
}

async fn put_with_retry(
    c: &ClusterClient,
    group_id: u64,
    shard_id: u64,
    key: Vec<u8>,
    value: Vec<u8>,
) {
    let mut c = c.group(group_id);
    let put = PutRequest { key, value, ..Default::default() };
    let req = Request::Write(ShardWriteRequest { shard_id, puts: vec![put], ..Default::default() });

    let mut retry_state = RetryState::default();
    loop {
        match c.request(&req).await {
            Ok(_) => break,
            Err(err) => {
                retry_state.retry(err).await.unwrap();
            }
        }
    }
}

/// Moving shard test within groups which have only one member, shard is empty.
#[sekas_macro::test]
async fn move_shard_single_replica_empty_shard() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    let nodes = ctx.bootstrap_servers(2).await;
    let c = ClusterClient::new(nodes).await;
    let node_1_id = 0;
    let node_2_id = 1;
    let group_id_1 = 100000;
    let group_id_2 = 100001;
    let replica_1 = 1000000;
    let replica_2 = 2000000;
    let shard_id = 10000000;

    info!(
        "create group {} at node {} with replica {} and shard {}",
        group_id_1, node_1_id, replica_1, shard_id,
    );

    let shard_desc = ShardDesc::whole(shard_id, shard_id);
    let replica_desc_1 =
        ReplicaDesc { id: replica_1, node_id: node_1_id, role: ReplicaRole::Voter as i32 };
    let group_desc_1 = GroupTopology {
        id: group_id_1,
        shards: vec![shard_desc.clone()],
        replicas: vec![replica_desc_1],
        ..Default::default()
    };
    c.create_replica(node_1_id, replica_1, group_desc_1.clone()).await;

    info!("create group {} at node {} with replica {}", group_id_2, node_2_id, replica_2);
    let replica_desc_2 =
        ReplicaDesc { id: replica_2, node_id: node_2_id, role: ReplicaRole::Voter as i32 };
    let group_desc_2 = GroupTopology {
        id: group_id_2,
        shards: Default::default(),
        replicas: vec![replica_desc_2],
        ..Default::default()
    };
    c.create_replica(node_2_id, replica_2, group_desc_2.clone()).await;
    c.assert_group_leader(group_id_1).await;
    c.assert_group_leader(group_id_2).await;

    info!("issue accept shard {} request to group {}", shard_id, group_id_2);

    move_shard(&c, &shard_desc, group_id_2, group_id_1).await;
}

/// Move shard test within groups which have only one member, shard have 1000
/// key values.
#[sekas_macro::test]
async fn move_shard_single_replica() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    let nodes = ctx.bootstrap_servers(2).await;
    let c = ClusterClient::new(nodes).await;
    let node_1_id = 0;
    let node_2_id = 1;
    let group_id_1 = 100000;
    let group_id_2 = 100001;
    let replica_1 = 1000000;
    let replica_2 = 2000000;
    let shard_id = 10000000;

    info!(
        "create group {} at node {} with replica {} and shard {}",
        group_id_1, node_1_id, replica_1, shard_id,
    );

    let shard_desc = ShardDesc::whole(shard_id, shard_id);
    let replica_desc_1 =
        ReplicaDesc { id: replica_1, node_id: node_1_id, role: ReplicaRole::Voter as i32 };
    let group_desc_1 = GroupTopology {
        id: group_id_1,
        shards: vec![shard_desc.clone()],
        replicas: vec![replica_desc_1],
        ..Default::default()
    };
    c.create_replica(node_1_id, replica_1, group_desc_1.clone()).await;

    info!("insert data into group {} shard {}", group_id_1, shard_id);
    insert(&c, group_id_1, shard_id, 0..1000).await;

    info!("create group {} at node {} with replica {}", group_id_2, node_2_id, replica_2);
    let replica_desc_2 =
        ReplicaDesc { id: replica_2, node_id: node_2_id, role: ReplicaRole::Voter as i32 };
    let group_desc_2 = GroupTopology {
        id: group_id_2,
        shards: Default::default(),
        replicas: vec![replica_desc_2],
        ..Default::default()
    };
    c.create_replica(node_2_id, replica_2, group_desc_2.clone()).await;
    c.assert_group_leader(group_id_1).await;
    c.assert_group_leader(group_id_2).await;

    info!("issue accept shard {} request to group {}", shard_id, group_id_2);

    move_shard(&c, &shard_desc, group_id_2, group_id_1).await;
    validate(&c, group_id_2, shard_id, 0..1000).await;
}

async fn create_group(c: &ClusterClient, group_id: u64, nodes: Vec<u64>, shards: Vec<ShardDesc>) {
    let replicas = nodes
        .iter()
        .cloned()
        .map(|node_id| {
            let replica_id = group_id * 10 + node_id;
            ReplicaDesc { id: replica_id, node_id, role: ReplicaRole::Voter as i32 }
        })
        .collect::<Vec<_>>();
    let group_desc =
        GroupTopology { id: group_id, shards, replicas: replicas.clone(), ..Default::default() };
    for replica in replicas {
        c.create_replica(replica.node_id, replica.id, group_desc.clone()).await;
    }
}

async fn create_two_groups(
    c: &ClusterClient,
    nodes: Vec<u64>,
    num_keys: u64,
) -> (u64, u64, ShardDesc) {
    let group_id_1 = 100000;
    let group_id_2 = 100001;
    let shard_id = 10000000;

    info!("create group {} with shard {}", group_id_1, shard_id,);

    let shard_desc = ShardDesc::whole(shard_id, shard_id);
    create_group(c, group_id_1, nodes.clone(), vec![shard_desc.clone()]).await;

    info!("insert data into group {} shard {}", group_id_1, shard_id);
    insert(c, group_id_1, shard_id, 0..num_keys).await;

    info!("create group {} ", group_id_2);
    create_group(c, group_id_2, nodes, vec![]).await;

    c.assert_group_leader(group_id_1).await;
    c.assert_group_leader(group_id_2).await;
    (group_id_1, group_id_2, shard_desc)
}

/// The basic moving shard test.
#[sekas_macro::test]
async fn move_shard_basic() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    let c = ClusterClient::new(nodes).await;
    let (group_id_1, group_id_2, shard_desc) = create_two_groups(&c, node_ids, 1000).await;
    let shard_id = shard_desc.id;

    info!("issue accept shard {} request to group {}", shard_id, group_id_2);

    move_shard(&c, &shard_desc, group_id_2, group_id_1).await;
}

#[sekas_macro::test]
async fn move_shard_freezes_source_and_destination_epoch() {
    use std::sync::Arc;

    use sekas_server::TestingBarrier;

    let barrier = Arc::new(TestingBarrier::new());
    let observed = barrier.arm();
    let mut ctx = TestContext::new(fn_name!());
    ctx.set_replicas_per_group(1);
    ctx.disable_all_node_scheduler();
    ctx.disable_auto_shard_merge();
    ctx.mut_replica_testing_knobs().after_moving_shard_setup = Some(barrier.clone());
    let addr = ctx.next_listen_address();
    let ready = ctx.spawn_server_with_handle(0, &addr, true, vec![]);
    let server = ready.await.unwrap();
    let c = ClusterClient::new([(0, addr)].into_iter().collect()).await;
    let (source, destination, shard_id) = (100000, 100001, 10000000);
    let shard = ShardDesc::whole(shard_id, shard_id);
    let siblings = |left, table| {
        vec![
            ShardDesc::with_range(left, table, vec![], b"m".to_vec()),
            ShardDesc::with_range(left + 1, table, b"m".to_vec(), vec![]),
        ]
    };
    let mut source_shards = siblings(shard_id + 1, shard_id + 1);
    source_shards.push(shard.clone());
    create_group(&c, source, vec![0], source_shards).await;
    create_group(&c, destination, vec![0], siblings(shard_id + 3, shard_id + 2)).await;
    c.assert_group_leader(source).await;
    c.assert_group_leader(destination).await;
    insert(&c, source, shard_id, 0..8).await;
    let source_replica = server.node.replica_table().find(source).unwrap();
    let dest_replica = server.node.replica_table().find(destination).unwrap();
    let (source_epoch, dest_epoch) = (source_replica.epoch(), dest_replica.epoch());

    c.group(destination).accept_shard(source, source_epoch, &shard).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), barrier.wait_reached(observed)).await.unwrap();
    assert!(source_replica.move_shard_state().is_some());
    assert!(dest_replica.move_shard_state().is_some());
    for (group, epoch, left) in
        [(source, source_epoch, shard_id + 1), (destination, dest_epoch, shard_id + 3)]
    {
        let requests = vec![
            Request::CreateShard(CreateShardRequest {
                shard: Some(ShardDesc::whole(shard_id + 100, shard_id + 100)),
            }),
            Request::DeleteShard(DeleteShardRequest { shard_id: left }),
            Request::SplitShard(SplitShardRequest {
                old_shard_id: left,
                new_shard_id: shard_id + 101,
                split_key: Some(b"g".to_vec()),
            }),
            Request::MergeShard(MergeShardRequest {
                left_shard_id: left,
                right_shard_id: left + 1,
            }),
            Request::ChangeReplicas(ChangeReplicasRequest {
                change_replicas: Some(ChangeReplicas::default()),
            }),
            Request::MoveReplicas(MoveReplicasRequest::default()),
            Request::AcceptShard(AcceptShardRequest {
                src_group_id: source,
                src_group_epoch: source_epoch,
                shard_desc: Some(shard.clone()),
            }),
        ];
        for request in requests {
            let result =
                sekas_server::testutil::try_group_request(&server, group, epoch, &request).await;
            if group == destination && matches!(request, Request::AcceptShard(_)) {
                assert!(result.is_ok(), "replaying the accepted move: {result:?}");
                assert_eq!(
                    c.group(destination)
                        .inspect_group()
                        .await
                        .unwrap()
                        .shard_migration
                        .unwrap()
                        .phase(),
                    group_shard_migration::Phase::Moving
                );
            } else {
                assert!(
                    matches!(&result, Err(sekas_server::Error::ServiceIsBusy(reason)) if reason.to_string() == "in shard migrating"),
                    "group {group}: {request:?} returned {result:?}"
                );
            }
            assert_eq!(server.node.replica_table().find(group).unwrap().epoch(), epoch);
        }
        // Read-only metadata sampling must still work on another shard.
        sekas_server::testutil::try_group_request(
            &server,
            group,
            epoch,
            &Request::GetSplitKey(GetSplitKeyRequest { shard_id: left, ..Default::default() }),
        )
        .await
        .unwrap();
    }
    // Data writes continue through forwarding while metadata is frozen.
    insert(&c, source, shard_id, 8..12).await;
    assert_eq!(source_replica.epoch(), source_epoch);
    assert_eq!(dest_replica.epoch(), dest_epoch);
    barrier.release();
    tokio::time::timeout(Duration::from_secs(5), move_shard(&c, &shard, destination, source))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        c.wait_moving_shard_state(source, &[None]).await;
        c.wait_moving_shard_state(destination, &[None]).await;
    })
    .await
    .unwrap();
    let migration_epoch = std::cmp::max(source_epoch, dest_epoch) + (1 << 32);
    assert_eq!(source_replica.epoch(), migration_epoch);
    assert_eq!(dest_replica.epoch(), migration_epoch);
    assert!(source_replica.topology().shard(shard_id).is_none());
    assert!(dest_replica.topology().shard(shard_id).is_some());
    validate(&c, destination, shard_id, 0..12).await;
    // The guard is released when migration completes, allowing the sibling split.
    c.group(source).split_shard(shard_id + 1, shard_id + 101, Some(b"g".to_vec())).await.unwrap();
    assert!(source_replica.epoch() > migration_epoch);
    insert(&c, destination, shard_id, 12..16).await;
    validate(&c, destination, shard_id, 0..16).await;
}

#[sekas_macro::test]
async fn move_shard_round_trip_same_range() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    let c = ClusterClient::new(nodes).await;
    let (group_id_1, group_id_2, shard_desc) = create_two_groups(&c, node_ids, 128).await;
    let shard_id = shard_desc.id;

    move_shard(&c, &shard_desc, group_id_2, group_id_1).await;
    validate(&c, group_id_2, shard_id, 0..128).await;
    insert(&c, group_id_2, shard_id, 128..160).await;

    move_shard(&c, &shard_desc, group_id_1, group_id_2).await;
    validate(&c, group_id_1, shard_id, 0..160).await;
    insert(&c, group_id_1, shard_id, 160..192).await;
    validate(&c, group_id_1, shard_id, 0..192).await;
}

#[sekas_macro::test]
async fn move_shard_round_trip_before_source_purge_finishes() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    let c = ClusterClient::new(nodes).await;
    let (group_id_1, group_id_2, shard_desc) = create_two_groups(&c, node_ids, 1024).await;
    let shard_id = shard_desc.id;

    move_shard(&c, &shard_desc, group_id_2, group_id_1).await;
    validate(&c, group_id_2, shard_id, 0..1024).await;

    move_shard(&c, &shard_desc, group_id_1, group_id_2).await;
    validate(&c, group_id_1, shard_id, 0..1024).await;

    insert(&c, group_id_1, shard_id, 1024..1056).await;
    validate(&c, group_id_1, shard_id, 0..1056).await;
}

#[sekas_macro::test]
async fn move_shard_round_trip_uses_delete_range_for_large_shard() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    ctx.mut_replica_testing_knobs().disable_scheduler_orphan_replica_detecting_intervals = true;
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    let c = ClusterClient::new(nodes).await;
    let (group_id_1, group_id_2, shard_desc) = create_two_groups(&c, node_ids, 256).await;
    let shard_id = shard_desc.id;

    move_shard(&c, &shard_desc, group_id_2, group_id_1).await;
    validate(&c, group_id_2, shard_id, 0..256).await;
    insert(&c, group_id_2, shard_id, 256..300).await;

    move_shard(&c, &shard_desc, group_id_1, group_id_2).await;
    validate(&c, group_id_1, shard_id, 0..300).await;
}

#[sekas_macro::test]
async fn move_shard_with_leader_transfer_while_pulling() {
    use group_shard_migration::Phase;

    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    let c = ClusterClient::new(nodes).await;
    let (group_id_1, group_id_2, shard_desc) = create_two_groups(&c, node_ids, 4096).await;
    let shard_id = shard_desc.id;

    accept_shard(&c, &shard_desc, group_id_2, group_id_1).await;
    c.wait_moving_shard_state(group_id_2, &[Some(Phase::Moving), Some(Phase::Moved)]).await;

    for _ in 0..8 {
        if is_not_in_shard_moving(&c, group_id_2).await {
            break;
        }
        c.transfer_group_leader_randomly(group_id_2).await.unwrap();
        ctx.wait_election_timeout().await;
    }

    move_shard(&c, &shard_desc, group_id_2, group_id_1).await;
    validate(&c, group_id_2, shard_id, 0..4096).await;
}

#[sekas_macro::test]
async fn move_shard_redirects_after_source_leader_transfer() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().copied().collect();
    let c = ClusterClient::new(nodes.clone()).await;
    let (source, destination, shard) = create_two_groups(&c, node_ids, 16).await;

    // Pin the migration client to routing metadata from before the transfer.
    let cached = c.get_router_group_state(source).await.unwrap();
    let old_leader_node = cached.replicas[&cached.leader_state.unwrap().0].node_id;
    let desc = MoveShardDesc {
        shard_desc: Some(shard.clone()),
        src_group_id: source,
        src_group_epoch: cached.epoch,
        dest_group_id: destination,
        dest_group_epoch: c.must_group_epoch(destination).await,
    };
    let mut stale_source = GroupClient::new(cached, c.app_client().await);
    let new_leader = c.must_group_any_follower(source).await;
    c.group(source).transfer_leader(new_leader.id).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while c.get_group_leader(source).await != Some(new_leader.id) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("source leadership should transfer");

    let outcome = timeout(Duration::from_secs(2), stale_source.acquire_shard(&desc))
        .await
        .expect("AcquireShard should redirect to the new leader")
        .unwrap();
    assert!(matches!(outcome, AcquireOutcome::Acquired(_)));
    let old_leader = node_client_with_retry(&nodes[&old_leader_node]).await;
    let error = timeout(Duration::from_secs(2), old_leader.move_out(desc))
        .await
        .expect("old leader should return a redirect for MoveOut")
        .unwrap_err();
    assert!(matches!(error, Error::NotLeader(group, ..) if group == source));

    move_shard(&c, &shard, destination, source).await;
    c.wait_moving_shard_state(destination, &[None]).await;
    assert!(
        c.group(source).inspect_group().await.unwrap().group.unwrap().shard(shard.id).is_none()
    );
    validate(&c, destination, shard.id, 0..16).await;
}

#[sekas_macro::test]
async fn move_shard_recovers_when_source_leader_stops_during_pull() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    let barrier = std::sync::Arc::new(sekas_server::TestingBarrier::new());
    ctx.mut_replica_testing_knobs().after_moving_shard_setup = Some(barrier.clone());
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    let c = ClusterClient::new(nodes).await;
    let (group_id_1, group_id_2, shard_desc) = create_two_groups(&c, node_ids, 2048).await;
    let shard_id = shard_desc.id;

    let mut source = c.group(group_id_1);
    let state = source.inspect_group().await.unwrap();
    let replicas = state.group.unwrap().replicas;
    let leader = replicas.iter().find(|replica| replica.id == state.leader_id).unwrap();
    let failing = if leader.node_id == 0 {
        let next = replicas.iter().find(|replica| replica.node_id != 0).unwrap();
        source.transfer_leader(next.id).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while source.inspect_group().await.unwrap().leader_id != next.id {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        next
    } else {
        leader
    };
    let paused = barrier.arm();
    accept_shard(&c, &shard_desc, group_id_2, group_id_1).await;
    tokio::time::timeout(Duration::from_secs(5), barrier.wait_reached(paused)).await.unwrap();
    ctx.stop_server(failing.node_id).await;
    barrier.release();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !source.inspect_group().await.is_ok_and(|state| state.leader_id != failing.id) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // Stopping the source leader can also stop the destination leader.
    // Give the existing migration time to finish after both elections.
    tokio::time::timeout(Duration::from_secs(10), async {
        while !c.group_contains_shard(group_id_2, shard_id).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the in-progress migration should recover after the leader stops");
    validate(&c, group_id_2, shard_id, 0..2048).await;
}

#[sekas_macro::test]
async fn move_shard_forwarded_write_wins_over_later_pull_same_key() {
    use group_shard_migration::Phase;

    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    ctx.set_shard_chunk_size(256);
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    let c = ClusterClient::new(nodes).await;
    let (group_id_1, group_id_2, shard_desc) = create_two_groups(&c, node_ids, 4096).await;
    let shard_id = shard_desc.id;
    let key = b"key-4095".to_vec();
    let forwarded_value = b"forwarded-value".to_vec();

    accept_shard(&c, &shard_desc, group_id_2, group_id_1).await;
    c.wait_moving_shard_state(group_id_1, &[Some(Phase::Prepare), Some(Phase::Moving)]).await;

    // The write is issued to the source group while the shard is moving, so it
    // must be forwarded to the target group. If the background pull later sees
    // the original key on the source group, ingest must not overwrite this
    // newer target-side value.
    put_with_retry(&c, group_id_1, shard_id, key.clone(), forwarded_value.clone()).await;

    move_shard(&c, &shard_desc, group_id_2, group_id_1).await;
    let mut dest = c.group(group_id_2);
    let resp = dest
        .request(&Request::Get(ShardGetRequest {
            shard_id,
            start_version: u64::MAX,
            user_key: key,
        }))
        .await
        .unwrap();
    let Response::Get(resp) = resp else { panic!("invalid response type, Get is required") };
    assert!(
        matches!(resp.value, Some(Value { content: Some(v), version: _ }) if v == forwarded_value)
    );
}

#[sekas_macro::test]
async fn move_shard_scan_limit_has_more_while_forwarding() {
    use group_shard_migration::Phase;

    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    let nodes = ctx.bootstrap_servers(3).await;
    let c = ClusterClient::new(nodes).await;
    let group_id_1 = 100000;
    let group_id_2 = 100001;
    let shard_id = 10000000;
    let shard_desc = ShardDesc::whole(shard_id, shard_id);

    create_group(&c, group_id_1, vec![0], vec![shard_desc.clone()]).await;
    create_group(&c, group_id_2, vec![1], vec![shard_desc.clone()]).await;
    c.assert_group_leader(group_id_1).await;
    c.assert_group_leader(group_id_2).await;

    let shard_id = shard_desc.id;
    insert(&c, group_id_1, shard_id, 0..16).await;

    let src_group_epoch = c.must_group_epoch(group_id_1).await;
    let dest_group_epoch = c.must_group_epoch(group_id_2).await;
    let desc = MoveShardDesc {
        shard_desc: Some(shard_desc.clone()),
        src_group_id: group_id_1,
        src_group_epoch,
        dest_group_id: group_id_2,
        dest_group_epoch,
    };
    assert!(matches!(
        c.group(group_id_1).acquire_shard(&desc).await.unwrap(),
        AcquireOutcome::Acquired(_)
    ));
    c.wait_moving_shard_state(group_id_1, &[Some(Phase::Prepare), Some(Phase::Moving)]).await;

    put_with_retry(&c, group_id_1, shard_id, b"key-999".to_vec(), b"forwarded".to_vec()).await;

    let mut src = c.group(group_id_1);
    let resp = src
        .request(&Request::Scan(ShardScanRequest {
            shard_id,
            start_version: u64::MAX,
            limit: 2,
            include_raw_data: false,
            ..Default::default()
        }))
        .await
        .unwrap();
    let Response::Scan(resp) = resp else { panic!("invalid response type, Scan is required") };
    assert_eq!(resp.data.len(), 2);
    assert!(resp.has_more);

    // The target deletion must hide the source value. A page limited to one
    // candidate can contain only that deletion, so the scan must continue.
    let delete = Request::Write(ShardWriteRequest {
        shard_id,
        deletes: vec![DeleteRequest { key: b"key-0".to_vec(), ..Default::default() }],
        ..Default::default()
    });
    src.request(&delete).await.unwrap();
    let resp = src
        .request(&Request::Scan(ShardScanRequest {
            shard_id,
            start_version: u64::MAX,
            prefix: Some(b"key-".to_vec()),
            limit: 1,
            ..Default::default()
        }))
        .await
        .unwrap();
    let Response::Scan(resp) = resp else { panic!("invalid response type, Scan is required") };
    assert_eq!(resp.data.len(), 1);
    assert_eq!(resp.data[0].user_key, b"key-1");
    assert!(resp.has_more);
}

#[sekas_macro::test]
async fn move_shard_abort() {
    let mut ctx = TestContext::new(fn_name!());
    // Keep Root stable while the two explicitly created three-voter groups report.
    ctx.set_replicas_per_group(1);
    ctx.disable_all_node_scheduler();
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    let c = ClusterClient::new(nodes).await;
    let (source, destination, shard) = create_two_groups(&c, node_ids, 0).await;

    let stale_source_epoch = c.must_group_epoch(source).await;
    let destination_epoch = c.must_group_epoch(destination).await;
    c.group(source).add_learner(123123, 1231231231).await.unwrap();
    c.assert_large_group_epoch(source, stale_source_epoch).await;

    c.group(destination).accept_shard(source, stale_source_epoch, &shard).await.unwrap();
    c.assert_large_group_epoch(destination, destination_epoch).await;

    let state = c.group(destination).inspect_group().await.unwrap();
    assert!(state.shard_migration.is_none());
    assert!(state.group.unwrap().shard(shard.id).is_none());
    assert!(c.group_contains_shard(source, shard.id).await);
}

#[sekas_macro::test]
async fn move_shard_with_offline_peers() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    let nodes = ctx.bootstrap_servers(3).await;
    let mut node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    node_ids.sort_unstable();
    let c = ClusterClient::new(nodes).await;
    let (group_id_1, group_id_2, shard_desc) = create_two_groups(&c, node_ids.clone(), 0).await;
    let shard_id = shard_desc.id;

    info!("issue accept shard {} request to group {}", shard_id, group_id_2);

    c.assert_root_group_has_promoted().await;
    ctx.stop_server(*node_ids.last().unwrap()).await;
    ctx.wait_election_timeout().await;

    move_shard(&c, &shard_desc, group_id_2, group_id_1).await;
}

#[sekas_macro::test]
async fn move_shard_source_group_receive_duplicate_accepting_shard_request() {
    let mut ctx = TestContext::new(fn_name!());
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    let c = ClusterClient::new(nodes).await;
    let (group_id_1, group_id_2, shard_desc) = create_two_groups(&c, node_ids.clone(), 0).await;

    for _ in 0..10 {
        let mut g = c.group(group_id_1);
        let src_group_epoch = c.must_group_epoch(group_id_1).await;
        let desc = MoveShardDesc {
            shard_desc: Some(shard_desc.clone()),
            src_group_id: group_id_1,
            src_group_epoch,
            dest_group_id: group_id_2,
            dest_group_epoch: 1,
        };
        match g.acquire_shard(&desc).await {
            Ok(AcquireOutcome::Acquired(_)) => {}
            Ok(AcquireOutcome::EpochMismatch(_))
            | Err(
                sekas_client::Error::NotLeader(..)
                | sekas_client::Error::GroupNotAccessable(_)
                | sekas_client::Error::NotFound(_),
            ) => {
                ctx.wait_election_timeout().await;
                continue;
            }
            Err(e) => panic!("setup moving shard receive: {e:?}"),
        }
        // retry
        assert!(matches!(g.acquire_shard(&desc).await.unwrap(), AcquireOutcome::Acquired(_)));

        g.move_out(&desc).await.unwrap();
        // retry
        g.move_out(&desc).await.unwrap();
        break;
    }
}

#[sekas_macro::test]
async fn move_shard_source_group_receive_many_accepting_shard_request() {
    let mut ctx = TestContext::new(fn_name!());
    // Keep Root stable while the two explicitly created three-voter groups report.
    ctx.set_replicas_per_group(1);
    let nodes = ctx.bootstrap_servers(3).await;
    let node_ids = nodes.keys().cloned().collect::<Vec<_>>();
    let c = ClusterClient::new(nodes).await;
    let (group_id_1, group_id_2, shard_desc) = create_two_groups(&c, node_ids.clone(), 0).await;

    for _ in 0..10 {
        let mut g = c.group(group_id_1);
        let src_group_epoch = c.must_group_epoch(group_id_1).await;
        let desc = MoveShardDesc {
            shard_desc: Some(shard_desc.clone()),
            src_group_id: group_id_1,
            src_group_epoch,
            dest_group_id: group_id_2,
            dest_group_epoch: 1,
        };
        match g.acquire_shard(&desc).await {
            Ok(AcquireOutcome::EpochMismatch(_)) => continue,
            Ok(AcquireOutcome::Acquired(_)) => {}
            Err(e) => panic!("setup moving shard receive: {e:?}"),
        }

        let mut cloned_g = g.clone();
        let diff_desc = MoveShardDesc { dest_group_id: 1231, ..desc.clone() };
        let handle = spawn(async move {
            // retry
            assert!(matches!(
                cloned_g.acquire_shard(&diff_desc).await,
                Ok(AcquireOutcome::EpochMismatch(_))
            ));
        });

        ctx.wait_election_timeout().await;
        g.move_out(&desc).await.unwrap();
        handle.await.unwrap();
        break;
    }
}

#[sekas_macro::test]
async fn move_shard_receive_forward_request_after_shard_migrated() {
    let mut ctx = TestContext::new(fn_name!());
    ctx.disable_all_node_scheduler();
    let nodes = ctx.bootstrap_servers(2).await;
    let c = ClusterClient::new(nodes).await;
    let node_1_id = 0;
    let node_2_id = 1;
    let group_id_1 = 100000;
    let group_id_2 = 100001;
    let replica_1 = 1000000;
    let replica_2 = 2000000;
    let shard_id = 10000000;

    info!(
        "create group {} at node {} with replica {} and shard {}",
        group_id_1, node_1_id, replica_1, shard_id,
    );

    let shard_desc = ShardDesc::whole(shard_id, shard_id);
    let replica_desc_1 =
        ReplicaDesc { id: replica_1, node_id: node_1_id, role: ReplicaRole::Voter as i32 };
    let group_desc_1 = GroupTopology {
        id: group_id_1,
        shards: vec![shard_desc.clone()],
        replicas: vec![replica_desc_1],
        ..Default::default()
    };
    c.create_replica(node_1_id, replica_1, group_desc_1.clone()).await;

    info!("create group {} at node {} with replica {}", group_id_2, node_2_id, replica_2);
    let replica_desc_2 =
        ReplicaDesc { id: replica_2, node_id: node_2_id, role: ReplicaRole::Voter as i32 };
    let group_desc_2 = GroupTopology {
        id: group_id_2,
        shards: Default::default(),
        replicas: vec![replica_desc_2],
        ..Default::default()
    };
    c.create_replica(node_2_id, replica_2, group_desc_2.clone()).await;

    info!("issue accept shard {} request to group {}", shard_id, group_id_2);

    c.assert_group_leader(group_id_1).await;
    c.assert_group_leader(group_id_2).await;
    let dest_group_epoch = c.must_group_epoch(group_id_2).await;
    move_shard(&c, &shard_desc, group_id_2, group_id_1).await;

    let mut group_client = c.group(group_id_2);
    let req = ForwardRequest {
        group_id: group_id_2,
        shard_id,
        dest_group_epoch,
        forward_data: vec![ValueSet {
            user_key: b"a".to_vec(),
            values: vec![Value { content: Some(b"b".to_vec()), version: 1 }],
        }],
        request: Some(GroupRequestUnion {
            request: Some(Request::Write(ShardWriteRequest {
                shard_id,
                puts: vec![PutRequest {
                    key: b"b".to_vec(),
                    value: b"value".to_vec(),
                    ..Default::default()
                }],
                ..Default::default()
            })),
        }),
        scan_with_tombstones: false,
    };
    group_client.forward(&req).await.unwrap();
    let resp = group_client
        .request(&Request::Get(ShardGetRequest {
            shard_id,
            start_version: u64::MAX,
            user_key: b"a".to_vec(),
        }))
        .await
        .unwrap();
    let value = match resp {
        Response::Get(ShardGetResponse { value }) => value,
        _ => panic!("invalid response type, Get is required"),
    };
    // Ingest should failed because moving shard is finished.
    assert!(value.is_none());

    let resp = group_client
        .request(&Request::Get(ShardGetRequest {
            shard_id,
            start_version: u64::MAX,
            user_key: b"b".to_vec(),
        }))
        .await
        .unwrap();
    let value = match resp {
        Response::Get(ShardGetResponse { value }) => value,
        _ => panic!("invalid response type, Get is required"),
    };
    assert!(
        matches!(value, Some(Value { content: Some(v), version: _ }) if v == b"value".to_vec())
    );
}
