// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

mod helper;

use std::time::Duration;

use helper::admin::Admin;
use helper::client::ClusterClient;
use helper::context::TestContext;
use helper::init::setup_panic_hook;
use sekas_api::server::v1::ReplicaRole;
use sekas_server::admin::{
    ConfigurationEntry, LocalReplica, LocalSnapshot, ManualPlacement, NodeMaintenance, NodeReplica,
    NodeTargetState, PlacementJobStatus, PlacementOperation, PlacementSubmission, RestartCheck,
    RestartImpact, SetConfiguration, SetNodeState, SnapshotRequest, path,
};

#[ctor::ctor(unsafe)]
fn init() {
    setup_panic_hook();
}

#[sekas_macro::test]
async fn evacuation_replaces_root_voter_and_keeps_node_cordoned() {
    let mut ctx = TestContext::new("evacuation_replaces_root_voter");
    ctx.disable_all_balance();
    // A replacement fenced by a membership change may leave an orphan on
    // the only destination. Exercise cleanup without the production grace period.
    ctx.mut_replica_testing_knobs().disable_scheduler_orphan_replica_detecting_intervals = true;
    ctx.set_replicas_per_group(3);
    ctx.set_schedule_interval_sec(1);
    ctx.set_heartbeat_interval_sec(1);
    let nodes = ctx.bootstrap_servers(4).await;
    let admin = Admin::new(nodes.values().cloned().collect());
    let cluster = ClusterClient::new(nodes.clone()).await;
    cluster.assert_root_group_has_promoted().await;
    let mut pause = SetConfiguration {
        key: "scheduler.automatic_placement".into(),
        value: Some("false".into()),
        preview: false,
    };
    let entry: ConfigurationEntry = admin.post(path::CONFIGURATION, &pause).await.unwrap();
    assert_eq!(entry.source, "override");
    let budget = SetConfiguration {
        key: "balancer.max_concurrent_copy_bytes".into(),
        value: Some("1".into()),
        preview: false,
    };
    let entry: ConfigurationEntry = admin.post(path::CONFIGURATION, &budget).await.unwrap();
    assert_eq!(entry.value.as_deref(), Some("1"));
    let original = cluster.group(0).inspect_group().await.unwrap();
    let target = original
        .group
        .as_ref()
        .unwrap()
        .replicas
        .iter()
        .find(|replica| replica.id != original.leader_id)
        .unwrap();
    let transfer = ManualPlacement {
        request_id: "maintenance-test-transfer".into(),
        preview: false,
        operation: PlacementOperation::TransferLeader { group_id: 0, to_replica: target.id },
    };
    let job_id = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match admin.post::<PlacementSubmission>(path::PLACEMENT, &transfer).await {
                Ok(accepted) => break accepted.job_id.unwrap().to_string(),
                Err(error)
                    if error.to_string().contains("caught-up voter")
                        || error.to_string().contains("fresh leader report")
                        || error.to_string().contains("busy or has no leader") => {}
                Err(error) => panic!("{error}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let duplicate: PlacementSubmission = admin.post(path::PLACEMENT, &transfer).await.unwrap();
    assert_eq!(duplicate.job_id.unwrap().to_string(), job_id);
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let jobs: Vec<PlacementJobStatus> =
                admin.get(path::JOBS, &[("id", &job_id)]).await.unwrap();
            if jobs[0].finished_at_ms.is_some() {
                assert_eq!(jobs[0].state, "succeeded", "{}", jobs[0].detail);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();

    let inspected = cluster.group(0).inspect_group().await.unwrap();
    assert_eq!(inspected.leader_id, target.id);
    let config: Vec<ConfigurationEntry> = admin.get(path::CONFIGURATION, &[]).await.unwrap();
    assert!(config.iter().any(|entry| {
        entry.key == pause.key
            && entry.value.as_deref() == Some("false")
            && entry.source == "override"
    }));
    let group = inspected.group.unwrap();
    let source = group.replicas.iter().find(|replica| replica.id != inspected.leader_id).unwrap();
    let node_id = source.node_id.to_string();
    let impact: RestartImpact = admin
        .post(
            path::RESTART_CHECK,
            &RestartCheck { offline_nodes: vec![source.node_id, target.node_id] },
        )
        .await
        .unwrap();
    assert!(impact.affected_groups.contains(&0));
    assert!(impact.quorum_at_risk.contains(&0));

    let local = Admin::new(vec![nodes[&source.node_id].clone()]);
    let snapshot: LocalSnapshot =
        local.post(path::LOCAL_SNAPSHOT, &SnapshotRequest { replica_id: source.id }).await.unwrap();
    assert!(snapshot.index > 0);
    let replicas: Vec<LocalReplica> = local.get(path::LOCAL_REPLICAS, &[]).await.unwrap();
    let replica = replicas.iter().find(|r| r.replica_id == source.id).unwrap();
    assert_eq!(replica.node_id, source.node_id);
    assert!(
        replica.snapshots.iter().any(|item| {
            item.snapshot_id == snapshot.snapshot_id && item.index == snapshot.index
        })
    );

    let mut request =
        SetNodeState { id: source.node_id, state: NodeTargetState::Evacuated, preview: true };
    let plan: NodeMaintenance = admin.post(path::NODE_MAINTENANCE, &request).await.unwrap();
    assert_eq!(plan.state, "ACTIVE");
    assert!(plan.replicas.contains(&0));
    let hosted: Vec<NodeReplica> =
        admin.get(path::NODE_REPLICAS, &[("node_id", &node_id)]).await.unwrap();
    assert!(hosted.iter().any(|replica| replica.replica_id == source.id));
    request.preview = false;
    let accepted: NodeMaintenance = admin.post(path::NODE_MAINTENANCE, &request).await.unwrap();
    assert_eq!(accepted.state, "EVACUATING");

    let done = tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let result: NodeMaintenance =
                admin.get(path::NODE_MAINTENANCE, &[("node_id", &node_id)]).await.unwrap();
            if result.state == "EVACUATED" {
                assert!(result.replicas.is_empty());
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    if done.is_err() {
        let status: NodeMaintenance =
            admin.get(path::NODE_MAINTENANCE, &[("node_id", &node_id)]).await.unwrap();
        let jobs: Vec<PlacementJobStatus> = admin.get(path::JOBS, &[]).await.unwrap();
        panic!("Root did not evacuate node {node_id}. Maintenance {status:?}, jobs {jobs:?}");
    }

    let group = cluster.group(0).inspect_group().await.unwrap().group.unwrap();
    assert_eq!(group.replicas.len(), 3);
    assert!(group.replicas.iter().all(|replica| replica.role() == ReplicaRole::Voter));
    assert!(group.replicas.iter().all(|replica| replica.node_id != source.node_id));

    request.state = NodeTargetState::Active;
    let restored: NodeMaintenance = admin.post(path::NODE_MAINTENANCE, &request).await.unwrap();
    assert_eq!(restored.state, "ACTIVE");
    pause.value = None;
    let entry: ConfigurationEntry = admin.post(path::CONFIGURATION, &pause).await.unwrap();
    assert_eq!(entry.source, "startup");
    assert_eq!(entry.value.as_deref(), Some("true"));
}
