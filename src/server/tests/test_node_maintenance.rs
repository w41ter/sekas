// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

mod helper;

use std::time::Duration;

use helper::admin::Admin;
use helper::client::ClusterClient;
use helper::context::TestContext;
use sekas_api::server::v1::ReplicaRole;
use sekas_server::admin::{NodeMaintenance, NodeTargetState, SetNodeState, path};

#[sekas_macro::test]
async fn evacuation_replaces_root_voter_and_keeps_node_cordoned() {
    let mut ctx = TestContext::new("evacuation_replaces_root_voter");
    ctx.disable_all_balance();
    ctx.set_replicas_per_group(3);
    ctx.set_schedule_interval_sec(1);
    ctx.set_heartbeat_interval_sec(1);
    let nodes = ctx.bootstrap_servers(4).await;
    let admin = Admin::new(nodes.values().cloned().collect());
    let cluster = ClusterClient::new(nodes).await;
    cluster.assert_root_group_has_promoted().await;
    let inspected = cluster.group(0).inspect_group().await.unwrap();
    let group = inspected.group.unwrap();
    let source = group.replicas.iter().find(|replica| replica.id != inspected.leader_id).unwrap();
    let node_id = source.node_id.to_string();

    let mut request =
        SetNodeState { id: source.node_id, state: NodeTargetState::Evacuated, preview: true };
    let plan: NodeMaintenance = admin.post(path::NODE_MAINTENANCE, &request).await.unwrap();
    assert_eq!(plan.state, "ACTIVE");
    assert!(plan.replicas.contains(&0));
    request.preview = false;
    let accepted: NodeMaintenance = admin.post(path::NODE_MAINTENANCE, &request).await.unwrap();
    assert_eq!(accepted.state, "EVACUATING");

    tokio::time::timeout(Duration::from_secs(25), async {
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
    .await
    .expect("Root should evacuate the voter through a replacement");

    let group = cluster.group(0).inspect_group().await.unwrap().group.unwrap();
    assert_eq!(group.replicas.len(), 3);
    assert!(group.replicas.iter().all(|replica| replica.role() == ReplicaRole::Voter));
    assert!(group.replicas.iter().all(|replica| replica.node_id != source.node_id));

    request.state = NodeTargetState::Active;
    let restored: NodeMaintenance = admin.post(path::NODE_MAINTENANCE, &request).await.unwrap();
    assert_eq!(restored.state, "ACTIVE");
}
