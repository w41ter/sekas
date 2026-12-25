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

use sekas_api::server::v1::{NodeResourceUsage, ShardDesc, WorkerUsage};

use super::super::placement::{PlacementChoice, PlacementPriority};
use super::super::{BalanceDecision, PlacementAction, PlacementProposal};
use super::request_fixture;
use crate::{BalanceConfig, BalanceDimension};

#[test]
fn requests_rebalance_the_observed_four_node_placement() {
    let voters: &[&[u64]] =
        &[&[0, 1, 2], &[1, 2, 3], &[1, 2, 3], &[1, 2, 3], &[0, 1, 3], &[0, 1, 3], &[0, 1, 3]];
    let mut leaders = [1, 1, 3, 1, 1, 1, 1];
    let writes = [700, 703, 776, 702, 689, 701, 1525];
    let mut terms = [1; 7];
    let mut fixture = request_fixture(4, voters);
    fixture.config.enable_hot_shard_split = false;
    for index in 0..leaders.len() {
        fixture.report_requests(
            index as u64 + 1,
            leaders[index],
            terms[index],
            writes[index],
            false,
        );
    }
    let options = BalanceConfig::default();
    let before = fixture.plan_placement(&options);
    assert_eq!(before.requests[&2], Some(0.));
    assert_eq!(before.requests[&1], Some(5020.));
    let mut moves = 0;
    for _ in 0..8 {
        let plan = fixture.plan_placement(&options);
        let Some(choice) = plan.balance() else { break };
        if !choice.node_request {
            break;
        }
        let PlacementAction::Leader(transfer) = choice.action else {
            panic!("expected a leader transfer")
        };
        let index = transfer.group as usize - 1;
        assert!(voters[index].contains(&transfer.target_node));
        leaders[index] = transfer.target_node;
        terms[index] += 1;
        fixture.report_requests(transfer.group, leaders[index], terms[index], writes[index], false);
        moves += 1;
    }
    let after = fixture.plan_placement(&options);
    assert!(after.balance().is_none_or(|choice| !choice.node_request));
    assert_eq!(moves, 4);
    assert_eq!(after.requests.values().copied().flatten().fold(0., f64::max), 1525.);
    assert!(after.requests.values().all(|load| load.unwrap() > 1300.));
}

#[test]
fn requests_keep_capacity_weighted_estimates_when_a_new_term_starts() {
    let fixture = request_fixture(2, &[&[0, 1], &[0, 1]]);
    fixture.report_requests(1, 0, 1, 60, false);
    fixture.report_requests(2, 0, 1, 30, false);
    let mut options = BalanceConfig::default();
    options.node_request_weights.insert("1".into(), 2.);
    let plan = fixture.plan_placement(&options);
    assert!(matches!(plan.balance(),
        Some(PlacementChoice { action: PlacementAction::Leader(transfer), dimension: BalanceDimension::WriteUnits, node_request: true, .. })
        if transfer.group == 1 && transfer.target_node == 1));
    fixture.report_requests(1, 1, 2, 60, true);
    let warming = fixture.plan_placement(&options);
    assert_eq!(warming.requests[&1], Some(60.));
    assert!(warming.balance().is_none());
    let view = fixture.view();
    let group = &view.groups[0];
    assert_eq!(view.samples.leader(group.desc.id).unwrap().node_id, 1);
    assert_eq!(view.samples.group(group).rates.unwrap().request_units().write, Some(60.));
    fixture.report_requests(1, 1, 2, 60, false);
    let balanced = fixture.plan_placement(&options);
    assert_eq!(balanced.requests[&0], Some(30.));
    assert_eq!(balanced.requests[&1], Some(60.));
    assert!(balanced.balance().is_none_or(|choice| !choice.node_request));
}

#[test]
fn equal_node_totals_do_not_hide_separate_read_and_write_hotspots() {
    let fixture = request_fixture(2, &[&[0, 1], &[0, 1], &[0, 1], &[0, 1]]);
    for (group, node, traffic) in
        [(1, 0, (60, 0)), (2, 0, (40, 0)), (3, 1, (0, 60)), (4, 1, (0, 40))]
    {
        fixture.report_traffic(group, node, 1, traffic, false);
    }
    let options = BalanceConfig::default();
    let first = fixture.plan_placement(&options);
    assert_eq!(first.requests[&0], Some(100.));
    assert_eq!(first.requests[&1], Some(100.));
    let first = first.balance().unwrap();
    let PlacementAction::Leader(transfer) = first.action else {
        panic!("expected leader transfer")
    };
    assert!(first.node_request);
    let traffic = [(60, 0), (40, 0), (0, 60), (0, 40)][transfer.group as usize - 1];
    fixture.report_traffic(transfer.group, transfer.target_node, 2, traffic, false);
    let second = fixture.plan_placement(&options);
    let second = second.balance().unwrap();
    assert!(second.node_request);
    assert_ne!(first.dimension, second.dimension);
}

#[test]
fn node_read_placement_preserves_node_write_balance() {
    let mut fixture = request_fixture(2, &[&[0, 1], &[0], &[1]]);
    fixture.config.enable_hot_shard_split = false;
    fixture.config.move_shard_size_limit = 0;
    fixture.report_traffic(1, 0, 1, (40, 40), false);
    fixture.report_traffic(2, 0, 1, (40, 0), false);
    fixture.report_traffic(3, 1, 1, (0, 100), false);
    let options = BalanceConfig::default();
    assert!(fixture.plan_placement(&options).balance().is_none());
    fixture.config.enable_write_balance = false;
    assert!(matches!(
        fixture.plan_placement(&options).balance(),
        Some(PlacementChoice {
            dimension: BalanceDimension::ReadUnits,
            node_request: true,
            action: PlacementAction::Leader(_),
            ..
        })
    ));
}

#[test]
fn group_traffic_can_improve_after_both_node_axes_are_balanced() {
    let mut fixture = request_fixture(2, &[&[0], &[0], &[1]]);
    fixture.groups[0].shards.push(ShardDesc::whole(10, sekas_schema::FIRST_USER_TABLE_ID));
    fixture.groups[1].shards.clear();
    fixture.report_traffic(1, 0, 1, (50, 0), false);
    fixture.report_traffic(2, 0, 1, (0, 0), false);
    fixture.report_traffic(3, 1, 1, (100, 0), false);
    let mut options = BalanceConfig::default();
    let plan = fixture.plan_placement(&options);
    assert_eq!(plan.requests[&0], Some(100.));
    assert_eq!(plan.requests[&1], Some(100.));
    assert!(matches!(plan.balance(), Some(PlacementChoice {
        dimension: BalanceDimension::ReadUnits, priority: PlacementPriority::Imbalance,
        node_request: false, action: PlacementAction::Shard(movement), ..
    }) if movement.source_group == 1 && movement.target_group == 2));

    options.set("deadline.read_units", "90").unwrap();
    assert!(matches!(fixture.plan_placement(&options).balance(), Some(PlacementChoice {
        dimension: BalanceDimension::ReadUnits, priority: PlacementPriority::LoadDeadline,
        node_request: false, action: PlacementAction::Shard(movement), ..
    }) if movement.source_group == 1 && movement.target_group == 2));
}

#[test]
fn group_traffic_can_improve_when_node_requests_have_no_move() {
    let mut fixture = request_fixture(2, &[&[0], &[1], &[1]]);
    fixture.config.enable_hot_shard_split = false;
    fixture.groups[1].shards.push(ShardDesc::whole(10, sekas_schema::FIRST_USER_TABLE_ID));
    fixture.groups[2].shards.clear();
    fixture.report_traffic(1, 0, 1, (100, 100), false);
    fixture.report_traffic(2, 1, 1, (50, 0), false);
    fixture.report_traffic(3, 1, 1, (0, 0), false);
    let options = BalanceConfig::default();

    let plan = fixture.plan_placement(&options);
    assert!(plan.decisions.iter().any(|(kind, decision, _)| {
        *kind == BalanceDimension::WriteUnits && matches!(decision, BalanceDecision::Blocked(_))
    }));
    assert!(matches!(
        plan.balance(),
        Some(PlacementChoice {
            dimension: BalanceDimension::ReadUnits,
            node_request: false,
            action: PlacementAction::Shard(movement),
            ..
        }) if movement.source_group == 2 && movement.target_group == 3
    ));
}

#[test]
fn requests_check_resource_deadlines_and_ignore_cpu_changes_within_a_shared_host() {
    let mut fixture = request_fixture(2, &[&[0, 1], &[0, 1]]);
    fixture.config.enable_cpu_balance = true;
    fixture.config.enable_hot_shard_split = false;
    fixture.report_requests(1, 0, 1, 70, false);
    fixture.report_requests(2, 0, 1, 60, false);
    for (node, used) in [(0, 80.), (1, 85.)] {
        fixture.stats.handle_node_resources(
            node,
            Some(NodeResourceUsage {
                cpu_used: Some(used),
                cpu_capacity: 100.,
                process_cpu_used: Some(30.),
                ..Default::default()
            }),
        );
    }
    let mut options = BalanceConfig::default();
    assert!(fixture.plan_placement(&options).balance().is_none());
    for id in ["0", "1"] {
        options.resource_domains.insert(
            id.into(),
            crate::ResourceDomains { cpu: Some("shared".into()), ..Default::default() },
        );
    }
    assert!(matches!(fixture.plan_placement(&options).balance(),
        Some(PlacementChoice { dimension: BalanceDimension::WriteUnits, node_request: true,
            action: PlacementAction::Leader(transfer), .. }) if transfer.target_node == 1));

    let sample = |average_busy_percent| NodeResourceUsage {
        cpu_used: Some(85.),
        cpu_capacity: 100.,
        process_cpu_used: Some(30.),
        workers: Some(WorkerUsage { average_busy_percent, max_busy_percent: 98. }),
        ..Default::default()
    };
    fixture.stats.handle_node_resources(1, Some(sample(96.)));
    assert!(fixture.plan_placement(&options).balance().is_some());
    fixture.stats.handle_node_resources(1, Some(sample(96.)));
    assert!(fixture.plan_placement(&options).balance().is_none());
    fixture.stats.handle_node_resources(1, Some(sample(65.)));
    assert!(fixture.plan_placement(&options).balance().is_some());
}

#[test]
fn shard_migration_requires_worker_headroom_on_target_followers() {
    let mut fixture = request_fixture(4, &[&[0, 1], &[2, 3], &[1], &[3]]);
    fixture.config.enable_leader_balance = false;
    fixture.config.enable_hot_shard_split = false;
    fixture.groups[0].shards.push(ShardDesc::whole(10, sekas_schema::FIRST_USER_TABLE_ID));
    fixture.report_requests(1, 0, 1, 45, false);
    fixture.report_requests(2, 2, 1, 10, false);
    fixture.report_requests(3, 1, 1, 50, false);
    fixture.report_requests(4, 3, 1, 50, false);
    let options = BalanceConfig::default();
    assert!(matches!(fixture.plan_placement(&options).balance(),
        Some(PlacementChoice { action: PlacementAction::Shard(movement), .. })
            if movement.source_group == 1 && movement.target_group == 2));

    let sample = NodeResourceUsage {
        workers: Some(WorkerUsage { average_busy_percent: 96., max_busy_percent: 99. }),
        ..Default::default()
    };
    fixture.stats.handle_node_resources(3, Some(sample));
    fixture.stats.handle_node_resources(3, Some(sample));
    assert!(fixture.plan_placement(&options).balance().is_none());
    fixture.stats.handle_node_resources(3, None);
    assert!(fixture.plan_placement(&options).balance().is_some());
}

#[test]
fn follower_fallback_opens_shard_migration_with_the_smallest_copy() {
    use super::super::plan_round;
    use crate::root::schedule::Action;
    use crate::root::schedule::action::MoveReplica;

    let mut fixture = request_fixture(5, &[&[0, 1], &[2, 3], &[1], &[3], &[4], &[2, 3], &[3, 4]]);
    fixture.config.enable_leader_balance = false;
    fixture.config.enable_shard_balance = true;
    fixture.config.enable_cpu_balance = true;
    fixture.config.enable_hot_shard_split = false;
    fixture.config.enable_replica_balance = true;
    fixture.groups[0].shards.push(ShardDesc::whole(10, sekas_schema::FIRST_USER_TABLE_ID));
    fixture.groups[1].shards.push(ShardDesc::whole(11, sekas_schema::FIRST_USER_TABLE_ID));
    for shard in [12, 13] {
        fixture.groups[5].shards.push(ShardDesc::whole(shard, sekas_schema::FIRST_USER_TABLE_ID));
    }
    // Group 7 is smaller and can move write work off n3, but it cannot accept the
    // hot shard.
    for (index, (leader, write)) in
        [(0, 55), (2, 2), (1, 60), (3, 60), (4, 59), (2, 2), (4, 1)].into_iter().enumerate()
    {
        fixture.report_requests(index as u64 + 1, leader, 1, write, false);
    }
    for node in 0..5 {
        fixture.stats.handle_node_resources(node, Some(worker_sample(50.)));
    }

    let options = BalanceConfig::default();
    assert!(matches!(
        fixture.plan_placement(&options).balance(),
        Some(PlacementChoice { action: PlacementAction::Shard(_), .. })
    ));
    for node in [3, 4] {
        fixture.stats.handle_node_resources(node, Some(worker_sample(95.)));
        fixture.stats.handle_node_resources(node, Some(worker_sample(95.)));
    }
    let plan = fixture.plan_placement(&options);
    assert!(matches!(
        plan.balance(),
        Some(PlacementChoice {
            dimension: BalanceDimension::WriteUnits,
            action: PlacementAction::Replica(replacement),
            ..
        }) if replacement.group == 2 && replacement.source_node == 3
    ));

    let mut view = fixture.view();
    view.track_placement(Action::MoveReplica(MoveReplica {
        group: 2,
        outgoing: 23,
        target_node: 0,
        ..Default::default()
    }));
    let pending =
        futures::executor::block_on(plan_round(&view, &fixture.config, &options, &fixture.stats));
    assert!(!matches!(
        pending.balance(),
        Some(PlacementChoice { action: PlacementAction::Replica(_), .. })
    ));
}

#[test]
fn follower_fallback_opens_a_leader_transfer() {
    let mut fixture = request_fixture(4, &[&[0, 1], &[0, 1], &[3]]);
    fixture.config.enable_leader_balance = true;
    fixture.config.enable_replica_balance = true;
    fixture.config.enable_hot_shard_split = false;
    for (group, leader, write) in [(1, 0, 30), (2, 0, 30), (3, 3, 60)] {
        fixture.report_requests(group, leader, 1, write, false);
    }
    for node in [0, 2, 3] {
        fixture.stats.handle_node_resources(node, Some(worker_sample(50.)));
    }
    for _ in 0..2 {
        fixture.stats.handle_node_resources(1, Some(worker_sample(95.)));
    }
    assert!(matches!(
        fixture.plan_placement(&BalanceConfig::default()).balance(),
        Some(PlacementChoice {
            action: PlacementAction::Replica(replacement),
            reason,
            ..
        }) if replacement.group == 1
            && replacement.source_node == 1
            && replacement.target_node == 2
            && reason.starts_with("Enables transfer leader")
    ));
}

#[test]
fn follower_fallback_moves_the_smallest_replica_with_write_load_to_relieve() {
    let mut fixture = request_fixture(4, &[&[0, 3], &[0, 2], &[0, 1]]);
    fixture.config.enable_cpu_balance = true;
    fixture.config.enable_leader_balance = false;
    fixture.config.enable_hot_shard_split = false;
    fixture.config.enable_replica_balance = true;
    fixture.config.move_shard_size_limit = 0;
    fixture.groups[2].shards.push(ShardDesc::whole(10, sekas_schema::FIRST_USER_TABLE_ID));
    for (group, leader, write) in [(1, 3, 0), (2, 2, 40), (3, 1, 50)] {
        fixture.report_requests(group, leader, 1, write, false);
    }
    for node in 0..4 {
        fixture.stats.handle_node_resources(node, Some(worker_sample(50.)));
    }
    let options = BalanceConfig::default();
    assert!(fixture.plan_placement(&options).balance().is_none());
    fixture.stats.handle_node_resources(0, Some(worker_sample(95.)));
    assert!(fixture.plan_placement(&options).balance().is_none());
    fixture.stats.handle_node_resources(0, Some(worker_sample(95.)));
    assert!(matches!(
        fixture.plan_placement(&options).balance(),
        Some(PlacementChoice {
            dimension: BalanceDimension::Cpu,
            action: PlacementAction::Replica(replacement),
            ..
        }) if replacement.group == 2 && replacement.source_node == 0 && replacement.target_node == 3
    ));
}

fn worker_sample(busy: f64) -> NodeResourceUsage {
    NodeResourceUsage {
        cpu_used: Some(40.),
        cpu_capacity: 100.,
        process_cpu_used: Some(1.),
        disk_capacity: 10_000,
        disk_used: 100,
        workers: Some(WorkerUsage { average_busy_percent: busy, max_busy_percent: busy }),
        ..Default::default()
    }
}

#[test]
fn root_reserve_limits_incoming_traffic_before_worker_pressure() {
    use super::super::plan_round;

    let fixture = request_fixture(4, &[&[0, 1], &[1, 3], &[0, 2]]);
    fixture.report_requests(1, 1, 1, 30, false);
    fixture.report_requests(2, 1, 1, 30, false);
    fixture.report_requests(3, 2, 1, 50, false);
    let mut view = fixture.view();
    view.root_leader = Some(0);

    let plan = |root_worker_reserve_percent| {
        let options = BalanceConfig { root_worker_reserve_percent, ..Default::default() };
        futures::executor::block_on(plan_round(&view, &fixture.config, &options, &fixture.stats))
    };
    assert!(matches!(plan(0.).balance(),
        Some(PlacementChoice { action: PlacementAction::Leader(transfer), .. })
        if transfer.group == 1 && transfer.target_node == 0));
    assert!(matches!(plan(15.).balance(),
        Some(PlacementChoice { action: PlacementAction::Leader(transfer), .. })
        if transfer.group == 2 && transfer.target_node == 3));
}

#[test]
fn root_worker_relief_uses_a_leader_transfer_before_moving_a_shard() {
    use super::super::plan_round;

    let mut fixture = request_fixture(4, &[&[0, 1], &[2, 3], &[2, 3]]);
    fixture.config.enable_shard_balance = true;
    fixture.config.enable_hot_shard_split = false;
    fixture.report_requests(1, 0, 1, 30, false);
    fixture.report_requests(2, 2, 1, 100, false);
    fixture.report_requests(3, 3, 1, 0, false);
    let options = BalanceConfig::default();
    let plan = |root| {
        let mut view = fixture.view();
        view.root_leader = Some(root);
        futures::executor::block_on(plan_round(&view, &fixture.config, &options, &fixture.stats))
    };
    let report = |node, busy| {
        fixture.stats.handle_node_resources(
            node,
            Some(NodeResourceUsage {
                workers: Some(WorkerUsage { average_busy_percent: busy, max_busy_percent: busy }),
                ..Default::default()
            }),
        )
    };
    for node in 1..4 {
        report(node, 50.);
    }
    report(0, 88.);
    assert!(
        plan(0)
            .balance()
            .is_none_or(|choice| choice.priority != PlacementPriority::RootWorkerRelief)
    );
    report(0, 88.);
    assert!(matches!(plan(0).balance(),
        Some(PlacementChoice { priority: PlacementPriority::RootWorkerRelief, action: PlacementAction::Leader(transfer), .. })
        if transfer.group == 1 && transfer.target_node == 1));
    report(1, 95.);
    assert!(matches!(plan(0).balance(),
        Some(PlacementChoice { priority: PlacementPriority::RootWorkerRelief, action: PlacementAction::Shard(movement), .. })
        if movement.source_group == 1 && movement.target_group == 3));
    assert!(
        plan(2)
            .balance()
            .is_none_or(|choice| choice.priority != PlacementPriority::RootWorkerRelief)
    );
}

#[test]
fn root_worker_relief_can_move_a_follower_when_no_leader_or_shard_can_move() {
    use super::super::plan_round;

    let mut fixture = request_fixture(3, &[&[0, 1]]);
    fixture.config.enable_replica_balance = true;
    fixture.report_requests(1, 1, 1, 30, false);
    let sample = |busy| NodeResourceUsage {
        disk_capacity: 10_000,
        disk_used: 100,
        workers: Some(WorkerUsage { average_busy_percent: busy, max_busy_percent: busy }),
        ..Default::default()
    };
    for busy in [92., 93.] {
        fixture.stats.handle_node_resources(0, Some(sample(busy)));
    }
    let mut view = fixture.view();
    view.root_leader = Some(0);
    let options = BalanceConfig::default();
    let plan = || {
        futures::executor::block_on(plan_round(&view, &fixture.config, &options, &fixture.stats))
    };
    assert!(
        plan()
            .balance()
            .is_none_or(|choice| choice.priority != PlacementPriority::RootWorkerRelief)
    );
    fixture.stats.handle_node_resources(2, Some(sample(50.)));
    assert!(matches!(plan().balance(),
        Some(PlacementChoice { priority: PlacementPriority::RootWorkerRelief, action: PlacementAction::Replica(movement), .. })
        if movement.group == 1 && movement.source_node == 0 && movement.target_node == 2));
}

#[test]
fn requests_use_cached_resources_and_require_receiver_headroom() {
    let mut fixture = request_fixture(3, &[&[0, 1], &[0, 1], &[2]]);
    fixture.config.enable_cpu_balance = true;
    fixture.config.enable_hot_shard_split = false;
    fixture.report_requests(1, 0, 1, 70, false);
    fixture.report_requests(2, 0, 1, 60, false);
    let sample = |used| NodeResourceUsage {
        cpu_used: Some(used),
        cpu_capacity: 100.,
        process_cpu_used: Some(10.),
        ..Default::default()
    };
    let options = BalanceConfig::default();

    fixture.stats.handle_node_resources(0, Some(sample(45.)));
    assert!(fixture.plan_placement(&options).balance().is_none());

    fixture.stats.handle_node_resources(1, Some(sample(20.)));
    for node in [0, 1] {
        fixture.stats.handle_node_resources(node, None);
    }
    let partial = fixture.plan_placement(&options);
    assert!(matches!(
        partial.balance(),
        Some(PlacementChoice { action: PlacementAction::Leader(transfer), node_request: true, .. })
            if transfer.target_node == 1
    ));
    assert!(
        partial.decisions.iter().any(|(kind, _, thresholds)| {
            *kind == BalanceDimension::Cpu && thresholds.is_none()
        })
    );
}

#[test]
fn requests_split_a_hot_shard_when_whole_moves_cannot_help() {
    let mut fixture = request_fixture(2, &[&[0, 1], &[0, 1]]);
    fixture.report_requests(1, 0, 1, 100, false);
    fixture.report_requests(2, 1, 1, 20, false);
    let options = BalanceConfig::default();
    let plan = fixture.plan_placement(&options);
    assert!(plan.balance().is_none());
    assert!(matches!(plan.proposal, Some(PlacementProposal::SplitHotShard(split))
        if split.group == 1 && split.shard == 1));
    fixture.config.enable_hot_shard_split = false;
    assert!(!matches!(
        fixture.plan_placement(&options).proposal,
        Some(PlacementProposal::SplitHotShard(_))
    ));
}
