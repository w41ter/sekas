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

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::time::Duration;

use sekas_api::server::v1::RaftRole;
use sekas_runtime::time::Instant;

use super::super::cooldown::{CooldownKey, PlacementCooldowns};
use super::ExpectedLoad::NodeRequests;
use super::requests::leader_balance_scenario;
use super::{Action, BalanceDimension, Policy, Scenario, ShardLoad, leader_on};

fn replicas_on(scenario: &Scenario, node: u64) -> HashSet<u64> {
    scenario
        .groups
        .values()
        .flat_map(|group| &group.desc.replicas)
        .filter(|replica| replica.node_id == node)
        .map(|replica| replica.id)
        .collect()
}

#[test]
fn follower_outage_and_recovery_rebalance_over_available_voters() {
    let mut scenario = leader_balance_scenario(3, 3)
        .groups(1..=6, leader_on(1).voters([1, 2, 3]).shards([ShardLoad::writes(100)]))
        .with_all_reports();
    let on_two = replicas_on(&scenario, 2);
    let on_three = replicas_on(&scenario, 3);

    // Root has lost the node's heartbeat; its voters are still in the catalog.
    scenario.observe_node_down(2);
    scenario.expect_convergence(NodeRequests(&[(0, 300), (0, 0), (0, 300)]), |action| {
        matches!(action, Action::TransferLeader(transfer) if on_three.contains(&transfer.target))
    });

    scenario.observe_node_up(2);
    scenario.expect_convergence(NodeRequests(&[(0, 200); 3]), |action| {
        matches!(action, Action::TransferLeader(transfer) if on_two.contains(&transfer.target))
    });
}

#[test]
fn old_leader_sample_during_election_does_not_stall_an_independent_group() {
    let mut scenario = leader_balance_scenario(6, 3)
        .group(1, leader_on(1).voters([1, 2, 3]).shards([ShardLoad::writes(60)]))
        .group(2, leader_on(3).voters([1, 2, 3]).shards([ShardLoad::writes(60)]))
        .groups(3..=5, leader_on(4).voters([4, 5, 6]).shards([ShardLoad::writes(60)]))
        .with_all_reports();
    let late = scenario.sample_group(1);
    let writes = Policy::Placement(BalanceDimension::WriteUnits);

    scenario.observe_node_down(1);
    scenario.observe_raft(1, 2, 2, RaftRole::Follower);
    // The stats store has only seen term 1. The newer Raft observation must
    // keep the late term-1 report from becoming authoritative in the view.
    assert!(scenario.stats.handle_show_group_stats(&late, 1));
    assert!(scenario.view().leader(1).is_none());
    let (actions, balance) = scenario.plan();
    assert!(balance.thresholds(writes).is_none());
    let [action @ Action::TransferLeader(transfer)] = actions.as_slice() else {
        panic!("expected one transfer among the independent groups, got {actions:?}");
    };
    assert!((3..=5).contains(&transfer.group));
    scenario.complete(action);

    scenario.observe_raft(1, 2, 2, RaftRole::Leader);
    scenario.report_once(1);
    assert!(!scenario.stats.handle_show_group_stats(&late, 1));
    assert_eq!(scenario.plan().1.thresholds(writes).unwrap().max, 120.);

    scenario.report_once(1);
    let (_, balance) = scenario.expect_convergence(
        NodeRequests(&[(0, 0), (0, 60), (0, 60), (0, 60), (0, 60), (0, 60)]),
        |action| matches!(action, Action::TransferLeader(transfer) if (3..=5).contains(&transfer.group)),
    );
    assert_eq!(balance.thresholds(writes).unwrap().max, 60.);
}

#[test]
fn write_jitter_stays_put_and_a_sustained_hotspot_converges() {
    let mut scenario = leader_balance_scenario(2, 2)
        .groups(1..=2, leader_on(1).voters([1, 2]).shards([ShardLoad::writes(50)]))
        .groups(3..=4, leader_on(2).voters([1, 2]).shards([ShardLoad::writes(50)]))
        .with_all_reports();
    let writes = Policy::Placement(BalanceDimension::WriteUnits);

    for (rates, max) in [
        ([55, 50, 45, 50], 102.5),
        ([45, 50, 55, 50], 100.),
        ([55, 50, 45, 50], 101.25),
    ] {
        for (group, units) in (1..=4).zip(rates) {
            scenario.set_group_writes(group, units);
            scenario.report_once(group);
        }
        let (actions, balance) = scenario.plan();
        assert!(actions.is_empty(), "jitter triggered a move: {actions:?}");
        assert_eq!(balance.thresholds(writes).unwrap().max, max);
    }

    for (group, units) in (1..=4).zip([60, 60, 0, 0]) {
        scenario.set_group_writes(group, units);
        scenario.report_group(group);
        scenario.report_group(group);
    }
    assert_eq!(scenario.node_request_loads(), [(0, 120), (0, 0)]);
    let (_, before) = scenario.plan();
    assert_eq!(before.thresholds(writes).unwrap().max, 120.);
    scenario.expect_convergence(NodeRequests(&[(0, 60); 2]), |action| {
        matches!(action, Action::TransferLeader(_))
    });
}

#[test]
fn an_unavailable_transfer_target_releases_projected_load_but_keeps_the_group_reserved() {
    let mut scenario = leader_balance_scenario(3, 3)
        .groups(1..=3, leader_on(1).voters([1, 2, 3]).shards([ShardLoad::writes(100)]))
        .with_all_reports();
    let (actions, _) = scenario.plan();
    let [first @ Action::TransferLeader(transfer)] = actions.as_slice() else {
        panic!("expected a leader transfer, got {actions:?}");
    };
    let (failed, healthy) =
        if replicas_on(&scenario, 2).contains(&transfer.target) { (2, 3) } else { (3, 2) };

    scenario.observe_node_down(failed);
    assert!(scenario.plan_with_in_flight(&[first]).0.is_empty(), "the task holds the only slot");
    scenario.config.balance.max_concurrent_tasks = NonZeroUsize::new(2).unwrap();
    let (actions, _) = scenario.plan_with_in_flight(&[first]);
    let [other @ Action::TransferLeader(next)] = actions.as_slice() else {
        panic!("expected one independent transfer, got {actions:?}");
    };
    // Charging the first transfer to the dead target would leave only 100
    // on node 1 in the projection, so moving the other 100 would show no gain.
    assert_ne!(next.group, transfer.group);
    assert!(replicas_on(&scenario, healthy).contains(&next.target));
    scenario.complete(other);
    assert!(scenario.plan_with_in_flight(&[first]).0.is_empty());
}

#[test]
fn cooldown_defers_reversing_a_transfer_until_the_new_hotspot_persists() {
    let mut scenario = leader_balance_scenario(2, 2)
        .group(1, leader_on(1).voters([1, 2]).shards([ShardLoad::writes(40)]))
        .group(2, leader_on(1).voters([1, 2]).shards([ShardLoad::writes(100)]))
        .group(3, leader_on(2).voters([1, 2]).shards([ShardLoad::writes(60)]))
        .with_all_reports();
    let (actions, _) = scenario.plan();
    let [first @ Action::TransferLeader(transfer)] = actions.as_slice() else {
        panic!("expected a leader transfer, got {actions:?}");
    };
    assert_eq!(transfer.group, 1);
    scenario.complete(first);

    let cooldowns = PlacementCooldowns::default();
    let now = Instant::now();
    let expires = now + Duration::from_secs(30);
    cooldowns
        .record_until(CooldownKey::LeaderTarget { group: 1, replica: transfer.source }, expires);
    scenario.set_group_writes(2, 60);
    for _ in 0..4 {
        scenario.report_once(2);
    }
    scenario.set_group_writes(3, 100);
    for _ in 0..4 {
        scenario.report_once(3);
    }
    assert_eq!(scenario.node_request_loads(), [(0, 60), (0, 140)]);

    let mut view = scenario.view();
    view.cooldowns = cooldowns.active_at(now);
    assert!(scenario.plan_view(view).0.is_empty());

    let mut view = scenario.view();
    view.cooldowns = cooldowns.active_at(expires);
    let (actions, _) = scenario.plan_view(view);
    let [reverse @ Action::TransferLeader(back)] = actions.as_slice() else {
        panic!("expected a transfer after cooldown, got {actions:?}");
    };
    assert_eq!((back.group, back.target), (1, transfer.source));
    scenario.complete(reverse);
    assert_eq!(scenario.node_request_loads(), [(0, 100); 2]);
    assert!(scenario.plan().0.is_empty());
}
