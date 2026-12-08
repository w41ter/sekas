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

use std::num::NonZeroUsize;

use super::ExpectedLoad::NodeRequests;
use super::{
    Action, BalanceDecision, BalanceDimension, Policy, Scenario, ShardLoad, decision, leader_on,
};

pub(super) fn leader_balance_scenario(nodes: u64, replicas: usize) -> Scenario {
    Scenario::new(nodes, |config| {
        config.replicas_per_group = replicas;
        config.enable_node_request_balance = true;
        config.enable_write_balance = true;
        config.enable_leader_balance = true;
        // Isolate leader transfers from shard movement.
        config.move_shard_size_limit = 0;
    })
}

#[test]
fn leader_transfers_spread_concentrated_write_load() {
    let mut scenario = leader_balance_scenario(3, 3)
        .groups(1..=6, leader_on(1).voters([1, 2, 3]).shards([ShardLoad::writes(100)]))
        .with_all_reports();
    assert_eq!(scenario.node_request_loads(), [(0, 600), (0, 0), (0, 0)]);

    let (_, balance) = scenario.expect_convergence(NodeRequests(&[(0, 200); 3]), |action| {
        matches!(action, Action::TransferLeader(_))
    });
    assert!(matches!(
        decision(&balance, BalanceDimension::WriteUnits),
        BalanceDecision::NoAction(_)
    ));
}

#[test]
fn write_load_converges_in_proportion_to_node_weights() {
    let mut scenario = leader_balance_scenario(2, 2)
        .groups(1..=3, leader_on(1).voters([1, 2]).shards([ShardLoad::writes(30)]))
        .with_all_reports();
    scenario.config.balance.node_request_weights.insert("2".into(), 2.);
    assert_eq!(scenario.node_request_loads(), [(0, 90), (0, 0)]);

    scenario.expect_convergence(NodeRequests(&[(0, 30), (0, 60)]), |action| {
        matches!(action, Action::TransferLeader(_))
    });
}

#[test]
fn node_write_imbalance_without_a_legal_destination_is_blocked() {
    let scenario = leader_balance_scenario(2, 1)
        .group(1, leader_on(1).shards([ShardLoad::writes(100)]))
        .group(2, leader_on(2))
        .with_all_reports();
    assert_eq!(scenario.node_request_loads(), [(0, 100), (0, 0)]);

    let (actions, balance) = scenario.plan();
    assert!(actions.is_empty());
    let policy = Policy::Placement(BalanceDimension::WriteUnits);
    let thresholds = balance.thresholds(policy).expect("complete write samples");
    assert!(thresholds.max > thresholds.high);
    assert!(matches!(
        decision(&balance, BalanceDimension::WriteUnits),
        BalanceDecision::Blocked(reason) if reason.contains("no available voter")
    ));
}

#[test]
fn opposite_read_and_write_hotspots_converge_without_reopening_either_axis() {
    // The nodes start with equal total traffic. Transferring a mixed-load
    // group can relieve one axis while worsening the other.
    let traffic_on = |leader, reads, writes| {
        leader_on(leader).voters([1, 2]).shards([ShardLoad::traffic(reads, writes)])
    };
    let mut scenario = leader_balance_scenario(2, 2)
        .group(1, traffic_on(1, 40, 0))
        .group(2, traffic_on(1, 40, 10))
        .group(3, traffic_on(1, 40, 30))
        .group(4, traffic_on(2, 0, 40))
        .group(5, traffic_on(2, 10, 40))
        .group(6, traffic_on(2, 30, 40))
        .with_all_reports();
    scenario.config.enable_read_balance = true;
    assert_eq!(scenario.node_request_loads(), [(120, 40), (40, 120)]);

    let transfer_one_leader = |scenario: &mut Scenario| {
        let (actions, _) = scenario.plan();
        let [action @ Action::TransferLeader(_)] = actions.as_slice() else {
            panic!("expected one leader transfer, got {actions:?}");
        };
        scenario.complete(action);
    };
    transfer_one_leader(&mut scenario);
    let loads = scenario.node_request_loads();
    assert!(
        matches!(loads.as_slice(), [(80, 40), (80, 120)] | [(120, 80), (40, 80)]),
        "the first transfer should balance either axis and preserve the other: {loads:?}"
    );

    transfer_one_leader(&mut scenario);
    assert_eq!(scenario.node_request_loads(), [(80, 80), (80, 80)]);
    assert!(scenario.plan().0.is_empty());
}

#[test]
fn leader_count_does_not_reopen_node_request_balancing() {
    let mut scenario = leader_balance_scenario(2, 2)
        .group(1, leader_on(1).voters([1, 2]).shards([ShardLoad::writes(30)]))
        .groups(2..=3, leader_on(1).voters([1, 2]).shards([ShardLoad::writes(0)]))
        .group(4, leader_on(2).voters([1, 2]).shards([ShardLoad::writes(100)]))
        .with_all_reports();
    let view = |scenario: &Scenario| {
        let mut view = scenario.view();
        // Only group 1 has an eligible transfer target.
        view.samples.replication_progress.retain(|&group, _| group == 1);
        view
    };
    let (actions, balance) = scenario.plan_view(view(&scenario));
    assert!(actions.is_empty(), "{actions:?}");
    assert!(matches!(
        decision(&balance, BalanceDimension::LeaderCount),
        BalanceDecision::NoAction(reason) if reason.contains("activate higher-priority policies: write_units")
    ));

    scenario.config.enable_write_balance = false;
    let (actions, _) = scenario.plan_view(view(&scenario));
    assert!(
        matches!(actions.as_slice(), [Action::TransferLeader(transfer)] if transfer.group == 1)
    );
}

#[test]
fn in_flight_transfers_reserve_the_group_target_load_and_task_slot() {
    let mut scenario = leader_balance_scenario(3, 3)
        .groups(1..=3, leader_on(1).voters([1, 2, 3]).shards([ShardLoad::writes(60)]))
        .with_all_reports();
    scenario.config.balance.max_concurrent_tasks = NonZeroUsize::new(2).unwrap();
    assert_eq!(scenario.node_request_loads(), [(0, 180), (0, 0), (0, 0)]);
    let (actions, _) = scenario.plan();
    let [first, same_round] = actions.as_slice() else {
        panic!("expected two jobs in the same round, got {actions:?}");
    };
    let destination = |scenario: &Scenario, action: &Action| {
        let Action::TransferLeader(transfer) = action else {
            panic!("expected a leader transfer, got {action:?}");
        };
        let target = scenario.groups[&transfer.group]
            .desc
            .replicas
            .iter()
            .find(|replica| replica.id == transfer.target)
            .unwrap();
        (transfer.group, target.node_id)
    };
    let (first_group, first_target) = destination(&scenario, first);
    let (second_group, second_target) = destination(&scenario, same_round);
    assert_ne!(first_group, second_group);
    assert_ne!(first_target, second_target);

    // Keep the first transfer pending while changing the task limit to check
    // both slot accounting and projected load across planning rounds.
    scenario.config.balance.max_concurrent_tasks = NonZeroUsize::new(1).unwrap();
    let (actions, balance) = scenario.plan_with_in_flight(&[first]);
    assert!(actions.is_empty());
    assert!(matches!(
        decision(&balance, BalanceDimension::WriteUnits),
        BalanceDecision::Deferred(reason) if reason.contains("concurrency limit")
    ));
    assert_eq!(scenario.node_request_loads(), [(0, 180), (0, 0), (0, 0)]);

    scenario.config.balance.max_concurrent_tasks = NonZeroUsize::new(2).unwrap();
    let (actions, _) = scenario.plan_with_in_flight(&[first]);
    let [next] = actions.as_slice() else { panic!("expected one free slot, got {actions:?}") };
    let (next_group, next_target) = destination(&scenario, next);
    assert_ne!(first_group, next_group);
    assert_ne!(first_target, next_target);

    // Complete the second transfer first. The first still accounts for the
    // remaining imbalance until its new leader reports.
    scenario.complete(next);
    assert!(scenario.plan_with_in_flight(&[first]).0.is_empty());
    scenario.complete(first);
    assert_eq!(scenario.node_request_loads(), [(0, 60), (0, 60), (0, 60)]);
    assert!(scenario.plan().0.is_empty());
}
