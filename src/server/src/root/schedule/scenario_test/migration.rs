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

use sekas_api::server::v1::NodeResourceUsage;

use super::super::action::MoveShard;
use super::ExpectedLoad::GroupBytes;
use super::{
    Action, BalanceDecision, BalanceDimension, MIB, Policy, Scenario, ShardLoad, decision,
    leader_on,
};

fn one_move(actions: &[Action]) -> &MoveShard {
    let [Action::MoveShard(movement)] = actions else {
        panic!("expected one shard migration, got {actions:?}");
    };
    movement
}

#[test]
fn a_second_destination_group_waits_for_the_same_node_to_finish_copying() {
    let mut scenario = Scenario::new(3, |config| {
        config.replicas_per_group = 1;
        config.enable_shard_size_balance = true;
    })
    .group(1, leader_on(1).shards([ShardLoad::sized(32 * MIB); 2]))
    .group(2, leader_on(2).shards([ShardLoad::sized(32 * MIB); 2]))
    .groups(3..=4, leader_on(3))
    .with_all_reports();
    let (actions, _) = scenario.plan();
    let movement = one_move(&actions);
    let (source, target) = (movement.desc.src_group_id, movement.desc.dest_group_id);
    assert!((1..=2).contains(&source) && (3..=4).contains(&target));

    // The second empty group needs the same replica node. A free task slot
    // alone cannot admit the second copy.
    scenario.config.balance.max_concurrent_tasks = NonZeroUsize::new(2).unwrap();
    assert!(scenario.plan_with_in_flight(&[&actions[0]]).0.is_empty());

    scenario.complete(&actions[0]);
    scenario.expect_convergence(GroupBytes(&[32 * MIB; 4]), |action| {
        matches!(action, Action::MoveShard(next)
            if (1..=2).contains(&next.desc.src_group_id)
                && next.desc.src_group_id != source
                && (3..=4).contains(&next.desc.dest_group_id)
                && next.desc.dest_group_id != target)
    });
    scenario.expect_unique_shard_ownership();
}

#[test]
fn a_lagging_migration_report_reserves_the_copy_and_allows_independent_work() {
    for target_reports_first in [true, false] {
        let mut scenario = Scenario::new(4, |config| {
            config.replicas_per_group = 1;
            config.enable_node_request_balance = true;
            config.enable_write_balance = true;
        })
        .group(1, leader_on(1).shards([ShardLoad::writes(60); 2]))
        .group(2, leader_on(2).shards([ShardLoad::writes(60); 2]))
        // Two target groups per node expose a copy reservation that must
        // exclude the node as well as the specific target group.
        .groups(3..=4, leader_on(3))
        .groups(5..=6, leader_on(4))
        .with_all_reports();

        let (actions, _) = scenario.plan();
        let first = one_move(&actions);
        let pending = &actions[0];
        let (source, target) = (first.desc.src_group_id, first.desc.dest_group_id);
        let copying_node = scenario.groups[&target].raft.node_id;
        let writes = Policy::Placement(BalanceDimension::WriteUnits);
        assert!(scenario.plan_with_in_flight(&[pending]).0.is_empty());

        scenario.config.balance.max_concurrent_tasks = NonZeroUsize::new(2).unwrap();
        let check_independent = |scenario: &Scenario, actions: &[Action]| {
            let next = one_move(actions);
            assert!((1..=2).contains(&next.desc.src_group_id));
            assert_ne!(next.desc.src_group_id, source);
            assert_ne!(scenario.groups[&next.desc.dest_group_id].raft.node_id, copying_node);
        };
        for _ in 0..3 {
            check_independent(&scenario, &scenario.plan_with_in_flight(&[pending]).0);
        }

        // Exercise both report orders while the job is still active. Root
        // temporarily sees either two descriptors or no descriptor for the range.
        let (first_report, late_report) =
            if target_reports_first { (target, source) } else { (source, target) };
        scenario.publish_shard_move(first, first_report);
        let (actions, balance) = scenario.plan_with_in_flight(&[pending]);
        if target_reports_first {
            // With both owners visible the observed load is incomplete. The
            // in-flight action still makes the placement projection unambiguous.
            assert!(balance.thresholds(writes).is_none());
        }
        check_independent(&scenario, &actions);
        scenario.complete(&actions[0]);

        let (actions, balance) = scenario.plan_with_in_flight(&[pending]);
        assert!(actions.is_empty());
        assert!(
            matches!(
                decision(&balance, BalanceDimension::WriteUnits),
                BalanceDecision::NoAction(_)
            ),
            "the pending range must not leave a projected hotspot"
        );

        scenario.publish_shard_move(first, late_report);
        assert_eq!(scenario.node_request_loads(), [(0, 60); 4]);
        assert!(scenario.plan().0.is_empty());
        scenario.expect_unique_shard_ownership();
    }
}

#[test]
fn incoming_copy_waits_for_disk_space_to_be_released() {
    let mut scenario = Scenario::new(4, |config| {
        config.replicas_per_group = 1;
        config.enable_disk_balance = true;
        config.balance.set("deadline.disk", "90").unwrap();
    })
    .group(1, leader_on(1).shards([ShardLoad::sized(20 * MIB)]))
    .group(2, leader_on(1))
    .group(3, leader_on(2))
    .group(4, leader_on(3).shards([ShardLoad::sized(10 * MIB)]))
    .group(5, leader_on(4))
    .with_all_reports();
    let report_disk = |scenario: &Scenario, node, used: u64| {
        scenario.stats.handle_node_resources(
            node,
            Some(NodeResourceUsage {
                disk_capacity: 100 * MIB,
                disk_used: used * MIB,
                ..Default::default()
            }),
        );
    };

    for (node, used) in (1..=4).zip([95, 70, 85, 80]) {
        report_disk(&scenario, node, used);
    }
    let (actions, _) = scenario.plan();
    let first = one_move(&actions);
    assert_eq!((first.desc.src_group_id, first.desc.dest_group_id), (1, 3));
    let outgoing = &actions[0];

    // The pending move will free 20 MiB on node 1. Until the copy finishes,
    // receiving 10 MiB there would use 95 MiB against the 90 MiB deadline.
    report_disk(&scenario, 1, 85);
    report_disk(&scenario, 3, 95);
    scenario.config.balance.max_concurrent_tasks = NonZeroUsize::new(2).unwrap();
    let (actions, _) = scenario.plan_with_in_flight(&[outgoing]);
    let safe = one_move(&actions);
    assert_eq!((safe.desc.src_group_id, safe.desc.dest_group_id), (4, 5));

    scenario.observe_node_down(4);
    assert!(scenario.plan_with_in_flight(&[outgoing]).0.is_empty());
    scenario.complete(outgoing);
    report_disk(&scenario, 1, 65);
    report_disk(&scenario, 2, 90);

    let (actions, _) = scenario.plan();
    let next = one_move(&actions);
    assert_eq!(next.desc.src_group_id, 4);
    assert_eq!(scenario.groups[&next.desc.dest_group_id].raft.node_id, 1);
    scenario.complete(&actions[0]);
    report_disk(&scenario, 1, 75);
    report_disk(&scenario, 3, 85);
    assert!(scenario.plan().0.is_empty());
}
