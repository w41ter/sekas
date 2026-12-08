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

use sekas_api::apply_shard_delta;
use sekas_api::server::v1::{NodeResourceUsage, ShardDesc};

use super::super::action::SplitShard;
use super::ExpectedLoad::{GroupBytes, NodeRequests};
use super::{
    Action, BalanceDecision, BalanceDimension, MIB, Policy, Scenario, ShardLoad, decision,
    leader_on,
};

const SOURCE: u64 = 1;
const TARGET: u64 = 2;

fn size_scenario() -> Scenario {
    Scenario::new(2, |config| {
        config.replicas_per_group = 1;
        config.enable_shard_size_balance = true;
    })
    .group(SOURCE, leader_on(1).shards([ShardLoad::sized(32 * MIB); 4]))
    .group(TARGET, leader_on(2))
}

#[test]
fn whole_shard_moves_balance_group_bytes_and_preserve_ownership() {
    let mut scenario = size_scenario().with_all_reports();
    assert_eq!(scenario.group_bytes(), [128 * MIB, 0]);

    scenario.expect_convergence(GroupBytes(&[64 * MIB, 64 * MIB]), |action| {
        matches!(action, Action::MoveShard(_))
    });
    scenario.expect_unique_shard_ownership();
}

#[test]
fn shard_size_does_not_reopen_disk_balancing() {
    let mut scenario = Scenario::new(4, |config| {
        config.replicas_per_group = 3;
        config.enable_node_request_balance = true;
        config.enable_disk_balance = true;
        config.enable_shard_size_balance = true;
        config.shard_size_balance_tolerance_bytes = 8 * MIB;
        config.move_shard_size_limit = 64 * MIB;
    })
    .group(
        3,
        leader_on(4).voters([2, 3, 4]).shards([
            ShardLoad::sized(120 * MIB),
            ShardLoad::sized(32 * MIB),
            ShardLoad::sized(0),
        ]),
    )
    .group(7, leader_on(1).voters([1, 2, 3]).shards([ShardLoad::sized(100 * MIB)]))
    .with_all_reports();

    let report_disks = |scenario: &Scenario, used: [u64; 4]| {
        for (node, used_mib) in (1..).zip(used) {
            scenario.stats.handle_node_resources(
                node,
                Some(NodeResourceUsage {
                    disk_capacity: 10_000 * MIB,
                    disk_used: used_mib * MIB,
                    ..Default::default()
                }),
            );
        }
    };
    report_disks(&scenario, [7_100, 4_252, 4_252, 1_152]);
    let (actions, balance) = scenario.plan();
    assert!(actions.is_empty(), "{actions:?}");
    assert!(matches!(
        decision(&balance, BalanceDimension::ShardSize),
        BalanceDecision::NoAction(reason) if reason.contains("activate higher-priority policies: disk")
    ));

    // Count balance can still move the empty shard. Size balance would
    // continue to be blocked by disk after that move.
    scenario.config.enable_shard_balance = true;
    let empty = scenario.groups[&3].desc.shards[2].id;
    let (actions, _) = scenario.plan();
    assert!(
        matches!(actions.as_slice(), [Action::MoveShard(movement)]
        if movement.desc.get_shard_desc().id == empty),
        "{actions:?}"
    );
    scenario.complete(&actions[0]);

    report_disks(&scenario, [4_252; 4]);
    let (actions, _) = scenario.plan();
    assert!(matches!(actions.as_slice(), [Action::MoveShard(movement)]
        if (movement.desc.src_group_id, movement.desc.dest_group_id) == (3, 7)));
}

#[test]
fn shard_count_does_not_reopen_size_balancing() {
    let scenario = Scenario::new(2, |config| {
        config.replicas_per_group = 1;
        config.enable_node_request_balance = true;
        config.enable_shard_balance = true;
        config.enable_shard_size_balance = true;
    })
    .group(SOURCE, leader_on(1).shards([100, 100, 32].map(|mib| ShardLoad::sized(mib * MIB))))
    .group(TARGET, leader_on(2).shards([ShardLoad::sized(300 * MIB)]))
    .with_all_reports();

    let (actions, balance) = scenario.plan();
    assert!(actions.is_empty(), "{actions:?}");
    assert!(matches!(
        decision(&balance, BalanceDimension::ShardCount),
        BalanceDecision::NoAction(reason) if reason.contains("activate higher-priority policies: shard_size")
    ));
}

#[test]
fn shard_count_cannot_clear_a_target_for_size_balancing() {
    let scenario = Scenario::new(3, |config| {
        config.replicas_per_group = 1;
        config.enable_node_request_balance = true;
        config.enable_shard_balance = true;
        config.enable_shard_size_balance = true;
        config.group_size_limit = 500 * MIB;
    })
    .group(1, leader_on(1).shards([200, 170, 20].map(|mib| ShardLoad::sized(mib * MIB))))
    .group(2, leader_on(2).shards([ShardLoad::sized(371 * MIB)]))
    .group(3, leader_on(3).shards([430, 30].map(|mib| ShardLoad::sized(mib * MIB))))
    .with_all_reports();
    // Moving 20 MiB from g1 to g2 keeps both in the size tolerance band, but
    // g1 would then have the 30 MiB of headroom needed by g3's movable shard.
    let (actions, balance) = scenario.plan();
    assert!(actions.is_empty(), "{actions:?}");
    assert!(matches!(
        decision(&balance, BalanceDimension::ShardCount),
        BalanceDecision::NoAction(reason) if reason.contains("activate higher-priority policies: shard_size")
    ));
}

#[test]
fn shard_count_tries_the_next_move_when_the_first_reopens_node_request_balancing() {
    let mut scenario = Scenario::new(2, |config| {
        config.replicas_per_group = 1;
        config.enable_node_request_balance = true;
        config.enable_shard_balance = true;
        config.enable_write_balance = true;
    })
    .group(
        SOURCE,
        leader_on(1).shards([
            ShardLoad::sized(100 * MIB),
            ShardLoad::writes(30),
            ShardLoad::sized(32 * MIB),
        ]),
    )
    .group(TARGET, leader_on(2).shards([ShardLoad { bytes: 300 * MIB, ..ShardLoad::writes(100) }]))
    .with_all_reports();
    let cold = scenario.groups[&SOURCE].desc.shards[2].id;
    let (actions, _) = scenario.plan();
    assert!(
        matches!(actions.as_slice(), [Action::MoveShard(movement)]
        if movement.desc.get_shard_desc().id == cold),
        "{actions:?}"
    );
    scenario.complete(&actions[0]);
    assert!(scenario.plan().0.is_empty());
}

#[test]
fn shard_balance_resumes_after_the_target_reports_migration_status() {
    let mut scenario = size_scenario();
    // The target exists in Raft metadata, so its leader report is the
    // missing input for migration admission.
    scenario.report_group(SOURCE);
    let (actions, balance) = scenario.plan();
    assert!(actions.is_empty());
    assert!(matches!(
        decision(&balance, BalanceDimension::ShardSize),
        BalanceDecision::Deferred(reason) if reason.contains("no leader stats received")
    ));
    assert_eq!(scenario.group_bytes(), [128 * MIB, 0]);

    scenario.report_group(TARGET);
    scenario.expect_convergence(GroupBytes(&[64 * MIB, 64 * MIB]), |action| {
        matches!(action, Action::MoveShard(movement)
            if movement.desc.src_group_id == SOURCE && movement.desc.dest_group_id == TARGET)
    });
}

#[test]
fn hot_shard_splits_and_moves_a_piece_after_fresh_rate_samples() {
    let mut scenario = Scenario::new(2, |config| {
        config.replicas_per_group = 1;
        config.enable_node_request_balance = true;
        config.enable_write_balance = true;
        config.enable_hot_shard_split = true;
        config.enable_auto_shard_split = true;
    })
    .group(SOURCE, leader_on(1).shards([ShardLoad::writes(100)]))
    .group(TARGET, leader_on(2).shards([ShardLoad::writes(20)]))
    .with_all_reports();
    assert_eq!(scenario.node_request_loads(), [(0, 100), (0, 20)]);

    let (actions, _) = scenario.plan();
    let [Action::SplitShard(split)] = actions.as_slice() else {
        panic!("expected one hot shard split, got {actions:?}");
    };
    assert_eq!(split.group, SOURCE);
    assert!(split.max_movable_split_bytes >= 20 * MIB);
    let key = b"m";
    // The larger piece carries less traffic. Using bytes to estimate traffic
    // after the split would pick the wrong piece.
    let piece = commit_split(
        &mut scenario,
        split,
        key,
        ShardLoad { bytes: 12 * MIB, read_units: 0, write_units: 60 },
        ShardLoad { bytes: 20 * MIB, read_units: 0, write_units: 40 },
    );

    // The old sample belongs to the unsplit range. Only the second report
    // for the new layout can measure both pieces.
    scenario.report_once(SOURCE);
    let (actions, balance) = scenario.plan();
    assert!(actions.is_empty(), "expected to wait for rates, got {actions:?}");
    let policy = Policy::Placement(BalanceDimension::WriteUnits);
    assert!(balance.thresholds(policy).is_none());
    assert_eq!(scenario.node_request_loads(), [(0, 100), (0, 20)]);

    scenario.report_once(SOURCE);
    let (moves, balance) =
        scenario.expect_convergence(NodeRequests(&[(0, 60), (0, 60)]), |action| {
            matches!(action, Action::MoveShard(movement)
            if movement.desc.src_group_id == SOURCE
                && movement.desc.dest_group_id == TARGET
                && movement.desc.shard_desc.as_ref().is_some_and(|shard| shard.id == piece))
        });
    assert_eq!(moves, 1);
    assert_eq!(scenario.group_bytes(), [12 * MIB, 52 * MIB]);
    assert_eq!(balance.thresholds(policy).unwrap().max, 60.);

    let left = scenario.groups[&SOURCE].desc.shard(split.shard.id).unwrap();
    let right = scenario.groups[&TARGET].desc.shard(piece).unwrap();
    assert_eq!(left.table_id, right.table_id);
    let (left, right) = (left.range.as_ref().unwrap(), right.range.as_ref().unwrap());
    assert!(left.start.is_empty() && right.end.is_empty());
    assert_eq!(left.end, key);
    assert_eq!(right.start, key);
}

// Commit just the descriptor change so the test can control when the leader
// reports the new ranges and when their rates become available.
fn commit_split(
    scenario: &mut Scenario,
    action: &SplitShard,
    key: &[u8],
    left: ShardLoad,
    right: ShardLoad,
) -> u64 {
    let shard = &action.shard;
    let previous = scenario.loads[&shard.id];
    assert_eq!(left.bytes + right.bytes, previous.bytes);
    assert_eq!(left.read_units + right.read_units, previous.read_units);
    assert_eq!(left.write_units + right.write_units, previous.write_units);
    let range = shard.range.as_ref().unwrap();
    assert!(key > range.start.as_slice());
    assert!(range.end.is_empty() || key < range.end.as_slice());

    let new_shard = scenario.add_load(right);
    scenario.loads.insert(shard.id, left);
    let group = &mut scenario.groups.get_mut(&action.group).unwrap().desc;
    assert_eq!(group.epoch, action.epoch);
    let old = group.shard_mut(shard.id).unwrap();
    assert_eq!(*old, *shard);
    old.range.as_mut().unwrap().end = key.to_vec();
    group.shards.push(ShardDesc::with_range(
        new_shard,
        shard.table_id,
        key.to_vec(),
        range.end.clone(),
    ));
    group.epoch = apply_shard_delta(group.epoch);
    new_shard
}
