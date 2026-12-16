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

use std::collections::BTreeMap;

use super::ExpectedLoad::{GroupBytes, NodeRequests};
use super::requests::leader_balance_scenario;
use super::{Action, MIB, Scenario, ShardLoad, leader_on};

fn shards_in(scenario: &Scenario, groups: impl IntoIterator<Item = u64>) -> Vec<u64> {
    groups
        .into_iter()
        .flat_map(|id| scenario.groups[&id].desc.shards.iter().map(|shard| shard.id))
        .collect()
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct NodePlacement {
    leaders: usize,
    replicas: usize,
    replica_bytes: u64,
}

fn node_placement(scenario: &Scenario) -> Vec<NodePlacement> {
    let mut nodes: BTreeMap<_, _> =
        scenario.nodes.iter().map(|node| (node.id, NodePlacement::default())).collect();
    for (group, bytes) in scenario.groups.values().zip(scenario.group_bytes()) {
        nodes.get_mut(&group.raft.node_id).unwrap().leaders += 1;
        for replica in &group.desc.replicas {
            let node = nodes.get_mut(&replica.node_id).unwrap();
            node.replicas += 1;
            node.replica_bytes += bytes;
        }
    }
    nodes.into_values().collect()
}

#[test]
fn balanced_layout_rebalances_two_successive_read_and_write_bursts() {
    // Load: each of the 12 groups owns two uniform shards, and leaders and
    // voters are already spread evenly.
    let steady = [ShardLoad::traffic(10, 10); 2];
    let mut scenario = leader_balance_scenario(3, 3)
        .groups(1..=4, leader_on(1).voters([1, 2, 3]).shards(steady))
        .groups(5..=8, leader_on(2).voters([1, 2, 3]).shards(steady))
        .groups(9..=12, leader_on(3).voters([1, 2, 3]).shards(steady))
        .with_all_reports();
    scenario.config.enable_read_balance = true;
    scenario.config.enable_replica_balance = true;
    let initial_placement = node_placement(&scenario);
    assert_eq!(
        initial_placement,
        [NodePlacement { leaders: 4, replicas: 12, replica_bytes: 768 * MIB }; 3],
    );
    assert_eq!(scenario.node_request_loads(), [(80, 80); 3]);
    assert!(scenario.plan().0.is_empty());

    let all_shards = shards_in(&scenario, 1..=12);
    let run_burst = |scenario: &mut Scenario, hot_reads: &[u64], hot_writes: &[u64]| {
        scenario.set_shard_traffic(&all_shards, 10, 10);
        scenario.set_shard_traffic(hot_reads, 180, 0);
        scenario.set_shard_traffic(hot_writes, 0, 180);
        for _ in 0..4 {
            scenario.report_all();
        }
        let before = scenario.node_request_loads();
        assert_eq!(before.iter().map(|&(reads, _)| reads).max(), Some(1100));
        assert_eq!(before.iter().map(|&(_, writes)| writes).max(), Some(1100));

        let (moves, _) =
            scenario.expect_convergence_within(18, NodeRequests(&[(400, 400); 3]), |action| {
                matches!(action, Action::TransferLeader(_))
            });
        assert!(moves > 1, "a burst needs more than one scheduling round");
        assert_eq!(node_placement(scenario), initial_placement);
        scenario.expect_unique_shard_ownership();
    };

    let hot_reads = shards_in(&scenario, 1..=3);
    let hot_writes = shards_in(&scenario, 5..=7);
    run_burst(&mut scenario, &hot_reads, &hot_writes);

    // Run again with hot ranges on different serving nodes. Select them from
    // the settled layout so either valid first-round move order works.
    let shards_for_three_leaders = |node| {
        let groups = scenario
            .groups
            .values()
            .filter(|group| group.raft.node_id == node)
            .take(3)
            .map(|group| group.desc.id);
        shards_in(&scenario, groups)
    };
    let next_reads = shards_for_three_leaders(2);
    let next_writes = shards_for_three_leaders(3);
    assert_ne!(next_reads, hot_reads);
    assert_ne!(next_writes, hot_writes);
    run_burst(&mut scenario, &next_reads, &next_writes);
}

#[test]
fn a_hot_range_burst_moves_shards_and_restores_size_balance_with_traffic_running() {
    // Load: six equal-size groups with fixed serving nodes. A leader
    // transfer is unavailable, so hot shards must move to share the load.
    let uniform = [ShardLoad::sized(8 * MIB); 4];
    let mut scenario = Scenario::new(3, |config| {
        config.replicas_per_group = 1;
        config.enable_node_request_balance = true;
        config.enable_read_balance = true;
        config.enable_write_balance = true;
        config.enable_leader_balance = true;
        config.enable_replica_balance = true;
        config.enable_shard_size_balance = true;
        config.shard_size_balance_tolerance_bytes = 0;
    })
    .groups(1..=2, leader_on(1).shards(uniform))
    .groups(3..=4, leader_on(2).shards(uniform))
    .groups(5..=6, leader_on(3).shards(uniform))
    .with_all_reports();
    let initial_placement = [NodePlacement { leaders: 2, replicas: 2, replica_bytes: 64 * MIB }; 3];
    assert_eq!(node_placement(&scenario), initial_placement);
    assert!(scenario.plan().0.is_empty());

    let hot: Vec<_> = shards_in(&scenario, 1..=2).into_iter().take(6).collect();
    scenario.set_shard_traffic(&hot, 60, 30);
    scenario.report_all();
    assert_eq!(scenario.node_request_loads(), [(360, 180), (0, 0), (0, 0)]);

    let mut moved_hot = false;
    let mut moved_cold = false;
    scenario.expect_convergence_within(24, NodeRequests(&[(120, 60); 3]), |action| {
        let Action::MoveShard(movement) = action else { return false };
        if hot.contains(&movement.desc.get_shard_desc().id) {
            moved_hot = true;
        } else {
            moved_cold = true;
        }
        true
    });
    // After hot ranges move, cold ranges can restore byte balance without
    // moving the serving load back onto the original hotspot.
    assert!(moved_hot && moved_cold);
    assert_eq!(scenario.group_bytes(), [32 * MIB; 6]);
    assert_eq!(node_placement(&scenario), initial_placement);
    scenario.expect_unique_shard_ownership();
}

#[test]
fn incremental_import_uses_new_groups_with_a_fixed_replica_layout() {
    const SHARD_BYTES: u64 = 8 * MIB;
    const GROUPS: usize = 8;
    let steady = [ShardLoad::sized(SHARD_BYTES); 2];
    let ingress = steady.into_iter().chain([ShardLoad::sized(0); GROUPS]).collect::<Vec<_>>();
    // Load: two import groups have reserved empty ranges. All nonempty
    // data and all voters are equally placed across the three active nodes.
    let mut scenario = Scenario::new(4, |config| {
        config.replicas_per_group = 3;
        config.enable_node_request_balance = true;
        config.enable_leader_balance = true;
        config.enable_replica_balance = true;
        config.enable_shard_size_balance = true;
        config.shard_size_balance_tolerance_bytes = 0;
    })
    .group(1, leader_on(1).voters([1, 2, 3]).shards(ingress.clone()))
    .groups(2..=3, leader_on(1).voters([1, 2, 3]).shards(steady))
    .group(4, leader_on(2).voters([1, 2, 3]).shards(ingress))
    .groups(5..=6, leader_on(2).voters([1, 2, 3]).shards(steady))
    .groups(7..=8, leader_on(3).voters([1, 2, 3]).shards(steady))
    .with_all_reports();
    scenario.observe_node_down(4);
    assert_eq!(scenario.group_bytes(), [2 * SHARD_BYTES; GROUPS]);
    assert_eq!(
        node_placement(&scenario),
        [
            NodePlacement { leaders: 3, replicas: 8, replica_bytes: 128 * MIB },
            NodePlacement { leaders: 3, replicas: 8, replica_bytes: 128 * MIB },
            NodePlacement { leaders: 2, replicas: 8, replica_bytes: 128 * MIB },
            NodePlacement::default(),
        ],
    );
    assert!(scenario.plan().0.is_empty());

    // Keep the import ranges by shard ID so subsequent observations follow
    // any ranges that Root has already migrated.
    let first_import = shards_in(&scenario, [1]);
    let second_import = shards_in(&scenario, [4]);
    scenario.observe_node_up(4);
    assert!(scenario.plan().0.is_empty(), "a new node alone does not move replicas");
    let replicas = |scenario: &Scenario| {
        scenario.groups.values().map(|group| group.desc.replicas.clone()).collect::<Vec<_>>()
    };
    let allowed =
        |action: &Action| matches!(action, Action::MoveShard(_) | Action::TransferLeader(_));
    let mut imported_bytes = 0;
    for (wave, (ingress_group, ranges)) in
        [(1, first_import), (4, second_import)].iter().enumerate()
    {
        if wave == 1 {
            for (index, id) in (9..=16).enumerate() {
                let voters = [[1, 2, 4], [1, 3, 4], [2, 3, 4]][index % 3];
                scenario.add_group(id, &leader_on(4).voters(voters));
            }
            scenario.report_all();
        }
        let initial_layout = replicas(&scenario);
        let mut copies_during_import = 0;
        let mut grew_after_move = false;
        for _ in 0..2 {
            for batch in ranges[2..].chunks(2) {
                grew_after_move |=
                    batch.iter().any(|id| scenario.groups[ingress_group].desc.shard(*id).is_none());
                scenario.import_bytes(batch, SHARD_BYTES / 2);
                scenario.report_all();
                imported_bytes += batch.len() as u64 * (SHARD_BYTES / 2);

                // Let one scheduling round finish between batches. The next
                // batch can grow a range after it has reached a different group.
                let (actions, _) = scenario.plan();
                for action in &actions {
                    assert!(allowed(action), "unexpected action during import: {action:?}");
                    scenario.complete(action);
                    copies_during_import += usize::from(matches!(action, Action::MoveShard(_)));
                }
                assert_eq!(
                    scenario.group_bytes().iter().sum::<u64>(),
                    GROUPS as u64 * 2 * SHARD_BYTES + imported_bytes,
                );
                scenario.expect_unique_shard_ownership();
            }
        }
        assert!(copies_during_import > 0);
        if wave == 0 {
            assert!(grew_after_move);
        }

        let group_count = scenario.groups.len();
        let bytes_per_group =
            (GROUPS as u64 * 2 * SHARD_BYTES + imported_bytes) / group_count as u64;
        let expected = vec![bytes_per_group; group_count];
        scenario.expect_convergence_within(24, GroupBytes(&expected), allowed);
        assert_eq!(replicas(&scenario), initial_layout);
        assert_eq!(
            node_placement(&scenario)[3].replica_bytes,
            (group_count - GROUPS) as u64 * bytes_per_group
        );
        scenario.expect_unique_shard_ownership();
    }
}
