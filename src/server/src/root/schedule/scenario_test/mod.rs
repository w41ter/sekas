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

//! Advance the Root planner through simulated cluster changes. Keep the
//! committed layout and observed stats separate so tests can delay reports.

mod requests;
mod shards;

use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::RangeInclusive;
use std::time::Duration;

use sekas_api::apply_shard_delta;
use sekas_api::server::v1::*;

use super::ClusterView;
use super::action::{Action, MoveShard, TransferLeader};
use super::plan::{Plan, plan_actions};
use super::status::{BalanceSnapshot, Policy};
use crate::root::ClusterStats;
use crate::root::allocator::BalanceDecision;
use crate::{BalanceDimension, RootConfig};

const MIB: u64 = 1 << 20;

/// Logical bytes and request units per second for a shard.
#[derive(Clone, Copy)]
struct ShardLoad {
    bytes: u64,
    read_units: u64,
    write_units: u64,
}

impl ShardLoad {
    fn sized(bytes: u64) -> Self {
        Self { bytes, read_units: 0, write_units: 0 }
    }

    fn traffic(read_units: u64, write_units: u64) -> Self {
        Self { bytes: 32 * MIB, read_units, write_units }
    }

    fn writes(write_units: u64) -> Self {
        Self::traffic(0, write_units)
    }
}

struct GroupLayout {
    leader: u64,
    voters: Vec<u64>,
    shards: Vec<ShardLoad>,
}

/// A single voter on the leader's node unless the layout names more voters.
fn leader_on(node: u64) -> GroupLayout {
    GroupLayout { leader: node, voters: vec![node], shards: Vec::new() }
}

impl GroupLayout {
    fn voters(mut self, nodes: impl Into<Vec<u64>>) -> Self {
        self.voters = nodes.into();
        self
    }

    fn shards(mut self, loads: impl Into<Vec<ShardLoad>>) -> Self {
        self.shards = loads.into();
        self
    }
}

enum ExpectedLoad<'a> {
    /// (Read units, write units) in node ID order.
    NodeRequests(&'a [(u64, u64)]),
    /// Logical bytes in Group ID order.
    GroupBytes(&'a [u64]),
}

struct Group {
    desc: GroupDesc,
    leader: ReplicaState,
    sample_second: u64,
}

struct Scenario {
    config: RootConfig,
    nodes: Vec<NodeDesc>,
    groups: BTreeMap<u64, Group>,
    loads: BTreeMap<u64, ShardLoad>,
    stats: ClusterStats,
}

impl Scenario {
    fn new(node_count: u64, configure: impl FnOnce(&mut RootConfig)) -> Self {
        // Each scenario enables its own policies so unrelated maintenance
        // cannot affect the outcome.
        let mut config = RootConfig {
            enable_group_balance: false,
            enable_replica_balance: false,
            enable_leader_balance: false,
            enable_shard_balance: false,
            enable_shard_size_balance: false,
            enable_read_balance: false,
            enable_write_balance: false,
            enable_cpu_balance: false,
            enable_memory_balance: false,
            enable_disk_balance: false,
            enable_node_request_balance: false,
            enable_hot_shard_split: false,
            enable_auto_shard_split: false,
            enable_proactive_shard_split: false,
            enable_auto_shard_merge: false,
            ..RootConfig::default()
        };
        config.balance.max_concurrent_tasks = NonZeroUsize::new(1).unwrap();
        configure(&mut config);
        let stats = ClusterStats::new(&config);
        Self {
            config,
            nodes: (1..=node_count).map(|id| NodeDesc { id, ..Default::default() }).collect(),
            groups: BTreeMap::new(),
            loads: BTreeMap::new(),
            stats,
        }
    }

    fn group(self, id: u64, layout: GroupLayout) -> Self {
        self.groups(id..=id, layout)
    }

    fn groups(mut self, ids: RangeInclusive<u64>, layout: GroupLayout) -> Self {
        for id in ids {
            self.add_group(id, &layout);
        }
        self
    }

    fn add_group(&mut self, id: u64, layout: &GroupLayout) {
        assert_ne!(id, crate::constants::ROOT_GROUP_ID);
        assert_eq!(layout.voters.len(), self.config.replicas_per_group);
        assert_eq!(
            layout.voters.iter().copied().collect::<HashSet<_>>().len(),
            layout.voters.len(),
        );
        let replicas: Vec<_> = layout
            .voters
            .iter()
            .map(|&node_id| {
                assert!(self.nodes.iter().any(|node| node.id == node_id));
                ReplicaDesc {
                    id: id * self.nodes.len() as u64 + node_id,
                    node_id,
                    role: ReplicaRole::Voter as i32,
                }
            })
            .collect();
        let voter = replicas.iter().find(|replica| replica.node_id == layout.leader).unwrap();
        let leader = ReplicaState {
            group_id: id,
            replica_id: voter.id,
            node_id: voter.node_id,
            term: 1,
            role: RaftRole::Leader as i32,
            ..Default::default()
        };
        let shards = layout
            .shards
            .iter()
            .map(|&load| {
                let shard = self.add_load(load);
                // Each whole range starts in its own table to avoid overlaps.
                ShardDesc::whole(shard, sekas_schema::FIRST_USER_TABLE_ID + shard)
            })
            .collect();
        let desc = GroupDesc { id, epoch: 1, shards, replicas, ..Default::default() };
        let previous = self.groups.insert(id, Group { desc, leader, sample_second: 0 });
        assert!(previous.is_none(), "duplicate group {id}");
    }

    fn add_load(&mut self, load: ShardLoad) -> u64 {
        let id = self.loads.len() as u64 + 1;
        assert!(self.loads.insert(id, load).is_none());
        id
    }

    fn with_all_reports(mut self) -> Self {
        let groups: Vec<_> = self.groups.keys().copied().collect();
        for group in groups {
            self.report_group(group);
        }
        self
    }

    fn report_group(&mut self, group: u64) {
        // Rates need a baseline and a later sample at the same term and epoch.
        self.report_once(group);
        self.report_once(group);
    }

    fn report_once(&mut self, group: u64) {
        let group = self.groups.get_mut(&group).unwrap();
        // Space cumulative counters one simulated second apart.
        group.sample_second += 1;
        let seconds = group.sample_second;
        let report = GroupStats {
            group_id: group.desc.id,
            shard_count: group.desc.shards.len() as u64,
            sample: Some(GroupStatsSample {
                group_epoch: group.desc.epoch,
                replica_id: group.leader.replica_id,
                term: group.leader.term,
                elapsed_nanos: seconds * 1_000_000_000,
                shard_migration: None,
            }),
            shard_stats: group
                .desc
                .shards
                .iter()
                .map(|shard| {
                    let load = self.loads[&shard.id];
                    ShardStats {
                        shard_id: shard.id,
                        table_id: shard.table_id,
                        range: shard.range.clone(),
                        shard_size: load.bytes,
                        traffic: Some(ShardTraffic {
                            read_units: Some(seconds * load.read_units),
                            write_units: Some(seconds * load.write_units),
                            ..Default::default()
                        }),
                    }
                })
                .collect(),
            ..Default::default()
        };
        assert!(self.stats.handle_show_group_stats(&report, group.leader.node_id));
    }

    fn plan(&self) -> (Vec<Action>, BalanceSnapshot) {
        self.plan_with_in_flight(&[])
    }

    fn plan_with_in_flight(&self, in_flight: &[&Action]) -> (Vec<Action>, BalanceSnapshot) {
        let mut view = ClusterView::new(
            self.nodes.clone(),
            self.groups.values().map(|group| group.desc.clone()).collect(),
            self.groups.values().map(|group| group.leader).collect(),
            self.nodes.iter().map(|node| node.id).collect(),
            &self.stats,
            Duration::from_secs(self.config.liveness_threshold_sec),
        );
        for &action in in_flight {
            view.track_placement(action.clone());
        }
        let (plans, balance) =
            plan_actions(&self.config, &self.stats, &mut view, &self.config.balance);
        let actions = plans
            .into_iter()
            .map(|plan| match plan {
                Plan::Placement(job) => job.action.expect("placement job must contain an action"),
                Plan::CreateGroup => panic!("unexpected group creation"),
                Plan::Drained(node) => panic!("unexpected drain of node {}", node.id),
            })
            .collect();
        (actions, balance)
    }

    fn complete(&mut self, action: &Action) {
        match action {
            Action::TransferLeader(transfer) => self.transfer_leader(transfer),
            Action::MoveShard(movement) => self.move_shard(movement),
            _ => panic!("unsupported action in the scenario completion loop: {action:?}"),
        }
    }

    fn transfer_leader(&mut self, action: &TransferLeader) {
        let group = self.groups.get_mut(&action.group).unwrap();
        assert_eq!(group.leader.replica_id, action.source);
        assert_eq!(group.leader.term, action.version.term);
        assert_eq!(group.desc.epoch, action.version.epoch);
        assert_ne!(action.source, action.target);
        let voter = group.desc.replicas.iter().find(|replica| replica.id == action.target).unwrap();
        assert_eq!(voter.role(), ReplicaRole::Voter);
        group.leader.replica_id = voter.id;
        group.leader.node_id = voter.node_id;
        group.leader.term += 1;
        self.report_group(action.group);
    }

    fn move_shard(&mut self, action: &MoveShard) {
        let desc = &action.desc;
        let shard = desc.shard_desc.as_ref().unwrap();
        let source = desc.src_group_id;
        let target = desc.dest_group_id;
        assert_ne!(source, target);
        assert_eq!(self.groups[&source].desc.shard(shard.id), Some(shard));
        assert!(self.groups[&target].desc.shard(shard.id).is_none());
        assert_eq!(self.groups[&source].desc.epoch, desc.src_group_epoch);
        assert_eq!(self.groups[&target].desc.epoch, desc.dest_group_epoch);
        assert_eq!(self.groups[&target].leader.term, action.target_term);
        // The migration commit advances both groups from the newer epoch.
        let epoch = apply_shard_delta(desc.src_group_epoch.max(desc.dest_group_epoch));
        let from = &mut self.groups.get_mut(&source).unwrap().desc;
        from.drop_shard(shard.id);
        from.epoch = epoch;
        let to = &mut self.groups.get_mut(&target).unwrap().desc;
        to.shards.push(shard.clone());
        to.epoch = epoch;
        self.report_group(source);
        self.report_group(target);
    }

    /// Check actual loads after planning stops. Missing stats or blocked moves
    /// can also produce an empty plan.
    fn expect_convergence(
        &mut self,
        expected: ExpectedLoad<'_>,
        expected_action: impl Fn(&Action) -> bool,
    ) -> (usize, BalanceSnapshot) {
        const MAX_ROUNDS: usize = 8;
        let mut completed = 0;
        let mut trace = Vec::new();
        loop {
            let (planned, balance) = self.plan();
            let decisions: Vec<_> =
                balance.iter().map(|(policy, report)| (policy.name(), report)).collect();
            if planned.is_empty() {
                match expected {
                    ExpectedLoad::NodeRequests(expected) => {
                        assert_eq!(
                            self.node_request_loads(),
                            expected,
                            "decisions={decisions:?}\n{}",
                            trace.join("\n"),
                        );
                    }
                    ExpectedLoad::GroupBytes(expected) => {
                        assert_eq!(
                            self.group_bytes(),
                            expected,
                            "decisions={decisions:?}\n{}",
                            trace.join("\n"),
                        );
                    }
                }
                return (completed, balance);
            }
            trace.push(format!(
                "requests={:?}, bytes={:?}, plans={planned:?}, decisions={decisions:?}",
                self.node_request_loads(),
                self.group_bytes(),
            ));
            assert!(
                trace.len() <= MAX_ROUNDS,
                "still planning after {MAX_ROUNDS} rounds\n{}",
                trace.join("\n"),
            );
            for action in planned {
                assert!(
                    expected_action(&action),
                    "unexpected action {action:?}\n{}",
                    trace.join("\n"),
                );
                self.complete(&action);
                completed += 1;
            }
        }
    }

    /// Actual read and write loads in node ID order.
    fn node_request_loads(&self) -> Vec<(u64, u64)> {
        let mut loads: BTreeMap<_, _> = self.nodes.iter().map(|node| (node.id, (0, 0))).collect();
        for group in self.groups.values() {
            let node = loads.get_mut(&group.leader.node_id).unwrap();
            for shard in &group.desc.shards {
                let load = self.loads[&shard.id];
                node.0 += load.read_units;
                node.1 += load.write_units;
            }
        }
        loads.into_values().collect()
    }

    fn group_bytes(&self) -> Vec<u64> {
        self.groups
            .values()
            .map(|group| group.desc.shards.iter().map(|shard| self.loads[&shard.id].bytes).sum())
            .collect()
    }
}

fn decision(balance: &BalanceSnapshot, dimension: BalanceDimension) -> &BalanceDecision {
    balance
        .iter()
        .find_map(|(policy, decision)| {
            matches!(policy, Policy::Placement(kind) if kind == dimension).then_some(decision)
        })
        .unwrap()
}
