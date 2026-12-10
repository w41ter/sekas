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

mod compound;
mod failures;
mod migration;
mod requests;
mod shards;

use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::RangeInclusive;
use std::time::Duration;

use sekas_api::server::v1::*;
use sekas_api::{apply_config_delta, apply_shard_delta};

use super::ClusterView;
use super::action::{Action, MoveReplica, MoveShard, TransferLeader};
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
    desc: GroupTopology,
    raft: ReplicaState,
    sample_second: u64,
    counters: BTreeMap<u64, (u64, u64)>,
}

struct Scenario {
    config: RootConfig,
    nodes: Vec<NodeDesc>,
    unavailable: HashSet<u64>,
    groups: BTreeMap<u64, Group>,
    loads: BTreeMap<u64, ShardLoad>,
    stats: ClusterStats,
    next_replica_id: u64,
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
            unavailable: HashSet::new(),
            groups: BTreeMap::new(),
            loads: BTreeMap::new(),
            stats,
            next_replica_id: 1,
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
                    id: self.allocate_replica_id(),
                    node_id,
                    role: ReplicaRole::Voter as i32,
                }
            })
            .collect();
        let voter = replicas.iter().find(|replica| replica.node_id == layout.leader).unwrap();
        let raft = ReplicaState {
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
        let desc = GroupTopology { id, epoch: 1, shards: shards, replicas, ..Default::default() };
        let previous = self
            .groups
            .insert(id, Group { desc, raft, sample_second: 0, counters: BTreeMap::new() });
        assert!(previous.is_none(), "duplicate group {id}");
    }

    fn add_load(&mut self, load: ShardLoad) -> u64 {
        let id = self.loads.len() as u64 + 1;
        assert!(self.loads.insert(id, load).is_none());
        id
    }

    fn allocate_replica_id(&mut self) -> u64 {
        let id = self.next_replica_id;
        self.next_replica_id += 1;
        id
    }

    fn observe_node_down(&mut self, node: u64) {
        assert!(self.nodes.iter().any(|desc| desc.id == node));
        self.unavailable.insert(node);
    }

    fn observe_node_up(&mut self, node: u64) {
        assert!(self.unavailable.remove(&node), "node {node} was already available");
    }

    /// Publish a Raft observation independently of the serving statistics.
    fn observe_raft(&mut self, group: u64, node: u64, term: u64, role: RaftRole) {
        let group = self.groups.get_mut(&group).unwrap();
        let replica = group.desc.replicas.iter().find(|replica| replica.node_id == node).unwrap();
        assert!(term >= group.raft.term);
        group.raft = ReplicaState {
            group_id: group.desc.id,
            replica_id: replica.id,
            node_id: node,
            term,
            role: role as i32,
            ..Default::default()
        };
    }

    fn set_group_writes(&mut self, group: u64, units: u64) {
        let [shard] = self.groups[&group].desc.shards.as_slice() else {
            panic!("expected group {group} to have one shard");
        };
        self.loads.get_mut(&shard.id).unwrap().write_units = units;
    }

    fn set_shard_traffic(&mut self, shards: &[u64], read_units: u64, write_units: u64) {
        for id in shards {
            let load = self.loads.get_mut(id).unwrap();
            load.read_units = read_units;
            load.write_units = write_units;
        }
    }

    fn import_bytes(&mut self, shards: &[u64], bytes_per_shard: u64) {
        for id in shards {
            self.loads.get_mut(id).unwrap().bytes += bytes_per_shard;
        }
    }

    fn with_all_reports(mut self) -> Self {
        self.report_all();
        self.report_all();
        self
    }

    fn report_all(&mut self) {
        let groups: Vec<_> = self.groups.keys().copied().collect();
        for group in groups {
            self.report_once(group);
        }
    }

    fn report_group(&mut self, group: u64) {
        // Rates need a baseline and a later sample at the same term and epoch.
        self.report_once(group);
        self.report_once(group);
    }

    fn report_once(&mut self, group: u64) {
        let sample = self.sample_group(group);
        let node = self.groups[&group].raft.node_id;
        assert!(self.stats.handle_show_group_stats(&sample, node));
    }

    fn sample_group(&mut self, group: u64) -> GroupStats {
        let group = self.groups.get_mut(&group).unwrap();
        assert_eq!(group.raft.role(), RaftRole::Leader);
        // Add this second's workload to the counters so a falling rate still
        // produces a monotonic sample.
        group.sample_second += 1;
        GroupStats {
            group_id: group.desc.id,
            shard_count: group.desc.shards.len() as u64,
            sample: Some(GroupStatsSample {
                group_epoch: group.desc.epoch,
                replica_id: group.raft.replica_id,
                term: group.raft.term,
                elapsed_nanos: group.sample_second * 1_000_000_000,
                replication_progress: Some(LeaderReplicationProgress {
                    followers: group
                        .desc
                        .replicas
                        .iter()
                        .map(|replica| FollowerReplicationProgress {
                            replica_id: replica.id,
                            recent_active: true,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            shard_stats: group
                .desc
                .shards
                .iter()
                .map(|shard| {
                    let load = self.loads[&shard.id];
                    let (reads, writes) = group.counters.entry(shard.id).or_default();
                    *reads += load.read_units;
                    *writes += load.write_units;
                    ShardStats {
                        shard_id: shard.id,
                        table_id: shard.table_id,
                        range: shard.range.clone(),
                        shard_size: load.bytes,
                        traffic: Some(ShardTraffic {
                            read_units: Some(*reads),
                            write_units: Some(*writes),
                            ..Default::default()
                        }),
                    }
                })
                .collect(),
            ..Default::default()
        }
    }

    fn plan(&self) -> (Vec<Action>, BalanceSnapshot) {
        self.plan_with_in_flight(&[])
    }

    fn plan_with_in_flight(&self, in_flight: &[&Action]) -> (Vec<Action>, BalanceSnapshot) {
        let mut view = self.view();
        for &action in in_flight {
            view.track_placement(action.clone());
        }
        self.plan_view(view)
    }

    fn view(&self) -> ClusterView {
        ClusterView::new(
            self.nodes.clone(),
            self.groups.values().map(|group| group.desc.clone().into()).collect(),
            self.groups.values().map(|group| group.raft).collect(),
            self.nodes
                .iter()
                .map(|node| node.id)
                .filter(|id| !self.unavailable.contains(id))
                .collect(),
            &self.stats,
            Duration::from_secs(self.config.liveness_threshold_sec),
        )
    }

    fn plan_view(&self, mut view: ClusterView) -> (Vec<Action>, BalanceSnapshot) {
        let (plans, balance) = futures::executor::block_on(plan_actions(
            &self.config,
            &self.stats,
            &mut view,
            &self.config.balance,
        ));
        let actions = plans
            .into_iter()
            .map(|plan| match plan {
                Plan::Placement(job) => job.action.expect("placement job must contain an action"),
                Plan::CreateGroup => panic!("unexpected group creation"),
                Plan::FinishNodeMaintenance(node) => panic!("unexpected drain of node {}", node.id),
            })
            .collect();
        (actions, balance)
    }

    fn complete(&mut self, action: &Action) {
        match action {
            Action::TransferLeader(transfer) => self.transfer_leader(transfer),
            Action::MoveShard(movement) => self.move_shard(movement),
            Action::MoveReplica(movement) => self.move_replica(movement),
            _ => panic!("unsupported action in the scenario completion loop: {action:?}"),
        }
    }

    fn transfer_leader(&mut self, action: &TransferLeader) {
        let group = &self.groups[&action.group];
        assert_eq!(group.raft.replica_id, action.source);
        assert_eq!(group.raft.term, action.version.term);
        assert_eq!(group.desc.epoch, action.version.epoch);
        assert_ne!(action.source, action.target);
        let voter = group.desc.replicas.iter().find(|replica| replica.id == action.target).unwrap();
        assert_eq!(voter.role(), ReplicaRole::Voter);
        assert!(!self.unavailable.contains(&voter.node_id));
        self.observe_raft(action.group, voter.node_id, action.version.term + 1, RaftRole::Leader);
        self.report_group(action.group);
    }

    fn move_shard(&mut self, action: &MoveShard) {
        let desc = &action.desc;
        let source = desc.src_group_id;
        let target = desc.dest_group_id;
        assert_ne!(source, target);
        assert_eq!(self.groups[&source].desc.epoch, desc.src_group_epoch);
        assert_eq!(self.groups[&target].desc.epoch, desc.dest_group_epoch);
        assert_eq!(self.groups[&target].raft.term, action.target_term);
        self.publish_shard_move(action, source);
        self.publish_shard_move(action, target);
    }

    fn move_replica(&mut self, action: &MoveReplica) {
        assert!(action.learner.is_none(), "expected a newly planned replica replacement");
        assert!(self.nodes.iter().any(|node| node.id == action.target_node));
        assert!(!self.unavailable.contains(&action.target_node));
        let incoming = self.allocate_replica_id();
        let group = self.groups.get_mut(&action.group).unwrap();
        assert_ne!(action.outgoing, group.raft.replica_id);
        assert!(group.desc.replicas.iter().all(|replica| replica.node_id != action.target_node));
        let outgoing = group.desc.replicas.iter_mut().find(|r| r.id == action.outgoing).unwrap();
        assert_eq!(outgoing.role(), ReplicaRole::Voter);
        // Publish the final voter configuration after the replacement has
        // caught up and committed. The existing leader stays in place.
        *outgoing = ReplicaDesc {
            id: incoming,
            node_id: action.target_node,
            role: ReplicaRole::Voter as i32,
        };
        group.desc.epoch = apply_config_delta(group.desc.epoch);
        self.report_group(action.group);
    }

    /// Publish one side so scenarios can observe a lagging catalog report.
    fn publish_shard_move(&mut self, action: &MoveShard, group_id: u64) {
        let desc = &action.desc;
        let shard = desc.get_shard_desc();
        let group = &mut self.groups.get_mut(&group_id).unwrap().desc;
        if group_id == desc.src_group_id {
            assert_eq!(group.shard(shard.id), Some(shard));
            group.drop_shard(shard.id);
        } else {
            assert_eq!(group_id, desc.dest_group_id);
            assert!(group.shard(shard.id).is_none());
            group.shards.push(shard.clone());
        }
        // The migration commit advances both groups from the newer epoch.
        let epoch = apply_shard_delta(desc.src_group_epoch.max(desc.dest_group_epoch));
        group.epoch = epoch;
        self.report_group(group_id);
    }

    /// Check actual loads after planning stops. Missing stats or blocked moves
    /// can also produce an empty plan.
    fn expect_convergence(
        &mut self,
        expected: ExpectedLoad<'_>,
        expected_action: impl Fn(&Action) -> bool,
    ) -> (usize, BalanceSnapshot) {
        self.expect_convergence_within(8, expected, expected_action)
    }

    fn expect_convergence_within(
        &mut self,
        max_rounds: usize,
        expected: ExpectedLoad<'_>,
        mut expected_action: impl FnMut(&Action) -> bool,
    ) -> (usize, BalanceSnapshot) {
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
                trace.len() <= max_rounds,
                "still planning after {max_rounds} rounds\n{}",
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
            assert_eq!(group.raft.role(), RaftRole::Leader);
            let node = loads.get_mut(&group.raft.node_id).unwrap();
            for shard in group.desc.shards.iter() {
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

    fn expect_unique_shard_ownership(&self) {
        let mut owned = HashSet::new();
        for group in self.groups.values() {
            for shard in group.desc.shards.iter() {
                assert!(owned.insert(shard.id), "shard {} has multiple owners", shard.id);
            }
        }
        assert_eq!(owned, self.loads.keys().copied().collect());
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
