// Copyright 2026-present The Sekas Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Observed load and the remaining effects of placements on that load.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use sekas_api::GroupMetadata;
use sekas_api::server::v1::{
    FollowerReplicationProgress, GroupDesc, NodeResourceUsage, ReplicaDesc, ReplicaReplacement,
    ReplicaRole,
};

use super::PlacementAction;
use crate::constants::ROOT_GROUP_ID;
use crate::root::ClusterStats;
use crate::root::allocator::balance::{Axis, Change};
use crate::root::schedule::action::{MoveMerge, MoveReplica, MoveShard, TransferLeader};
use crate::root::schedule::{Action, ClusterView};
use crate::root::stats::{RequestUnits, WORKER_BUSY_LIMIT_PERCENT};
use crate::schedule::{ReplacementStep, replacement_step};
use crate::{BalanceConfig, BalanceDimension as Dimension, RootConfig};

pub(super) struct PlacementLoad<'a> {
    pub(super) view: &'a ClusterView,
    pub(super) config: &'a RootConfig,
    pub(super) groups: &'a [GroupMetadata],
    resources: HashMap<u64, NodeResourceUsage>,
    observed_resources: HashMap<u64, NodeResourceUsage>,
    resource_nodes: [HashMap<u64, u64>; Dimension::ALL.len()],
    saturated_worker_nodes: HashSet<u64>,
    pub(super) root_reserve: Option<RootWorkerReserve>,
    pub(super) group_sizes: HashMap<u64, u64>,
    storage_sizes: HashMap<u64, u64>,
    group_requests: HashMap<u64, RequestUnits>,
    requests: RequestLoads,
    pub(super) overlapping_groups: HashSet<u64>,
}

#[derive(Clone, Copy)]
pub(super) struct RootWorkerReserve {
    pub(super) node: u64,
    fraction: f64,
    pub(super) pressured: bool,
}

impl RootWorkerReserve {
    fn busy_limit(self) -> f64 {
        (1. - self.fraction) * 100.
    }
}

#[derive(Default)]
pub(super) struct Changes {
    pub(super) placement: [Change; Dimension::ALL.len()],
    pub(super) requests: [Change; 2],
    processes: Option<ProcessChanges>,
}

#[derive(Default)]
struct ProcessChanges {
    cpu: Change,
    memory: Change,
}

impl<'a> PlacementLoad<'a> {
    pub(super) fn new(
        view: &'a ClusterView,
        config: &'a RootConfig,
        options: &BalanceConfig,
        stats: &ClusterStats,
    ) -> Self {
        let max_age = Duration::from_secs(config.liveness_threshold_sec);
        let observed_resources = stats.node_resources(max_age);
        let resources = stats.display_node_resources();
        let resource_nodes =
            resource_representatives(&view.available, options, &resources, &observed_resources);
        let root_reserve = view
            .root_leader
            .filter(|node| {
                options.root_worker_reserve_percent > 0. && view.available.contains(node)
            })
            .map(|node| {
                let mut reserve = RootWorkerReserve {
                    node,
                    fraction: options.root_worker_reserve_percent / 100.,
                    pressured: false,
                };
                reserve.pressured = stats
                    .sustained_worker_pressure(max_age, reserve.busy_limit())
                    .contains(&reserve.node);
                reserve
            });
        Self::with_resources(
            view,
            config,
            resources,
            observed_resources,
            resource_nodes,
            stats.saturated_worker_nodes(max_age),
            root_reserve,
        )
    }

    fn with_resources(
        view: &'a ClusterView,
        config: &'a RootConfig,
        resources: HashMap<u64, NodeResourceUsage>,
        observed_resources: HashMap<u64, NodeResourceUsage>,
        resource_nodes: [HashMap<u64, u64>; Dimension::ALL.len()],
        saturated_worker_nodes: HashSet<u64>,
        root_reserve: Option<RootWorkerReserve>,
    ) -> Self {
        let groups = view.data_groups();
        let snapshot = &view.samples;
        let ownership = ShardOwnership::observe(view, groups);
        let mut requests = RequestLoads::new(&view.available);
        let mut group_sizes = HashMap::with_capacity(groups.len());
        let mut storage_sizes = HashMap::<u64, u64>::new();
        let mut group_requests = HashMap::with_capacity(groups.len());

        for group in &view.groups {
            let sample = snapshot.group(group);
            // Memory attribution accounts for all storage on a node, including Root.
            let stored = sample.bytes.unwrap_or_else(|| {
                group.shards.values().fold(0_u64, |total, shard| {
                    total.saturating_add(snapshot.shard(shard.id).bytes.unwrap_or(0))
                })
            });
            for replica in &group.desc.replicas {
                let total = storage_sizes.entry(replica.node_id).or_default();
                *total = total.saturating_add(stored);
            }

            if group.desc.id == ROOT_GROUP_ID {
                continue;
            }
            if let Some(size) = sample.bytes {
                group_sizes.insert(group.desc.id, size);
            }

            let mut total = RequestUnits::ZERO;
            let mut owned = RequestUnits::ZERO;
            for shard in group.shards.values() {
                let units = snapshot.planning_shard_requests(group.desc.id, shard.id);
                total = total.add(units);
                if !ownership.admitted_sources.contains(&(group.desc.id, shard.id)) {
                    owned = owned.add(units);
                }
            }
            if !ownership.ambiguous.contains(&group.desc.id) {
                group_requests.insert(group.desc.id, total);
            }
            requests.record(view, group, owned, &ownership);
        }
        Self {
            view,
            config,
            groups,
            resources,
            observed_resources,
            resource_nodes,
            saturated_worker_nodes,
            root_reserve,
            group_sizes,
            storage_sizes,
            group_requests,
            requests,
            overlapping_groups: ownership.overlapping,
        }
    }

    pub(super) fn projected_group_sizes(&self, pending: &Changes) -> HashMap<u64, u64> {
        let size_changes = &pending.placement[Dimension::ShardSize as usize];
        self.group_sizes
            .iter()
            .map(|(&group, &bytes)| {
                (group, (bytes as f64 + size_changes.steady_delta(group)) as u64)
            })
            .collect()
    }

    pub(super) fn axes(
        &self,
        options: &BalanceConfig,
        pending: &Changes,
    ) -> (Vec<Axis>, Vec<Axis>) {
        let mut placement: Vec<_> = options
            .dimensions(self.config.enable_node_request_balance)
            .filter(|kind| kind.enabled(self.config))
            .map(|kind| self.axis(kind, options, &pending.placement[kind as usize]))
            .collect();
        if !self.config.enable_node_request_balance {
            return (placement, Vec::new());
        }
        // Evaluate Group traffic after node resources and before shard size.
        placement.sort_by_key(|axis| {
            if axis.kind.is_resource() {
                0
            } else if axis.kind.request_index().is_some() {
                1
            } else {
                2
            }
        });
        let requests = Dimension::REQUESTS
            .into_iter()
            .filter(|kind| kind.enabled(self.config))
            .map(|kind| {
                self.request_axis(kind, options)
                    .with_pending(&pending.requests[kind.request_index().unwrap()])
            })
            .collect();
        (placement, requests)
    }

    fn request_axis(&self, kind: Dimension, options: &BalanceConfig) -> Axis {
        let weights = self.request_weights(options);
        let observed = self.requests.observed.axis(kind, weights.clone()).observation();
        self.requests.projected.axis(kind, weights).with_observation(observed)
    }

    fn request_weights(&self, options: &BalanceConfig) -> HashMap<u64, f64> {
        self.view
            .available
            .iter()
            .map(|&node| {
                let capacity = self
                    .root_reserve
                    .filter(|root| root.node == node)
                    .map_or(1., |root| 1. - root.fraction);
                (node, options.request_weight(node) * capacity)
            })
            .collect()
    }

    #[cfg(test)]
    pub(super) fn observed_requests(&self) -> HashMap<u64, Option<f64>> {
        self.requests.observed.by_node.iter().map(|(&node, &units)| (node, units.total())).collect()
    }

    pub(super) fn resource_node(&self, kind: Dimension, node: u64) -> u64 {
        self.resource_nodes[kind as usize].get(&node).copied().unwrap_or(node)
    }

    fn axis(&self, kind: Dimension, options: &BalanceConfig, pending: &Change) -> Axis {
        use Dimension::*;

        let request_mode = self.config.enable_node_request_balance;
        let (loads, expected, floor, relative): (HashMap<_, _>, _, _, _) = match kind {
            ReadUnits | WriteUnits => {
                let loads = self
                    .group_requests
                    .iter()
                    .filter_map(|(&group, units)| Some((group, units.get(kind)?)))
                    .collect();
                (loads, self.groups.len(), 1., 0.1)
            }
            ShardSize => {
                let loads =
                    self.group_sizes.iter().map(|(&id, &bytes)| (id, bytes as f64)).collect();
                (
                    loads,
                    self.groups.len(),
                    self.config.shard_size_balance_tolerance_bytes as f64,
                    0.1,
                )
            }
            ShardCount => {
                let loads = self
                    .groups
                    .iter()
                    .map(|group| (group.desc.id, group.shards.len() as f64))
                    .collect();
                (loads, self.groups.len(), 0.5, 0.)
            }
            Cpu | Memory | Disk => {
                let (loads, expected) = self.resource_loads(kind, &self.resources);
                (loads, expected, 5., 0.)
            }
            LeaderCount | ReplicaCount => return self.node_count_axis(kind, options, pending),
        };
        let weights = (request_mode && kind == ShardCount)
            .then(|| loads.keys().map(|&group| (group, 1.)).collect());
        let complete = loads.len() == expected;
        let mut axis = Axis::new(kind, loads, complete, floor, relative, options.deadline(kind));
        if kind.is_resource() || kind.request_index().is_some() {
            let (observed, expected) = if kind.is_resource() {
                self.resource_loads(kind, &self.observed_resources)
            } else {
                let observed = self
                    .groups
                    .iter()
                    .filter_map(|group| {
                        Some((
                            group.desc.id,
                            self.view.samples.group_request_units(group).get(kind)?,
                        ))
                    })
                    .collect();
                (observed, self.groups.len())
            };
            let complete = observed.len() == expected;
            let observed =
                Axis::new(kind, observed, complete, floor, relative, options.deadline(kind));
            axis = axis.with_observation(observed.observation());
        }
        let axis = match weights {
            Some(weights) => axis.with_weighted_counts(pending, weights),
            None => axis.with_pending(pending),
        };
        if request_mode { axis.with_soft_balance(true) } else { axis }
    }

    fn resource_loads(
        &self,
        kind: Dimension,
        samples: &HashMap<u64, NodeResourceUsage>,
    ) -> (HashMap<u64, f64>, usize) {
        let domains: HashSet<_> =
            self.view.available.iter().map(|&node| self.resource_node(kind, node)).collect();
        let loads = domains
            .iter()
            .filter_map(|node| Some((*node, resource_percent(kind, samples.get(node)?)?)))
            .collect();
        (loads, domains.len())
    }

    fn node_count_axis(&self, kind: Dimension, options: &BalanceConfig, pending: &Change) -> Axis {
        let leaders = kind == Dimension::LeaderCount;
        let request_mode = self.config.enable_node_request_balance;
        let mut loads: HashMap<_, _> = self.view.available.iter().map(|&node| (node, 0.)).collect();
        let mut complete = true;
        let mut unknown_nodes = HashSet::new();
        for group in self.view.published_data_groups() {
            if leaders {
                if let Some(node) = self.view.leader(group.desc.id).map(|state| state.node_id) {
                    if let Some(count) = loads.get_mut(&node) {
                        *count += 1.;
                    }
                } else {
                    complete = false;
                    unknown_nodes.extend(possible_leaders(&group.desc, None));
                }
            } else {
                for replica in &group.desc.replicas {
                    if let Some(count) = loads.get_mut(&replica.node_id) {
                        *count += 1.;
                    }
                }
            }
        }
        loads.retain(|node, _| !unknown_nodes.contains(node));
        let (floor, relative) = if leaders || request_mode { (0.5, 0.) } else { (2., 0.05) };
        let axis = Axis::new(kind, loads, complete, floor, relative, options.deadline(kind));
        if !request_mode || !leaders {
            return axis.with_pending(pending);
        }

        axis.with_weighted_counts(pending, self.request_weights(options)).with_soft_balance(true)
    }

    pub(super) fn disk_copy_budget(&self, group: &GroupDesc, axis: &Axis) -> u64 {
        let mut copies = HashMap::<_, u64>::new();
        for replica in &group.replicas {
            *copies.entry(self.resource_node(Dimension::Disk, replica.node_id)).or_default() += 1;
        }
        copies
            .into_iter()
            .map(|(domain, copies)| {
                let Some((headroom, usage)) =
                    axis.copy_headroom(domain).zip(self.resources.get(&domain))
                else {
                    return 0;
                };
                (headroom * (usage.disk_capacity as f64 / 100.) / copies as f64) as u64
            })
            .min()
            .unwrap_or(0)
    }

    pub(super) fn disk_relief_pending(&self, domain: u64) -> bool {
        self.view.placements.iter().any(|action| {
            let (group, outgoing) = match action {
                Action::MoveShard(movement) if let Some(copy) = movement.copying() => {
                    (copy.src_group_id, None)
                }
                Action::SplitShard(split) => (split.group, None),
                Action::MoveReplica(movement) => (movement.group, Some(movement.outgoing)),
                _ => return false,
            };
            self.view.group(group).is_some_and(|group| {
                group.desc.replicas.iter().any(|replica| {
                    outgoing.is_none_or(|id| replica.id == id)
                        && self.resource_node(Dimension::Disk, replica.node_id) == domain
                })
            })
        })
    }

    pub(super) fn has_fresh_disk_usage(&self, node: u64) -> bool {
        self.observed_resources
            .get(&self.resource_node(Dimension::Disk, node))
            .is_some_and(|usage| usage.disk_capacity > 0)
    }

    pub(super) fn watermark(&self) -> u64 {
        let limit = self.config.group_size_limit;
        (limit - limit / 5).max(1)
    }

    pub(super) fn shard_move_budget(&self, target_bytes: u64) -> u64 {
        self.watermark().saturating_sub(target_bytes).min(self.config.move_shard_size_limit)
    }

    pub(super) fn group_available(&self, group: u64) -> bool {
        !self.overlapping_groups.contains(&group) && self.view.group_available(group)
    }

    pub(super) fn shard_moves_ready(&self, group: u64) -> bool {
        self.group_available(group) && self.view.migration_idle(group)
    }

    pub(super) fn can_split(&self, shard: u64) -> bool {
        self.config.enable_auto_shard_split && !self.view.shard_on_cooldown(shard)
    }

    pub(super) fn receives_shards(&self, group: &GroupDesc) -> bool {
        self.has_available_voters(group)
            && group.replicas.iter().all(|r| {
                !self.view.copying_nodes.contains(&r.node_id) && self.has_worker_headroom(r.node_id)
            })
    }

    pub(super) fn has_available_voters(&self, group: &GroupDesc) -> bool {
        self.shard_moves_ready(group.id)
            && group.replicas.len() == self.config.replicas_per_group
            && group.replicas.iter().all(|r| {
                r.role == ReplicaRole::Voter as i32 && self.view.available.contains(&r.node_id)
            })
    }

    pub(super) fn has_worker_headroom(&self, node: u64) -> bool {
        !self.saturated_worker_nodes.contains(&node)
            && self.root_reserve.filter(|root| root.node == node).is_none_or(|root| {
                self.worker_busy(node).is_none_or(|busy| busy < root.busy_limit())
            })
    }

    fn worker_busy(&self, node: u64) -> Option<f64> {
        Some(self.observed_resources.get(&node)?.workers?.average_busy_percent)
    }

    pub(super) fn has_fresh_worker_headroom(&self, node: u64) -> bool {
        self.worker_busy(node).is_some_and(|busy| busy < WORKER_BUSY_LIMIT_PERCENT)
            && self.has_worker_headroom(node)
    }

    pub(super) fn hosts_replica(&self, group: u64, node: u64) -> bool {
        self.view
            .group(group)
            .is_some_and(|group| group.desc.replicas.iter().any(|replica| replica.node_id == node))
    }

    pub(super) fn root_relief_pending(&self, root: u64) -> bool {
        self.view.placements.iter().any(|action| match action {
            Action::TransferLeader(action) => self.view.group(action.group).is_some_and(|group| {
                group
                    .desc
                    .replicas
                    .iter()
                    .any(|replica| replica.id == action.source && replica.node_id == root)
            }),
            Action::MoveShard(action) => self.hosts_replica(action.desc.src_group_id, root),
            Action::SplitShard(action) => self.hosts_replica(action.group, root),
            Action::MoveReplica(action) => self.view.group(action.group).is_some_and(|group| {
                group
                    .desc
                    .replicas
                    .iter()
                    .any(|replica| replica.id == action.outgoing && replica.node_id == root)
            }),
            Action::MergeShards(_) => false,
        })
    }

    pub(super) fn leader_node(&self, group: u64) -> Option<u64> {
        Some(self.view.samples.leader(group)?.node_id)
    }

    pub(super) fn group_requests(&self, group: u64) -> RequestUnits {
        self.group_requests.get(&group).copied().unwrap_or_default()
    }

    pub(super) fn pending_changes(&self) -> Changes {
        let mut pending = Changes::default();
        for action in &self.view.placements {
            let Some(change) = self.remaining_changes(action) else { continue };
            for (pending, change) in pending.placement.iter_mut().zip(change.placement) {
                pending.include_pending(change);
            }
            for (pending, change) in pending.requests.iter_mut().zip(change.requests) {
                pending.include_pending(change);
            }
        }
        pending
    }

    /// Project only the effects that are still missing from the observed
    /// topology.
    fn remaining_changes(&self, action: &Action) -> Option<Changes> {
        use Dimension::ShardCount;

        let (group, delta) = match action {
            Action::TransferLeader(action) => return self.remaining_leader_change(action),
            Action::MoveReplica(action) => return self.remaining_replica_change(action),
            Action::SplitShard(action) => {
                let group = self.view.group(action.group)?;
                if group.desc.epoch != action.epoch
                    || group.shard(action.shard.id) != Some(&action.shard)
                {
                    return None;
                }
                (group.desc.id, 1.)
            }
            Action::MoveShard(MoveShard {
                merge_phase: Some(MoveMerge::Merge(action)), ..
            })
            | Action::MergeShards(action) => {
                let group = self.view.group(action.group)?;
                if group.desc.epoch != action.version.epoch
                    || self.view.samples.leader(group.desc.id)?.term != action.version.term
                    || group.shard(action.left.id) != Some(&action.left)
                    || group.shard(action.right.id) != Some(&action.right)
                {
                    return None;
                }
                (group.desc.id, -1.)
            }
            Action::MoveShard(action) => return self.remaining_shard_change(action),
        };
        if group == ROOT_GROUP_ID {
            return None;
        }
        let mut changes = Changes::default();
        changes.placement[ShardCount as usize].add(group, delta, 0.);
        Some(changes)
    }

    fn remaining_leader_change(&self, action: &TransferLeader) -> Option<Changes> {
        let group = self.view.group(action.group)?;
        let leader = self.view.leader(action.group)?;
        if leader.replica_id != action.source
            || leader.term != action.version.term
            || group.desc.epoch != action.version.epoch
        {
            return None;
        }
        let target =
            group.desc.replicas.iter().find(|replica| {
                replica.id == action.target && replica.role() == ReplicaRole::Voter
            })?;
        if !self.view.available.contains(&target.node_id) {
            return None;
        }
        let units = self.group_requests(group.desc.id);
        Some(self.leader_changes(group, leader.node_id, target.node_id, units, Changes::default()))
    }

    fn remaining_shard_change(&self, action: &MoveShard) -> Option<Changes> {
        let desc = action.copying()?;
        let shard = desc.get_shard_desc();
        let source = self.view.group(desc.src_group_id)?;
        let target = self.view.group(desc.dest_group_id)?;
        let at_source = source.shard(shard.id).is_some_and(|owned| owned.same_partition(shard));
        let at_target = target.shard(shard.id).is_some_and(|owned| owned.same_partition(shard));

        match (at_source, at_target) {
            (false, true) => None,
            (false, false) => {
                // The old range disappeared before we saw it at the target.
                // Reserve an unknown incoming copy until the view catches up.
                let mut changes = Changes::default();
                self.storage_changes(
                    &mut changes,
                    [],
                    target.desc.replicas.iter().map(|r| r.node_id),
                    None,
                );
                Some(changes)
            }
            (true, true) => Some(self.shard_cleanup(source, shard.id)),
            (true, false) => {
                // A copy already started can outlive its admission term.
                // Keep the projection until the move becomes visible or the job finishes.
                let units = self.view.samples.planning_shard_requests(source.desc.id, shard.id);
                Some(self.shard_changes(source, target, shard.id, None, units, Changes::default()))
            }
        }
    }

    fn shard_cleanup(&self, source: &GroupMetadata, shard: u64) -> Changes {
        use Dimension::{ReadUnits, ShardCount, ShardSize, WriteUnits};

        // Once the destination owns the range, project only source cleanup.
        let mut changes = Changes::default();
        let sample = self.view.samples.shard(shard);
        let bytes = sample.bytes.map(|bytes| bytes as f64);
        if source.desc.id != ROOT_GROUP_ID {
            let rates = self.view.samples.planning_shard_requests(source.desc.id, shard);
            for (kind, amount) in [
                (ShardCount, Some(1.)),
                (ShardSize, bytes),
                (ReadUnits, rates.read),
                (WriteUnits, rates.write),
            ] {
                changes.placement[kind as usize].transfer_between(
                    Some(source.desc.id),
                    None,
                    amount,
                );
            }
        }
        self.storage_changes(
            &mut changes,
            source.desc.replicas.iter().map(|r| r.node_id),
            [],
            bytes,
        );
        changes
    }

    fn remaining_replica_change(&self, action: &MoveReplica) -> Option<Changes> {
        let group = self.view.group(action.group)?;
        let source = group.desc.replicas.iter().find(|r| r.id == action.outgoing)?;
        let target_active = self.view.available.contains(&action.target_node);
        let target = if let Some(learner) = action.learner {
            let intent = ReplicaReplacement {
                incoming_id: learner.id,
                outgoing_id: source.id,
                target_node: action.target_node,
                add_epoch: learner.epoch,
            };
            match replacement_step(&group.desc, intent, target_active).ok()? {
                ReplacementStep::AddLearner
                | ReplacementStep::CatchUpAndReplace
                | ReplacementStep::LeaveJoint => {}
                ReplacementStep::RemoveLearner(id) if id == source.id => {}
                _ => return None,
            }
            group.desc.replicas.iter().find(|r| r.id == learner.id)
        } else {
            if !target_active {
                return None;
            }
            None
        };
        Some(self.replica_changes(
            group.desc.id,
            source.node_id,
            action.target_node,
            target,
            Changes::default(),
        ))
    }

    pub(super) fn changes(&self, action: &PlacementAction) -> Changes {
        self.changes_for(action, Changes::default())
    }

    pub(super) fn completion_changes(&self, action: &PlacementAction) -> Changes {
        self.changes_for(
            action,
            Changes { processes: Some(ProcessChanges::default()), ..Default::default() },
        )
    }

    fn changes_for(&self, action: &PlacementAction, changes: Changes) -> Changes {
        match action {
            PlacementAction::Shard(movement) => {
                let source = self.view.group(movement.source_group).unwrap();
                let target = self.view.group(movement.target_group).unwrap();
                let units =
                    self.view.samples.planning_shard_requests(source.desc.id, movement.shard);
                self.shard_changes(
                    source,
                    target,
                    movement.shard,
                    movement.split_bytes,
                    units,
                    changes,
                )
            }
            PlacementAction::Replica(movement) => self.replica_changes(
                movement.group,
                movement.source_node,
                movement.target_node,
                None,
                changes,
            ),
            PlacementAction::Leader(transfer) => {
                let group = self.view.group(transfer.group).unwrap();
                let units = self.group_requests(group.desc.id);
                self.leader_changes(group, transfer.src_node, transfer.target_node, units, changes)
            }
        }
    }

    pub(super) fn completed_view(&self, action: PlacementAction) -> ClusterView {
        let mut view = self.view.clone();
        match action {
            PlacementAction::Shard(movement) => {
                let from = self.view.group(movement.source_group).unwrap();
                if let Some(piece_bytes) = movement.split_bytes {
                    // The job will split in place. Only a later planning round may move a piece.
                    let mut shard = from.shard(movement.shard).unwrap().clone();
                    shard.id = (0..=u64::MAX)
                        .rev()
                        .find(|&id| self.groups.iter().all(|group| group.shard(id).is_none()))
                        .unwrap();
                    shard.range = None;
                    view.samples.project_shard_split(
                        from.desc.id,
                        movement.shard,
                        shard.id,
                        piece_bytes,
                    );
                    view.group_mut(from.desc.id).unwrap().insert_shard(shard);
                } else {
                    let to = self.view.group(movement.target_group).unwrap();
                    let shard = from.shard(movement.shard).unwrap().clone();
                    view.samples.project_shard_move(shard.id, from, to);
                    view.group_mut(from.desc.id).unwrap().shards.remove(&shard.id);
                    view.group_mut(to.desc.id).unwrap().insert_shard(shard);
                }
            }
            PlacementAction::Leader(transfer) => {
                let leader = view.samples.leaders.get_mut(&transfer.group).unwrap();
                leader.node_id = transfer.target_node;
                leader.replica_id = transfer.target_replica;
                if let Some(progress) = view.samples.replication_progress.get_mut(&transfer.group) {
                    progress.followers.retain(|r| r.replica_id != transfer.target_replica);
                    progress.followers.push(FollowerReplicationProgress {
                        replica_id: transfer.src_replica,
                        matched: progress.last_index,
                        recent_active: true,
                        ..Default::default()
                    });
                }
            }
            PlacementAction::Replica(movement) => {
                let group = view.group_mut(movement.group).unwrap();
                let replica = group
                    .desc
                    .replicas
                    .iter_mut()
                    .find(|r| r.id == movement.source_replica)
                    .unwrap();
                // The id is only used inside this view. Keep the existing follower progress.
                replica.node_id = movement.target_node;
                view.occupied.remove(&(movement.group, movement.source_node));
                view.occupied.insert((movement.group, movement.target_node));
            }
        }
        view
    }

    pub(super) fn after<'b>(
        &'b self,
        view: &'b ClusterView,
        action: PlacementAction,
        changes: &Changes,
    ) -> PlacementLoad<'b> {
        let mut resources = self.resources.clone();
        if action.split_bytes().is_none() {
            let processes = changes.processes.as_ref().unwrap();
            for (&node, usage) in &mut resources {
                let project = |kind, used, capacity| {
                    let domain = self.resource_node(kind, node);
                    let before = percent(used, capacity)?;
                    changes.placement[kind as usize]
                        .completed_load(domain, before)
                        .map(|after| after * capacity / 100.)
                };
                usage.process_cpu_used = usage
                    .process_cpu_used
                    .and_then(|used| processes.cpu.completed_load(node, used));
                usage.cpu_used = usage
                    .cpu_used
                    .and_then(|used| project(Dimension::Cpu, used, usage.cpu_capacity));
                if let Some(used) = project(
                    Dimension::Memory,
                    usage.memory_used as f64,
                    usage.memory_capacity as f64,
                ) && let Some(process_used) =
                    processes.memory.completed_load(node, usage.process_memory_used as f64)
                {
                    usage.memory_used = used.round() as u64;
                    usage.process_memory_used = process_used.round() as u64;
                } else {
                    usage.memory_capacity = 0;
                }
                if let Some(used) =
                    project(Dimension::Disk, usage.disk_used as f64, usage.disk_capacity as f64)
                {
                    usage.disk_used = used.round() as u64;
                } else {
                    usage.disk_capacity = 0;
                }
            }
        }
        PlacementLoad::with_resources(
            view,
            self.config,
            resources,
            self.observed_resources.clone(),
            self.resource_nodes.clone(),
            self.saturated_worker_nodes.clone(),
            self.root_reserve,
        )
    }

    fn shard_changes(
        &self,
        source: &GroupMetadata,
        target: &GroupMetadata,
        shard: u64,
        split_bytes: Option<u64>,
        units: RequestUnits,
        mut changes: Changes,
    ) -> Changes {
        use Dimension::{ReadUnits, ShardCount, ShardSize, WriteUnits};

        let sample = self.view.samples.shard(shard);
        let bytes = split_bytes.or(sample.bytes).map(|size| size as f64);
        let scale = match (split_bytes, sample.bytes) {
            // Root rechecks the new piece's own samples before migrating it.
            (Some(piece), Some(whole)) => piece as f64 / whole as f64,
            _ => 1.,
        };
        let read = units.read.map(|rate| rate * scale);
        let write = units.write.map(|rate| rate * scale);

        let source_group = (source.desc.id != ROOT_GROUP_ID).then_some(source.desc.id);
        let target_group = (target.desc.id != ROOT_GROUP_ID).then_some(target.desc.id);
        for (kind, amount) in
            [(ShardCount, Some(1.)), (ShardSize, bytes), (ReadUnits, read), (WriteUnits, write)]
        {
            changes.placement[kind as usize].transfer_between(source_group, target_group, amount);
        }
        if split_bytes.is_some()
            && let Some(source) = source_group
        {
            // The source has an extra shard until a piece migrates.
            changes.placement[ShardCount as usize].add(source, 1., 1.);
        }
        self.storage_changes(
            &mut changes,
            source.desc.replicas.iter().map(|r| r.node_id),
            target.desc.replicas.iter().map(|r| r.node_id),
            bytes,
        );
        let source_node = self.view.leader(source.desc.id).map(|leader| leader.node_id);
        let target_node = self.view.leader(target.desc.id).map(|leader| leader.node_id);
        let serving_units = read.zip(write).map(|(r, w)| r + w);
        if let Some((from, to)) = source_node.zip(target_node) {
            self.serving_change(&mut changes, from, to, serving_units);
            if split_bytes.is_none() {
                changes.requests = self.request_changes(
                    source_group.map(|_| from),
                    target_group.map(|_| to),
                    units,
                );
            }
        } else {
            let source_nodes = possible_leaders(&source.desc, source_node);
            let target_nodes = possible_leaders(&target.desc, target_node);
            if serving_units != Some(0.) {
                let cpu = &mut changes.placement[Dimension::Cpu as usize];
                for node in source_nodes.clone() {
                    cpu.mark_unknown_source(self.resource_node(Dimension::Cpu, node));
                }
                for node in target_nodes.clone() {
                    cpu.mark_unknown_receiver(self.resource_node(Dimension::Cpu, node));
                }
            }
            if self.config.enable_node_request_balance && split_bytes.is_none() {
                for (change, kind) in changes.requests.iter_mut().zip(Dimension::REQUESTS) {
                    if units.get(kind) != Some(0.) {
                        for node in source_nodes.clone().filter(|_| source_group.is_some()) {
                            change.mark_unknown_source(node);
                        }
                        for node in target_nodes.clone().filter(|_| target_group.is_some()) {
                            change.mark_unknown_receiver(node);
                        }
                    }
                }
            }
        }
        changes
    }

    fn replica_changes(
        &self,
        group: u64,
        source: u64,
        target: u64,
        existing: Option<&ReplicaDesc>,
        mut changes: Changes,
    ) -> Changes {
        let bytes = if group == ROOT_GROUP_ID {
            self.view.group(group).and_then(|group| self.view.samples.group(group).bytes)
        } else {
            let count = &mut changes.placement[Dimension::ReplicaCount as usize];
            count.add(source, -1., 0.);
            if existing.is_none() {
                count.add(target, 1., 0.);
            }
            self.group_sizes.get(&group).copied()
        };
        let needs_copy = existing.is_none_or(|replica| replica.role() == ReplicaRole::Learner);
        self.storage_changes(
            &mut changes,
            [source],
            needs_copy.then_some(target),
            bytes.map(|bytes| bytes as f64),
        );
        changes
    }

    fn leader_changes(
        &self,
        group: &GroupMetadata,
        source: u64,
        target: u64,
        requests: RequestUnits,
        mut changes: Changes,
    ) -> Changes {
        if group.desc.id != ROOT_GROUP_ID {
            changes.placement[Dimension::LeaderCount as usize].transfer(source, target, Some(1.));
            self.serving_change(&mut changes, source, target, requests.total());
            changes.requests = self.request_changes(Some(source), Some(target), requests);
        }
        changes
    }

    pub(super) fn request_changes(
        &self,
        source: Option<u64>,
        target: Option<u64>,
        units: RequestUnits,
    ) -> [Change; 2] {
        let mut changes: [Change; 2] = Default::default();
        if self.config.enable_node_request_balance {
            for (change, kind) in changes.iter_mut().zip(Dimension::REQUESTS) {
                change.transfer_between(source, target, units.get(kind));
            }
        }
        changes
    }

    fn serving_change(&self, changes: &mut Changes, source: u64, target: u64, units: Option<f64>) {
        let source_domain = self.resource_node(Dimension::Cpu, source);
        let target_domain = self.resource_node(Dimension::Cpu, target);
        let shared_domain = source_domain == target_domain;
        if source == target || units == Some(0.) || shared_domain && changes.processes.is_none() {
            return;
        }
        let cores = (|| {
            let units = units?;
            let total = self.requests.projected.by_node.get(&source)?.total()?.max(units);
            let src = self.resources.get(&source)?;
            Some(src.process_cpu_used?.min(src.cpu_used?) * units / total)
        })();
        if let Some(processes) = &mut changes.processes {
            processes.cpu.transfer(source, target, cores);
        }
        if shared_domain {
            return;
        }
        let change = &mut changes.placement[Dimension::Cpu as usize];
        let projected = || {
            let cores = cores?;
            let src_capacity = self.resources.get(&source_domain)?.cpu_capacity;
            let dest_capacity = self.resources.get(&target_domain)?.cpu_capacity;
            Some((percent(cores, src_capacity)?, percent(cores, dest_capacity)?))
        };
        if let Some((release, receive)) = projected() {
            change.add(source_domain, -release, 0.);
            change.add(target_domain, receive, 0.);
        } else {
            change.mark_unknown_source(source_domain);
            change.mark_unknown_receiver(target_domain);
        }
    }

    fn storage_changes(
        &self,
        changes: &mut Changes,
        sources: impl IntoIterator<Item = u64>,
        destinations: impl IntoIterator<Item = u64>,
        bytes: Option<f64>,
    ) {
        let Some(bytes) = bytes else {
            for source in sources {
                if let Some(processes) = &mut changes.processes {
                    processes.memory.mark_unknown_source(source);
                }
                for kind in [Dimension::Disk, Dimension::Memory] {
                    changes.placement[kind as usize]
                        .mark_unknown_source(self.resource_node(kind, source));
                }
            }
            for target in destinations {
                if let Some(processes) = &mut changes.processes {
                    processes.memory.mark_unknown_receiver(target);
                }
                for kind in [Dimension::Disk, Dimension::Memory] {
                    changes.placement[kind as usize]
                        .mark_unknown_receiver(self.resource_node(kind, target));
                }
            }
            return;
        };
        if bytes == 0. {
            return;
        }

        // Shared process memory has no exact per-group accounting. Attribute
        // a bounded share of resident memory to each copy using stored bytes.
        let mut incoming_memory = None::<f64>;
        let mut source_memory = Vec::new();
        for source in sources {
            let resource = self.resources.get(&source);
            let disk_node = self.resource_node(Dimension::Disk, source);
            let memory_node = self.resource_node(Dimension::Memory, source);
            let disk = self
                .resources
                .get(&disk_node)
                .and_then(|usage| percent(bytes, usage.disk_capacity as f64));
            if let Some(disk) = disk {
                changes.placement[Dimension::Disk as usize].add(disk_node, -disk, 0.);
            } else {
                changes.placement[Dimension::Disk as usize].mark_unknown_source(disk_node);
            }
            let memory = resource.filter(|usage| usage.memory_capacity > 0).and_then(|usage| {
                let stored = (*self.storage_sizes.get(&source)? as f64).max(bytes);
                let resident = (usage.process_memory_used as f64).min(stored);
                let part = resident * bytes / stored;
                source_memory.push((source, part));
                incoming_memory = Some(incoming_memory.map_or(part, |known| known.max(part)));
                percent(part, self.resources.get(&memory_node)?.memory_capacity as f64)
            });
            if let Some(memory) = memory {
                changes.placement[Dimension::Memory as usize].add(memory_node, -memory, 0.);
            } else {
                changes.placement[Dimension::Memory as usize].mark_unknown_source(memory_node);
            }
            if let Some(processes) = &mut changes.processes {
                if let Some(&(_, part)) = source_memory.last().filter(|&&(node, _)| node == source)
                {
                    processes.memory.add(source, -part, 0.);
                } else {
                    processes.memory.mark_unknown_source(source);
                }
            }
        }
        for target in destinations {
            let disk_node = self.resource_node(Dimension::Disk, target);
            let memory_node = self.resource_node(Dimension::Memory, target);
            if let Some(disk) = self
                .resources
                .get(&disk_node)
                .and_then(|usage| percent(bytes, usage.disk_capacity as f64))
            {
                changes.placement[Dimension::Disk as usize].add(disk_node, disk, disk);
            } else {
                changes.placement[Dimension::Disk as usize].mark_unknown_receiver(disk_node);
            }
            let incoming = source_memory
                .iter()
                .find(|&&(node, _)| node == target)
                .map(|&(_, bytes)| bytes)
                .or(incoming_memory);
            if let Some(memory) = incoming
                .zip(self.resources.get(&memory_node))
                .and_then(|(part, usage)| percent(part, usage.memory_capacity as f64))
            {
                changes.placement[Dimension::Memory as usize].add(memory_node, memory, memory);
            } else {
                changes.placement[Dimension::Memory as usize].mark_unknown_receiver(memory_node);
            }
            if let Some(processes) = &mut changes.processes {
                if let Some(part) = incoming {
                    processes.memory.add(target, part, 0.);
                } else {
                    processes.memory.mark_unknown_receiver(target);
                }
            }
        }
    }
}

struct ShardOwnership {
    overlapping: HashSet<u64>,
    ambiguous: HashSet<u64>,
    // Exclude source traffic once the destination has published the same range.
    admitted_sources: HashSet<(u64, u64)>,
}

impl ShardOwnership {
    fn observe(view: &ClusterView, groups: &[GroupMetadata]) -> Self {
        let mut ambiguous = HashSet::new();
        let admitted_moves: HashMap<_, _> = view
            .placements
            .iter()
            .filter_map(|action| {
                let Action::MoveShard(action) = action else { return None };
                let desc = action.copying()?;
                let shard = desc.get_shard_desc();
                let source = view.group(desc.src_group_id)?;
                let target = view.group(desc.dest_group_id)?;
                let at_source =
                    source.shard(shard.id).is_some_and(|owned| owned.same_partition(shard));
                let at_target =
                    target.shard(shard.id).is_some_and(|owned| owned.same_partition(shard));
                if !at_source && !at_target {
                    ambiguous.extend([source.desc.id, target.desc.id]);
                }
                (at_source && at_target).then_some((shard.id, (source.desc.id, target.desc.id)))
            })
            .collect();

        let mut overlapping = HashSet::new();
        let mut seen = HashMap::new();
        for group in groups {
            for shard in group.shards.values() {
                if let Some(previous) = seen.insert(shard.id, group.desc.id) {
                    let pair = (previous, group.desc.id);
                    overlapping.extend([pair.0, pair.1]);
                    if !admitted_moves.get(&shard.id).is_some_and(|&(source, target)| {
                        pair == (source, target) || pair == (target, source)
                    }) {
                        ambiguous.extend([pair.0, pair.1]);
                    }
                }
            }
        }
        let admitted_sources =
            admitted_moves.into_iter().map(|(shard, (source, _))| (source, shard)).collect();
        Self { overlapping, ambiguous, admitted_sources }
    }
}

#[derive(Clone)]
struct RequestLoad {
    by_node: HashMap<u64, RequestUnits>,
    complete: bool,
}

impl RequestLoad {
    fn mark_unknown(&mut self, group: &GroupDesc, leader: Option<u64>) {
        self.complete = false;
        for node in possible_leaders(group, leader) {
            self.add(node, RequestUnits::default());
        }
    }

    fn add(&mut self, node: u64, units: RequestUnits) {
        if let Some(total) = self.by_node.get_mut(&node) {
            *total = total.add(units);
        } else {
            self.complete &= units.total() == Some(0.);
        }
    }

    fn axis(&self, kind: Dimension, weights: HashMap<u64, f64>) -> Axis {
        let totals: HashMap<_, _> = self
            .by_node
            .iter()
            .filter_map(|(&node, &units)| Some((node, units.get(kind)?)))
            .collect();
        let complete = self.complete && totals.len() == weights.len();
        Axis::requests(kind, totals, weights, complete)
    }
}

struct RequestLoads {
    observed: RequestLoad,
    // Count each admitted range once before applying the jobs' remaining deltas.
    projected: RequestLoad,
}

impl RequestLoads {
    fn new(nodes: &HashSet<u64>) -> Self {
        let observed = RequestLoad {
            by_node: nodes.iter().map(|&node| (node, RequestUnits::ZERO)).collect(),
            complete: true,
        };
        Self { projected: observed.clone(), observed }
    }

    fn record(
        &mut self,
        view: &ClusterView,
        group: &GroupMetadata,
        owned: RequestUnits,
        ownership: &ShardOwnership,
    ) {
        if view.unpublished.contains(&group.desc.id) {
            return;
        }
        let serving = view.samples.leader(group.desc.id).map(|leader| leader.node_id);
        let leader = view.leader(group.desc.id).map(|leader| leader.node_id);
        if ownership.overlapping.contains(&group.desc.id) {
            self.observed.mark_unknown(&group.desc, leader);
        } else if let Some(node) = serving {
            self.observed.add(node, view.samples.group_request_units(group));
        } else if !group.shards.is_empty() {
            self.observed.mark_unknown(&group.desc, leader);
        }
        if ownership.ambiguous.contains(&group.desc.id) {
            self.projected.mark_unknown(&group.desc, leader);
        } else if let Some(node) = leader {
            self.projected.add(node, owned);
        } else if owned.total() != Some(0.) {
            self.projected.mark_unknown(&group.desc, None);
        }
    }
}

fn resource_representatives(
    nodes: &HashSet<u64>,
    options: &BalanceConfig,
    resources: &HashMap<u64, NodeResourceUsage>,
    observed: &HashMap<u64, NodeResourceUsage>,
) -> [HashMap<u64, u64>; Dimension::ALL.len()] {
    let mut representatives = std::array::from_fn(|_| HashMap::new());
    for kind in [Dimension::Cpu, Dimension::Memory, Dimension::Disk] {
        let mut domains = HashMap::<&str, Vec<u64>>::new();
        for &node in nodes {
            let Some(domain) = options.resource_domains.get(&node.to_string()) else { continue };
            let name = match kind {
                Dimension::Cpu => &domain.cpu,
                Dimension::Memory => &domain.memory,
                Dimension::Disk => &domain.disk,
                _ => unreachable!(),
            };
            if let Some(name) = name {
                domains.entry(name).or_default().push(node);
            }
        }
        for nodes in domains.values() {
            // Pick a node which has reported this shared resource.
            let representative = *nodes
                .iter()
                .min_by_key(|node| {
                    let known = |samples: &HashMap<u64, NodeResourceUsage>| {
                        samples.get(node).and_then(|usage| resource_percent(kind, usage)).is_some()
                    };
                    (!known(observed), !known(resources), *node)
                })
                .unwrap();
            representatives[kind as usize].extend(nodes.iter().map(|&node| (node, representative)));
        }
    }
    representatives
}

fn possible_leaders(
    group: &GroupDesc,
    leader: Option<u64>,
) -> impl Iterator<Item = u64> + Clone + '_ {
    group
        .replicas
        .iter()
        .filter(|replica| replica.role() != ReplicaRole::Learner)
        .map(|replica| replica.node_id)
        .filter(move |&node| leader.is_none_or(|leader| node == leader))
}

fn resource_percent(kind: Dimension, usage: &NodeResourceUsage) -> Option<f64> {
    match kind {
        Dimension::Cpu => percent(usage.cpu_used?, usage.cpu_capacity),
        Dimension::Memory => percent(usage.memory_used as f64, usage.memory_capacity as f64),
        Dimension::Disk => percent(usage.disk_used as f64, usage.disk_capacity as f64),
        _ => unreachable!(),
    }
}

fn percent(amount: f64, capacity: f64) -> Option<f64> {
    (capacity > 0.).then(|| 100. * amount / capacity)
}

#[cfg(test)]
mod tests {
    use sekas_api::server::v1::{GroupStats, GroupStatsSample, NodeDesc, ShardStats};

    use super::*;

    #[test]
    fn pending_root_replica_move_projects_disk_without_changing_replica_counts() {
        let config = RootConfig::default();
        let stats = ClusterStats::default();
        let root = sekas_schema::system::root_group();
        let replica = root.replicas[0];
        let usage = NodeResourceUsage { disk_used: 200, disk_capacity: 1000, ..Default::default() };
        let target = replica.node_id + 1;
        for id in [replica.node_id, target] {
            stats.handle_node_resources(id, Some(usage));
        }
        stats.handle_show_group_stats(
            &GroupStats {
                group_id: root.id,
                shard_count: root.shards.len() as u64,
                sample: Some(GroupStatsSample {
                    group_epoch: root.epoch,
                    replica_id: replica.id,
                    term: 1,
                    ..Default::default()
                }),
                shard_stats: root
                    .shards
                    .iter()
                    .enumerate()
                    .map(|(index, shard)| ShardStats {
                        shard_id: shard.id,
                        table_id: shard.table_id,
                        shard_size: if index == 0 { 100 } else { 0 },
                        range: shard.range.clone(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
            replica.node_id,
        );
        let mut view = ClusterView::new(
            [replica.node_id, target].map(|id| NodeDesc { id, ..Default::default() }).to_vec(),
            vec![root.into()],
            vec![],
            HashSet::from([replica.node_id, target]),
            &stats,
            Duration::from_secs(1),
        );
        view.track_placement(Action::MoveReplica(MoveReplica {
            group: ROOT_GROUP_ID,
            outgoing: replica.id,
            target_node: target,
            ..Default::default()
        }));
        let load = PlacementLoad::new(&view, &config, &config.balance, &stats);
        let pending = load.pending_changes();
        assert!(!pending.placement[Dimension::ReplicaCount as usize].changes_steady_load());
        let disk = &pending.placement[Dimension::Disk as usize];
        assert_eq!(disk.steady_delta(replica.node_id), -10.);
        assert_eq!(disk.steady_delta(target), 10.);
    }
}
