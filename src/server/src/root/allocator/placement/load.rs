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

use sekas_api::server::v1::{
    GroupDesc, NodeResourceUsage, ReplicaDesc, ReplicaReplacement, ReplicaRole,
};

use super::PlacementAction;
use crate::constants::ROOT_GROUP_ID;
use crate::root::ClusterStats;
use crate::root::allocator::balance::{Axis, Change};
use crate::root::schedule::action::{MoveReplica, MoveShard, TransferLeader};
use crate::root::schedule::{Action, ClusterView};
use crate::root::stats::{RequestUnits, ShowSnapshot};
use crate::schedule::{ReplacementStep, replacement_step};
use crate::{BalanceConfig, BalanceDimension as Dimension, RootConfig};

pub(super) struct PlacementLoad<'a> {
    pub(super) view: &'a ClusterView,
    pub(super) config: &'a RootConfig,
    pub(super) groups: &'a [GroupDesc],
    resources: HashMap<u64, NodeResourceUsage>,
    resource_nodes: [HashMap<u64, u64>; Dimension::ALL.len()],
    pub(super) group_sizes: HashMap<u64, u64>,
    storage_sizes: HashMap<u64, u64>,
    serving_units: HashMap<u64, Option<f64>>,
    requests: RequestLoads,
    pub(super) overlapping_groups: HashSet<u64>,
}

#[derive(Default)]
pub(super) struct Changes {
    pub(super) placement: [Change; Dimension::ALL.len()],
    pub(super) requests: [Change; 2],
}

impl<'a> PlacementLoad<'a> {
    pub(super) fn new(
        view: &'a ClusterView,
        config: &'a RootConfig,
        options: &BalanceConfig,
        stats: &ClusterStats,
    ) -> Self {
        let groups = &view.groups[view.groups.partition_point(|group| group.id == ROOT_GROUP_ID)..];
        let snapshot = &view.samples;
        let resources = stats.node_resources(Duration::from_secs(config.liveness_threshold_sec));
        let resource_nodes = resource_representatives(&view.available, options, &resources);
        let ownership = ShardOwnership::observe(view, groups);
        let mut requests = RequestLoads::new(&view.available, ownership.moves_have_owner);
        let mut group_sizes = HashMap::with_capacity(groups.len());
        let mut storage_sizes = HashMap::<u64, u64>::new();
        let mut serving_units: HashMap<_, _> =
            view.available.iter().map(|&node| (node, Some(0.))).collect();

        for group in groups {
            let sample = snapshot.group(group);
            if let Some(size) = sample.bytes {
                group_sizes.insert(group.id, size);
            }
            // Storage can still estimate the known share when the total is unavailable.
            let stored = sample.bytes.unwrap_or_else(|| {
                group.shards.iter().fold(0_u64, |total, shard| {
                    total.saturating_add(snapshot.shard(shard.id).bytes.unwrap_or(0))
                })
            });
            for replica in &group.replicas {
                let total = storage_sizes.entry(replica.node_id).or_default();
                *total = total.saturating_add(stored);
            }

            let leader = snapshot.leader(group.id).map(|leader| leader.node_id);
            requests.record(view, group, leader, &ownership);
            if let Some(leader) = leader {
                if let Some(total) = serving_units.get_mut(&leader) {
                    let units = sample.rates.and_then(|rates| rates.request_units().total());
                    *total = total.zip(units).map(|(a, b)| a + b);
                }
            } else if !group.shards.is_empty() {
                for replica in &group.replicas {
                    if let Some(total) = serving_units.get_mut(&replica.node_id) {
                        *total = None;
                    }
                }
            }
        }
        Self {
            view,
            config,
            groups,
            resources,
            resource_nodes,
            group_sizes,
            storage_sizes,
            serving_units,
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
        let weights: HashMap<_, _> =
            self.view.available.iter().map(|&id| (id, options.request_weight(id))).collect();
        let observed = self.requests.observed.axis(kind, weights.clone()).thresholds();
        self.requests.projected.axis(kind, weights).with_observed_thresholds(observed)
    }

    pub(super) fn projected_requests_complete(&self) -> bool {
        self.requests.projected.complete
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
                    .groups
                    .iter()
                    .filter_map(|group| {
                        let units = self.view.samples.group(group).rates?.request_units();
                        Some((group.id, units.get(kind)?))
                    })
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
                let loads =
                    self.groups.iter().map(|group| (group.id, group.shards.len() as f64)).collect();
                (loads, self.groups.len(), 0.5, 0.)
            }
            Cpu | Memory | Disk => {
                let domains: HashSet<_> = self
                    .view
                    .available
                    .iter()
                    .map(|&node| self.resource_node(kind, node))
                    .collect();
                let loads = domains
                    .iter()
                    .filter_map(|&node| {
                        let usage = self.resources.get(&node)?;
                        let (used, capacity) = match kind {
                            Cpu => (usage.cpu_used?, usage.cpu_capacity),
                            Memory => (usage.memory_used as f64, usage.memory_capacity as f64),
                            Disk => (usage.disk_used as f64, usage.disk_capacity as f64),
                            _ => unreachable!(),
                        };
                        Some((node, percent(used, capacity)?))
                    })
                    .collect();
                (loads, domains.len(), 5., 0.)
            }
            LeaderCount | ReplicaCount => return self.node_count_axis(kind, options, pending),
        };
        let weights = (request_mode && kind == ShardCount)
            .then(|| loads.keys().map(|&group| (group, 1.)).collect());
        let ready = loads.len() == expected;
        let mut axis = Axis::new(kind, loads, ready, floor, relative, options.deadline(kind))
            .with_pending(pending);
        if let Some(weights) = weights {
            axis = axis.with_count_targets(weights);
        }
        if request_mode { axis.with_soft_balance(true) } else { axis }
    }

    fn node_count_axis(&self, kind: Dimension, options: &BalanceConfig, pending: &Change) -> Axis {
        let leaders = kind == Dimension::LeaderCount;
        let request_mode = self.config.enable_node_request_balance;
        let mut loads: HashMap<_, _> = self.view.available.iter().map(|&node| (node, 0.)).collect();
        let mut complete = true;
        for group in self.view.published_groups() {
            if leaders {
                if let Some(node) = self.leader_node(group.id) {
                    if let Some(count) = loads.get_mut(&node) {
                        *count += 1.;
                    }
                } else {
                    complete = false;
                }
            } else {
                for replica in &group.replicas {
                    if let Some(count) = loads.get_mut(&replica.node_id) {
                        *count += 1.;
                    }
                }
            }
        }
        let (floor, relative) = if leaders || request_mode { (0.5, 0.) } else { (2., 0.05) };
        let axis = Axis::new(kind, loads, complete, floor, relative, options.deadline(kind))
            .with_pending(pending);
        if !request_mode {
            return axis;
        }

        let disk_known =
            !leaders
                && self.view.available.iter().all(|id| {
                    self.resources.get(id).is_some_and(|sample| sample.disk_capacity > 0)
                });
        let weights = self
            .view
            .available
            .iter()
            .map(|&id| {
                let weight = if leaders {
                    options.request_weight(id)
                } else if disk_known {
                    self.resources[&id].disk_capacity as f64
                } else {
                    1.
                };
                (id, weight)
            })
            .collect();
        axis.with_count_targets(weights).with_soft_balance(complete)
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
        self.shard_moves_ready(group.id)
            && group.replicas.len() == self.config.replicas_per_group
            && group.replicas.iter().all(|r| {
                r.role == ReplicaRole::Voter as i32
                    && self.view.available.contains(&r.node_id)
                    && !self.view.copying_nodes.contains(&r.node_id)
            })
    }

    pub(super) fn leader_node(&self, group: u64) -> Option<u64> {
        Some(self.view.samples.leader(group)?.node_id)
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
            Action::MoveShard(action) => return self.remaining_shard_change(action),
            Action::MoveReplica(action) => return self.remaining_replica_change(action),
            Action::SplitShard(action) => {
                let group = self.view.group(action.group)?;
                if group.epoch != action.epoch
                    || group.shard(action.shard.id) != Some(&action.shard)
                {
                    return None;
                }
                (group.id, 1.)
            }
            Action::MergeShards(action) => {
                let group = self.view.group(action.group)?;
                if group.epoch != action.version.epoch
                    || self.view.samples.leader(group.id)?.term != action.version.term
                    || group.shard(action.left.id) != Some(&action.left)
                    || group.shard(action.right.id) != Some(&action.right)
                {
                    return None;
                }
                (group.id, -1.)
            }
        };
        let mut changes = Changes::default();
        changes.placement[ShardCount as usize].add(group, delta, 0.);
        Some(changes)
    }

    fn remaining_leader_change(&self, action: &TransferLeader) -> Option<Changes> {
        let group = self.view.group(action.group)?;
        let leader = self.view.samples.leader(action.group)?;
        if leader.replica_id != action.source
            || leader.term != action.version.term
            || group.epoch != action.version.epoch
        {
            return None;
        }
        let target = group
            .replicas
            .iter()
            .find(|replica| replica.id == action.target && replica.role() == ReplicaRole::Voter)?;
        if !self.view.available.contains(&target.node_id) {
            return None;
        }
        let units = group.shards.iter().fold(RequestUnits::ZERO, |total, shard| {
            total.add(planning_shard_units(&self.view.samples, group.id, shard.id))
        });
        Some(self.leader_changes(group, leader.node_id, target.node_id, units))
    }

    fn remaining_shard_change(&self, action: &MoveShard) -> Option<Changes> {
        let desc = &action.desc;
        let shard = desc.get_shard_desc();
        let source = self.view.group(desc.src_group_id)?;
        let target = self.view.group(desc.dest_group_id)?;
        let at_source = source.shard(shard.id) == Some(shard);
        let at_target = target.shard(shard.id) == Some(shard);

        match (at_source, at_target) {
            (false, true) => None,
            (false, false) => {
                // The old range disappeared before we saw it at the target.
                // Reserve an unknown incoming copy until the view catches up.
                let mut changes = Changes::default();
                self.storage_changes(
                    &mut changes,
                    [],
                    target.replicas.iter().map(|r| r.node_id),
                    None,
                );
                Some(changes)
            }
            (true, true) => Some(self.shard_cleanup(source, shard.id)),
            (true, false) => {
                if target.epoch != desc.dest_group_epoch
                    || self.view.samples.leader(target.id)?.term != action.target_term
                {
                    return None;
                }
                let units = planning_shard_units(&self.view.samples, source.id, shard.id);
                Some(self.shard_changes(source, target, shard.id, None, Some(units)))
            }
        }
    }

    fn shard_cleanup(&self, source: &GroupDesc, shard: u64) -> Changes {
        use Dimension::{ReadUnits, ShardCount, ShardSize, WriteUnits};

        // Once the destination owns the range, project only source cleanup.
        let mut changes = Changes::default();
        let sample = self.view.samples.shard(shard);
        let bytes = sample.bytes.map(|bytes| bytes as f64);
        let rates = sample.rates.map(|rates| rates.request_units()).unwrap_or_default();
        for (kind, amount) in [
            (ShardCount, Some(1.)),
            (ShardSize, bytes),
            (ReadUnits, rates.read),
            (WriteUnits, rates.write),
        ] {
            if let Some(amount) = amount {
                changes.placement[kind as usize].add(source.id, -amount, 0.);
            }
        }
        self.storage_changes(&mut changes, source.replicas.iter().map(|r| r.node_id), [], bytes);
        changes
    }

    fn remaining_replica_change(&self, action: &MoveReplica) -> Option<Changes> {
        let group = self.view.group(action.group)?;
        let source = group.replicas.iter().find(|r| r.id == action.outgoing)?;
        let target_active = self.view.available.contains(&action.target_node);
        let target = if let Some(learner) = action.learner {
            let intent = ReplicaReplacement {
                incoming_id: learner.id,
                outgoing_id: source.id,
                target_node: action.target_node,
                add_epoch: learner.epoch,
            };
            match replacement_step(group, intent, target_active).ok()? {
                ReplacementStep::AddLearner
                | ReplacementStep::CatchUpAndReplace
                | ReplacementStep::LeaveJoint => {}
                ReplacementStep::RemoveLearner(id) if id == source.id => {}
                _ => return None,
            }
            group.replicas.iter().find(|r| r.id == learner.id)
        } else {
            if !target_active {
                return None;
            }
            None
        };
        Some(self.replica_changes(group.id, source.node_id, action.target_node, target))
    }

    pub(super) fn changes(&self, action: &PlacementAction) -> Changes {
        match action {
            PlacementAction::Shard(movement) => {
                let source = self.view.group(movement.source_group).unwrap();
                let target = self.view.group(movement.target_group).unwrap();
                let requests = movement
                    .split_bytes
                    .is_none()
                    .then(|| self.view.samples.shard_request_units(source.id, movement.shard));
                self.shard_changes(source, target, movement.shard, movement.split_bytes, requests)
            }
            PlacementAction::Replica(movement) => self.replica_changes(
                movement.group,
                movement.source_node,
                movement.target_node,
                None,
            ),
            PlacementAction::Leader(transfer) => {
                let group = self.view.group(transfer.group).unwrap();
                let units = self.view.samples.group_request_units(group);
                self.leader_changes(group, transfer.src_node, transfer.target_node, units)
            }
        }
    }

    fn shard_changes(
        &self,
        source: &GroupDesc,
        target: &GroupDesc,
        shard: u64,
        split_bytes: Option<u64>,
        requests: Option<RequestUnits>,
    ) -> Changes {
        use Dimension::{ReadUnits, ShardCount, ShardSize, WriteUnits};

        let sample = self.view.samples.shard(shard);
        let bytes = split_bytes.or(sample.bytes).map(|size| size as f64);
        let scale = match (split_bytes, sample.bytes) {
            // Root rechecks the new piece's own samples before migrating it.
            (Some(piece), Some(whole)) => piece as f64 / whole as f64,
            _ => 1.,
        };
        let rates = sample.rates.map(|rates| rates.request_units()).unwrap_or_default();
        let read = rates.read.map(|rate| rate * scale);
        let write = rates.write.map(|rate| rate * scale);

        let mut changes = Changes::default();
        for (kind, amount) in
            [(ShardCount, Some(1.)), (ShardSize, bytes), (ReadUnits, read), (WriteUnits, write)]
        {
            changes.placement[kind as usize].transfer(source.id, target.id, amount);
        }
        if split_bytes.is_some() {
            // The source has an extra shard until a piece migrates.
            changes.placement[ShardCount as usize].add(source.id, 1., 1.);
        }
        self.storage_changes(
            &mut changes,
            source.replicas.iter().map(|r| r.node_id),
            target.replicas.iter().map(|r| r.node_id),
            bytes,
        );
        let source_node = self.leader_node(source.id);
        let target_node = self.leader_node(target.id);
        self.serving_change(
            &mut changes,
            source_node,
            target_node,
            read.zip(write).map(|(r, w)| r + w),
        );
        if let Some(requests) = requests {
            changes.requests = self.request_changes(source_node, target_node, requests);
        }
        changes
    }

    fn replica_changes(
        &self,
        group: u64,
        source: u64,
        target: u64,
        existing: Option<&ReplicaDesc>,
    ) -> Changes {
        let mut changes = Changes::default();
        let count = &mut changes.placement[Dimension::ReplicaCount as usize];
        count.add(source, -1., 0.);
        if existing.is_none() {
            count.add(target, 1., 0.);
        }
        let needs_copy = existing.is_none_or(|replica| replica.role() == ReplicaRole::Learner);
        self.storage_changes(
            &mut changes,
            [source],
            needs_copy.then_some(target),
            self.group_sizes.get(&group).map(|&bytes| bytes as f64),
        );
        changes
    }

    fn leader_changes(
        &self,
        group: &GroupDesc,
        source: u64,
        target: u64,
        requests: RequestUnits,
    ) -> Changes {
        let mut changes = Changes::default();
        changes.placement[Dimension::LeaderCount as usize].transfer(source, target, Some(1.));
        // Root leadership contributes to the count. Serving load covers user groups.
        if group.id != ROOT_GROUP_ID {
            let units = self
                .view
                .samples
                .group(group)
                .rates
                .and_then(|rates| rates.request_units().total());
            self.serving_change(&mut changes, Some(source), Some(target), units);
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
                let amount = units.get(kind);
                if let Some((source, target)) = source.zip(target) {
                    change.transfer(source, target, amount);
                } else {
                    change.unknown = amount != Some(0.);
                }
            }
        }
        changes
    }

    fn serving_change(
        &self,
        changes: &mut Changes,
        source: Option<u64>,
        target: Option<u64>,
        units: Option<f64>,
    ) {
        let change = &mut changes.placement[Dimension::Cpu as usize];
        let Some((source, target)) = source.zip(target) else {
            change.unknown = units != Some(0.);
            if let Some(target) = target.filter(|_| change.unknown) {
                change.mark_unknown_receiver(self.resource_node(Dimension::Cpu, target));
            }
            return;
        };
        let source_domain = self.resource_node(Dimension::Cpu, source);
        let target_domain = self.resource_node(Dimension::Cpu, target);
        if source_domain == target_domain || units == Some(0.) {
            return;
        }
        let projected = || {
            let units = units?;
            let total = self.serving_units.get(&source).copied().flatten()?.max(units);
            let src = self.resources.get(&source)?;
            let cores = src.process_cpu_used?.min(src.cpu_used?) * units / total;
            let src_capacity = self.resources.get(&source_domain)?.cpu_capacity;
            let dest_capacity = self.resources.get(&target_domain)?.cpu_capacity;
            Some((percent(cores, src_capacity)?, percent(cores, dest_capacity)?))
        };
        if let Some((release, receive)) = projected() {
            change.add(source_domain, -release, 0.);
            change.add(target_domain, receive, 0.);
        } else {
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
            changes.placement[Dimension::Disk as usize].unknown = true;
            changes.placement[Dimension::Memory as usize].unknown = true;
            for target in destinations {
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
            }
            let memory = resource.and_then(|usage| {
                let stored = (*self.storage_sizes.get(&source)? as f64).max(bytes);
                let resident = (usage.process_memory_used as f64).min(stored);
                let part = resident * bytes / stored;
                source_memory.push((source, part));
                incoming_memory = Some(incoming_memory.map_or(part, |known| known.max(part)));
                percent(part, self.resources.get(&memory_node)?.memory_capacity as f64)
            });
            if let Some(memory) = memory {
                changes.placement[Dimension::Memory as usize].add(memory_node, -memory, 0.);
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
        }
    }
}

struct ShardOwnership {
    // Source and destination both report the exact range during cleanup.
    admitted_moves: HashMap<u64, (u64, u64)>,
    overlapping: HashSet<u64>,
    ambiguous: HashSet<u64>,
    moves_have_owner: bool,
}

impl ShardOwnership {
    fn observe(view: &ClusterView, groups: &[GroupDesc]) -> Self {
        let mut moves_have_owner = true;
        let admitted_moves: HashMap<_, _> = view
            .placements
            .iter()
            .filter_map(|action| {
                let Action::MoveShard(action) = action else { return None };
                let desc = &action.desc;
                let shard = desc.get_shard_desc();
                let source = view.group(desc.src_group_id)?;
                let target = view.group(desc.dest_group_id)?;
                let at_source = source.shard(shard.id) == Some(shard);
                let at_target = target.shard(shard.id) == Some(shard);
                moves_have_owner &= at_source || at_target;
                (at_source && at_target).then_some((shard.id, (source.id, target.id)))
            })
            .collect();

        let mut overlapping = HashSet::new();
        let mut ambiguous = HashSet::new();
        let mut seen = HashMap::new();
        for group in groups {
            for shard in &group.shards {
                if let Some(previous) = seen.insert(shard.id, group.id) {
                    let pair = (previous, group.id);
                    overlapping.extend([pair.0, pair.1]);
                    if !admitted_moves.get(&shard.id).is_some_and(|&(source, target)| {
                        pair == (source, target) || pair == (target, source)
                    }) {
                        ambiguous.extend([pair.0, pair.1]);
                    }
                }
            }
        }
        Self { admitted_moves, overlapping, ambiguous, moves_have_owner }
    }
}

#[derive(Clone)]
struct RequestLoad {
    by_node: HashMap<u64, RequestUnits>,
    complete: bool,
}

impl RequestLoad {
    fn mark_unknown(&mut self, node: Option<u64>) {
        self.complete = false;
        if let Some(total) = node.and_then(|node| self.by_node.get_mut(&node)) {
            *total = RequestUnits::default();
        }
    }

    fn axis(&self, kind: Dimension, weights: HashMap<u64, f64>) -> Axis {
        let totals: HashMap<_, _> = self
            .by_node
            .iter()
            .filter_map(|(&node, &units)| Some((node, units.get(kind)?)))
            .collect();
        let ready = self.complete && totals.len() == weights.len();
        Axis::requests(kind, totals, weights, ready)
    }
}

struct RequestLoads {
    observed: RequestLoad,
    // Count each admitted range once before applying the jobs' remaining deltas.
    projected: RequestLoad,
}

impl RequestLoads {
    fn new(nodes: &HashSet<u64>, moves_have_owner: bool) -> Self {
        let observed = RequestLoad {
            by_node: nodes.iter().map(|&node| (node, RequestUnits::ZERO)).collect(),
            complete: true,
        };
        let projected = RequestLoad { complete: moves_have_owner, ..observed.clone() };
        Self { observed, projected }
    }

    fn record(
        &mut self,
        view: &ClusterView,
        group: &GroupDesc,
        leader: Option<u64>,
        ownership: &ShardOwnership,
    ) {
        if ownership.overlapping.contains(&group.id) {
            self.observed.mark_unknown(leader);
        }
        if ownership.ambiguous.contains(&group.id) {
            self.projected.mark_unknown(leader);
        }
        if view.unpublished.contains(&group.id) {
            return;
        }

        let Some(leader) = leader else {
            if !group.shards.is_empty() {
                for replica in &group.replicas {
                    self.observed.mark_unknown(Some(replica.node_id));
                    self.projected.mark_unknown(Some(replica.node_id));
                }
            }
            return;
        };
        let current = view.samples.group_request_units(group);
        let Some(total) = self.observed.by_node.get_mut(&leader) else {
            self.observed.complete &= group.shards.is_empty();
            self.projected.complete &= group.shards.is_empty();
            return;
        };
        *total = total.add(current);

        let projected = if view.busy.contains(&group.id) {
            // Once the destination publishes the range, count its load there.
            group
                .shards
                .iter()
                .filter(|shard| {
                    !ownership
                        .admitted_moves
                        .get(&shard.id)
                        .is_some_and(|&(source, _)| source == group.id)
                })
                .fold(RequestUnits::ZERO, |total, shard| {
                    total.add(planning_shard_units(&view.samples, group.id, shard.id))
                })
        } else {
            current
        };
        let total = self.projected.by_node.get_mut(&leader).unwrap();
        *total = total.add(projected);
    }
}

fn resource_representatives(
    nodes: &HashSet<u64>,
    options: &BalanceConfig,
    resources: &HashMap<u64, NodeResourceUsage>,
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
            // Prefer a node which supplied a current report for the shared resource.
            let representative =
                *nodes.iter().min_by_key(|node| (!resources.contains_key(node), *node)).unwrap();
            representatives[kind as usize].extend(nodes.iter().map(|&node| (node, representative)));
        }
    }
    representatives
}

fn planning_shard_units(snapshot: &ShowSnapshot, group: u64, shard: u64) -> RequestUnits {
    snapshot.shard_request_units(group, shard).with_fallback(snapshot.recent_shard_requests(shard))
}

fn percent(amount: f64, capacity: f64) -> Option<f64> {
    (capacity > 0.).then(|| 100. * amount / capacity)
}
