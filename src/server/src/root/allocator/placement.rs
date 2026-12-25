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

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeSet, HashMap};

use sekas_api::GroupMetadata;
use sekas_api::server::v1::{ReplicaDesc, ReplicaRole, ShardDesc};

mod load;

use self::load::PlacementLoad;
use super::balance::{Axis, Change, Score};
use super::{
    BalanceDecision, BalanceObservation, ReallocateReplica, ReallocateShard, TransferLeader,
};
use crate::root::ClusterStats;
use crate::root::schedule::ClusterView;
use crate::root::stats::{RequestUnits, ShowSnapshot};
use crate::{BalanceConfig, BalanceDimension as Dimension, RootConfig};

const SHARD_CANDIDATES_PER_YIELD: usize = 64;

/// Pick one proposal for the current view. First relieve a breached group
/// size limit. Below the limit, urgent load relief and node balancing can take
/// precedence over creating headroom. Split a hot shard when its pieces could
/// rebalance node requests.
pub(in crate::root) async fn plan_round(
    view: &ClusterView,
    config: &RootConfig,
    options: &BalanceConfig,
    stats: &ClusterStats,
) -> PlacementPlan {
    use PlacementProposal::*;

    let planner = Placement::new(view, config, options, stats);
    let capacity = planner.relieve_capacity().await;
    let mut plan = planner.balance_load(true).await;
    if capacity.is_none()
        && plan.proposal.is_none()
        && let Some(choice) = planner.follower_fallback().await
    {
        if let Some((_, decision, _)) =
            plan.decisions.iter_mut().find(|(kind, _, _)| *kind == choice.dimension)
        {
            *decision = BalanceDecision::ActionNeeded(format!(
                "{}. {}",
                choice.action.detail(),
                choice.reason
            ));
        }
        plan.proposal = Some(Balance(choice));
    }
    plan.proposal = match (capacity, plan.proposal) {
        (Some(capacity), _) if capacity.over_limit => Some(ReduceCapacity(capacity.action)),
        (_, Some(Balance(choice))) if choice.priority == PlacementPriority::RootWorkerRelief => {
            Some(Balance(choice))
        }
        (_, Some(split @ SplitHotShard(_))) => Some(split),
        (Some(capacity), Some(Balance(choice)))
            if match capacity.action {
                CapacityAction::CreateGroup => {
                    choice.has_load_priority(config.enable_node_request_balance)
                }
                CapacityAction::Place(_) => {
                    choice.node_request
                        || planner
                            .axes
                            .iter()
                            .take_while(|axis| axis.kind != Dimension::ShardSize)
                            .any(|axis| axis.kind == choice.dimension)
                        || choice.dimension == Dimension::ShardSize
                            && choice.priority == PlacementPriority::LoadDeadline
                }
            } =>
        {
            Some(Balance(choice))
        }
        (Some(capacity), _) => Some(ReduceCapacity(capacity.action)),
        (_, proposal) => proposal,
    };
    plan
}

#[derive(Clone, Copy)]
pub(in crate::root) enum PlacementAction {
    Shard(ReallocateShard),
    Leader(TransferLeader),
    Replica(ReallocateReplica),
}

impl PlacementAction {
    fn split_bytes(&self) -> Option<u64> {
        match self {
            Self::Shard(action) => action.split_bytes,
            _ => None,
        }
    }

    fn detail(&self) -> String {
        match self {
            Self::Shard(move_shard) => format!(
                "move shard {} from g{} to g{}",
                move_shard.shard, move_shard.source_group, move_shard.target_group,
            ),
            Self::Leader(transfer) => format!(
                "transfer leader of group {} from n{} to n{}",
                transfer.group, transfer.src_node, transfer.target_node,
            ),
            Self::Replica(migration) => format!(
                "move replica {} of group {} from n{} to n{}",
                migration.source_replica,
                migration.group,
                migration.source_node,
                migration.target_node,
            ),
        }
    }

    fn tie_breaker(&self) -> (u8, u64, u64, u64) {
        match self {
            Self::Leader(a) => (0, a.group, a.src_node, a.target_node),
            Self::Shard(a) => (1, a.shard, a.source_group, a.target_group),
            Self::Replica(a) => (2, a.group, a.source_node, a.target_node),
        }
    }
}

pub(in crate::root) struct PlacementPlan {
    pub proposal: Option<PlacementProposal>,
    pub decisions: Vec<(Dimension, BalanceDecision, Option<BalanceObservation>)>,
    #[cfg(test)]
    pub requests: HashMap<u64, Option<f64>>,
}

pub(in crate::root) enum PlacementProposal {
    ReduceCapacity(CapacityAction),
    Balance(PlacementChoice),
    SplitHotShard(HotSplit),
}

#[derive(Clone, Copy)]
pub(in crate::root) struct HotSplit {
    pub group: u64,
    pub shard: u64,
    pub move_budget: u64,
    pub dimension: Dimension,
}

pub(in crate::root) struct PlacementChoice {
    pub dimension: Dimension,
    pub action: PlacementAction,
    pub priority: PlacementPriority,
    pub reason: String,
    pub node_request: bool,
}

impl PlacementChoice {
    fn has_load_priority(&self, node_requests: bool) -> bool {
        self.priority == PlacementPriority::LoadDeadline
            || node_requests && (self.node_request || self.dimension.is_resource())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::root) enum PlacementPriority {
    Imbalance,
    LoadDeadline,
    RootWorkerRelief,
}

struct CapacityChoice {
    action: CapacityAction,
    over_limit: bool,
}

struct CapacityMoves {
    best: Option<CapacityChoice>,
    fits_new_group: bool,
    fits_existing_group: bool,
}

pub(in crate::root) enum CapacityAction {
    CreateGroup,
    Place(ReallocateShard),
}

#[derive(Clone, Copy)]
struct ShardTarget {
    group: u64,
    bytes: u64,
    move_budget: u64,
    disk_copy_budget: u64,
}

#[derive(PartialEq, Eq, Hash)]
struct ShardMoveProbe {
    source: u64,
    target: u64,
    bytes: u64,
    read: Option<u64>,
    write: Option<u64>,
    can_split: bool,
}

impl ShardTarget {
    fn fit(
        &self,
        source_group: u64,
        shard: u64,
        bytes: u64,
        split_goal: Option<u64>,
    ) -> Option<ReallocateShard> {
        let amount = movable_bytes(bytes, self.move_budget, split_goal)?;
        Some(ReallocateShard {
            shard,
            source_group,
            target_group: self.group,
            split_bytes: (amount < bytes).then_some(amount),
        })
    }
}

pub(super) struct Placement<'a> {
    load: PlacementLoad<'a>,
    options: &'a BalanceConfig,
    stats: &'a ClusterStats,
    planned_group_sizes: HashMap<u64, u64>,
    locality: Locality,
    axes: Vec<Axis>,
    request_axes: Vec<Axis>,
    balanced_axes: [bool; Dimension::ALL.len()],
    balanced_requests: [bool; Dimension::REQUESTS.len()],
    shard_targets: Vec<ShardTarget>,
    root_relief_in_flight: bool,
}

#[derive(Clone, Copy)]
enum Balancer {
    NodeRequests,
    Placement(usize),
}

enum LoadSource {
    Group(u64),
    ReplicaNode(u64),
    ServingLeader { group: u64, node: u64 },
}

#[derive(Default)]
struct Locality {
    neighbors: HashMap<u64, Vec<Neighbor>>,
    hot: HashMap<u64, bool>,
}

struct Neighbor {
    shard: u64,
    group: u64,
    weight: i32,
}

impl Locality {
    fn new(groups: &[GroupMetadata], snapshot: &ShowSnapshot, cfg: &BalanceConfig) -> Self {
        let mut locality = Self::default();
        let mut ranges = HashMap::<u64, Vec<(&[u8], u64, u64)>>::new();
        for group in groups {
            for shard in group.shards.values() {
                if let Some(range) = &shard.range {
                    ranges.entry(shard.table_id).or_default().push((
                        &range.start,
                        shard.id,
                        group.desc.id,
                    ));
                }
                let Some(rates) = snapshot.shard(shard.id).rates else { continue };
                if let Some(hot) = rates.request_units().is_hot(cfg) {
                    locality.hot.insert(shard.id, hot);
                }
            }
        }
        for ranges in ranges.values_mut() {
            ranges.sort_unstable_by_key(|&(start, shard, _)| (start, shard));
            for (offset, &(_, shard, _)) in ranges.iter().enumerate() {
                let start = offset.saturating_sub(2);
                let end = (offset + 3).min(ranges.len());
                let neighbors = ranges[start..end]
                    .iter()
                    .enumerate()
                    .filter_map(|(index, &(_, neighbor, group))| {
                        let distance = (start + index).abs_diff(offset);
                        (distance != 0).then_some(Neighbor {
                            shard: neighbor,
                            group,
                            weight: 3 - distance as i32,
                        })
                    })
                    .collect();
                locality.neighbors.insert(shard, neighbors);
            }
        }
        locality
    }

    fn score(&self, movement: &ReallocateShard) -> i32 {
        let Some(&hot) = self.hot.get(&movement.shard) else { return 0 };
        self.neighbors
            .get(&movement.shard)
            .into_iter()
            .flatten()
            .filter(|neighbor| self.hot.get(&neighbor.shard) == Some(&hot))
            .map(|neighbor| {
                let joins = i32::from(neighbor.group == movement.target_group);
                let leaves = i32::from(neighbor.group == movement.source_group);
                let direction = if hot { -1 } else { 1 };
                direction * (joins - leaves) * neighbor.weight
            })
            .sum()
    }
}

struct RankedAction {
    action: PlacementAction,
    dimension: Dimension,
    score: Score,
    group_gain: f64,
    node_request: bool,
    locality: i32,
}

impl RankedAction {
    fn compare(&self, other: &Self) -> Ordering {
        let priority = |candidate: &Self| {
            (
                candidate.score.relief > 0.,
                candidate.node_request && matches!(candidate.action, PlacementAction::Leader(_)),
                candidate.action.split_bytes().is_none(),
            )
        };
        priority(self)
            .cmp(&priority(other))
            .then_with(|| self.score.relief.total_cmp(&other.score.relief))
            .then_with(|| {
                if self.node_request && other.node_request {
                    // Use Group load to break ties between comparable node gains.
                    (self.score.gain * 100.)
                        .floor()
                        .total_cmp(&(other.score.gain * 100.).floor())
                        .then_with(|| self.group_gain.total_cmp(&other.group_gain))
                } else {
                    Ordering::Equal
                }
            })
            .then_with(|| self.score.gain.total_cmp(&other.score.gain))
            .then(self.score.receives_below_low.cmp(&other.score.receives_below_low))
            .then(self.locality.cmp(&other.locality))
            .then_with(|| other.action.tie_breaker().cmp(&self.action.tie_breaker()))
    }

    fn choice(&self, request_mode: bool) -> PlacementChoice {
        let priority = if self.score.relief > 0. {
            PlacementPriority::LoadDeadline
        } else {
            PlacementPriority::Imbalance
        };
        let benefit = match priority {
            PlacementPriority::LoadDeadline => "reduces load above the configured deadline",
            _ => "reduces load imbalance",
        };
        let kind = self.dimension;
        let reason = if self.node_request && self.score.relief == 0. {
            format!("Reduces node {} imbalance", kind.name())
        } else if request_mode && kind.request_index().is_some() && self.score.relief == 0. {
            format!("Reduces Group {} imbalance within node tolerances", kind.name())
        } else {
            self.action.split_bytes().map_or_else(
                || format!("This move {benefit}"),
                |bytes| format!("Splitting and moving up to {bytes} B {benefit}"),
            )
        };
        PlacementChoice {
            dimension: kind,
            action: self.action,
            priority,
            reason,
            node_request: self.node_request,
        }
    }
}

impl<'a> Placement<'a> {
    pub(super) fn new(
        view: &'a ClusterView,
        config: &'a RootConfig,
        options: &'a BalanceConfig,
        stats: &'a ClusterStats,
    ) -> Self {
        let load = PlacementLoad::new(view, config, options, stats);
        let locality = Locality::new(load.groups, &view.samples, options);
        Self::from_load(load, options, stats, locality)
    }

    fn from_load(
        load: PlacementLoad<'a>,
        options: &'a BalanceConfig,
        stats: &'a ClusterStats,
        locality: Locality,
    ) -> Self {
        let pending = load.pending_changes();
        let planned_group_sizes = load.projected_group_sizes(&pending);
        let (axes, request_axes) = load.axes(options, &pending);
        let mut balanced_axes = [false; Dimension::ALL.len()];
        for axis in &axes {
            balanced_axes[axis.kind as usize] = axis.is_balanced();
        }
        let mut balanced_requests = [false; Dimension::REQUESTS.len()];
        for axis in &request_axes {
            balanced_requests[axis.kind.request_index().unwrap()] = axis.is_balanced();
        }
        let disk =
            axes.iter().find(|axis| axis.kind == Dimension::Disk && axis.deadline().is_some());
        let shard_targets = load
            .groups
            .iter()
            .filter(|group| load.receives_shards(&group.desc))
            .filter_map(|group| {
                let bytes = *planned_group_sizes.get(&group.desc.id)?;
                Some(ShardTarget {
                    group: group.desc.id,
                    bytes,
                    move_budget: load.shard_move_budget(bytes),
                    disk_copy_budget: disk
                        .map_or(u64::MAX, |axis| load.disk_copy_budget(&group.desc, axis)),
                })
            })
            .collect();
        let root_relief_in_flight = load
            .root_reserve
            .is_some_and(|root| root.pressured && load.root_relief_pending(root.node));
        Self {
            load,
            options,
            stats,
            planned_group_sizes,
            locality,
            axes,
            request_axes,
            balanced_axes,
            balanced_requests,
            shard_targets,
            root_relief_in_flight,
        }
    }

    async fn relieve_capacity(&self) -> Option<CapacityChoice> {
        let load = &self.load;
        let limit = load.config.group_size_limit;
        let over_limit = self.planned_group_sizes.values().any(|&size| size > limit);
        let new_group = || CapacityChoice { action: CapacityAction::CreateGroup, over_limit };
        let can_create = load.config.enable_group_balance
            && load.view.available.len() >= load.config.replicas_per_group;
        if can_create && self.needs_more_group_space() {
            return Some(new_group());
        }
        if !load.config.enable_shard_size_balance {
            return None;
        }

        let moves = self.find_capacity_moves().await;
        if let Some(best) = moves.best {
            return Some(best);
        }
        // Add space for a range that fits an empty group after existing, healthy
        // groups have been considered and no creation job is already in flight.
        (can_create
            && moves.fits_new_group
            && (!load.config.enable_node_request_balance
                || over_limit
                || !moves.fits_existing_group)
            && load.view.creating == 0
            && self.shard_targets.len() == load.groups.len())
        .then(new_group)
    }

    fn needs_more_group_space(&self) -> bool {
        let load = &self.load;
        let published = load.view.published_data_groups().count();
        let known: u128 = self
            .planned_group_sizes
            .iter()
            .filter(|(group, _)| {
                !load.overlapping_groups.contains(group) && !load.view.unpublished.contains(group)
            })
            .map(|(_, &size)| u128::from(size))
            .sum();
        known.div_ceil(u128::from(load.watermark()))
            > published.saturating_add(load.view.creating) as u128
    }

    async fn find_capacity_moves(&self) -> CapacityMoves {
        let load = &self.load;
        let high = load.watermark();
        let limit = load.config.group_size_limit;
        let mut best = None;
        let mut fits_new_group = false;
        let mut fits_existing_group = false;
        let empty_target_budget = load.shard_move_budget(0);
        let shard_size = self.axes.iter().position(|axis| axis.kind == Dimension::ShardSize);
        let mut examined = 0;
        for source in load.groups.iter().filter(|group| load.shard_moves_ready(group.desc.id)) {
            let Some(&source_size) =
                self.planned_group_sizes.get(&source.desc.id).filter(|&&size| size > high)
            else {
                continue;
            };
            let planning_watermark = source_size <= limit;
            for shard in user_shards(source) {
                let Some(bytes) = load.view.samples.shard(shard.id).bytes.filter(|&size| size != 0)
                else {
                    continue;
                };
                let split_goal = load.can_split(shard.id).then_some(source_size - high);
                fits_new_group |= movable_bytes(bytes, empty_target_budget, split_goal).is_some();
                for target in self.targets_for(source.desc.id) {
                    examined += 1;
                    if examined == SHARD_CANDIDATES_PER_YIELD {
                        sekas_runtime::yield_now().await;
                        examined = 0;
                    }
                    let Some(movement) = target.fit(source.desc.id, shard.id, bytes, split_goal)
                    else {
                        continue;
                    };
                    fits_existing_group = true;
                    let amount = movement.split_bytes.unwrap_or(bytes);
                    let action = PlacementAction::Shard(movement);
                    let changes = load.changes(&action);
                    if !self.admits_root_reserve(&changes.requests) {
                        continue;
                    }
                    if planning_watermark
                        && (self.waits_for_root_relief(action)
                            || !self.preserves_node_balance(&changes.requests))
                    {
                        continue;
                    }
                    let preserve_before = shard_size.filter(|_| planning_watermark);
                    if !self.admits_load(&changes.placement, preserve_before) {
                        continue;
                    }
                    let score = (
                        (source_size.saturating_sub(limit)).min(amount),
                        movement.split_bytes.is_none(),
                        (source_size - high).min(amount),
                        Reverse(amount),
                        Reverse(action.tie_breaker()),
                    );
                    if best.as_ref().is_none_or(|(previous, _)| score > *previous) {
                        best = Some((score, movement));
                    }
                }
            }
        }
        CapacityMoves {
            best: best.map(|(score, movement)| CapacityChoice {
                action: CapacityAction::Place(movement),
                over_limit: score.0 > 0,
            }),
            fits_new_group,
            fits_existing_group,
        }
    }

    pub(super) async fn balance_load(&self, allow_replacement: bool) -> PlacementPlan {
        let request_mode = self.load.config.enable_node_request_balance;
        let node_requests =
            self.request_axes.iter().any(Axis::has_balance_work).then_some(Balancer::NodeRequests);
        let placement = self
            .axes
            .iter()
            .enumerate()
            .filter(|(_, axis)| axis.has_balance_work())
            .map(|(index, _)| Balancer::Placement(index));
        let mut blocked = BTreeSet::new();
        let mut reactivated = BTreeSet::new();
        let mut selected = None;
        let mut choice = self.root_worker_relief(allow_replacement).await;
        let mut hot_split = None;
        for balancer in node_requests.into_iter().chain(placement) {
            if choice.is_some() {
                break;
            }
            choice = self
                .best_candidate(balancer, &mut blocked, &mut reactivated, allow_replacement)
                .await
                .map(|candidate| candidate.choice(request_mode));
            if choice.is_none() && matches!(balancer, Balancer::NodeRequests) {
                hot_split = self.hot_split().await;
            }
            if choice.is_some() || hot_split.is_some() {
                selected = Some(balancer);
                break;
            }
        }
        let decisions =
            self.decisions(choice.as_ref(), hot_split, selected, &blocked, &reactivated);
        let proposal = hot_split
            .map(PlacementProposal::SplitHotShard)
            .or_else(|| choice.map(PlacementProposal::Balance));
        PlacementPlan {
            proposal,
            decisions,
            #[cfg(test)]
            requests: self.load.observed_requests(),
        }
    }

    async fn follower_fallback(&self) -> Option<PlacementChoice> {
        let load = &self.load;
        // Wait for existing placement to settle before starting an expensive fallback.
        if !load.config.enable_replica_balance
            || !load.view.placements.is_empty()
            || load.view.creating != 0
            || !self.request_axes.iter().all(Axis::is_complete)
        {
            return None;
        }
        let axes = || self.request_axes.iter().chain(&self.axes);
        let needs_balance = |kind| {
            !matches!(
                kind,
                Dimension::LeaderCount | Dimension::ReplicaCount | Dimension::ShardCount
            ) && axes()
                .any(|axis| axis.kind == kind && axis.is_complete() && axis.has_balance_work())
        };
        let can_open_action = axes().any(|axis| needs_balance(axis.kind));
        let can_relieve_workers = load.config.enable_cpu_balance && load.has_saturated_workers();
        if !can_open_action && !can_relieve_workers {
            return None;
        }

        let mut replica_counts = HashMap::<_, usize>::new();
        let mut replicated_writes = HashMap::<_, Option<f64>>::new();
        for group in load.view.published_data_groups() {
            let write = load.group_requests(group.desc.id).write;
            for replica in &group.desc.replicas {
                *replica_counts.entry(replica.node_id).or_default() += 1;
                if replica.role() == ReplicaRole::Voter {
                    let total = replicated_writes.entry(replica.node_id).or_insert(Some(0.));
                    *total = total.zip(write).map(|(total, write)| total + write);
                }
            }
        }
        let writes_on = |node| replicated_writes.get(&node).copied().unwrap_or(Some(0.));

        let mut groups: Vec<_> = load
            .groups
            .iter()
            .filter(|group| load.has_available_voters(&group.desc))
            .filter_map(|group| Some((*load.group_sizes.get(&group.desc.id)?, group)))
            .collect();
        groups.sort_unstable_by_key(|(bytes, group)| (*bytes, group.desc.id));
        let mut direct = None;
        for (bytes, group) in groups {
            let Some(leader) = load.leader_node(group.desc.id) else { continue };
            let mut followers: Vec<_> =
                group.desc.replicas.iter().filter(|r| r.node_id != leader).collect();
            followers.sort_unstable_by_key(|replica| replica.node_id);
            let mut targets: Vec<_> = load
                .view
                .replica_targets(&group.desc)
                .filter(|&node| {
                    load.has_fresh_worker_headroom(node) && load.has_fresh_disk_usage(node)
                })
                .collect();
            targets.sort_unstable_by_key(|node| {
                (replica_counts.get(node).copied().unwrap_or(0), *node)
            });
            for target in targets {
                for replica in &followers {
                    let source = replica.node_id;
                    let action = PlacementAction::Replica(ReallocateReplica {
                        group: group.desc.id,
                        source_replica: replica.id,
                        source_node: source,
                        target_node: target,
                    });
                    let changes = load.completion_changes(&action);
                    if !self.admits_load(&changes.placement, Some(self.axes.len())) {
                        continue;
                    }
                    if can_open_action {
                        sekas_runtime::yield_now().await;
                        let view = load.completed_view(action);
                        let load = load.after(&view, action, &changes);
                        let after = Placement::from_load(
                            load,
                            self.options,
                            self.stats,
                            Locality::default(),
                        );
                        let opened = match after.balance_load(false).await.proposal {
                            Some(PlacementProposal::Balance(choice)) => Some((
                                choice.dimension,
                                choice.node_request,
                                choice.action.detail(),
                            )),
                            Some(PlacementProposal::SplitHotShard(split)) => Some((
                                split.dimension,
                                true,
                                format!("split hot shard {} in g{}", split.shard, split.group),
                            )),
                            _ => None,
                        };
                        if let Some((dimension, node_request, detail)) = opened
                            && needs_balance(dimension)
                        {
                            return Some(PlacementChoice {
                                dimension,
                                action,
                                priority: PlacementPriority::Imbalance,
                                reason: format!(
                                    "Enables {detail} after copying about {bytes} bytes"
                                ),
                                node_request,
                            });
                        }
                    }
                    if direct.is_none()
                        && can_relieve_workers
                        && load.worker_is_saturated(source)
                        && let (Some(write), Some(before_source), Some(before_target)) = (
                            load.group_requests(group.desc.id).write,
                            writes_on(source),
                            writes_on(target),
                        )
                        && write > 0.
                        && before_target + write < before_source
                    {
                        direct = Some(PlacementChoice {
                            dimension: Dimension::Cpu,
                            action,
                            priority: PlacementPriority::Imbalance,
                            reason: format!(
                                "Copies about {bytes} bytes to remove {write:.1} write units/s of replica work from n{source}"
                            ),
                            node_request: false,
                        });
                        if !can_open_action {
                            return direct;
                        }
                    }
                }
            }
        }
        direct
    }

    async fn root_worker_relief(&self, allow_replacement: bool) -> Option<PlacementChoice> {
        let load = &self.load;
        let root = load.root_reserve.filter(|root| root.pressured)?.node;
        if self.root_relief_in_flight {
            return None;
        }
        let available_receiver = |node| node != root && load.has_fresh_worker_headroom(node);
        let admitted = |action: PlacementAction, receiver| {
            if !available_receiver(receiver) {
                return false;
            }
            let changes = load.changes(&action);
            self.admits_load(&changes.placement, None)
                && self.request_axes.iter().all(|axis| {
                    axis.admits_increase(
                        receiver,
                        &changes.requests[axis.kind.request_index().unwrap()],
                    )
                })
        };
        let choose = |action: PlacementAction,
                      units: f64,
                      best: &mut Option<(f64, PlacementAction)>| {
            if units > 0.
                && best.is_none_or(|(gain, previous)| {
                    (units, Reverse(action.tie_breaker())) > (gain, Reverse(previous.tie_breaker()))
                })
            {
                *best = Some((units, action));
            }
        };
        let choice = |action: PlacementAction| PlacementChoice {
            dimension: Dimension::Cpu,
            action,
            priority: PlacementPriority::RootWorkerRelief,
            reason: format!("Frees worker headroom on Root leader n{root}"),
            node_request: false,
        };
        let mut best = None;
        if load.config.enable_leader_balance {
            for group in load.groups.iter().filter(|group| load.group_available(group.desc.id)) {
                let Some(leader) = load.view.leader(group.desc.id).filter(|l| l.node_id == root)
                else {
                    continue;
                };
                let units = load.group_requests(group.desc.id);
                let Some(relief) = units.total().filter(|&total| total > 0.) else { continue };
                let transfer = |replica: &ReplicaDesc| {
                    PlacementAction::Leader(TransferLeader {
                        group: group.desc.id,
                        src_replica: leader.replica_id,
                        src_node: root,
                        target_replica: replica.id,
                        target_node: replica.node_id,
                    })
                };
                let eligible = |replica: &ReplicaDesc| admitted(transfer(replica), replica.node_id);
                for replica in self.leader_targets(group, root, eligible) {
                    choose(transfer(replica), relief, &mut best);
                }
            }
            if let Some((_, action)) = best {
                return Some(choice(action));
            }
        }
        let donors = || {
            load.groups.iter().filter(|group| {
                load.shard_moves_ready(group.desc.id) && load.hosts_replica(group.desc.id, root)
            })
        };
        if load.config.enable_shard_balance {
            for source in donors() {
                let source_is_leader = load.leader_node(source.desc.id) == Some(root);
                self.visit_shard_candidates(source, None, &mut |action| {
                    let PlacementAction::Shard(movement) = action else { unreachable!() };
                    let target = load.view.group(movement.target_group).unwrap();
                    if let Some(receiver) = load.leader_node(movement.target_group)
                        && target
                            .desc
                            .replicas
                            .iter()
                            .all(|replica| available_receiver(replica.node_id))
                    {
                        let units = load
                            .view
                            .samples
                            .shard_request_units(movement.source_group, movement.shard);
                        let relief = if source_is_leader { units.total() } else { units.write };
                        if let Some(relief) = relief.filter(|&units| units > 0.)
                            && admitted(action, receiver)
                        {
                            choose(action, relief, &mut best);
                        }
                    }
                    true
                })
                .await;
            }
            if let Some((_, action)) = best {
                return Some(choice(action));
            }
        }
        if allow_replacement && load.config.enable_replica_balance {
            for group in donors().filter(|group| load.has_available_voters(&group.desc)) {
                let Some(leader) = load.leader_node(group.desc.id) else { continue };
                if leader == root {
                    continue;
                }
                let replica =
                    group.desc.replicas.iter().find(|replica| replica.node_id == root).unwrap();
                let Some(bytes) = load.group_sizes.get(&group.desc.id).filter(|&&bytes| bytes != 0)
                else {
                    continue;
                };
                let relief =
                    load.group_requests(group.desc.id).write.unwrap_or_default() / *bytes as f64;
                for target in load
                    .view
                    .replica_targets(&group.desc)
                    .filter(|&node| load.has_fresh_disk_usage(node))
                {
                    let action = PlacementAction::Replica(ReallocateReplica {
                        group: group.desc.id,
                        source_replica: replica.id,
                        source_node: root,
                        target_node: target,
                    });
                    if relief > 0. && admitted(action, target) {
                        choose(action, relief, &mut best);
                    }
                }
            }
        }
        best.map(|(_, action)| choice(action))
    }

    async fn best_candidate(
        &self,
        balancer: Balancer,
        blocked: &mut BTreeSet<Dimension>,
        reactivated: &mut BTreeSet<(Dimension, Dimension)>,
        allow_replacement: bool,
    ) -> Option<RankedAction> {
        let has_higher = match balancer {
            Balancer::NodeRequests => false,
            Balancer::Placement(index) => {
                !self.request_axes.is_empty()
                    || self.axes[..index].iter().any(Axis::drives_placement)
            }
        };
        let mut best = None::<RankedAction>;
        let mut ranked = Vec::new();
        self.visit_scored(balancer, |result| {
            match result {
                Ok(candidate) if has_higher => ranked.push(candidate),
                Ok(candidate)
                    if best.as_ref().is_none_or(|best| candidate.compare(best).is_gt()) =>
                {
                    best = Some(candidate);
                }
                Err(kind) => {
                    blocked.insert(kind);
                }
                _ => {}
            }
            true
        })
        .await;
        if has_higher {
            ranked.sort_unstable_by(|a, b| b.compare(a));
        }
        let mut disk_fallback = match balancer {
            Balancer::Placement(index)
                if allow_replacement && self.axes[index].kind == Dimension::Disk =>
            {
                Some(index)
            }
            _ => None,
        };
        let mut rejected_moves = HashMap::new();
        for candidate in best.into_iter().chain(ranked) {
            if candidate.score.relief <= 0.
                && let Some(index) = disk_fallback.take()
                && let Some(fallback) =
                    self.admitted_disk_fallback(index, blocked, reactivated).await
            {
                return Some(fallback);
            }
            let key = has_higher.then(|| self.shard_move_probe(candidate.action)).flatten();
            let reopens = match key.as_ref().and_then(|key| rejected_moves.get(key).copied()) {
                Some(kind) => Some(kind),
                None => self.reactivated_policy(candidate.action, balancer).await,
            };
            if let Some(kind) = reopens {
                if let Some(key) = key {
                    rejected_moves.insert(key, kind);
                }
                reactivated.insert((candidate.dimension, kind));
            } else {
                return Some(candidate);
            }
        }
        if let Some(index) = disk_fallback {
            return self.admitted_disk_fallback(index, blocked, reactivated).await;
        }
        None
    }

    fn shard_move_probe(&self, action: PlacementAction) -> Option<ShardMoveProbe> {
        let PlacementAction::Shard(movement) = action else { return None };
        if movement.split_bytes.is_some() {
            return None;
        }
        let samples = &self.load.view.samples;
        let units = samples.shard_request_units(movement.source_group, movement.shard);
        // The existence check does not rank by locality. Whole shards with
        // the same load and split eligibility give the same post-move choices.
        Some(ShardMoveProbe {
            source: movement.source_group,
            target: movement.target_group,
            bytes: samples.shard(movement.shard).bytes?,
            read: units.read.map(f64::to_bits),
            write: units.write.map(f64::to_bits),
            can_split: self.load.can_split(movement.shard),
        })
    }

    async fn visit_scored(
        &self,
        balancer: Balancer,
        mut visit: impl FnMut(Result<RankedAction, Dimension>) -> bool,
    ) {
        let kind = match balancer {
            Balancer::NodeRequests => None,
            Balancer::Placement(index) => Some(self.axes[index].kind),
        };
        self.visit_candidates(self.candidate_donors(balancer), kind, |action| {
            self.score_candidate(&action, balancer).transpose().is_none_or(&mut visit)
        })
        .await;
    }

    async fn first_candidate_policy(&self, balancer: Balancer) -> Option<Dimension> {
        let mut found = None;
        self.visit_scored(balancer, |result| {
            found = result.ok().map(|candidate| candidate.dimension);
            found.is_none()
        })
        .await;
        found
    }

    async fn reactivated_policy(
        &self,
        action: PlacementAction,
        balancer: Balancer,
    ) -> Option<Dimension> {
        let Balancer::Placement(active) = balancer else { return None };
        if self.request_axes.is_empty() && !self.axes[..active].iter().any(Axis::drives_placement) {
            return None;
        }
        let changes = self.load.completion_changes(&action);
        let may_activate = |axis: &Axis, change: &Change| {
            axis.drives_placement() && (axis.has_balance_work() || change.changes_steady_load())
        };
        if self.load.view.placements.is_empty()
            && !self.request_axes.iter().any(|axis| {
                may_activate(axis, &changes.requests[axis.kind.request_index().unwrap()])
            })
            && !self.axes[..active]
                .iter()
                .any(|axis| may_activate(axis, &changes.placement[axis.kind as usize]))
        {
            return None;
        }

        // Test the finished placement without reserving its groups or copy peak.
        // Other in-flight jobs keep their reservations in the copied view.
        sekas_runtime::yield_now().await;
        let view = self.load.completed_view(action);
        let load = self.load.after(&view, action, &changes);
        let after = Placement::from_load(load, self.options, self.stats, Locality::default());
        if after.request_axes.iter().any(Axis::has_balance_work) {
            if let Some(kind) = after.first_candidate_policy(Balancer::NodeRequests).await {
                return Some(kind);
            }
            if let Some(split) = after.hot_split().await {
                return Some(split.dimension);
            }
        }
        for (index, axis) in after.axes[..active].iter().enumerate() {
            if !axis.has_balance_work() {
                continue;
            }
            // An earlier policy can itself be blocked by another policy.
            // The recheck only recurses toward strictly higher priorities.
            if Box::pin(after.best_candidate(
                Balancer::Placement(index),
                &mut BTreeSet::new(),
                &mut BTreeSet::new(),
                true,
            ))
            .await
            .is_some()
            {
                return Some(axis.kind);
            }
        }
        None
    }

    async fn admitted_disk_fallback(
        &self,
        index: usize,
        blocked: &mut BTreeSet<Dimension>,
        reactivated: &mut BTreeSet<(Dimension, Dimension)>,
    ) -> Option<RankedAction> {
        for (candidate, _) in self.disk_replica_fallbacks(index, blocked) {
            if let Some(kind) =
                self.reactivated_policy(candidate.action, Balancer::Placement(index)).await
            {
                reactivated.insert((candidate.dimension, kind));
            } else {
                return Some(candidate);
            }
        }
        None
    }

    fn disk_replica_fallbacks(
        &self,
        index: usize,
        blocked: &mut BTreeSet<Dimension>,
    ) -> Vec<(RankedAction, u64)> {
        let load = &self.load;
        if !load.config.enable_replica_balance {
            return Vec::new();
        }
        let disk = &self.axes[index];
        let Some(deadline) = disk.deadline() else { return Vec::new() };
        let age = std::time::Duration::from_secs(load.config.liveness_threshold_sec);
        let mut donors = self.stats.sustained_disk_pressure(age, deadline);
        donors.retain(|&domain| disk.over_deadline(domain) && !load.disk_relief_pending(domain));
        if donors.is_empty() {
            return Vec::new();
        }

        let mut ranked = Vec::new();
        for group in load.groups.iter().filter(|group| {
            load.shard_moves_ready(group.desc.id)
                && group.desc.replicas.len() == load.config.replicas_per_group
                && group.desc.replicas.iter().all(|replica| {
                    replica.role() == ReplicaRole::Voter
                        && load.view.available.contains(&replica.node_id)
                })
        }) {
            let Some(leader) = load.leader_node(group.desc.id) else { continue };
            let Some(&bytes) = load.group_sizes.get(&group.desc.id).filter(|&&bytes| bytes != 0)
            else {
                continue;
            };
            for replica in &group.desc.replicas {
                if replica.node_id == leader
                    || !donors.contains(&load.resource_node(Dimension::Disk, replica.node_id))
                {
                    continue;
                }
                for target_node in load.view.replica_targets(&group.desc).filter(|&node| {
                    load.has_fresh_disk_usage(node) && load.has_worker_headroom(node)
                }) {
                    let action = PlacementAction::Replica(ReallocateReplica {
                        group: group.desc.id,
                        source_replica: replica.id,
                        source_node: replica.node_id,
                        target_node,
                    });
                    match self.score_candidate(&action, Balancer::Placement(index)) {
                        Ok(Some(candidate)) if candidate.score.relief > 0. => {
                            ranked.push((candidate, bytes));
                        }
                        Err(kind) => {
                            blocked.insert(kind);
                        }
                        _ => {}
                    }
                }
            }
        }
        // Prefer useful disk relief per byte copied, then the smaller snapshot
        // and the normal placement score.
        ranked.sort_unstable_by(|(a, a_bytes), (b, b_bytes)| {
            (b.score.relief / *b_bytes as f64)
                .total_cmp(&(a.score.relief / *a_bytes as f64))
                .then_with(|| a_bytes.cmp(b_bytes))
                .then_with(|| b.compare(a))
        });
        ranked
    }

    fn decisions(
        &self,
        choice: Option<&PlacementChoice>,
        hot_split: Option<HotSplit>,
        balancer: Option<Balancer>,
        blocked: &BTreeSet<Dimension>,
        reactivated: &BTreeSet<(Dimension, Dimension)>,
    ) -> Vec<(Dimension, BalanceDecision, Option<BalanceObservation>)> {
        let no_action = if blocked.is_empty() {
            "no eligible move improves balance".to_owned()
        } else {
            let policies =
                blocked.iter().copied().map(Dimension::name).collect::<Vec<_>>().join(", ");
            format!(
                "no eligible move improves balance. Deadlines or missing load data blocked candidates for {policies}"
            )
        };
        let request_blocker = if blocked.is_empty() {
            "no available voter or movable shard improves node balance without worsening peer traffic"
        } else {
            &no_action
        };
        let request_mode = self.load.config.enable_node_request_balance;
        let another_request_selected =
            hot_split.is_some() || choice.is_some_and(|choice| choice.node_request);
        let report_wait = self.migration_wait_reason();
        self.axes
            .iter()
            .enumerate()
            .map(|(index, axis)| {
                let kind = axis.kind;
                let node_axis = self.request_axes.iter().find(|node| node.kind == kind);
                let deferred = match balancer {
                    Some(Balancer::NodeRequests) => true,
                    Some(Balancer::Placement(active)) => active < index,
                    None => false,
                };
                let decision = if let Some(choice) =
                    choice.filter(|choice| choice.dimension == kind)
                {
                    let detail = choice.action.detail();
                    let detail = match choice.action.split_bytes() {
                        Some(bytes) => {
                            format!("split before moving a piece of up to {bytes} bytes ({detail})")
                        }
                        None => detail,
                    };
                    let detail = if request_mode && kind.request_index().is_some() {
                        format!("{detail}. {}", choice.reason)
                    } else {
                        detail
                    };
                    BalanceDecision::ActionNeeded(detail)
                } else if let Some(split) = hot_split.filter(|split| split.dimension == kind) {
                    BalanceDecision::ActionNeeded(format!(
                        "Split hot shard {} in g{} and remeasure both pieces",
                        split.shard, split.group,
                    ))
                } else if let Some(node) = node_axis {
                    node_request_decision(node, another_request_selected, request_blocker)
                } else if kind == Dimension::ReplicaCount {
                    BalanceDecision::NoAction("Replica counts guide new replica placement".into())
                } else if deferred {
                    BalanceDecision::Deferred("higher-priority placement takes precedence".into())
                } else if is_group_dimension(kind)
                    && let Some(reason) = &report_wait
                {
                    BalanceDecision::Deferred(reason.clone().into())
                } else {
                    let policies = reactivated
                        .iter()
                        .filter_map(|&(lower, higher)| (lower == kind).then_some(higher.name()))
                        .collect::<Vec<_>>();
                    if policies.is_empty() {
                        axis.report(&no_action)
                    } else {
                        let policies = policies.join(", ");
                        axis.report(&format!(
                            "{no_action}. Candidates would activate higher-priority policies: {policies}"
                        ))
                    }
                };
                (kind, decision, node_axis.unwrap_or(axis).observation())
            })
            .collect()
    }

    fn migration_wait_reason(&self) -> Option<String> {
        let load = &self.load;
        let waiting = load
            .groups
            .iter()
            .filter(|group| !load.view.migration_idle(group.desc.id))
            .map(|group| {
                let reason = load.view.samples.migration_report_issue(group.desc.id).unwrap_or(
                    if load.view.samples.leader(group.desc.id).is_some() {
                        "shard migration in progress"
                    } else {
                        "awaiting current leader report"
                    },
                );
                format!("g{} {reason}", group.desc.id)
            })
            .collect::<Vec<_>>();
        (!waiting.is_empty())
            .then(|| format!("Waiting for current shard migration status\n{}", waiting.join("\n")))
    }

    async fn hot_split(&self) -> Option<HotSplit> {
        let load = &self.load;
        if !load.config.enable_hot_shard_split {
            return None;
        }
        let mut best = None::<(f64, HotSplit)>;
        let mut examined = 0;
        for source in load.groups.iter().filter(|g| load.shard_moves_ready(g.desc.id)) {
            let Some(from) = load.leader_node(source.desc.id) else { continue };
            if !self.request_axes.iter().any(|axis| axis.may_donate(from)) {
                continue;
            }
            for shard in user_shards(source) {
                if !load.can_split(shard.id) {
                    continue;
                }
                let units = load.view.samples.shard_request_units(source.desc.id, shard.id);
                let Some(bytes) = load.view.samples.shard(shard.id).bytes else { continue };
                let min_side = load.config.min_split_side_bytes();
                if bytes < min_side.saturating_mul(2) {
                    continue;
                }
                for target in self.targets_for(source.desc.id) {
                    examined += 1;
                    if examined == SHARD_CANDIDATES_PER_YIELD {
                        sekas_runtime::yield_now().await;
                        examined = 0;
                    }
                    let Some(to) = load.leader_node(target.group) else { continue };
                    // Check whether a roughly even split is worth trying. Root
                    // measures the actual traffic on both sides before moving either.
                    if from == to || target.move_budget < bytes.div_ceil(2) {
                        continue;
                    }
                    let half = RequestUnits {
                        read: units.read.map(|value| value / 2.),
                        write: units.write.map(|value| value / 2.),
                    };
                    let requests = load.request_changes(Some(from), Some(to), half);
                    if !self.admits_root_reserve(&requests) {
                        continue;
                    }
                    let Some((dimension, gain)) = self.request_score_relaxed(&requests) else {
                        continue;
                    };
                    let action = PlacementAction::Shard(ReallocateShard {
                        shard: shard.id,
                        source_group: source.desc.id,
                        target_group: target.group,
                        split_bytes: Some(target.move_budget.min(bytes)),
                    });
                    let changes = load.changes(&action);
                    if self.waits_for_root_relief(action)
                        || !self.admits_load(&changes.placement, None)
                    {
                        continue;
                    }
                    let candidate = HotSplit {
                        group: source.desc.id,
                        shard: shard.id,
                        move_budget: target.move_budget,
                        dimension,
                    };
                    if best.is_none_or(|(score, previous)| {
                        gain > score
                            || gain == score
                                && (
                                    candidate.group,
                                    candidate.shard,
                                    Reverse(candidate.move_budget),
                                ) < (
                                    previous.group,
                                    previous.shard,
                                    Reverse(previous.move_budget),
                                )
                    }) {
                        best = Some((gain, candidate));
                    }
                }
            }
        }
        best.map(|(_, candidate)| candidate)
    }

    fn candidate_donors(&self, balancer: Balancer) -> impl Fn(LoadSource) -> bool + '_ {
        let load = &self.load;
        let (group_axis, node_axis, request_axes) = match balancer {
            Balancer::NodeRequests => (None, None, self.request_axes.as_slice()),
            Balancer::Placement(index) => {
                let axis = &self.axes[index];
                if is_group_dimension(axis.kind) {
                    (Some(axis), None, &[][..])
                } else {
                    (None, Some(axis), &[][..])
                }
            }
        };
        let underfilled = Dimension::REQUESTS.map(|kind| {
            request_axes.iter().any(|axis| axis.kind == kind && axis.has_undersupplied_node())
        });
        move |source| match source {
            LoadSource::Group(id) => group_axis.is_some_and(|axis| axis.may_donate(id)),
            LoadSource::ReplicaNode(id) => {
                node_axis.is_some_and(|axis| axis.may_donate(load.resource_node(axis.kind, id)))
            }
            LoadSource::ServingLeader { group, node } => {
                !request_axes.is_empty() && {
                    let units = load.group_requests(group);
                    request_axes.iter().any(|axis| {
                        (underfilled[axis.kind.request_index().unwrap()] || axis.may_donate(node))
                            && units.get(axis.kind).is_some_and(|units| units > 0.)
                    })
                }
            }
        }
    }

    async fn visit_candidates(
        &self,
        can_donate: impl Fn(LoadSource) -> bool,
        kind: Option<Dimension>,
        mut visit: impl FnMut(PlacementAction) -> bool,
    ) {
        let load = &self.load;
        for group in load.groups {
            if !load.group_available(group.desc.id) {
                continue;
            }
            let leader = load.leader_node(group.desc.id);
            let serving_source = leader.is_some_and(|node| {
                can_donate(LoadSource::ServingLeader { group: group.desc.id, node })
            });
            let mut shard_source = serving_source || can_donate(LoadSource::Group(group.desc.id));
            let migration_idle = load.view.migration_idle(group.desc.id);
            for replica in &group.desc.replicas {
                let replica_donates = can_donate(LoadSource::ReplicaNode(replica.node_id));
                shard_source |= replica_donates;
                let is_leader = leader == Some(replica.node_id);
                if replica.role() != ReplicaRole::Voter
                    || !(replica_donates || is_leader && serving_source)
                {
                    continue;
                }
                if is_leader && load.config.enable_leader_balance {
                    for target in self.leader_targets(group, replica.node_id, |_| true) {
                        if !visit(PlacementAction::Leader(TransferLeader {
                            group: group.desc.id,
                            src_replica: replica.id,
                            src_node: replica.node_id,
                            target_replica: target.id,
                            target_node: target.node_id,
                        })) {
                            return;
                        }
                    }
                }
            }
            if migration_idle
                && shard_source
                && !self.visit_shard_candidates(group, kind, &mut visit).await
            {
                return;
            }
        }
    }

    fn leader_targets<'g>(
        &'g self,
        group: &'g GroupMetadata,
        source: u64,
        accepts: impl Fn(&ReplicaDesc) -> bool + Clone + 'g,
    ) -> impl Iterator<Item = &'g ReplicaDesc> {
        let load = &self.load;
        let view = load.view;
        let candidates = group.desc.replicas.iter().filter_map(move |replica| {
            if replica.node_id != source
                && replica.role == ReplicaRole::Voter as i32
                && view.available.contains(&replica.node_id)
                && load.has_worker_headroom(replica.node_id)
                && accepts(replica)
                && !view.leader_target_on_cooldown(group.desc.id, replica.id)
            {
                Some((replica, view.leader_target_lag(group.desc.id, replica.id)?))
            } else {
                None
            }
        });
        let closest = candidates.clone().map(|(_, lag)| lag).min();
        candidates.filter_map(move |(replica, lag)| (Some(lag) == closest).then_some(replica))
    }

    async fn visit_shard_candidates(
        &self,
        source: &GroupMetadata,
        kind: Option<Dimension>,
        visit: &mut impl FnMut(PlacementAction) -> bool,
    ) -> bool {
        let load = &self.load;
        let min_side = load.config.min_split_side_bytes();
        let mut examined = 0;
        for &target in self.targets_for(source.desc.id) {
            let mut target = target;
            let split_goal = match kind {
                Some(Dimension::Disk) => {
                    target.move_budget = target.move_budget.min(target.disk_copy_budget);
                    (target.move_budget >= min_side).then_some(target.move_budget)
                }
                Some(Dimension::ShardSize) => load
                    .group_sizes
                    .get(&source.desc.id)
                    .map(|size| size.saturating_sub(target.bytes) / 2),
                _ => None,
            };
            for shard in user_shards(source) {
                examined += 1;
                if examined == SHARD_CANDIDATES_PER_YIELD {
                    sekas_runtime::yield_now().await;
                    examined = 0;
                }
                let Some(bytes) = load.view.samples.shard(shard.id).bytes else { continue };
                let split_goal = split_goal.filter(|&piece| {
                    load.can_split(shard.id)
                        && (kind != Some(Dimension::Disk)
                            || bytes.saturating_sub(piece) >= min_side)
                });
                if let Some(movement) = target.fit(source.desc.id, shard.id, bytes, split_goal)
                    && !visit(PlacementAction::Shard(movement))
                {
                    return false;
                }
            }
        }
        if examined != 0 {
            sekas_runtime::yield_now().await;
        }
        true
    }

    fn targets_for(&self, source: u64) -> impl Iterator<Item = &ShardTarget> {
        self.shard_targets.iter().filter(move |target| target.group != source)
    }

    fn admits_load(
        &self,
        changes: &[Change; Dimension::ALL.len()],
        preserve_before: Option<usize>,
    ) -> bool {
        self.axes.iter().enumerate().all(|(index, axis)| {
            axis.effect(&changes[axis.kind as usize]).is_some_and(|effect| {
                preserve_before.is_none_or(|active| index >= active)
                    || !self.balanced_axes[axis.kind as usize]
                    || effect.preserves_balance()
            })
        })
    }

    fn request_score(&self, requests: &[Change; 2]) -> Option<(Dimension, f64)> {
        self.request_score_with(requests, false)
    }

    fn request_score_relaxed(&self, requests: &[Change; 2]) -> Option<(Dimension, f64)> {
        self.request_score_with(requests, true)
    }

    fn request_score_with(
        &self,
        requests: &[Change; 2],
        relaxed: bool,
    ) -> Option<(Dimension, f64)> {
        let mut best = None::<(Dimension, f64)>;
        for axis in &self.request_axes {
            let change = &requests[axis.kind.request_index().unwrap()];
            let effect = if relaxed { axis.effect_relaxed(change) } else { axis.effect(change) }?;
            if !effect.preserves_balance() {
                return None;
            }
            if axis.score(&effect).is_some() {
                let gain = axis.relative_gain(&effect);
                if best.is_none_or(|(_, previous)| gain > previous) {
                    best = Some((axis.kind, gain));
                }
            }
        }
        best
    }

    fn preserves_node_balance(&self, requests: &[Change; 2]) -> bool {
        self.request_axes.iter().all(|axis| {
            let index = axis.kind.request_index().unwrap();
            !self.balanced_requests[index]
                || axis.effect(&requests[index]).unwrap().preserves_balance()
        })
    }

    fn admits_root_reserve(&self, requests: &[Change; 2]) -> bool {
        self.load.root_reserve.is_none_or(|root| {
            self.request_axes.iter().all(|axis| {
                axis.admits_increase(root.node, &requests[axis.kind.request_index().unwrap()])
            })
        })
    }

    fn waits_for_root_relief(&self, action: PlacementAction) -> bool {
        self.root_relief_in_flight
            && self.load.root_reserve.is_some_and(|root| match action {
                PlacementAction::Leader(transfer) => transfer.src_node == root.node,
                PlacementAction::Shard(movement) => {
                    self.load.hosts_replica(movement.source_group, root.node)
                }
                PlacementAction::Replica(movement) => movement.source_node == root.node,
            })
    }

    fn score_candidate(
        &self,
        action: &PlacementAction,
        balancer: Balancer,
    ) -> Result<Option<RankedAction>, Dimension> {
        let changes = self.load.changes(action);
        if self.waits_for_root_relief(*action) || !self.admits_root_reserve(&changes.requests) {
            return Ok(None);
        }
        let mut preserves_higher = matches!(balancer, Balancer::NodeRequests)
            || self.preserves_node_balance(&changes.requests);
        let mut placement_choice = None;
        let mut group_gain = 0.;
        for (index, axis) in self.axes.iter().enumerate() {
            // Every axis checks its deadline, including axes later in the order.
            let effect = axis.effect(&changes.placement[axis.kind as usize]).ok_or(axis.kind)?;
            match balancer {
                Balancer::NodeRequests if axis.kind.request_index().is_some() => {
                    group_gain += axis.relative_gain(&effect);
                }
                Balancer::Placement(active)
                    if index < active && self.balanced_axes[axis.kind as usize] =>
                {
                    preserves_higher &= effect.preserves_balance();
                }
                Balancer::Placement(active) if index == active && preserves_higher => {
                    placement_choice = axis.score(&effect).map(|score| (axis.kind, score));
                }
                _ => {}
            }
        }
        let choice = match balancer {
            Balancer::NodeRequests => self
                .request_score(&changes.requests)
                .map(|(kind, gain)| (kind, Score { relief: 0., gain, receives_below_low: false })),
            Balancer::Placement(_) => placement_choice,
        };
        Ok(choice.map(|(dimension, score)| RankedAction {
            action: *action,
            dimension,
            score,
            group_gain,
            node_request: matches!(balancer, Balancer::NodeRequests),
            locality: match action {
                PlacementAction::Shard(movement) => self.locality.score(movement),
                _ => 0,
            },
        }))
    }
}

fn user_shards(group: &GroupMetadata) -> impl Iterator<Item = &ShardDesc> {
    group.shards.values().filter(|shard| shard.table_id >= sekas_schema::FIRST_USER_TABLE_ID)
}

fn node_request_decision(axis: &Axis, another_selected: bool, blocker: &str) -> BalanceDecision {
    if axis.has_imbalance() {
        if another_selected {
            return BalanceDecision::Deferred("another request placement takes precedence".into());
        }
        let reason = if axis.is_complete() {
            blocker.to_owned()
        } else {
            format!("Nodes with load estimates remain imbalanced. {blocker}")
        };
        return BalanceDecision::Blocked(reason);
    }

    if axis.is_complete() {
        BalanceDecision::NoAction("Projected node load is within the tolerance band".into())
    } else if axis.has_comparable_loads() {
        BalanceDecision::NoAction(
            "Projected load is within the tolerance band for nodes with load estimates".into(),
        )
    } else {
        BalanceDecision::Deferred("missing load estimates for comparing nodes".into())
    }
}

fn is_group_dimension(kind: Dimension) -> bool {
    match kind {
        Dimension::ShardSize
        | Dimension::ShardCount
        | Dimension::ReadUnits
        | Dimension::WriteUnits => true,
        Dimension::LeaderCount
        | Dimension::ReplicaCount
        | Dimension::Cpu
        | Dimension::Memory
        | Dimension::Disk => false,
    }
}

/// Prefer the whole shard. When it does not fit, a caller's split goal is
/// bounded by the same move budget, including when testing an empty group as a
/// target.
fn movable_bytes(bytes: u64, move_budget: u64, split_goal: Option<u64>) -> Option<u64> {
    if bytes <= move_budget {
        return Some(bytes);
    }
    let piece = split_goal?.min(move_budget);
    (piece > 0).then_some(piece)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locality_joins_quiet_neighbors_and_separates_hot_neighbors() {
        let mut locality = Locality::default();
        locality.neighbors.insert(
            3,
            vec![
                Neighbor { shard: 1, group: 1, weight: 1 },
                Neighbor { shard: 2, group: 2, weight: 2 },
            ],
        );
        let movement =
            ReallocateShard { shard: 3, source_group: 1, target_group: 2, split_bytes: None };
        locality.hot.extend([(1, false), (2, false), (3, false)]);
        assert_eq!(locality.score(&movement), 1);
        locality.hot.extend([(1, true), (2, true), (3, true)]);
        assert_eq!(locality.score(&movement), -1);
        locality.hot.insert(2, false);
        assert_eq!(locality.score(&movement), 1);
    }
}
