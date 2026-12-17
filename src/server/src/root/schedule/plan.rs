// Copyright 2023-present The Sekas Authors.
// Copyright 2022 The Engula Authors.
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

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use sekas_api::GroupMetadata;
use sekas_api::server::v1::{
    GroupDesc, InspectGroupResponse, MoveShardDesc, NodeDesc, NodeResourceUsage, NodeStatus,
    ReplicaDesc, ReplicaRole, ShardDesc,
};

use super::action::{
    Action, GroupVersion, MergeShards, MoveReplica, MoveShard, PlacementJob, SplitShard,
    TransferLeader,
};
use super::status::{BalanceSnapshot, GroupCountObservation, Policy, TaskReason};
use super::{ClusterView, ReconcileScheduler, Schema, adjacent_shards};
use crate::admin::EvacuationReplica;
use crate::root::ClusterStats;
use crate::root::allocator::{
    BalanceDecision, CapacityAction, HotSplit, PlacementAction, PlacementProposal, plan_round,
};
use crate::{BalanceConfig, BalanceDimension, RootConfig};

pub(super) enum Plan {
    Placement(Box<PlacementJob>),
    CreateGroup,
    FinishNodeMaintenance(NodeDesc),
}

impl ClusterView {
    fn remaining_slots(&self, limit: usize) -> usize {
        limit.saturating_sub(self.placements.len().saturating_add(self.creating))
    }

    pub(super) fn permits_copy(&self, action: &Action, options: &BalanceConfig) -> bool {
        let Some(limit) = options.max_concurrent_copy_bytes.map(|limit| limit.get()) else {
            return true;
        };
        let reserve = |action: &Action| match action {
            Action::MoveReplica(task) => self
                .group(task.group)
                .and_then(|group| self.samples.group(group).bytes)
                .unwrap_or(limit)
                .max(1)
                .min(limit),
            Action::MoveShard(task) if let Some(copy) = task.copying() => {
                self.samples.shard(copy.get_shard_id()).bytes.unwrap_or(limit).max(1).min(limit)
            }
            _ => 0,
        };
        let needed = reserve(action);
        // Unknown-size or oversized tasks reserve the entire budget, so
        // maintenance can proceed with one copy even at a low limit.
        let occupied = self
            .placements
            .iter()
            .fold(0u64, |bytes, active| bytes.saturating_add(reserve(active)));
        needed <= limit.saturating_sub(occupied)
    }

    fn reserve(&mut self, plan: &Plan) {
        match plan {
            Plan::Placement(job) => self.track_placement(job.action.clone().unwrap()),
            Plan::CreateGroup => self.creating += 1,
            Plan::FinishNodeMaintenance(_) => {}
        }
    }
}

impl Plan {
    fn placement(action: Action, reason: TaskReason) -> Self {
        Self::Placement(Box::new(PlacementJob {
            action: Some(action),
            reason: reason.detail.to_string(),
            policy: reason.policy.map(|policy| policy.name().to_owned()),
            ..Default::default()
        }))
    }

    fn policy(&self) -> Option<Policy> {
        match self {
            Self::Placement(job) => job.policy.as_deref().and_then(Policy::parse),
            Self::CreateGroup => Some(Policy::GroupCount),
            Self::FinishNodeMaintenance(_) => None,
        }
    }

    fn reduce_capacity(
        view: &ClusterView,
        capacity: CapacityAction,
        balance: &mut BalanceSnapshot,
    ) -> Option<Self> {
        let reason = "Reduce group capacity pressure";
        let (policy, plan) = match capacity {
            CapacityAction::CreateGroup => (Policy::GroupCount, Some(Self::CreateGroup)),
            CapacityAction::Place(action) => (
                Policy::Placement(BalanceDimension::ShardSize),
                planned_action(view, PlacementAction::Shard(action)).map(|action| {
                    Self::placement(
                        action,
                        TaskReason::for_balance(BalanceDimension::ShardSize, reason.into()),
                    )
                }),
            ),
        };
        balance.record(policy, BalanceDecision::ActionNeeded(reason.into()));
        plan
    }

    fn split_hot_shard(view: &ClusterView, split: HotSplit) -> Option<Self> {
        let group = view.group(split.group)?;
        let shard = group.shard(split.shard)?.clone();
        Some(Self::placement(
            Action::SplitShard(SplitShard {
                group: group.desc.id,
                epoch: group.desc.epoch,
                shard,
                max_movable_split_bytes: split.move_budget,
                ..Default::default()
            }),
            TaskReason::for_balance(
                split.dimension,
                "Split a hot shard and remeasure its pieces".into(),
            ),
        ))
    }
}

pub(super) async fn plan_actions(
    cfg: &RootConfig,
    stats: &ClusterStats,
    view: &mut ClusterView,
    options: &BalanceConfig,
) -> (Vec<Plan>, BalanceSnapshot) {
    let limit = options.max_concurrent_tasks.get();
    let mut plans = drain_actions(view, view.remaining_slots(limit));
    for plan in &plans {
        view.reserve(plan);
    }

    plan_evacuations(view, stats, cfg, options, &mut plans);

    if !options.automatic_placement {
        let mut snapshot = BalanceSnapshot::new(cfg);
        snapshot.defer_enabled("automatic placement is paused");
        return (plans, snapshot);
    }

    let now = sekas_rock::time::timestamp_millis();
    let holds: Vec<_> = options
        .group_holds
        .iter()
        .filter_map(|(&group, &until)| (until > now && view.busy.insert(group)).then_some(group))
        .collect();

    // Replan against each reservation so later jobs see busy groups and
    // the projected load from earlier jobs in this round.
    let mut balance = BalanceSnapshot::new(cfg);
    let mut produced = BTreeSet::new();
    loop {
        let mut round = BalanceSnapshot::new(cfg);
        let plan = plan_balance(cfg, stats, view, options, &mut round).await;
        let mut stop_reason = None;
        if let Some(plan) = &plan {
            if let Some(policy) = plan.policy() {
                produced.insert(policy);
            }
            if view.remaining_slots(limit) == 0 {
                stop_reason = Some("placement concurrency limit reached");
            } else if let Plan::Placement(job) = plan
                && !view.permits_copy(job.action.as_ref().unwrap(), options)
            {
                stop_reason = Some("placement copy budget is occupied");
            }
        }
        if let Some(reason) = stop_reason {
            round.defer_ready_placements(reason);
        }
        balance.merge_round(&round, &produced);
        let Some(plan) = plan.filter(|_| stop_reason.is_none()) else {
            break;
        };
        view.reserve(&plan);
        plans.push(plan);
    }
    for group in holds {
        view.busy.remove(&group);
    }
    (plans, balance)
}

async fn plan_balance(
    cfg: &RootConfig,
    stats: &ClusterStats,
    view: &ClusterView,
    options: &BalanceConfig,
    balance: &mut BalanceSnapshot,
) -> Option<Plan> {
    let (decision, group_count) = group_count_balance(cfg, view);
    let create_group = matches!(decision, BalanceDecision::ActionNeeded(_));
    balance.record(Policy::GroupCount, decision);
    balance.group_count = group_count;
    let placement = plan_round(view, cfg, options, stats).await;
    for (dimension, decision, observation) in placement.decisions {
        balance.record_observation(Policy::Placement(dimension), decision, observation);
    }
    match placement.proposal {
        Some(PlacementProposal::ReduceCapacity(action)) => {
            return Plan::reduce_capacity(view, action, balance);
        }
        Some(PlacementProposal::SplitHotShard(split)) => return Plan::split_hot_shard(view, split),
        Some(PlacementProposal::Balance(choice)) => {
            return Some(Plan::placement(
                planned_action(view, choice.action)?,
                TaskReason::for_balance(choice.dimension, choice.reason),
            ));
        }
        None => {}
    }
    if create_group {
        return Some(Plan::CreateGroup);
    }
    shard_maintenance(cfg, view)
}

fn group_count_balance(
    cfg: &RootConfig,
    view: &ClusterView,
) -> (BalanceDecision, Option<GroupCountObservation>) {
    if !cfg.enable_group_balance {
        return (BalanceDecision::Disabled, None);
    }
    let mut nodes = 0_usize;
    let mut cpus = 0.;
    for node in &view.nodes {
        if node.status() != NodeStatus::Decommissioned {
            nodes += 1;
            cpus += node.capacity.as_ref().map_or(0., |capacity| capacity.cpu_nums);
        }
    }
    let min_nodes = cfg.replicas_per_group;
    let groups = view.published_data_groups().count();
    let desired_groups = (cpus as usize).max(nodes);
    let add = desired_groups.saturating_sub(groups + view.creating);
    let decision = if nodes < min_nodes {
        BalanceDecision::NoAction(format!(
            "too few nodes. nodes={nodes}, min_nodes={min_nodes}, groups={groups}"
        ))
    } else if add == 0 && groups < desired_groups {
        BalanceDecision::Deferred("waiting for groups being created".into())
    } else if add > 0 && view.available.len() < min_nodes {
        BalanceDecision::Deferred("not enough scheduable nodes to create a group".into())
    } else {
        let inputs = format!(
            "nodes={nodes}, min_nodes={min_nodes}, cpus={cpus}, groups={groups}, desired_groups={desired_groups}"
        );
        if add == 0 {
            BalanceDecision::NoAction(inputs)
        } else {
            BalanceDecision::ActionNeeded(format!("create {add} groups\n{inputs}"))
        }
    };
    (decision, Some(GroupCountObservation { current: groups, target: desired_groups }))
}

/// Keep group order and prefer a split over a merge within each group.
fn shard_maintenance(cfg: &RootConfig, view: &ClusterView) -> Option<Plan> {
    view.data_groups()
        .iter()
        .filter(|group| view.group_available(group.desc.id) && view.migration_idle(group.desc.id))
        .find_map(|group| {
            plan_proactive_split(cfg, view, group).or_else(|| plan_quiet_merge(cfg, view, group))
        })
}

fn plan_proactive_split(
    cfg: &RootConfig,
    view: &ClusterView,
    group: &GroupMetadata,
) -> Option<Plan> {
    if !cfg.enable_auto_shard_split || !cfg.enable_proactive_shard_split {
        return None;
    }
    let limit = cfg.move_shard_size_limit;
    let shard = group
        .shards
        .values()
        .filter(|shard| {
            shard.table_id >= sekas_schema::FIRST_USER_TABLE_ID
                && view.samples.shard(shard.id).bytes.is_some_and(|bytes| bytes > limit)
                && !view.shard_on_cooldown(shard.id)
        })
        .min_by_key(|shard| shard.id)?;
    Some(Plan::placement(
        Action::SplitShard(SplitShard {
            group: group.desc.id,
            epoch: group.desc.epoch,
            shard: shard.clone(),
            ..Default::default()
        }),
        TaskReason::new(format!("Shard exceeds the automatic split threshold of {limit} B")),
    ))
}

fn plan_quiet_merge(cfg: &RootConfig, view: &ClusterView, group: &GroupMetadata) -> Option<Plan> {
    if !cfg.enable_auto_shard_merge {
        return None;
    }
    let quiet = Duration::from_secs(cfg.shard_merge_quiet_period_sec);
    let max_bytes = cfg.max_merged_shard_bytes();
    let merge_ready = |shard: &ShardDesc| {
        view.samples.shard_is_quiet(group.desc.id, shard.id, quiet)
            && !view.shard_on_cooldown(shard.id)
    };
    let mut shards: Vec<_> = group
        .shards
        .values()
        .filter(|shard| shard.table_id >= sekas_schema::FIRST_USER_TABLE_ID)
        .collect();
    shards.sort_unstable_by_key(|shard| (shard.table_id, sekas_schema::shard::start_key(shard)));
    let (left, right) = shards.windows(2).find_map(|pair| {
        let (left, right) = adjacent_shards(pair[0], pair[1])?;
        if !merge_ready(left) || !merge_ready(right) {
            return None;
        }
        let left_bytes = view.samples.shard(left.id).bytes?;
        let right_bytes = view.samples.shard(right.id).bytes?;
        (left_bytes.saturating_add(right_bytes) <= max_bytes).then_some((left, right))
    })?;
    Some(Plan::placement(
        Action::MergeShards(MergeShards {
            group: group.desc.id,
            left: left.clone(),
            right: right.clone(),
            version: view.version(group.desc.id)?,
        }),
        TaskReason::new("Adjacent undersized shards have been quiet"),
    ))
}

pub(super) enum MoveMergeCandidate {
    Merge(MergeShards),
    WaitForSamples,
    Skip,
}

pub(super) fn plan_move_merge(
    cfg: &RootConfig,
    stats: &ClusterStats,
    target: &InspectGroupResponse,
    moved: &ShardDesc,
    options: &BalanceConfig,
) -> MoveMergeCandidate {
    use MoveMergeCandidate::*;

    let Some(group) = &target.group else { return Skip };
    if !cfg.enable_auto_shard_merge || target.shard_migration.is_some() {
        return Skip;
    }
    let group = GroupMetadata::from(group.clone());
    let Some(moved) = group.shard(moved.id).filter(|owned| owned.same_partition(moved)) else {
        return Skip;
    };
    let mut neighbors: Vec<_> =
        group.shards.values().filter_map(|shard| adjacent_shards(moved, shard)).collect();
    if neighbors.is_empty() {
        return Skip;
    }

    let max_age = cfg.stats_report_max_age();
    let samples = stats.show_snapshot(std::slice::from_ref(&group), max_age);
    if !samples
        .leader(group.desc.id)
        .is_some_and(|report| report.term == target.term && report.replica_id == target.leader_id)
    {
        return WaitForSamples;
    }
    neighbors
        .sort_unstable_by_key(|(left, right)| if left.id == moved.id { right.id } else { left.id });
    let mut waiting = false;
    for (left, right) in neighbors {
        let heat = samples
            .shard_request_units(group.desc.id, left.id)
            .add(samples.shard_request_units(group.desc.id, right.id))
            .is_hot(options);
        let bytes = samples.shard(left.id).bytes.zip(samples.shard(right.id).bytes);
        match (heat, bytes) {
            (Some(true), _) => continue,
            (Some(false), Some((a, b))) => {
                if a.saturating_add(b) > cfg.max_merged_shard_bytes() {
                    continue;
                }
            }
            _ => {
                waiting = true;
                continue;
            }
        }
        return Merge(MergeShards {
            group: group.desc.id,
            left: left.clone(),
            right: right.clone(),
            version: GroupVersion { epoch: group.desc.epoch, term: target.term },
        });
    }

    if waiting { WaitForSamples } else { Skip }
}

/// Plan transfers before ordinary placement, and finish drains with no leaders
/// left. Later elections can place leaders back on nodes marked Drained.
fn drain_actions(view: &ClusterView, mut slots: usize) -> Vec<Plan> {
    let mut plans = Vec::new();
    let mut leader_counts = None;
    for node in &view.nodes {
        let status = node.status();
        if !matches!(status, NodeStatus::Draining | NodeStatus::Drained) {
            continue;
        }

        let mut can_mark_drained = status == NodeStatus::Draining;
        for group in view
            .groups
            .iter()
            .filter(|group| group.desc.replicas.iter().any(|replica| replica.node_id == node.id))
        {
            // Confirm every hosted group's leader is elsewhere before marking
            // the node drained. Keep checking other groups if a report is missing.
            let leader = view.samples.leader(group.desc.id);
            if leader.is_some_and(|leader| leader.node_id != node.id) {
                continue;
            }
            can_mark_drained = false;

            let Some(leader) = leader else {
                continue;
            };
            if slots == 0 || !view.group_available(group.desc.id) {
                continue;
            }
            let leader_counts = leader_counts.get_or_insert_with(|| {
                let mut counts = HashMap::new();
                for leader in view.samples.leaders.values() {
                    *counts.entry(leader.node_id).or_insert(0) += 1;
                }
                counts
            });
            let Some(target) = drain_target_replica(view, &group.desc, node.id, leader_counts)
            else {
                continue;
            };
            // Count the incoming leader before choosing the next drain target.
            *leader_counts.entry(target.node_id).or_default() += 1;
            slots -= 1;
            plans.push(Plan::placement(
                Action::TransferLeader(TransferLeader {
                    group: group.desc.id,
                    source: leader.replica_id,
                    target: target.id,
                    draining_node: Some(node.id),
                    version: GroupVersion { epoch: group.desc.epoch, term: leader.term },
                }),
                TaskReason::new("Node drain requested"),
            ));
        }
        if can_mark_drained {
            plans.push(Plan::FinishNodeMaintenance(node.clone()));
        }
    }
    plans
}

fn plan_evacuations(
    view: &mut ClusterView,
    stats: &ClusterStats,
    cfg: &RootConfig,
    options: &BalanceConfig,
    plans: &mut Vec<Plan>,
) {
    let nodes: Vec<_> = view
        .nodes
        .iter()
        .filter(|node| matches!(node.status(), NodeStatus::Evacuating | NodeStatus::Evacuated))
        .cloned()
        .collect();
    if nodes.is_empty() {
        return;
    }
    let mut planner = EvacuationPlanner::new(view, stats, cfg, options);
    let limit = options.max_concurrent_tasks.get();
    for node in nodes {
        let mut has_replica = false;
        for index in 0..view.groups.len() {
            let group = &view.groups[index];
            let Some(replica) = group.desc.replicas.iter().find(|r| r.node_id == node.id) else {
                continue;
            };
            has_replica = true;
            if view.remaining_slots(limit) == 0 {
                continue;
            }
            let Ok(target_node) =
                planner.target(view, &group.desc, replica, view.samples.group(group).bytes)
            else {
                continue;
            };
            let action = Action::MoveReplica(MoveReplica {
                group: group.desc.id,
                outgoing: replica.id,
                target_node,
                evacuating_node: Some(node.id),
                ..Default::default()
            });
            if !view.permits_copy(&action, options) {
                continue;
            }
            let plan = Plan::placement(action, TaskReason::new("Node evacuation requested"));
            *planner.load.get_mut(&target_node).unwrap() += 1;
            view.reserve(&plan);
            plans.push(plan);
        }
        if !has_replica && node.status() == NodeStatus::Evacuating {
            plans.push(Plan::FinishNodeMaintenance(node));
        }
    }
}

pub(super) fn copy_fits_disk(
    usage: Option<&NodeResourceUsage>,
    bytes: Option<u64>,
    fraction: f64,
) -> bool {
    usage.is_none_or(|usage| {
        usage.disk_capacity == 0
            || usage.disk_used.saturating_add(bytes.unwrap_or_default()) as f64
                <= usage.disk_capacity as f64 * fraction
    })
}

struct EvacuationPlanner {
    resources: HashMap<u64, NodeResourceUsage>,
    load: HashMap<u64, u64>,
    disk_limit: f64,
}

impl EvacuationPlanner {
    fn new(
        view: &ClusterView,
        stats: &ClusterStats,
        cfg: &RootConfig,
        options: &BalanceConfig,
    ) -> Self {
        Self {
            resources: stats.node_resources(Duration::from_secs(cfg.liveness_threshold_sec)),
            disk_limit: options.deadline(BalanceDimension::Disk).unwrap_or(100.) / 100.,
            load: view
                .nodes
                .iter()
                .map(|node| {
                    (node.id, node.capacity.as_ref().map_or(0, |capacity| capacity.replica_count))
                })
                .collect(),
        }
    }

    fn target(
        &self,
        view: &ClusterView,
        group: &GroupDesc,
        replica: &ReplicaDesc,
        bytes: Option<u64>,
    ) -> Result<u64, &'static str> {
        if replica.role() != ReplicaRole::Voter {
            return Err("waiting for a stable voter configuration");
        }
        if !view.group_available(group.id) {
            return Err("group has another placement or membership change");
        }
        if view.leader(group.id).is_none() {
            return Err("group has no reported leader");
        }
        let mut candidates = view.replica_targets(group).peekable();
        if candidates.peek().is_none() {
            let unoccupied_membership = view
                .available
                .iter()
                .filter(|&node| !group.replicas.iter().any(|replica| replica.node_id == *node));
            let mut busy = false;
            for &node in unoccupied_membership {
                if view.occupied.contains(&(group.id, node)) {
                    return Err("waiting for a removed replica to be cleaned up on a destination");
                }
                busy |= view.copying_nodes.contains(&node);
            }
            return Err(if busy {
                "all eligible destinations have a copy in progress"
            } else {
                "no active destination outside the current replica placement"
            });
        }
        candidates
            .filter(|target| copy_fits_disk(self.resources.get(target), bytes, self.disk_limit))
            .min_by_key(|target| (!self.resources.contains_key(target), self.load[target], *target))
            .ok_or("no destination has sufficient reported disk headroom")
    }
}

impl ReconcileScheduler {
    pub(in crate::root) async fn evacuation_preview(
        &self,
        schema: &Schema,
        node_id: u64,
    ) -> crate::Result<Vec<EvacuationReplica>> {
        let view = self.ctx.cluster_view(schema).await?;
        let options = schema.balance_config(self.ctx.cfg.balance.clone()).await?;
        let planner =
            EvacuationPlanner::new(&view, &self.ctx.cluster_stats, &self.ctx.cfg, &options);
        Ok(view
            .groups
            .iter()
            .filter_map(|group| {
                let replica =
                    group.desc.replicas.iter().find(|replica| replica.node_id == node_id)?;
                let estimated_bytes = view.samples.group(group).bytes;
                let destination = planner.target(&view, &group.desc, replica, estimated_bytes);
                Some(EvacuationReplica {
                    group_id: group.desc.id,
                    replica_id: replica.id,
                    estimated_bytes,
                    to_node: destination.ok(),
                    blocked: destination.err().map(str::to_owned),
                })
            })
            .collect())
    }
}

/// Drain ignores the balance cooldown but still needs a caught-up voter.
fn drain_target_replica<'a>(
    view: &ClusterView,
    group: &'a GroupDesc,
    source_node: u64,
    leader_counts: &HashMap<u64, usize>,
) -> Option<&'a ReplicaDesc> {
    group
        .replicas
        .iter()
        .filter_map(|replica| {
            if replica.role() == ReplicaRole::Voter
                && replica.node_id != source_node
                && view.available.contains(&replica.node_id)
            {
                Some((replica, view.leader_target_lag(group.id, replica.id)?))
            } else {
                None
            }
        })
        .min_by_key(|(replica, lag)| {
            (*lag, leader_counts.get(&replica.node_id).copied().unwrap_or(0), replica.id)
        })
        .map(|(replica, _)| replica)
}

fn planned_action(view: &ClusterView, action: PlacementAction) -> Option<Action> {
    Some(match action {
        PlacementAction::Leader(action) => Action::TransferLeader(TransferLeader {
            group: action.group,
            source: action.src_replica,
            target: action.target_replica,
            draining_node: None,
            version: view.version(action.group)?,
        }),
        PlacementAction::Replica(action) => Action::MoveReplica(MoveReplica {
            group: action.group,
            outgoing: action.source_replica,
            target_node: action.target_node,
            ..Default::default()
        }),
        PlacementAction::Shard(action) => {
            let source = view.group(action.source_group)?;
            let target = view.group(action.target_group)?;
            let shard = source.shard(action.shard)?.clone();
            if let Some(target_bytes) = action.split_bytes {
                Action::SplitShard(SplitShard {
                    group: source.desc.id,
                    epoch: source.desc.epoch,
                    shard,
                    target_bytes: Some(target_bytes),
                    ..Default::default()
                })
            } else {
                Action::MoveShard(MoveShard {
                    desc: MoveShardDesc {
                        shard_desc: Some(shard),
                        src_group_id: source.desc.id,
                        src_group_epoch: source.desc.epoch,
                        dest_group_id: target.desc.id,
                        dest_group_epoch: target.desc.epoch,
                    },
                    target_term: view.samples.leader(target.desc.id)?.term,
                    merge_phase: None,
                })
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::num::NonZeroUsize;

    use sekas_api::server::v1::{
        FollowerReplicationProgress, GroupDesc, GroupStats, GroupStatsSample, GroupTopology,
        LeaderReplicationProgress, NodeCapacity, RaftRole, ReplicaState, ShardStats, ShardTraffic,
    };

    use super::*;
    use crate::constants::ROOT_GROUP_ID;
    use crate::root::schedule::CooldownKey;

    #[test]
    fn post_move_merge_uses_fresh_load_for_the_combined_range() {
        use MoveMergeCandidate::*;

        let mut cfg = RootConfig { move_shard_size_limit: 100, ..Default::default() };
        let stats = ClusterStats::default();
        let moved = ShardDesc { group_id: 2, ..ShardDesc::with_range(2, 1, b"m".to_vec(), vec![]) };
        let neighbor =
            ShardDesc { group_id: 3, ..ShardDesc::with_range(1, 1, vec![], b"m".to_vec()) };
        let arrived = ShardDesc { group_id: 3, ..moved.clone() };
        let group = GroupTopology {
            id: 3,
            epoch: 4,
            shards: vec![arrived.clone(), neighbor.clone()],
            replicas: vec![ReplicaDesc { id: 5, node_id: 1, role: ReplicaRole::Voter as i32 }],
            ..Default::default()
        };
        let mut target = InspectGroupResponse {
            group: Some(group.clone()),
            leader_id: 5,
            term: 6,
            ..Default::default()
        };
        let options = BalanceConfig::default();
        assert!(matches!(plan_move_merge(&cfg, &stats, &target, &moved, &options), WaitForSamples));

        let report = |second: u64, writes| GroupStats {
            group_id: group.id,
            shard_count: 2,
            sample: Some(GroupStatsSample {
                replica_id: 5,
                term: 6,
                group_epoch: group.epoch,
                elapsed_nanos: second * 1_000_000_000,
                ..Default::default()
            }),
            shard_stats: group
                .shards
                .iter()
                .map(|shard| ShardStats {
                    shard_id: shard.id,
                    table_id: shard.table_id,
                    shard_size: 20,
                    range: shard.range.clone(),
                    traffic: Some(ShardTraffic {
                        read_units: Some(0),
                        write_units: Some(writes),
                        ..Default::default()
                    }),
                })
                .collect(),
            ..Default::default()
        };
        stats.handle_show_group_stats(&report(1, 0), 1);
        stats.handle_show_group_stats(&report(2, 0), 1);
        assert!(matches!(plan_move_merge(&cfg, &stats, &target, &moved, &options),
            Merge(merge) if merge.left == neighbor && merge.right == arrived && merge.version.term == 6));

        cfg.move_shard_size_limit = 60;
        assert!(matches!(plan_move_merge(&cfg, &stats, &target, &moved, &options), Skip));
        cfg.move_shard_size_limit = 100;
        // Each piece is below the hot threshold, but their combined load is above it.
        for (second, writes) in [(3, 600), (4, 1200), (5, 1800), (6, 2400)] {
            stats.handle_show_group_stats(&report(second, writes), 1);
        }
        assert!(matches!(plan_move_merge(&cfg, &stats, &target, &moved, &options), Skip));

        target.term += 1;
        assert!(matches!(plan_move_merge(&cfg, &stats, &target, &moved, &options), WaitForSamples));
        target.group.as_mut().unwrap().drop_shard(neighbor.id);
        assert!(matches!(plan_move_merge(&cfg, &stats, &target, &moved, &options), Skip));
    }

    #[test]
    fn group_count_uses_published_data_groups() {
        let cfg = RootConfig::default();
        let nodes = (1..=3).map(|id| NodeDesc { id, ..Default::default() }).collect();
        let groups = (ROOT_GROUP_ID..=3)
            .map(|id| GroupMetadata::new(GroupDesc { id, ..Default::default() }, []))
            .collect();
        let mut view = ClusterView::new(
            nodes,
            groups,
            vec![],
            HashSet::from([1, 2, 3]),
            &ClusterStats::default(),
            Duration::from_secs(1),
        );
        assert!(matches!(group_count_balance(&cfg, &view).0, BalanceDecision::NoAction(_)));
        view.unpublished.insert(3);
        assert!(matches!(group_count_balance(&cfg, &view).0, BalanceDecision::ActionNeeded(_)));
    }

    #[test]
    fn fills_slots_with_drain_transfers_before_other_jobs() {
        let cfg = RootConfig::default();
        let stats = ClusterStats::default();

        let nodes = (1..=4)
            .map(|id| NodeDesc {
                id,
                status: if id == 1 { NodeStatus::Draining } else { NodeStatus::Active } as i32,
                capacity: Some(NodeCapacity { cpu_nums: 4., ..Default::default() }),
                ..Default::default()
            })
            .collect();
        let groups = (ROOT_GROUP_ID..=2)
            .map(|id| GroupTopology {
                id,
                replicas: (1..=3)
                    .map(|node_id| ReplicaDesc {
                        id: id * 10 + node_id,
                        node_id,
                        role: ReplicaRole::Voter as i32,
                    })
                    .collect(),
                ..Default::default()
            })
            .map(Into::into)
            .collect();
        let mut view = ClusterView::new(
            nodes,
            groups,
            vec![],
            HashSet::from([2, 3, 4]),
            &stats,
            Duration::from_secs(1),
        );
        for group_id in ROOT_GROUP_ID..=2 {
            view.samples.replication_progress.insert(
                group_id,
                LeaderReplicationProgress {
                    followers: (2..=3)
                        .map(|node| FollowerReplicationProgress {
                            replica_id: group_id * 10 + node,
                            recent_active: true,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                },
            );
            view.samples.leaders.insert(
                group_id,
                ReplicaState {
                    group_id,
                    replica_id: group_id * 10 + 1,
                    node_id: 1,
                    term: 1,
                    role: RaftRole::Leader as i32,
                    ..Default::default()
                },
            );
        }
        view.cooldowns.insert(CooldownKey::LeaderTarget { group: ROOT_GROUP_ID, replica: 2 });
        view.cooldowns.insert(CooldownKey::LeaderTarget { group: 1, replica: 13 });
        view.track_placement(Action::SplitShard(SplitShard { group: 2, ..Default::default() }));
        view.creating = 1;

        assert_eq!(drain_actions(&view, 1).len(), 1);
        let options = crate::BalanceConfig {
            max_concurrent_tasks: NonZeroUsize::new(6).unwrap(),
            ..Default::default()
        };
        let (plans, _) =
            futures::executor::block_on(plan_actions(&cfg, &stats, &mut view, &options));
        let [Plan::Placement(first), Plan::Placement(second), Plan::CreateGroup, Plan::CreateGroup] =
            plans.as_slice()
        else {
            panic!("expected two drain transfers followed by two create-group jobs");
        };
        for (job, (group, target)) in [(first, (ROOT_GROUP_ID, 2)), (second, (1, 13))] {
            assert!(matches!(&job.action, Some(Action::TransferLeader(transfer))
                if transfer.group == group && transfer.target == target && transfer.draining_node == Some(1)));
        }
        assert_eq!(view.busy, HashSet::from([ROOT_GROUP_ID, 1, 2]));
        assert_eq!(view.remaining_slots(options.max_concurrent_tasks.get()), 0);
    }

    #[test]
    fn drain_requires_a_leader_report_and_evicts_returning_leaders() {
        let drained_node = 1;
        let target_node = 2;
        let group_id = 3;
        let nodes = vec![
            NodeDesc {
                id: drained_node,
                status: NodeStatus::Draining as i32,
                ..Default::default()
            },
            NodeDesc { id: target_node, status: NodeStatus::Active as i32, ..Default::default() },
        ];
        let group = GroupTopology {
            id: group_id,
            replicas: [drained_node, target_node]
                .into_iter()
                .map(|id| ReplicaDesc { id, node_id: id, role: ReplicaRole::Voter as i32 })
                .collect(),
            ..Default::default()
        };
        let mut view = ClusterView::new(
            nodes,
            vec![group.into()],
            vec![],
            HashSet::from([target_node]),
            &ClusterStats::default(),
            Duration::from_secs(1),
        );
        assert!(drain_actions(&view, 1).is_empty());

        let leader = |node_id, term| ReplicaState {
            group_id,
            node_id,
            replica_id: node_id,
            term,
            role: RaftRole::Leader as i32,
            ..Default::default()
        };
        view.samples.leaders.insert(group_id, leader(drained_node, 1));
        view.busy.insert(group_id);
        assert!(drain_actions(&view, 1).is_empty());
        view.busy.remove(&group_id);

        view.samples.leaders.insert(group_id, leader(target_node, 2));
        assert!(
            matches!(drain_actions(&view, 0).as_slice(), [Plan::FinishNodeMaintenance(node)] if node.id == drained_node)
        );

        view.nodes[0].status = NodeStatus::Drained as i32;
        view.samples.leaders.insert(group_id, leader(drained_node, 3));
        view.samples.replication_progress.insert(
            group_id,
            LeaderReplicationProgress {
                followers: vec![FollowerReplicationProgress {
                    replica_id: target_node,
                    recent_active: true,
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        let plans = drain_actions(&view, 1);
        let [Plan::Placement(job)] = plans.as_slice() else {
            panic!("expected a leader transfer after the election");
        };
        assert!(matches!(&job.action, Some(Action::TransferLeader(transfer))
            if transfer.draining_node == Some(drained_node) && transfer.target == target_node));
    }
}
