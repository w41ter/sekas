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

//! Choose placements from observed load and the remaining work of active jobs.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use sekas_api::GroupMetadata;
use sekas_api::server::v1::{NodeDesc, NodeStatus, ReplicaRole};

use super::liveness::Liveness;
use super::{ClusterStats, RootShared};
use crate::{BalanceDimension, Result, RootConfig};

#[cfg(test)]
mod sim_test;

mod balance;
mod placement;

pub(super) use placement::{
    CapacityAction, HotSplit, PlacementAction, PlacementProposal, plan_round,
};

#[derive(Debug, Clone, Copy)]
pub struct TransferLeader {
    pub group: u64,
    pub src_node: u64,
    pub src_replica: u64,
    pub target_node: u64,
    pub target_replica: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct ReallocateReplica {
    pub group: u64,
    pub source_node: u64,
    pub source_replica: u64,
    pub target_node: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct ReallocateShard {
    pub shard: u64,
    pub source_group: u64,
    pub target_group: u64,
    /// Split first and replan placement once the new range is visible.
    pub split_bytes: Option<u64>,
}

#[derive(Clone)]
#[cfg_attr(test, derive(Debug))]
pub(super) enum BalanceDecision {
    Unknown,
    Disabled,
    Deferred(Cow<'static, str>),
    Blocked(String),
    NoAction(String),
    ActionNeeded(String),
    Error(String),
}

#[derive(Clone, Copy)]
pub(in crate::root) struct BalanceThresholds {
    pub min: f64,
    pub avg: f64,
    pub low: f64,
    pub high: f64,
    pub max: f64,
    pub tolerance: f64,
}

impl BalanceThresholds {
    fn new(min: f64, avg: f64, max: f64, tolerance: f64) -> Self {
        Self { min, avg, low: (avg - tolerance).max(0.), high: avg + tolerance, max, tolerance }
    }
}

#[derive(Clone, Copy)]
pub(in crate::root) struct BalanceObservation {
    pub thresholds: BalanceThresholds,
    pub common_limits: Option<(f64, f64)>,
    pub deadline: Option<f64>,
    pub balanced: Option<bool>,
}

pub(super) struct Allocator {
    root: Arc<RootShared>,
    liveness: Arc<Liveness>,
    cluster_stats: Arc<ClusterStats>,
    config: RootConfig,
}

impl Allocator {
    pub fn new(
        root: Arc<RootShared>,
        liveness: Arc<Liveness>,
        cluster_stats: Arc<ClusterStats>,
        config: RootConfig,
    ) -> Self {
        Self { root, liveness, cluster_stats, config }
    }

    pub fn replicas_per_group(&self) -> usize {
        self.config.replicas_per_group
    }

    pub(super) fn schedulable(&self, node: &NodeDesc) -> bool {
        node.status == NodeStatus::Active as i32 && !self.liveness.get(&node.id).is_dead()
    }

    /// Allocate new replica in one group.
    pub async fn allocate_group_replica(
        &self,
        existing_replica_nodes: Vec<u64>,
        wanted_count: usize,
        replica_bytes: u64,
    ) -> Result<Vec<NodeDesc>> {
        let schema = self.root.schema()?;
        let (mut candidates, groups, options) = futures::try_join!(
            schema.list_node(),
            schema.list_group(),
            schema.balance_config(self.config.balance.clone())
        )?;
        candidates
            .retain(|node| self.schedulable(node) && !existing_replica_nodes.contains(&node.id));
        let resources = self
            .cluster_stats
            .node_resources(Duration::from_secs(self.config.liveness_threshold_sec));
        let disk_limit = options.deadline(BalanceDimension::Disk).unwrap_or(100.);
        let mut pair_counts = HashMap::<_, usize>::new();
        for group in &groups {
            for (index, replica) in group.desc.replicas.iter().enumerate() {
                for peer in &group.desc.replicas[..index] {
                    let (left, right) = (replica.node_id, peer.node_id);
                    *pair_counts.entry((left.min(right), left.max(right))).or_default() += 1;
                }
            }
        }
        let mut peers = existing_replica_nodes;
        let mut selected = Vec::with_capacity(wanted_count.min(candidates.len()));
        while selected.len() < wanted_count {
            let Some((index, _)) = candidates.iter().enumerate().min_by_key(|(_, node)| {
                let id = node.id;
                let (disk_risk, excess, free) = resources
                    .get(&id)
                    .filter(|usage| usage.disk_capacity > 0)
                    .map_or((1, 0, 0), |usage| {
                        let projected = usage.disk_used.saturating_add(replica_bytes);
                        let limit = (usage.disk_capacity as f64 * (disk_limit / 100.)) as u64;
                        let excess = projected.saturating_sub(limit);
                        (
                            if excess == 0 { 0 } else { 2 },
                            excess,
                            usage.disk_capacity.saturating_sub(projected),
                        )
                    });
                let reported = node.capacity.as_ref().map_or(0, |capacity| capacity.replica_count);
                let count = reported
                    .saturating_add_signed(self.cluster_stats.get_node_delta(id).replica_count);
                let overlap = peers
                    .iter()
                    .map(|&peer| {
                        pair_counts.get(&(id.min(peer), id.max(peer))).copied().unwrap_or(0)
                    })
                    .sum::<usize>();
                (disk_risk, excess, count, overlap, Reverse(free), id)
            }) else {
                break;
            };
            let node = candidates.swap_remove(index);
            peers.push(node.id);
            selected.push(node);
        }
        Ok(selected)
    }

    /// Select ready groups for a new shard, preferring fewer existing ranges.
    pub async fn place_group_for_shard(
        &self,
        n: usize,
        required_replicas: usize,
        unpublished: &HashSet<u64>,
    ) -> Result<Vec<GroupMetadata>> {
        let schema = self.root.schema()?;
        let available: HashSet<_> = schema
            .list_node()
            .await?
            .iter()
            .filter(|node| self.schedulable(node))
            .map(|node| node.id)
            .collect();
        let mut groups: Vec<_> = schema
            .list_group()
            .await?
            .into_iter()
            .filter(|group| {
                group.desc.id != crate::constants::ROOT_GROUP_ID
                    && !unpublished.contains(&group.desc.id)
                    && group.desc.replicas.len() == required_replicas
                    && group.desc.replicas.iter().all(|replica| {
                        replica.role() == ReplicaRole::Voter && available.contains(&replica.node_id)
                    })
            })
            .collect();
        groups.sort_unstable_by_key(|group| (group.shards.len(), group.desc.id));
        groups.truncate(n);
        Ok(groups)
    }
}
