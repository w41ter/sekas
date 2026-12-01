// Copyright 2024-present The Sekas Authors.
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

//! Heartbeat statistics and the views used by Root scheduling and SHOW.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sekas_api::server::v1::{
    GroupDesc, GroupStats, MoveShardDesc, NodeDesc, NodeResourceUsage, ReplicaDesc, ReplicaProgress,
};
use sekas_runtime::time::Instant;

mod health;
mod membership;
mod show;

use health::NodeReplicaReport;
pub(super) use health::{ClusterHealth, GroupHealth, ReplicaIssue};
use membership::MembershipStats;
pub(super) use show::{RequestUnits, ShowMetrics, ShowSnapshot, TrafficRates};

#[derive(Clone, Default)]
pub struct NodeDelta {
    pub replica_count: i64,
}

#[derive(Default, Clone)]
pub struct ClusterStats {
    membership: Arc<Mutex<MembershipStats>>,
    show_stats: Arc<Mutex<show::ShowStats>>,
    node_resources: Arc<Mutex<HashMap<u64, NodeResourceSample>>>,
    replica_progress: Arc<Mutex<HashMap<(u64, u64, u64), ReplicaProgress>>>,
    replica_reports: Arc<Mutex<HashMap<u64, NodeReplicaReport>>>,
}

#[derive(Default)]
struct NodeResourceSample {
    // Placement uses the latest report as received. SHOW can fill in fields
    // from earlier reports when a heartbeat omits them.
    current: Option<(Instant, NodeResourceUsage)>,
    displayed: NodeResourceUsage,
}

impl NodeResourceSample {
    fn update(&mut self, resources: Option<NodeResourceUsage>) {
        self.current = resources.map(|usage| (Instant::now(), usage));
        let Some(usage) = resources else { return };
        let displayed = &mut self.displayed;
        displayed.cpu_used = usage.cpu_used.or(displayed.cpu_used);
        if usage.cpu_capacity > 0. {
            displayed.cpu_capacity = usage.cpu_capacity;
        }
        // A zero capacity means the metric is absent. Its usage can be zero.
        if usage.memory_capacity > 0 {
            displayed.memory_used = usage.memory_used;
            displayed.memory_capacity = usage.memory_capacity;
        }
        if usage.disk_capacity > 0 {
            displayed.disk_used = usage.disk_used;
            displayed.disk_capacity = usage.disk_capacity;
        }
    }
}

impl ClusterStats {
    pub(super) fn new(cfg: &crate::RootConfig) -> Self {
        Self {
            show_stats: Arc::new(Mutex::new(show::ShowStats::with_merge_quiet_tracking(
                cfg.shard_merge_write_qps,
                Duration::from_secs(cfg.liveness_threshold_sec),
            ))),
            ..Self::default()
        }
    }

    pub(super) fn reported_migration(
        &self,
        group: u64,
        max_age: Duration,
    ) -> Option<MoveShardDesc> {
        self.show_stats.lock().unwrap().reported_migration(group, max_age)
    }

    pub(super) fn handle_node_resources(&self, node: u64, resources: Option<NodeResourceUsage>) {
        self.node_resources.lock().unwrap().entry(node).or_default().update(resources);
    }

    pub(super) fn node_resources(&self, max_age: Duration) -> HashMap<u64, NodeResourceUsage> {
        let now = Instant::now();
        self.node_resources
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(&node, sample)| {
                let (sampled, resources) = sample.current?;
                (now.duration_since(sampled) <= max_age).then_some((node, resources))
            })
            .collect()
    }

    pub(super) fn display_node_resources(&self) -> HashMap<u64, NodeResourceUsage> {
        self.node_resources
            .lock()
            .unwrap()
            .iter()
            .map(|(&node, sample)| (node, sample.displayed))
            .collect()
    }

    pub(super) fn display_replica_progress(
        &self,
        group: u64,
        replica: &ReplicaDesc,
        current: Option<ReplicaProgress>,
    ) -> Option<ReplicaProgress> {
        // A cached sample belongs to this replica on this node.
        let key = (group, replica.id, replica.node_id);
        let mut samples = self.replica_progress.lock().unwrap();
        if let Some(progress) = current {
            samples.insert(key, progress);
            Some(progress)
        } else {
            samples.get(&key).copied()
        }
    }

    pub(super) fn retain_display_samples(&self, nodes: &[NodeDesc], groups: &[GroupDesc]) {
        self.show_stats.lock().unwrap().retain(groups);
        let node_ids: HashSet<_> = nodes.iter().map(|node| node.id).collect();
        self.node_resources.lock().unwrap().retain(|node, _| node_ids.contains(node));
        self.replica_reports.lock().unwrap().retain(|node, _| node_ids.contains(node));
        let replicas: HashSet<_> = groups
            .iter()
            .flat_map(|group| {
                group.replicas.iter().map(|replica| (group.id, replica.id, replica.node_id))
            })
            .collect();
        self.replica_progress.lock().unwrap().retain(|replica, _| replicas.contains(replica));
    }

    pub(super) fn handle_show_group_stats(&self, group_stats: &GroupStats, node_id: u64) -> bool {
        self.show_stats.lock().unwrap().update(group_stats, node_id)
    }

    pub(super) fn show_snapshot(&self, groups: &[GroupDesc], max_age: Duration) -> ShowSnapshot {
        self.show_stats.lock().unwrap().snapshot(groups, max_age)
    }

    pub fn reset(&self) {
        self.membership.lock().unwrap().clear();
        self.show_stats.lock().unwrap().clear();
        self.node_resources.lock().unwrap().clear();
        self.replica_progress.lock().unwrap().clear();
        self.replica_reports.lock().unwrap().clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn show_uses_cached_node_values_without_refreshing_placement_inputs() {
        let stats = ClusterStats::default();
        let latest = NodeResourceUsage {
            cpu_used: Some(2.),
            cpu_capacity: 8.,
            memory_used: 14,
            memory_capacity: 16,
            disk_used: 10,
            disk_capacity: 100,
            ..Default::default()
        };
        stats.handle_node_resources(1, Some(latest));
        stats.handle_node_resources(
            1,
            Some(NodeResourceUsage { disk_used: 0, disk_capacity: 100, ..Default::default() }),
        );
        let displayed = stats.display_node_resources()[&1];
        assert_eq!(displayed.cpu_used, Some(2.));
        assert_eq!(displayed.memory_used, 14);
        assert_eq!(displayed.disk_used, 0);
        let fresh = stats.node_resources(Duration::from_secs(5))[&1];
        assert_eq!(fresh.cpu_used, None);
        assert_eq!(fresh.memory_capacity, 0);
        stats.handle_node_resources(1, None);
        assert!(!stats.node_resources(Duration::from_secs(5)).contains_key(&1));
        assert_eq!(stats.display_node_resources()[&1], displayed);
    }
}
