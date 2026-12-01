// Copyright 2024-present The Sekas Authors.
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

use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};

use sekas_api::server::v1::{ReplicaRepair, ScheduleState};
use sekas_runtime::time::Instant;

use super::{ClusterStats, NodeDelta};

pub(in crate::root) struct ReplicaChangeStatus {
    pub group: u64,
    pub change: ReplicaRepair,
    pub repair: bool,
    pub age_s: u64,
}

#[derive(Default)]
pub(super) struct MembershipStats {
    groups: HashMap<u64, GroupChange>,
    node_deltas: HashMap<u64, NodeDelta>,
}

struct GroupChange {
    state: ScheduleState,
    updated_at: Instant,
    started_at: Instant,
}

impl ClusterStats {
    pub fn handle_schedule_update(&self, updates: &[ScheduleState]) {
        self.membership.lock().unwrap().update(updates, None);
    }

    pub(in crate::root) fn handle_heartbeat_schedule_update(
        &self,
        updates: &[ScheduleState],
        requested_at: Instant,
    ) {
        self.membership.lock().unwrap().update(updates, Some(requested_at));
    }

    pub(in crate::root) fn changing_membership(&self) -> HashSet<u64> {
        self.membership
            .lock()
            .unwrap()
            .groups
            .values()
            .filter(|change| is_active(&change.state))
            .map(|change| change.state.group_id)
            .collect()
    }

    pub(in crate::root) fn replica_changes(&self) -> Vec<ReplicaChangeStatus> {
        let mut changes: Vec<_> = self
            .membership
            .lock()
            .unwrap()
            .groups
            .values()
            .filter(|change| is_active(&change.state))
            .map(GroupChange::status)
            .collect();
        changes.sort_unstable_by_key(|status| status.group);
        changes
    }

    pub fn get_node_delta(&self, node: u64) -> NodeDelta {
        self.membership.lock().unwrap().node_deltas.get(&node).cloned().unwrap_or_default()
    }
}

impl MembershipStats {
    fn update(&mut self, updates: &[ScheduleState], requested_at: Option<Instant>) {
        let updated_at = requested_at.unwrap_or_else(Instant::now);
        let mut changed = false;
        for state in updates {
            let entry = self.groups.entry(state.group_id);
            let started_at = match &entry {
                Entry::Occupied(entry) => {
                    let current = entry.get();
                    if !current.accepts(state, requested_at) {
                        continue;
                    }
                    // Keep the age of an ongoing change as the group advances.
                    if is_active(&current.state) && is_active(state) {
                        current.started_at
                    } else {
                        updated_at
                    }
                }
                Entry::Vacant(_) => updated_at,
            };
            entry.insert_entry(GroupChange { state: state.clone(), updated_at, started_at });
            changed = true;
        }
        if changed {
            self.rebuild_node_deltas();
        }
    }

    fn rebuild_node_deltas(&mut self) {
        self.node_deltas.clear();
        // Repair intent marks a group busy. Only pending membership changes
        // contribute to the allocator's projected replica counts.
        for change in self.groups.values() {
            for replica in &change.state.incoming_replicas {
                self.node_deltas.entry(replica.node_id).or_default().replica_count += 1;
            }
            for replica in &change.state.outgoing_replicas {
                self.node_deltas.entry(replica.node_id).or_default().replica_count -= 1;
            }
        }
    }

    pub(super) fn clear(&mut self) {
        self.groups.clear();
        self.node_deltas.clear();
    }
}

impl GroupChange {
    fn accepts(&self, next: &ScheduleState, requested_at: Option<Instant>) -> bool {
        // A heartbeat sent before a recorded update may still show the old state.
        if requested_at.is_some_and(|requested| requested <= self.updated_at) {
            return false;
        }
        match next.epoch.cmp(&self.state.epoch) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => {
                let active = is_active(next);
                let was_active = is_active(&self.state);
                let started = active && !was_active;
                // Completion at the same epoch requires a fresh heartbeat.
                let settled = !active && was_active && requested_at.is_some();
                let learned_repair =
                    self.state.replica_repair.is_none() && next.replica_repair.is_some();
                started || settled || learned_repair
            }
        }
    }

    fn status(&self) -> ReplicaChangeStatus {
        let state = &self.state;
        ReplicaChangeStatus {
            group: state.group_id,
            change: state.replica_repair.clone().unwrap_or_else(|| ReplicaRepair {
                incoming_replicas: state.incoming_replicas.clone(),
                outgoing_replicas: state.outgoing_replicas.clone(),
            }),
            repair: state.replica_repair.is_some(),
            age_s: self.started_at.elapsed().as_secs(),
        }
    }
}

fn is_active(state: &ScheduleState) -> bool {
    !state.incoming_replicas.is_empty()
        || !state.outgoing_replicas.is_empty()
        || state.replica_repair.is_some()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use sekas_api::server::v1::ReplicaDesc;

    use super::*;

    #[test]
    fn replica_change_waits_for_a_heartbeat_requested_after_submission() {
        let stats = ClusterStats::default();
        let started = Instant::now();
        let moving = ScheduleState {
            group_id: 1,
            epoch: 42,
            incoming_replicas: vec![ReplicaDesc { id: 1, node_id: 2, ..Default::default() }],
            ..Default::default()
        };
        let completed = ScheduleState { group_id: 1, epoch: 42, ..Default::default() };
        stats.handle_schedule_update(&[moving]);
        stats.handle_schedule_update(std::slice::from_ref(&completed));
        stats.handle_heartbeat_schedule_update(std::slice::from_ref(&completed), started);
        assert!(stats.changing_membership().contains(&1));
        assert_eq!(stats.get_node_delta(2).replica_count, 1);
        stats.handle_heartbeat_schedule_update(&[completed], started + Duration::from_secs(1));
        assert!(stats.changing_membership().is_empty());
        assert_eq!(stats.get_node_delta(2).replica_count, 0);
    }

    #[test]
    fn removal_only_replica_repair_is_visible_until_it_settles() {
        let stats = ClusterStats::default();
        let earlier_heartbeat = Instant::now();
        let outgoing = ReplicaDesc { id: 8, node_id: 3, ..Default::default() };
        let idle = ScheduleState { group_id: 2, epoch: 3, ..Default::default() };
        let repair = ReplicaRepair { incoming_replicas: vec![], outgoing_replicas: vec![outgoing] };
        stats.handle_schedule_update(&[ScheduleState {
            replica_repair: Some(repair.clone()),
            ..idle.clone()
        }]);
        stats.handle_heartbeat_schedule_update(std::slice::from_ref(&idle), earlier_heartbeat);
        let changes = stats.replica_changes();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].group, 2);
        assert!(changes[0].repair);
        assert_eq!(changes[0].change, repair);
        assert_eq!(stats.get_node_delta(outgoing.node_id).replica_count, 0);
        stats.handle_heartbeat_schedule_update(&[idle], earlier_heartbeat + Duration::from_secs(1));
        assert!(stats.replica_changes().is_empty());
    }
}
