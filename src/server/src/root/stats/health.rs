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

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use sekas_api::GroupMetadata;
use sekas_api::server::v1::{
    NodeDesc, NodeStatus, RaftRole, ReplicaDesc, ReplicaRole, ReplicaState,
};
use sekas_runtime::time::Instant;

use super::ClusterStats;
use crate::root::liveness::Liveness;

pub(in crate::root) struct ReplicaIssue {
    pub replica: ReplicaDesc,
    pub reason: &'static str,
}

pub(in crate::root) struct GroupHealth<'a> {
    pub group: &'a GroupMetadata,
    pub leader_node_id: Option<u64>,
    pub voters: usize,
    pub has_quorum: bool,
    pub issues: Vec<ReplicaIssue>,
}

pub(in crate::root) struct ClusterHealth<'a> {
    pub groups: Vec<GroupHealth<'a>>,
    pub reporting_nodes: HashSet<u64>,
}

pub(super) struct NodeReplicaReport {
    received_at: Instant,
    states: HashMap<(u64, u64), ReplicaState>,
}

#[derive(Clone, Copy)]
enum NodeHealth<'a> {
    Unavailable(&'static str),
    Unreported,
    Reporting(&'a NodeReplicaReport),
}

impl ClusterStats {
    pub(in crate::root) fn handle_replica_report(&self, node: u64, states: &[ReplicaState]) {
        self.replica_reports.lock().unwrap().insert(
            node,
            NodeReplicaReport {
                received_at: Instant::now(),
                states: states
                    .iter()
                    .map(|state| ((state.group_id, state.replica_id), *state))
                    .collect(),
            },
        );
    }

    pub(in crate::root) fn cluster_health<'a>(
        &self,
        groups: &'a [GroupMetadata],
        nodes: &[NodeDesc],
        liveness: &Liveness,
        max_age: Duration,
    ) -> ClusterHealth<'a> {
        let reports = self.replica_reports.lock().unwrap();
        let now = Instant::now();
        let mut node_health = HashMap::with_capacity(nodes.len());
        let mut reporting_nodes = HashSet::new();
        for node in nodes {
            let health = if node.status == NodeStatus::Decommissioned as i32 {
                NodeHealth::Unavailable("node decommissioned")
            } else if liveness.get(&node.id).is_dead() {
                NodeHealth::Unavailable("node unreachable")
            } else if let Some(report) = reports
                .get(&node.id)
                .filter(|report| now.duration_since(report.received_at) <= max_age)
            {
                reporting_nodes.insert(node.id);
                NodeHealth::Reporting(report)
            } else {
                NodeHealth::Unreported
            };
            node_health.insert(node.id, health);
        }
        let groups = groups.iter().map(|group| group_health(group, &node_health)).collect();
        ClusterHealth { groups, reporting_nodes }
    }
}

impl<'a> NodeHealth<'a> {
    fn replica_state(
        self,
        group: u64,
        replica: u64,
    ) -> Result<Option<&'a ReplicaState>, &'static str> {
        match self {
            Self::Unavailable(reason) => Err(reason),
            // An alive node without a fresh report counts toward quorum. A
            // fresh report that omits the replica is evidence it is unavailable.
            Self::Unreported => Ok(None),
            Self::Reporting(report) => match report.states.get(&(group, replica)) {
                Some(state) if state.term > 0 => Ok(Some(state)),
                Some(_) => Err("Raft uninitialized"),
                None => Err("missing from latest heartbeat"),
            },
        }
    }
}

fn group_health<'a>(
    group: &'a GroupMetadata,
    nodes: &HashMap<u64, NodeHealth<'_>>,
) -> GroupHealth<'a> {
    let mut issues = Vec::new();
    let mut voters = [0; 2];
    let mut available = [0; 2];
    let mut latest = None::<(u64, Option<u64>)>;
    for &replica in &group.desc.replicas {
        let state = nodes
            .get(&replica.node_id)
            .copied()
            .unwrap_or(NodeHealth::Unavailable("node missing"))
            .replica_state(group.desc.id, replica.id);
        // The old and new voter sets both need a majority during joint consensus.
        let (votes, role_issue) = match ReplicaRole::try_from(replica.role) {
            Ok(ReplicaRole::Voter) => ([true, true], None),
            Ok(ReplicaRole::Learner) => ([false, false], Some("learner")),
            Ok(ReplicaRole::IncomingVoter) => ([false, true], Some("incoming voter")),
            Ok(ReplicaRole::DemotingVoter) => ([true, false], Some("demoting voter")),
            Err(_) => ([false, false], Some("unknown replica role")),
        };
        for (index, votes) in votes.into_iter().enumerate() {
            voters[index] += usize::from(votes);
            available[index] += usize::from(votes && state.is_ok());
        }
        if let Some(reason) = state.err().or(role_issue) {
            issues.push(ReplicaIssue { replica, reason });
        }
        if let Ok(Some(state)) = state {
            let leader = (votes.contains(&true) && state.role() == RaftRole::Leader)
                .then_some(replica.node_id);
            // A newer term invalidates the older leader even if the newer
            // heartbeat has yet to identify a leader.
            if latest
                .is_none_or(|(term, node)| (state.term, leader.is_some()) > (term, node.is_some()))
            {
                latest = Some((state.term, leader));
            }
        }
    }
    GroupHealth {
        group,
        leader_node_id: latest.and_then(|(_, leader)| leader),
        voters: voters[1],
        has_quorum: available.into_iter().zip(voters).all(|(up, total)| up > total / 2),
        issues,
    }
}

#[cfg(test)]
mod tests {
    use sekas_api::server::v1::GroupDesc;

    use super::*;

    #[test]
    fn replica_health_uses_current_node_reports_and_membership() {
        let stats = ClusterStats::default();
        let max_age = Duration::from_secs(60);
        let liveness = Liveness::new(max_age);
        let mut group = GroupMetadata::new(
            GroupDesc {
                id: 7,
                replicas: (1..=5)
                    .map(|id| ReplicaDesc { id, node_id: id, role: ReplicaRole::Voter as i32 })
                    .collect(),
                ..Default::default()
            },
            [],
        );
        group.desc.replicas[1].role = ReplicaRole::Learner as i32;
        let nodes: Vec<_> = (1..=4)
            .map(|id| NodeDesc { id, status: NodeStatus::Active as i32, ..Default::default() })
            .collect();
        stats.handle_replica_report(3, &[]);
        stats.handle_replica_report(
            4,
            &[ReplicaState { group_id: 7, replica_id: 4, term: 0, ..Default::default() }],
        );
        let report = |replica_id, term, role: RaftRole| ReplicaState {
            group_id: 7,
            replica_id,
            node_id: replica_id,
            term,
            role: role as i32,
            ..Default::default()
        };
        stats.handle_replica_report(1, &[report(1, 2, RaftRole::Leader)]);
        let health = stats.cluster_health(std::slice::from_ref(&group), &nodes, &liveness, max_age);
        let health = &health.groups[0];
        assert_eq!(health.leader_node_id, Some(1));
        assert!(!health.has_quorum);
        assert_eq!(
            health
                .issues
                .iter()
                .map(|issue| (issue.replica.node_id, issue.reason))
                .collect::<Vec<_>>(),
            [
                (2, "learner"),
                (3, "missing from latest heartbeat"),
                (4, "Raft uninitialized"),
                (5, "node missing"),
            ]
        );

        stats.handle_replica_report(3, &[report(3, 3, RaftRole::Follower)]);
        stats.handle_replica_report(4, &[report(4, 3, RaftRole::Follower)]);
        let get_health =
            || stats.cluster_health(std::slice::from_ref(&group), &nodes, &liveness, max_age);
        let health = get_health();
        assert_eq!(health.groups[0].leader_node_id, None);
        assert!(health.groups[0].has_quorum);
        stats.handle_replica_report(3, &[report(3, 3, RaftRole::Leader)]);
        assert_eq!(get_health().groups[0].leader_node_id, Some(3));
        stats.replica_reports.lock().unwrap().get_mut(&3).unwrap().received_at -= max_age * 2;
        let health = get_health();
        assert_eq!(health.groups[0].leader_node_id, None);
        assert!(health.groups[0].has_quorum);
        assert!(!health.reporting_nodes.contains(&3));

        group.desc.replicas[2].role = ReplicaRole::IncomingVoter as i32;
        group.desc.replicas[3].role = ReplicaRole::IncomingVoter as i32;
        group.desc.replicas[4].role = ReplicaRole::DemotingVoter as i32;
        let health = stats.cluster_health(std::slice::from_ref(&group), &nodes, &liveness, max_age);
        assert!(!health.groups[0].has_quorum);
    }
}
