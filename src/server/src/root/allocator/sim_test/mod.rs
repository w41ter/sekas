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

//! Allocator tests supply observations directly to exercise individual
//! decisions, including incomplete reports and in-flight effects.

mod pending;
mod requests;
mod shards;

use std::collections::HashSet;
use std::time::Duration;

use sekas_api::server::v1::*;

use super::placement::{PlacementChoice, PlacementPlan};
use super::{CapacityAction, ClusterStats, PlacementProposal, plan_round};
use crate::root::schedule::ClusterView;
use crate::{BalanceConfig, RootConfig};

impl PlacementPlan {
    fn balance(&self) -> Option<&PlacementChoice> {
        match &self.proposal {
            Some(PlacementProposal::Balance(choice)) => Some(choice),
            _ => None,
        }
    }
}

struct Fixture {
    nodes: Vec<NodeDesc>,
    groups: Vec<GroupTopology>,
    states: Vec<ReplicaState>,
    stats: ClusterStats,
    config: RootConfig,
}

impl Fixture {
    fn new() -> Self {
        Self {
            nodes: vec![NodeDesc {
                id: 1,
                capacity: Some(NodeCapacity::default()),
                ..Default::default()
            }],
            groups: Vec::new(),
            states: Vec::new(),
            stats: ClusterStats::default(),
            config: RootConfig {
                replicas_per_group: 1,
                enable_node_request_balance: false,
                enable_shard_size_balance: true,
                shard_size_balance_tolerance_bytes: 0,
                move_shard_size_limit: 64,
                ..Default::default()
            },
        }
    }

    fn view(&self) -> ClusterView {
        ClusterView::new(
            self.nodes.clone(),
            self.groups.iter().cloned().map(Into::into).collect(),
            self.states.clone(),
            self.nodes.iter().map(|node| node.id).collect(),
            &self.stats,
            Duration::from_secs(self.config.liveness_threshold_sec),
        )
    }

    fn plan_placement(&self, options: &BalanceConfig) -> PlacementPlan {
        futures::executor::block_on(plan_round(&self.view(), &self.config, options, &self.stats))
    }

    fn report_requests(&self, group: u64, leader: u64, term: u64, units: u64, baseline_only: bool) {
        self.report_traffic(group, leader, term, (0, units), baseline_only);
    }

    fn report_traffic(
        &self,
        group: u64,
        leader: u64,
        term: u64,
        (reads, writes): (u64, u64),
        baseline_only: bool,
    ) {
        let group = self.groups.iter().find(|candidate| candidate.id == group).unwrap();
        let replica = group.replicas.iter().find(|replica| replica.node_id == leader).unwrap();
        let mut report = GroupStats {
            group_id: group.id,
            shard_count: group.shards.len() as u64,
            sample: Some(GroupStatsSample {
                replica_id: replica.id,
                group_epoch: group.epoch,
                term,
                elapsed_nanos: 1_000_000_000,
                replication_progress: Some(LeaderReplicationProgress {
                    followers: group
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
                .shards
                .iter()
                .map(|shard| ShardStats {
                    shard_id: shard.id,
                    table_id: shard.table_id,
                    shard_size: 32,
                    range: shard.range.clone(),
                    traffic: Some(ShardTraffic {
                        read_units: Some(0),
                        write_units: Some(0),
                        ..Default::default()
                    }),
                })
                .collect(),
            ..Default::default()
        };
        self.stats.handle_show_group_stats(&report, leader);
        if !baseline_only {
            report.sample.as_mut().unwrap().elapsed_nanos += 1_000_000_000;
            for shard in &mut report.shard_stats {
                let traffic = shard.traffic.as_mut().unwrap();
                traffic.read_units = Some(reads);
                traffic.write_units = Some(writes);
            }
            self.stats.handle_show_group_stats(&report, leader);
        }
    }

    fn plan_capacity(
        &self,
        options: &BalanceConfig,
        creating: usize,
        copying_nodes: HashSet<u64>,
    ) -> Option<CapacityAction> {
        let mut view = self.view();
        view.creating = creating;
        view.copying_nodes = copying_nodes;
        let plan =
            futures::executor::block_on(plan_round(&view, &self.config, options, &self.stats));
        match plan.proposal {
            Some(PlacementProposal::ReduceCapacity(action)) => Some(action),
            _ => None,
        }
    }
}

fn request_fixture(node_count: u64, voters: &[&[u64]]) -> Fixture {
    let mut fixture = Fixture::new();
    fixture.config.enable_node_request_balance = true;
    fixture.config.enable_shard_size_balance = false;
    fixture.config.enable_shard_balance = false;
    fixture.config.enable_replica_balance = false;
    fixture.config.enable_cpu_balance = false;
    fixture.config.enable_memory_balance = false;
    fixture.config.enable_disk_balance = false;
    fixture.config.replicas_per_group = voters[0].len();
    fixture.nodes = (0..node_count).map(|id| NodeDesc { id, ..Default::default() }).collect();
    for (index, voters) in voters.iter().enumerate() {
        let id = index as u64 + 1;
        let (mut group, _) = group_with_sizes(id, &[(id, 32)]);
        group.replicas = voters
            .iter()
            .map(|&node_id| ReplicaDesc {
                id: id * 10 + node_id,
                node_id,
                role: ReplicaRole::Voter as i32,
            })
            .collect();
        fixture.groups.push(group);
    }
    fixture
}

fn group_with_sizes(id: u64, contents: &[(u64, u64)]) -> (GroupTopology, GroupStats) {
    let table_id = sekas_schema::FIRST_USER_TABLE_ID;
    let group = GroupTopology {
        id,
        epoch: 1,
        replicas: vec![ReplicaDesc { id, node_id: 1, role: ReplicaRole::Voter as i32 }],
        shards: contents.iter().map(|(shard, _)| ShardDesc::whole(*shard, table_id)).collect(),
        ..Default::default()
    };
    let stats = GroupStats {
        group_id: id,
        sample: Some(GroupStatsSample {
            group_epoch: group.epoch,
            replica_id: id,
            shard_migration: None,
            ..Default::default()
        }),
        shard_stats: contents
            .iter()
            .map(|&(shard_id, shard_size)| ShardStats {
                shard_id,
                table_id,
                shard_size,
                traffic: None,
                range: None,
            })
            .collect(),
        ..Default::default()
    };
    (group, stats)
}
