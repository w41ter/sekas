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

use sekas_api::server::v1::{MoveShardDesc, RaftRole, ReplicaState, ShardDesc};

use super::super::placement::{PlacementChoice, PlacementPlan};
use super::super::{BalanceDecision, PlacementAction, plan_round};
use super::{Fixture, request_fixture};
use crate::root::schedule::action::{
    Action, GroupVersion, MoveShard, TransferLeader as TransferLeaderJob,
};
use crate::{BalanceConfig, BalanceDimension};

#[test]
fn pending_transfer_projects_load_and_allows_independent_placement() {
    let mut fixture = request_fixture(3, &[&[0, 1, 2], &[0, 1, 2], &[0, 1, 2]]);
    for group in &fixture.groups {
        fixture.report_requests(group.id, 0, 1, 60, false);
    }
    let options = BalanceConfig::default();
    let action = Action::TransferLeader(TransferLeaderJob {
        group: 1,
        source: 10,
        target: 11,
        version: GroupVersion { epoch: fixture.groups[0].epoch, term: 1 },
        ..Default::default()
    });
    let next = |fixture: &Fixture, pending: bool| {
        let mut view = fixture.view();
        if pending {
            view.track_placement(action.clone());
        }
        futures::executor::block_on(plan_round(&view, &fixture.config, &options, &fixture.stats))
    };
    let assert_next_target = |plan: &PlacementPlan| {
        assert!(matches!(
            plan.balance(),
            Some(PlacementChoice {
                action: PlacementAction::Leader(transfer),
                dimension: BalanceDimension::WriteUnits,
                node_request: true,
                ..
            }) if transfer.group != 1 && transfer.target_node == 2
        ));
    };
    let measured_max = |plan: &PlacementPlan| {
        plan.decisions
            .iter()
            .find(|(dimension, ..)| *dimension == BalanceDimension::WriteUnits)
            .and_then(|(_, _, observation)| observation.map(|sample| sample.thresholds.max))
    };
    let plan = next(&fixture, true);
    assert_next_target(&plan);
    assert_eq!(measured_max(&plan), Some(180.));

    fixture.states.push(ReplicaState {
        group_id: 1,
        replica_id: 11,
        node_id: 1,
        term: 2,
        role: RaftRole::Leader as i32,
        ..Default::default()
    });
    assert!(fixture.view().samples.leader(1).is_none());
    for pending in [true, false] {
        let warming = next(&fixture, pending);
        assert_next_target(&warming);
        assert_eq!(measured_max(&warming), Some(120.));
    }

    fixture.report_requests(1, 1, 2, 60, true);
    let warming = next(&fixture, false);
    assert_next_target(&warming);
    assert_eq!(measured_max(&warming), Some(120.));

    fixture.report_requests(1, 1, 2, 60, false);
    let plan = next(&fixture, false);
    assert_next_target(&plan);
    assert_eq!(measured_max(&plan), Some(120.));
}

#[test]
fn root_membership_and_leadership_do_not_affect_balance_counts() {
    let mut fixture = request_fixture(2, &[&[0, 1], &[0, 1]]);
    fixture.config.enable_replica_balance = true;
    fixture.report_requests(1, 0, 1, 0, false);
    fixture.report_requests(2, 1, 1, 0, false);
    let root = sekas_schema::ROOT_GROUP_ID;
    fixture.groups.push(sekas_api::server::v1::GroupTopology {
        id: root,
        epoch: 1,
        replicas: fixture.groups[0]
            .replicas
            .iter()
            .map(|replica| sekas_api::server::v1::ReplicaDesc { id: replica.id + 100, ..*replica })
            .collect(),
        ..Default::default()
    });
    let options = BalanceConfig::default();
    let check = |plan: PlacementPlan| {
        assert!(plan.proposal.is_none(), "Root should not trigger a data group move");
        for (kind, max) in
            [(BalanceDimension::LeaderCount, 1.), (BalanceDimension::ReplicaCount, 2.)]
        {
            let measured = plan.decisions.iter().find(|(dimension, ..)| *dimension == kind);
            assert_eq!(
                measured.and_then(|(_, _, observation)| observation.map(|sample| sample.thresholds.max)),
                Some(max)
            );
        }
    };
    check(fixture.plan_placement(&options));

    for leader in [0, 1] {
        fixture.report_requests(root, leader, leader + 1, 0, false);
        let mut view = fixture.view();
        view.track_placement(Action::TransferLeader(TransferLeaderJob {
            group: root,
            source: 110 + leader,
            target: 111 - leader,
            version: GroupVersion { epoch: 1, term: leader + 1 },
            ..Default::default()
        }));
        check(futures::executor::block_on(plan_round(
            &view,
            &fixture.config,
            &options,
            &fixture.stats,
        )));
    }
}

#[test]
fn missing_terms_affect_candidate_voters_until_a_leader_is_known() {
    let mut fixture = request_fixture(3, &[&[0, 1, 2], &[0, 1, 2], &[0, 1, 2]]);
    fixture.config.enable_hot_shard_split = false;
    for group in [1, 2] {
        fixture.report_requests(group, 0, 1, 60, false);
    }
    let options = BalanceConfig::default();
    let initial = fixture.plan_placement(&options);
    assert!(initial.balance().is_none());
    assert!(initial.decisions.iter().any(|(dimension, decision, _)| {
        *dimension == BalanceDimension::WriteUnits
            && matches!(decision, BalanceDecision::Deferred(reason) if reason.contains("missing"))
    }));
    fixture.states.push(ReplicaState {
        group_id: 3,
        replica_id: 32,
        node_id: 2,
        term: 1,
        role: RaftRole::Leader as i32,
        ..Default::default()
    });
    let partial = fixture.plan_placement(&options);
    assert!(matches!(
        partial.balance(),
        Some(PlacementChoice {
            action: PlacementAction::Leader(transfer),
            dimension: BalanceDimension::WriteUnits,
            node_request: true,
            ..
        }) if transfer.src_node == 0 && transfer.target_node == 1
    ));
    assert_eq!(partial.requests[&2], None);

    fixture.report_requests(2, 1, 2, 60, false);
    let balanced = fixture.plan_placement(&options);
    assert!(balanced.decisions.iter().any(|(dimension, decision, thresholds)| {
        *dimension == BalanceDimension::WriteUnits
            && thresholds.is_none()
            && matches!(decision, BalanceDecision::NoAction(reason)
                if reason.contains("for nodes with load estimates"))
    }));

    fixture.report_requests(2, 1, 3, 20, false);
    let blocked = fixture.plan_placement(&options);
    assert!(blocked.decisions.iter().any(|(dimension, decision, thresholds)| {
        *dimension == BalanceDimension::WriteUnits
            && thresholds.is_none()
            && matches!(decision, BalanceDecision::Blocked(reason)
                if reason.contains("Nodes with load estimates remain imbalanced"))
    }));
}

#[test]
fn pending_shard_move_counts_the_range_once_after_target_admission() {
    let mut fixture = request_fixture(4, &[&[0], &[1], &[2], &[3]]);
    fixture.config.enable_hot_shard_split = false;
    for (index, group) in fixture.groups.iter_mut().enumerate() {
        if index < 2 {
            group.shards.push(ShardDesc::whole(10 + group.id, sekas_schema::FIRST_USER_TABLE_ID));
        } else {
            group.shards.clear();
        }
    }
    for group in &fixture.groups {
        fixture.report_requests(group.id, group.id - 1, 1, 50, false);
    }
    let source = &fixture.groups[0];
    let shard = source.shards[1].clone();
    let action = Action::MoveShard(MoveShard {
        desc: MoveShardDesc {
            src_group_id: 1,
            src_group_epoch: source.epoch,
            dest_group_id: 3,
            dest_group_epoch: fixture.groups[2].epoch,
            shard_desc: Some(shard.clone()),
        },
        target_term: 1,
        merge_phase: None,
    });
    let options = BalanceConfig::default();
    let assert_next = |fixture: &Fixture| {
        let mut view = fixture.view();
        view.track_placement(action.clone());
        let plan = futures::executor::block_on(plan_round(
            &view,
            &fixture.config,
            &options,
            &fixture.stats,
        ));
        assert!(matches!(
            plan.balance(),
            Some(PlacementChoice {
                action: PlacementAction::Shard(movement),
                node_request: true,
                ..
            }) if movement.source_group == 2 && movement.target_group == 4
        ));
    };
    assert_next(&fixture);

    fixture.groups[2].shards.push(shard);
    fixture.groups[2].epoch = sekas_api::Epoch(fixture.groups[2].epoch).apply_shard_delta().0;
    fixture.report_requests(3, 2, 2, 50, true);
    assert_next(&fixture);
}
