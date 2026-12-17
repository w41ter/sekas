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
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use log::{debug, info, warn};
use raft::StateRole;
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::*;

use super::{Action, ActionState};
use crate::error::BusyReason;
use crate::raftgroup::RaftGroupState;
use crate::replica::{ExecCtx, Replica};
use crate::schedule::REPLICA_LOSS_GRACE_PERIOD;
use crate::schedule::event_source::EventSource;
use crate::schedule::provider::GroupProviders;
use crate::schedule::scheduler::ScheduleContext;

pub struct AddLearners {
    pub providers: Arc<GroupProviders>,
    pub learners: Vec<ReplicaDesc>,
}

pub struct RemoveLearners {
    pub providers: Arc<GroupProviders>,
    pub learners: Vec<ReplicaDesc>,
}

pub struct ReplaceVoters {
    providers: Arc<GroupProviders>,
    incoming_voters: Vec<ReplicaDesc>,
    demoting_voters: Vec<ReplicaDesc>,
    catch_up_floor: Option<u64>,
}

impl ReplaceVoters {
    pub fn new(
        providers: Arc<GroupProviders>,
        incoming_voters: Vec<ReplicaDesc>,
        demoting_voters: Vec<ReplicaDesc>,
    ) -> Self {
        Self { providers, incoming_voters, demoting_voters, catch_up_floor: None }
    }

    async fn wait_for_learners(
        &mut self,
        task_id: u64,
        replica: &Replica,
        term: u64,
        group: &GroupDesc,
    ) -> ActionState {
        if let Some(learner) = self.incoming_voters.iter().find(|learner| {
            !group.replicas.iter().any(|r| r.id == learner.id && r.role() == ReplicaRole::Learner)
        }) {
            warn!(
                "group {} task {task_id} cannot promote missing learner {}",
                group.id, learner.id
            );
            return ActionState::Aborted;
        }

        // Sample the Raft worker after observing the learners in the applied
        // descriptor.
        let Some(raft) = replica.raft_node().raft_group_state().await else {
            self.providers.raft_state.watch(task_id);
            return ActionState::Pending(None);
        };
        if raft.hs.term != term || raft.ss.raft_state != StateRole::Leader {
            return ActionState::Aborted;
        }

        let required = learner_match_index(&mut self.catch_up_floor, &raft);
        let lagging = self.incoming_voters.iter().find(|learner| {
            !raft.peers.get(&learner.id).is_some_and(|peer| {
                peer.recent_active && !peer.receiving_snapshot && peer.matched >= required
            })
        });
        let Some(lagging) = lagging else { return ActionState::Done };

        // Release the configuration lock if a learner has failed, so repair can replan.
        if let Some(lost) =
            self.providers.raft_state.lost_peers_for(term, REPLICA_LOSS_GRACE_PERIOD)
            && let Some(learner) = self.incoming_voters.iter().find(|learner| {
                lost.contains(&learner.id)
                    && raft.peers.get(&learner.id).is_some_and(|peer| peer.might_lost)
            })
        {
            warn!(
                "group {} task {task_id} cannot promote unreachable learner {}",
                group.id, learner.id
            );
            return ActionState::Aborted;
        }

        let progress = raft.peers.get(&lagging.id);
        debug!(
            "group {} task {task_id} waiting for learner {}. matched={:?}, required={required}, receiving_snapshot={:?}, recent_active={:?}",
            group.id,
            lagging.id,
            progress.map(|peer| peer.matched),
            progress.map(|peer| peer.receiving_snapshot),
            progress.map(|peer| peer.recent_active),
        );
        self.providers.raft_state.watch(task_id);
        ActionState::Pending(None)
    }
}

const MAX_LEARNER_PROMOTION_LAG: u64 = 1000;

fn learner_match_index(floor: &mut Option<u64>, raft: &RaftGroupState) -> u64 {
    let floor = *floor.get_or_insert(raft.applied);
    floor.max(raft.committed.saturating_sub(MAX_LEARNER_PROMOTION_LAG))
}

#[crate::async_trait]
impl Action for AddLearners {
    async fn setup(&mut self, task_id: u64, ctx: &mut ScheduleContext<'_>) -> ActionState {
        let changes =
            ChangeReplicas { changes: self.learners.iter().map(replica_as_learner).collect() };
        let cc = ChangeReplicasRequest { change_replicas: Some(changes) };
        let req = Request::ChangeReplicas(cc);
        let exec_ctx = ExecCtx::with_epoch(ctx.replica.epoch());
        let action_state =
            try_execute(&ctx.replica, exec_ctx, task_id, &req, "adding learners").await;
        if matches!(&action_state, ActionState::Done) {
            self.providers.descriptor.watch(task_id);
        }
        action_state
    }

    async fn poll(&mut self, task_id: u64, ctx: &mut ScheduleContext<'_>) -> ActionState {
        let replicas = self.providers.descriptor.replicas();
        let mut learners = self.learners.iter().map(|r| r.id).collect::<HashSet<_>>();
        for replica in &replicas {
            if replica.role == ReplicaRole::Learner as i32 {
                learners.remove(&replica.id);
            }
        }
        if learners.is_empty() {
            let group_id = ctx.group_id;
            let replica_id = ctx.replica_id;
            info!("group {group_id} replica {replica_id} task {task_id} adding learners step done");

            ActionState::Done
        } else {
            self.providers.descriptor.watch(task_id);
            ActionState::Pending(None)
        }
    }
}

#[crate::async_trait]
impl Action for RemoveLearners {
    async fn setup(&mut self, task_id: u64, ctx: &mut ScheduleContext<'_>) -> ActionState {
        if self.learners.is_empty() {
            return ActionState::Done;
        }
        let changes = ChangeReplicas {
            changes: self.learners.iter().map(replica_as_outgoing_voter).collect(),
        };
        let cc = ChangeReplicasRequest { change_replicas: Some(changes) };
        let req = Request::ChangeReplicas(cc);
        let exec_ctx = ExecCtx::with_epoch(ctx.replica.epoch());
        let action_state =
            try_execute(&ctx.replica, exec_ctx, task_id, &req, "removing learners").await;
        if matches!(&action_state, ActionState::Done) {
            self.providers.descriptor.watch(task_id);
        }
        action_state
    }

    async fn poll(&mut self, task_id: u64, ctx: &mut ScheduleContext<'_>) -> ActionState {
        let replicas = self.providers.descriptor.replicas();

        let learners = self.learners.iter().map(|r| r.id).collect::<HashSet<_>>();
        for replica in &replicas {
            if learners.contains(&replica.id) {
                self.providers.descriptor.watch(task_id);
                return ActionState::Pending(None);
            }
        }

        let group_id = ctx.group_id;
        let replica_id = ctx.replica_id;
        info!("group {group_id} replica {replica_id} task {task_id} removing learners step done");

        ActionState::Done
    }
}

#[crate::async_trait]
impl Action for ReplaceVoters {
    async fn setup(&mut self, task_id: u64, ctx: &mut ScheduleContext<'_>) -> ActionState {
        let mut exec_ctx = ExecCtx::with_epoch(ctx.replica.epoch());
        if !self.incoming_voters.is_empty() {
            let group = ctx.replica.group_desc();
            match self.wait_for_learners(task_id, &ctx.replica, ctx.current_term, &group).await {
                ActionState::Done => {}
                state => return state,
            }
            exec_ctx.epoch = group.epoch;
            exec_ctx.expected_term = Some(ctx.current_term);
        }

        let mut changes =
            self.incoming_voters.iter().map(replica_as_incoming_voter).collect::<Vec<_>>();
        changes.extend(self.demoting_voters.iter().map(replica_as_outgoing_voter));
        let cc = ChangeReplicasRequest { change_replicas: Some(ChangeReplicas { changes }) };
        let req = Request::ChangeReplicas(cc);
        let action_state =
            try_execute(&ctx.replica, exec_ctx, task_id, &req, "replacing voters").await;
        if matches!(&action_state, ActionState::Done) {
            self.providers.descriptor.watch(task_id);
        }
        action_state
    }

    async fn poll(&mut self, task_id: u64, ctx: &mut ScheduleContext<'_>) -> ActionState {
        let replicas = self.providers.descriptor.replicas();

        let mut incoming_voters = self.incoming_voters.iter().map(|r| r.id).collect::<HashSet<_>>();
        let demoting_voters = self.demoting_voters.iter().map(|r| r.id).collect::<HashSet<_>>();
        let mut pending_demotions = HashSet::new();
        for replica in &replicas {
            if replica.role == ReplicaRole::Voter as i32 {
                incoming_voters.remove(&replica.id);
            }
            if demoting_voters.contains(&replica.id) && replica.role != ReplicaRole::Learner as i32
            {
                pending_demotions.insert(replica.id);
            }
        }
        if incoming_voters.is_empty() && pending_demotions.is_empty() {
            let group_id = ctx.group_id;
            let replica_id = ctx.replica_id;
            info!(
                "group {group_id} replica {replica_id} task {task_id} replacing voters step done"
            );

            ActionState::Done
        } else {
            self.providers.descriptor.watch(task_id);
            ActionState::Pending(None)
        }
    }
}

async fn try_execute(
    replica: &Replica,
    exec_ctx: ExecCtx,
    task_id: u64,
    request: &Request,
    desc: &'static str,
) -> ActionState {
    use crate::Error;

    let info = replica.replica_info();
    let group_id = info.group_id;
    let replica_id = info.replica_id;

    match replica.try_execute(exec_ctx, request).await {
        Err(Error::ServiceIsBusy(
            BusyReason::AclGuard | BusyReason::PendingConfigChange | BusyReason::Moving,
        )) => ActionState::Pending(Some(Duration::from_millis(100))),
        Err(e) => {
            warn!("group {group_id} replica {replica_id} task {task_id} abort {desc}: {e}");
            ActionState::Aborted
        }
        Ok(crate::replica::ReplicaOutcome::Ready(_)) => {
            info!("group {group_id} replica {replica_id} task {task_id} execute {desc} success");
            ActionState::Done
        }
    }
}

fn replica_as_learner(r: &ReplicaDesc) -> ChangeReplica {
    ChangeReplica {
        replica_id: r.id,
        node_id: r.node_id,
        change_type: ChangeReplicaType::AddLearner as i32,
    }
}

fn replica_as_incoming_voter(r: &ReplicaDesc) -> ChangeReplica {
    ChangeReplica {
        replica_id: r.id,
        node_id: r.node_id,
        change_type: ChangeReplicaType::Add as i32,
    }
}

fn replica_as_outgoing_voter(r: &ReplicaDesc) -> ChangeReplica {
    ChangeReplica {
        replica_id: r.id,
        node_id: r.node_id,
        change_type: ChangeReplicaType::Remove as i32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn learner_match_index_keeps_the_initial_applied_floor() {
        let mut floor = None;
        let mut raft = RaftGroupState { applied: 500, committed: 600, ..Default::default() };
        assert_eq!(learner_match_index(&mut floor, &raft), 500);

        raft.applied = 900;
        raft.committed = 950;
        assert_eq!(learner_match_index(&mut floor, &raft), 500);

        raft.committed = 1600;
        assert_eq!(learner_match_index(&mut floor, &raft), 600);
    }
}
