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

use prometheus::HistogramTimer;
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;

use super::plan::{MoveMergeCandidate, plan_move_merge};
use super::*;
use crate::replica::{validate_shard_move, validate_shard_repartition};
use crate::schedule::{ReplacementStep, replacement_step};

impl Action {
    /// After ownership settles, a shard move only reserves its destination.
    pub(super) fn groups(&self) -> [Option<u64>; 2] {
        match self {
            Self::MoveShard(action) => {
                [action.copying().map(|copy| copy.src_group_id), Some(action.desc.dest_group_id)]
            }
            Self::TransferLeader(action) => [Some(action.group), None],
            Self::MoveReplica(action) => [Some(action.group), None],
            Self::SplitShard(action) => {
                [action.wait_for_move_until.is_none().then_some(action.group), None]
            }
            Self::MergeShards(action) => [Some(action.group), None],
        }
    }

    pub(in crate::root) fn target(&self) -> (&'static str, String) {
        match self {
            Self::MoveShard(a) => (
                "migrate_shard",
                format!(
                    "shard {}: g{} -> g{}",
                    a.desc.get_shard_id(),
                    a.desc.src_group_id,
                    a.desc.dest_group_id
                ),
            ),
            Self::TransferLeader(a) => {
                ("transfer_leader", format!("group {}: r{} -> r{}", a.group, a.source, a.target))
            }
            Self::MoveReplica(a) => (
                "reallocate_replica",
                format!("group {}: r{} -> n{}", a.group, a.outgoing, a.target_node),
            ),
            Self::SplitShard(a) => {
                ("split_shard", format!("group {}, shard {}", a.group, a.shard.id))
            }
            Self::MergeShards(a) => {
                ("merge_shard", format!("group {}, shards {} + {}", a.group, a.left.id, a.right.id))
            }
        }
    }

    pub(super) fn record_attempt(&self) -> HistogramTimer {
        let count = &metrics::RECONCILE_HANDLE_TASK_TOTAL;
        let duration = &metrics::RECONCILE_HANDLE_TASK_DURATION_SECONDS;
        let (counter, histogram) = match self {
            Self::MoveShard(_) => (&count.migrate_shard, &duration.migrate_shard),
            Self::TransferLeader(_) => (&count.transfer_leader, &duration.transfer_leader),
            Self::MoveReplica(_) => (&count.reallocate_replica, &duration.reallocate_replica),
            Self::SplitShard(_) => (&count.split_shard, &duration.split_shard),
            Self::MergeShards(_) => (&count.merge_shard, &duration.merge_shard),
        };
        counter.inc();
        histogram.start_timer()
    }

    pub(super) fn record_retry(&self) {
        let count = &metrics::RECONCILE_RETRY_TASK_TOTAL;
        match self {
            Self::MoveShard(_) => &count.migrate_shard,
            Self::TransferLeader(_) => &count.transfer_leader,
            Self::MoveReplica(_) => &count.reallocate_replica,
            Self::SplitShard(_) => &count.split_shard,
            Self::MergeShards(_) => &count.merge_shard,
        }
        .inc();
    }
}

impl ReconcileScheduler {
    pub(super) async fn step<'a>(
        &self,
        job: &'a BackgroundJob,
        schema: &Schema,
        root_term: u64,
        options: &BalanceConfig,
    ) -> (&'a BackgroundJob, Result<Step>) {
        let task = placement(job);
        let action = task.action.as_ref().expect("placement action");
        if task.request_id.is_some() && !task.started {
            // A queued manual task may be cancelled. Commit the boundary
            // before an RPC can affect a Group, even if Root changes leader.
            return (job, Ok(Step::Started));
        }
        let _timer = action.record_attempt();
        let work = async {
            self.ctx.check_term(schema, root_term).await?;
            match action {
                Action::MoveShard(a) => self.ctx.move_shard(a, schema, root_term, options).await,
                Action::TransferLeader(a) => self.transfer(job.id, a, schema, root_term).await,
                Action::MoveReplica(a) => self.ctx.move_replica(a, schema, root_term).await,
                Action::SplitShard(a) => self.ctx.split(a, schema, root_term).await,
                Action::MergeShards(a) => self.ctx.merge(a, schema, root_term).await,
            }
        };
        let result = sekas_runtime::time::timeout(
            Duration::from_secs(self.ctx.cfg.heartbeat_timeout_sec.max(1)),
            work,
        )
        .await
        .unwrap_or_else(|_| Err(Error::DeadlineExceeded("placement step timed out".into())));
        if let Err(error) = &result
            && let Action::TransferLeader(transfer) = action
            && let Some(deadline) = self.transfer_deadline(job.id)
        {
            warn!("group {} leader transfer: {error}", transfer.group);
            return (job, Ok(transfer_observation(deadline)));
        }
        (job, result)
    }

    async fn transfer(
        &self,
        job_id: u64,
        action: &TransferLeader,
        schema: &Schema,
        term: u64,
    ) -> Result<Step> {
        let Some(group) = schema.get_group_desc(action.group).await? else {
            return Ok(cancelled("Group no longer exists"));
        };
        let reported = schema.group_replica_states(group.id).await?;
        let current = reported
            .iter()
            .filter(|report| is_member(&group, report))
            .max_by_key(|report| raft_state_priority(report));
        if current.is_some_and(|report| {
            report.replica_id == action.target
                && report.term > action.version.term
                && report.role() == RaftRole::Leader
        }) {
            return Ok(done("Target is the current leader"));
        }
        let version = action.version;
        if let Some(deadline) = self.transfer_deadline(job_id) {
            if current.is_some_and(|report| {
                report.term > version.term && report.role() == RaftRole::Leader
            }) {
                return Ok(cancelled("Group leadership or membership changed"));
            }
            return Ok(transfer_observation(deadline));
        }
        if group.epoch != version.epoch
            || current.is_some_and(|report| {
                report.term > version.term
                    || (report.term == version.term
                        && report.role() == RaftRole::Leader
                        && report.replica_id != action.source)
            })
        {
            return Ok(cancelled("Group leadership or membership changed"));
        }
        let Some(target) = group
            .replicas
            .iter()
            .find(|replica| replica.id == action.target && replica.role() == ReplicaRole::Voter)
        else {
            return Ok(cancelled("Target is no longer a voter"));
        };
        let target_active = schema
            .get_node(target.node_id)
            .await?
            .is_some_and(|node| node.status() == NodeStatus::Active);
        let drain_active = match action.draining_node {
            Some(node) => schema.get_node(node).await?.is_some_and(|node| {
                matches!(node.status(), NodeStatus::Draining | NodeStatus::Drained)
            }),
            None => true,
        };
        if !target_active || !drain_active {
            return Ok(Step::Pending("Waiting for leader transfer node status"));
        }
        let source = group
            .replicas
            .iter()
            .find(|replica| replica.id == action.source)
            .ok_or_else(|| Error::InvalidData("leader missing from group descriptor".into()))?;
        let client = self.ctx.shared.transport_manager.find_node_client(source.node_id)?;
        self.ctx.check_term(schema, term).await?;

        let request = GroupRequest {
            group_id: action.group,
            epoch: version.epoch,
            expected_term: Some(version.term),
            request: Some(GroupRequestUnion {
                request: Some(Request::Transfer(TransferRequest {
                    transferee: action.target,
                    only_if_caught_up: true,
                })),
            }),
        };
        // Count the send before awaiting it, including when its response is lost.
        let deadline = Instant::now()
            + self.ctx.cfg.heartbeat_interval()
            + Duration::from_secs(self.ctx.cfg.heartbeat_timeout_sec.max(1));
        self.attempts.lock().unwrap().entry(job_id).or_default().transfer_deadline = Some(deadline);
        let response = client.unary_group_request(request).await?;
        if let Some(error) = response.error {
            return Err(error.into());
        }
        if let Some(Response::Transfer(TransferResponse { rejected: true })) =
            response.response.and_then(|response| response.response)
        {
            return Ok(Step::Pending("Leader declined transfer; waiting for heartbeat"));
        }
        Ok(transfer_observation(deadline))
    }

    fn transfer_deadline(&self, job_id: u64) -> Option<Instant> {
        self.attempts.lock().unwrap().get(&job_id)?.transfer_deadline
    }
}

impl ScheduleContext {
    async fn inspect(&self, group: u64) -> Result<InspectGroupResponse> {
        Ok(self.shared.transport_manager.lazy_group_client(group).inspect_group().await?)
    }

    async fn request_topology_report(&self, inspected: &InspectGroupResponse) -> Result<()> {
        let group = descriptor(inspected)?;
        if let Some(leader) = group.replicas.iter().find(|r| r.id == inspected.leader_id) {
            self.heartbeat_queue
                .try_schedule(vec![HeartbeatTask { node_id: leader.node_id }], Instant::now())
                .await;
        }
        Ok(())
    }

    async fn submit(
        &self,
        schema: &Schema,
        root_term: u64,
        request: GroupRequest,
        expected_term: u64,
        inspected: &InspectGroupResponse,
    ) -> Result<Response> {
        self.check_term(schema, root_term).await?;
        let report_replica =
            match request.request.as_ref().and_then(|request| request.request.as_ref()) {
                Some(Request::GetSplitKey(_)) => None,
                _ => Some(inspected.leader_id),
            };
        let report_node = report_replica.and_then(|id| {
            inspected
                .group
                .as_ref()?
                .replicas
                .iter()
                .find(|replica| replica.id == id)
                .map(|replica| replica.node_id)
        });
        let result = self
            .shared
            .transport_manager
            .lazy_group_client(request.group_id)
            .execute_scheduled(request, expected_term)
            .await?;
        if let Some(node_id) = report_node {
            self.heartbeat_queue
                .try_schedule(vec![HeartbeatTask { node_id }], Instant::now())
                .await;
        }
        Ok(result)
    }

    async fn move_shard(
        &self,
        action: &MoveShard,
        schema: &Schema,
        term: u64,
        options: &BalanceConfig,
    ) -> Result<Step> {
        if let Some(MoveMerge::Merge(merge)) = &action.merge_phase {
            return Ok(match self.merge(merge, schema, term).await? {
                Step::Finished(OutcomeKind::Succeeded, _) => done("Shard moved and merged"),
                Step::Finished(_, _) => done("Shard moved, merge skipped"),
                step => step,
            });
        }
        if let Some(MoveMerge::CheckUntil(until)) = action.merge_phase {
            if timestamp_millis() >= until || !self.cfg.enable_auto_shard_merge {
                return Ok(done("Shard ownership has changed"));
            }
            let target = self.inspect(action.desc.dest_group_id).await?;
            return self.prepare_move_merge(action, &target, until, options).await;
        }

        let desc = &action.desc;
        let shard = desc.get_shard_desc();
        let version = GroupVersion { epoch: desc.dest_group_epoch, term: action.target_term };
        let target = self.inspect(desc.dest_group_id).await?;
        let group = descriptor(&target)?;
        if target.shard_migration.as_ref().and_then(|migration| migration.desc.as_ref())
            == Some(desc)
        {
            return Ok(Step::Pending("Group is moving the shard"));
        }
        if group.shard(shard.id).is_some_and(|owned| owned.same_partition(shard)) {
            let source = self.inspect(desc.src_group_id).await?;
            let source_group = descriptor(&source)?;
            if source_group.shard(shard.id).is_some()
                || source.shard_migration.as_ref().and_then(|migration| migration.desc.as_ref())
                    == Some(desc)
            {
                return Ok(Step::Pending("Waiting for source to finish migration"));
            }
            if schema.get_group(desc.src_group_id).await?.is_some_and(|group| {
                group.desc.epoch > desc.src_group_epoch && group.shard(shard.id).is_none()
            }) && schema
                .get_shard(desc.dest_group_id, shard.id)
                .await?
                .is_some_and(|owned| owned.same_partition(shard))
            {
                if action.merge_phase.is_none() {
                    return Ok(done("Shard ownership has changed"));
                }
                let until = timestamp_millis()
                    .saturating_add(self.cfg.liveness_threshold_sec.max(1).saturating_mul(1000));
                return self.prepare_move_merge(action, &target, until, options).await;
            }
            self.request_topology_report(&source).await?;
            self.request_topology_report(&target).await?;
            return Ok(Step::Pending("Waiting for Root to observe shard ownership"));
        }
        if target.shard_migration.is_some() {
            return Ok(Step::Pending("Target group has an active shard migration"));
        }
        if !version.matches(&target) {
            return Ok(cancelled("Target admission version changed"));
        }
        if validate_shard_move(desc).is_err() {
            return Ok(cancelled("Shard placement violates Root Group ownership"));
        }
        // AcquireShard validates source ownership in the Group's migration
        // protocol. An expired source is handled there even after Root changes.
        let req = GroupRequest::accept_shard(
            desc.dest_group_id,
            version.epoch,
            desc.src_group_id,
            desc.src_group_epoch,
            shard,
        );
        self.submit(schema, term, req, version.term, &target).await?;
        Ok(Step::Pending("Waiting for both groups to report ownership"))
    }

    async fn prepare_move_merge(
        &self,
        action: &MoveShard,
        target: &InspectGroupResponse,
        until: u64,
        options: &BalanceConfig,
    ) -> Result<Step> {
        let phase = match plan_move_merge(
            &self.cfg,
            &self.cluster_stats,
            target,
            action.desc.get_shard_desc(),
            options,
        ) {
            MoveMergeCandidate::Merge(merge) => MoveMerge::Merge(merge),
            MoveMergeCandidate::WaitForSamples => {
                self.request_topology_report(target).await?;
                if action.copying().is_none() {
                    return Ok(Step::Pending("Waiting for destination shard load before merge"));
                }
                MoveMerge::CheckUntil(until)
            }
            MoveMergeCandidate::Skip => return Ok(done("Shard ownership has changed")),
        };
        let mut action = action.clone();
        action.merge_phase = Some(phase);
        Ok(Step::Prepared(Box::new(Action::MoveShard(action))))
    }

    async fn split(&self, action: &SplitShard, schema: &Schema, term: u64) -> Result<Step> {
        if action.wait_for_move_until.is_some() {
            return Ok(done("Split ranges applied"));
        }
        let state = self.inspect(action.group).await?;
        let group = descriptor(&state)?;
        let shard = &action.shard;
        if split_applied(|id| group.shard(id), action) {
            if schema
                .get_group(action.group)
                .await?
                .is_some_and(|group| split_applied(|id| group.shard(id), action))
            {
                if self.cfg.enable_auto_shard_merge && action.target_bytes.is_some() {
                    let mut action = action.clone();
                    action.wait_for_move_until = Some(timestamp_millis().saturating_add(
                        self.cfg.liveness_threshold_sec.max(1).saturating_mul(1000),
                    ));
                    return Ok(Step::Prepared(Box::new(Action::SplitShard(action))));
                }
                return Ok(done("Split ranges applied"));
            }
            self.request_topology_report(&state).await?;
            return Ok(Step::Pending("Waiting for Root to observe the split ranges"));
        }
        if group.epoch != action.epoch
            || group.shard(shard.id) != Some(shard)
            || action.prepared.as_ref().is_some_and(|prepared| prepared.term != state.term)
        {
            return Ok(cancelled("Split admission version changed"));
        }
        if let Err(reason) = validate_shard_repartition(group.id) {
            return Ok(cancelled(reason));
        }
        if state.shard_migration.is_some() {
            return Ok(Step::Pending("Group is moving a shard"));
        }
        let Some(prepared) = &action.prepared else {
            let start = action.target_bytes.map(|_| sekas_schema::shard::start_key(shard).to_vec());
            let mut req = GroupRequest::get_split_key(
                group.id,
                action.epoch,
                shard.id,
                start,
                action.target_bytes,
            );
            if let Some(Request::GetSplitKey(request)) =
                req.request.as_mut().and_then(|r| r.request.as_mut())
            {
                request.min_split_side_bytes = self.cfg.min_split_side_bytes();
                request.max_movable_split_bytes = action.max_movable_split_bytes;
            }
            let response = self.submit(schema, term, req, state.term, &state).await?;
            let Response::GetSplitKey(response) = response else {
                return Err(Error::InvalidData("missing split key response".into()));
            };
            let Some(key) = response.split_key else {
                self.cooldowns.record_until(
                    CooldownKey::ShardMaintenance { shard: shard.id },
                    Instant::now() + Duration::from_secs(self.cfg.liveness_threshold_sec.max(1)),
                );
                return Ok(Step::Finished(OutcomeKind::Failed, "Shard has no split point"));
            };
            let mut action = action.clone();
            action.prepared = Some(PreparedSplit {
                new_shard: schema.next_shard_id().await?,
                key,
                term: state.term,
            });
            return Ok(Step::Prepared(Box::new(Action::SplitShard(action))));
        };
        let version = GroupVersion { epoch: action.epoch, term: prepared.term };
        let req = GroupRequest::split_shard(
            group.id,
            version.epoch,
            shard.id,
            prepared.new_shard,
            Some(prepared.key.clone()),
        );
        self.submit(schema, term, req, version.term, &state).await?;
        Ok(Step::Pending("Waiting for the split descriptor"))
    }

    async fn merge(&self, action: &MergeShards, schema: &Schema, term: u64) -> Result<Step> {
        let left = &action.left;
        let right = &action.right;
        let state = self.inspect(action.group).await?;
        let group = descriptor(&state)?;
        if merge_applied(|id| group.shard(id), left, right) {
            if schema
                .get_group(action.group)
                .await?
                .is_some_and(|group| merge_applied(|id| group.shard(id), left, right))
            {
                return Ok(done("Merged range applied"));
            }
            self.request_topology_report(&state).await?;
            return Ok(Step::Pending("Waiting for Root to observe the merged range"));
        }
        let version = action.version;
        if !version.matches(&state)
            || group.shard(left.id) != Some(left)
            || group.shard(right.id) != Some(right)
        {
            return Ok(cancelled("Merge admission version changed"));
        }
        if let Err(reason) = validate_shard_repartition(group.id) {
            return Ok(cancelled(reason));
        }
        if state.shard_migration.is_some() {
            return Ok(Step::Pending("Group is moving a shard"));
        }
        self.submit(
            schema,
            term,
            GroupRequest::merge_shard(group.id, version.epoch, left.id, right.id),
            version.term,
            &state,
        )
        .await?;
        Ok(Step::Pending("Waiting for the merged descriptor"))
    }

    async fn move_replica(&self, action: &MoveReplica, schema: &Schema, term: u64) -> Result<Step> {
        let state = self
            .shared
            .transport_manager
            .lazy_group_client(action.group)
            .inspect_group_with_learner(action.learner.map(|learner| learner.id))
            .await?;
        let group = descriptor(&state)?;
        let target_active = schema
            .get_node(action.target_node)
            .await?
            .is_some_and(|node| node.status() == NodeStatus::Active);
        let Some(learner) = action.learner else {
            if let Some(source) = action.evacuating_node
                && !schema.get_node(source).await?.is_some_and(|node| {
                    matches!(node.status(), NodeStatus::Evacuating | NodeStatus::Evacuated)
                })
            {
                return Ok(cancelled("Node evacuation was stopped"));
            }
            if !target_active {
                return Ok(cancelled("Replica replacement target is no longer active"));
            }
            let action = MoveReplica {
                learner: Some(LearnerAdmission {
                    id: schema.next_replica_id().await?,
                    epoch: group.epoch,
                }),
                ..*action
            };
            return Ok(Step::Prepared(Box::new(Action::MoveReplica(action))));
        };
        let intent = ReplicaReplacement {
            incoming_id: learner.id,
            outgoing_id: action.outgoing,
            target_node: action.target_node,
            add_epoch: learner.epoch,
        };
        let waiting = match replacement_step(&group.group(), intent, target_active)? {
            ReplacementStep::Complete => return Ok(done("Replica membership has changed")),
            ReplacementStep::Cancel => {
                return Ok(cancelled("Replica replacement is no longer eligible"));
            }
            ReplacementStep::Wait => {
                return Ok(Step::Pending("Waiting for Group membership to change"));
            }
            ReplacementStep::AddLearner => "Waiting for learner admission",
            ReplacementStep::CatchUpAndReplace => match &state.learner_progress {
                Some(progress) if progress.receiving_snapshot => "Learner is receiving a snapshot",
                Some(progress) if progress.caught_up && state.leader_id == action.outgoing => {
                    "Waiting to transfer leadership before promoting the learner"
                }
                Some(progress) if progress.caught_up => "Waiting to promote the learner",
                Some(progress) if progress.has_progress => {
                    "Learner is catching up with the Raft log"
                }
                _ => "Waiting for learner to start or report Raft progress",
            },
            ReplacementStep::LeaveJoint => "Waiting to leave joint consensus",
            ReplacementStep::RemoveLearner(_) => "Waiting to remove the outgoing learner",
        };
        let request = GroupRequest {
            group_id: group.id,
            epoch: group.epoch,
            expected_term: None,
            request: Some(GroupRequestUnion {
                request: Some(Request::MoveReplicas(MoveReplicasRequest {
                    replacement: Some(intent),
                    replacement_target_active: target_active,
                    ..Default::default()
                })),
            }),
        };
        self.submit(schema, term, request, state.term, &state).await?;
        Ok(Step::Pending(waiting))
    }
}

fn transfer_observation(deadline: Instant) -> Step {
    if Instant::now() >= deadline {
        Step::Finished(OutcomeKind::Failed, "Leader transfer was not confirmed before its deadline")
    } else {
        Step::Pending("Waiting for heartbeat to confirm leader transfer")
    }
}

impl GroupVersion {
    fn matches(self, state: &InspectGroupResponse) -> bool {
        self.term == state.term
            && state.group.as_ref().is_some_and(|group| self.epoch == group.epoch)
    }
}

fn descriptor(state: &InspectGroupResponse) -> Result<&GroupTopology> {
    state
        .group
        .as_ref()
        .ok_or_else(|| Error::InvalidData("missing group inspection descriptor".into()))
}

fn done(detail: &'static str) -> Step {
    Step::Finished(OutcomeKind::Succeeded, detail)
}

fn cancelled(detail: &'static str) -> Step {
    Step::Finished(OutcomeKind::Cancelled, detail)
}

fn split_applied<'a>(
    shard_by_id: impl Fn(u64) -> Option<&'a ShardDesc>,
    action: &SplitShard,
) -> bool {
    let shard = &action.shard;
    let (Some(old), Some(prepared)) = (&shard.range, &action.prepared) else {
        return false;
    };
    let key = &prepared.key;
    let old_part = shard_by_id(shard.id);
    let new_part = shard_by_id(prepared.new_shard);
    old_part.zip(new_part).is_some_and(|(left, right)| {
        left.table_id == shard.table_id
            && right.table_id == shard.table_id
            && left.range.as_ref().zip(right.range.as_ref()).is_some_and(|(left, right)| {
                (left.start == old.start
                    && &left.end == key
                    && &right.start == key
                    && right.end == old.end)
                    || (right.start == old.start
                        && &right.end == key
                        && &left.start == key
                        && left.end == old.end)
            })
    })
}

fn merge_applied<'a>(
    shard_by_id: impl Fn(u64) -> Option<&'a ShardDesc>,
    left: &ShardDesc,
    right: &ShardDesc,
) -> bool {
    shard_by_id(right.id).is_none()
        && shard_by_id(left.id).is_some_and(|merged| {
            merged.table_id == left.table_id
                && left
                    .range
                    .as_ref()
                    .zip(right.range.as_ref())
                    .zip(merged.range.as_ref())
                    .is_some_and(|((l, r), m)| m.start == l.start && m.end == r.end)
        })
}
