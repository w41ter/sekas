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

//! Advances active placement jobs, then admits new work from a cluster
//! snapshot.

pub(super) mod action;
mod cooldown;
mod execute;
mod manual;
mod plan;
#[cfg(test)]
mod scenario_test;
mod status;
mod task;

use std::num::NonZeroUsize;
use std::sync::Mutex as SyncMutex;

use futures::stream::{FuturesUnordered, StreamExt};
use log::warn;
use sekas_api::GroupMetadata;
use sekas_api::server::v1::*;
use sekas_rock::time::timestamp_millis;
use sekas_runtime::sync::{AsyncMutex, Notify};

pub(super) use self::action::{Action, PlacementJob};
use self::action::{
    GroupVersion, LearnerAdmission, MergeShards, MoveMerge, MoveReplica, MoveShard, Outcome,
    OutcomeKind, PreparedSplit, SplitShard, TransferLeader, adjacent_shards,
};
use self::background_job::Job;
use self::cooldown::{CooldownKey, PlacementCooldowns};
use self::plan::{Plan, plan_actions};
use self::status::{BalanceSnapshot, SchedulerSummary, TaskStatus};
pub(super) use self::status::{Policy, TaskState};
pub use self::task::*;
use super::allocator::{Allocator, BalanceDecision};
use super::stats::ShowSnapshot;
use super::*;
use crate::raftgroup::leader_transfer_lag;
use crate::{BalanceConfig, BalanceDimension, Error};

const MIN_POLL_INTERVAL: Duration = Duration::from_millis(20);

pub struct ReconcileScheduler {
    ctx: ScheduleContext,
    // Serializes rounds and records whether the job cache needs recovery.
    poll: AsyncMutex<bool>,
    balance: SyncMutex<BalanceSnapshot>,
    attempts: SyncMutex<HashMap<u64, ExecutionStatus>>,
    wake: Notify,
}

#[derive(Default)]
struct ExecutionStatus {
    fire_at: u64,
    retry_count: u32,
    running: bool,
    waiting: Option<String>,
    transfer_deadline: Option<Instant>,
}

enum RetryDelay {
    Pending,
    Backoff,
}

/// A step reads committed business state, prepares a request, or submits one
/// mutation.
enum Step {
    Started,
    Pending(&'static str),
    Prepared(Action),
    Finished(OutcomeKind, &'static str),
}

pub struct ScheduleContext {
    shared: Arc<RootShared>,
    alloc: Arc<Allocator>,
    heartbeat_queue: Arc<HeartbeatQueue>,
    cluster_stats: Arc<ClusterStats>,
    bg_jobs: Arc<Jobs>,
    cooldowns: PlacementCooldowns,
    cfg: RootConfig,
}

/// Observed cluster state and the reservations made by active and planned jobs.
#[derive(Clone)]
pub(super) struct ClusterView {
    pub(super) groups: Vec<GroupMetadata>,
    pub(super) nodes: Vec<NodeDesc>,
    pub(super) available: HashSet<u64>,
    pub(super) occupied: HashSet<(u64, u64)>,
    changing_membership: HashSet<u64>,
    cooldowns: HashSet<CooldownKey>,
    pub(super) samples: ShowSnapshot,
    pub(super) root_leader: Option<u64>,
    raft_leaders: HashMap<u64, ReplicaState>,
    pub(super) busy: HashSet<u64>,
    pub(super) creating: usize,
    pub(super) unpublished: HashSet<u64>,
    pub(super) copying_nodes: HashSet<u64>,
    pub(super) placements: Vec<Action>,
}

impl ClusterView {
    pub(super) fn new(
        nodes: Vec<NodeDesc>,
        mut groups: Vec<GroupMetadata>,
        states: Vec<ReplicaState>,
        available: HashSet<u64>,
        stats: &ClusterStats,
        max_age: Duration,
    ) -> Self {
        groups.sort_unstable_by_key(|group| group.desc.id);
        let mut view = Self {
            samples: stats.show_snapshot(&groups, max_age),
            root_leader: None,
            raft_leaders: HashMap::new(),
            changing_membership: stats.changing_membership(),
            // A removed replica still occupies its node until cleanup clears its state.
            occupied: states.iter().map(|state| (state.group_id, state.node_id)).collect(),
            nodes,
            groups,
            available,
            cooldowns: HashSet::new(),
            busy: HashSet::new(),
            creating: 0,
            unpublished: HashSet::new(),
            copying_nodes: HashSet::new(),
            placements: Vec::new(),
        };
        view.observe_leaders(&states);
        view.root_leader = view.leader(ROOT_GROUP_ID).map(|leader| leader.node_id);
        view
    }

    fn observe_leaders(&mut self, states: &[ReplicaState]) {
        let mut latest_members = HashMap::new();
        for state in states {
            if !self.group(state.group_id).is_some_and(|group| is_member(&group.desc, state)) {
                continue;
            }
            let latest = latest_members.entry(state.group_id).or_insert(state);
            if raft_state_priority(state) > raft_state_priority(latest) {
                *latest = state;
            }
        }
        // A newer term cancels the old serving report even before a leader is known.
        self.samples.leaders.retain(|group, report| {
            latest_members.get(group).is_none_or(|state| {
                report.term > state.term
                    || (report.term == state.term
                        && (state.role() != RaftRole::Leader
                            || report.replica_id == state.replica_id))
            })
        });
        self.raft_leaders = latest_members
            .into_iter()
            .filter(|(_, state)| state.role() == RaftRole::Leader)
            .map(|(group, state)| (group, *state))
            .collect();
    }

    // Raft role updates let planning attribute load as soon as Root knows the
    // leader. Admission still uses the serving leader and migration report.
    pub(super) fn leader(&self, group: u64) -> Option<ReplicaState> {
        self.samples.leader(group).or_else(|| self.raft_leaders.get(&group).copied())
    }

    pub(super) fn leader_target_on_cooldown(&self, group: u64, replica: u64) -> bool {
        self.cooldowns.contains(&CooldownKey::LeaderTarget { group, replica })
    }

    pub(super) fn leader_target_lag(&self, group: u64, replica: u64) -> Option<u64> {
        self.samples.leader(group)?;
        if self.cooldowns.contains(&CooldownKey::FailedLeaderTarget { group, replica }) {
            return None;
        }
        let progress = self.samples.replication_progress.get(&group)?;
        let follower = progress.followers.iter().find(|follower| follower.replica_id == replica)?;
        leader_transfer_lag(
            progress.last_index,
            follower.matched,
            follower.recent_active,
            follower.receiving_snapshot,
        )
    }

    pub(super) fn shard_on_cooldown(&self, shard: u64) -> bool {
        self.cooldowns.contains(&CooldownKey::ShardMaintenance { shard })
    }

    pub(super) fn group(&self, id: u64) -> Option<&GroupMetadata> {
        self.groups
            .binary_search_by_key(&id, |group| group.desc.id)
            .ok()
            .map(|index| &self.groups[index])
    }

    pub(super) fn group_mut(&mut self, id: u64) -> Option<&mut GroupMetadata> {
        self.groups
            .binary_search_by_key(&id, |group| group.desc.id)
            .ok()
            .map(|index| &mut self.groups[index])
    }

    pub(super) fn replica_targets<'a>(
        &'a self,
        group: &'a GroupDesc,
    ) -> impl Iterator<Item = u64> + 'a {
        self.available.iter().copied().filter(move |&node| {
            !self.copying_nodes.contains(&node)
                && !self.occupied.contains(&(group.id, node))
                && !group.replicas.iter().any(|replica| replica.node_id == node)
        })
    }

    pub(super) fn group_available(&self, id: u64) -> bool {
        !self.busy.contains(&id)
            && !self.unpublished.contains(&id)
            && !self.changing_membership.contains(&id)
    }

    pub(super) fn data_groups(&self) -> &[GroupMetadata] {
        // Groups are sorted by ID, with Root first when present.
        match self.groups.split_first() {
            Some((root, groups)) if root.desc.id == ROOT_GROUP_ID => groups,
            _ => &self.groups,
        }
    }

    pub(super) fn published_data_groups(&self) -> impl Iterator<Item = &GroupMetadata> {
        self.data_groups().iter().filter(|group| !self.unpublished.contains(&group.desc.id))
    }

    pub(super) fn migration_idle(&self, group: u64) -> bool {
        self.samples.leader(group).is_some() && self.samples.migration_idle(group)
    }

    fn version(&self, group: u64) -> Option<GroupVersion> {
        Some(GroupVersion {
            epoch: self.group(group)?.desc.epoch,
            term: self.samples.leader(group)?.term,
        })
    }

    pub(super) fn track_placement(&mut self, action: Action) {
        let groups = action.groups();
        if groups == [None, None] {
            return;
        }
        self.busy.extend(groups.into_iter().flatten());
        match &action {
            Action::MoveShard(action) if let Some(copy) = action.copying() => {
                if let Ok(index) =
                    self.groups.binary_search_by_key(&copy.dest_group_id, |group| group.desc.id)
                {
                    self.copying_nodes.extend(
                        self.groups[index].desc.replicas.iter().map(|replica| replica.node_id),
                    );
                }
            }
            Action::MoveReplica(action) => {
                self.copying_nodes.insert(action.target_node);
            }
            _ => {}
        }
        self.placements.push(action);
    }
}

fn is_member(group: &GroupDesc, state: &ReplicaState) -> bool {
    group
        .replicas
        .iter()
        .any(|replica| replica.id == state.replica_id && replica.node_id == state.node_id)
}

fn raft_state_priority(state: &ReplicaState) -> (u64, bool) {
    (state.term, state.role() == RaftRole::Leader)
}

impl ReconcileScheduler {
    pub fn new(ctx: ScheduleContext) -> Self {
        let balance = BalanceSnapshot::new(&ctx.cfg);
        Self {
            ctx,
            balance: balance.into(),
            poll: Default::default(),
            attempts: Default::default(),
            wake: Notify::new(),
        }
    }

    pub(super) fn reset_status(&self) {
        *self.balance.lock().unwrap() = BalanceSnapshot::new(&self.ctx.cfg);
        self.attempts.lock().unwrap().clear();
        self.ctx.cooldowns.clear();
    }

    pub(super) fn balance_status(&self) -> BalanceSnapshot {
        self.balance.lock().unwrap().clone()
    }

    pub(super) fn scheduler_status(&self, now: u64) -> SchedulerSummary {
        SchedulerSummary::from_tasks(&self.task_statuses(), now)
    }

    pub(super) fn task_statuses(&self) -> Vec<TaskStatus> {
        let mut jobs = self.ctx.bg_jobs.placement_jobs();
        jobs.sort_unstable_by_key(|job| job.id);
        let attempts = self.attempts.lock().unwrap();
        jobs.iter()
            .filter_map(|job| {
                let task = placement(job);
                Some(TaskStatus::new(job.id, task, task.action.as_ref()?, attempts.get(&job.id)))
            })
            .collect()
    }

    pub fn pending_tasks(&self) -> usize {
        self.ctx.bg_jobs.placement_jobs().len()
    }

    pub(super) fn need_reconcile(&self) -> bool {
        self.balance.lock().unwrap().iter().any(|(_, decision)| {
            matches!(
                decision,
                BalanceDecision::ActionNeeded(..)
                    | BalanceDecision::Deferred(_)
                    | BalanceDecision::Blocked(_)
                    | BalanceDecision::Unknown
            )
        })
    }

    pub async fn poll_and_schedule(&self) -> Duration {
        let mut recover = self.poll.lock().await;
        let interval = Duration::from_secs(self.ctx.cfg.schedule_interval_sec.max(1));
        if *recover {
            if let Err(error) = self.ctx.bg_jobs.recover_placement().await {
                warn!("recover placement tasks: {error:?}");
                return interval;
            }
            let active: HashSet<_> =
                self.ctx.bg_jobs.placement_jobs().into_iter().map(|job| job.id).collect();
            self.attempts
                .lock()
                .unwrap()
                .retain(|id, status| status.transfer_deadline.is_some() && active.contains(id));
            *recover = false;
        }
        match self.tick().await {
            Ok(true) => return MIN_POLL_INTERVAL,
            Ok(false) => {}
            Err(error) => {
                *recover = true;
                let mut balance = self.balance.lock().unwrap();
                balance.record_refresh_error(&error);
                self.record_request_loads(&balance, [false; 2]);
                warn!("advance Root scheduling: {error:?}");
                return interval;
            }
        }
        let now = timestamp_millis();
        self.attempts
            .lock()
            .unwrap()
            .values()
            .map(|status| {
                Duration::from_millis(status.fire_at.saturating_sub(now)).max(MIN_POLL_INTERVAL)
            })
            .fold(interval, Duration::min)
    }

    pub(in crate::root) async fn configure_placement(
        &self,
        key: &str,
        value: Option<&str>,
    ) -> Result<()> {
        let _poll = self.poll.lock().await;
        let schema = self.ctx.shared.schema()?;
        match value {
            Some(value) => schema.set_balance_config(key, value).await?,
            None => schema.reset_balance_config(key).await?,
        }
        self.wake();
        Ok(())
    }

    pub(super) fn wake(&self) {
        self.wake.notify_one();
    }

    pub(super) async fn wait(&self, interval: Duration) {
        let _ = sekas_runtime::time::timeout(interval, self.wake.notified()).await;
    }

    async fn tick(&self) -> Result<bool> {
        let schema = self.ctx.shared.schema()?;
        let term = schema.term().await?;
        let mut options = schema.balance_config(self.ctx.cfg.balance.clone()).await?;
        let _step_timer = metrics::RECONCILE_STEP_DURATION_SECONDS.start_timer();
        let (had_due_jobs, mut progress) = self.advance_due_jobs(&schema, term, &options).await?;

        self.ctx.check_term(&schema, term).await?;
        let _check_timer = metrics::RECONCILE_CHECK_DURATION_SECONDS.start_timer();
        if had_due_jobs {
            // Advancing jobs can take long enough for the balance config to change.
            options = schema.balance_config(self.ctx.cfg.balance.clone()).await?;
        }
        // Persist in priority order. The next poll advances the committed jobs.
        for plan in self.plan_next_actions(&schema, &options).await? {
            self.ctx.check_term(&schema, term).await?;
            progress |= self.apply_plan(&schema, plan).await?;
        }
        Ok(progress)
    }

    async fn advance_due_jobs(
        &self,
        schema: &Schema,
        term: u64,
        options: &BalanceConfig,
    ) -> Result<(bool, bool)> {
        let jobs = self.ctx.bg_jobs.placement_jobs();
        let (due, initial_count) = self.prepare_due_jobs(&jobs, options.max_concurrent_tasks);
        let had_due_jobs = !due.is_empty();
        let mut due = due.into_iter();
        let step = |job| self.step(job, schema, term, options);
        let mut running: FuturesUnordered<_> = due.by_ref().take(initial_count).map(step).collect();

        let mut last_write_error = None;
        let mut progress = false;
        // Finish the due batch before returning a write error for recovery.
        while let Some((job, result)) = running.next().await {
            if let Some(next_job) = due.next() {
                self.attempts.lock().unwrap().entry(next_job.id).or_default().running = true;
                running.push(step(next_job));
            }
            match self.apply_step_result(job, result).await {
                Ok(written) => progress |= written,
                Err(error) => last_write_error = Some(error),
            }
        }
        if let Some(error) = last_write_error {
            return Err(error);
        }
        Ok((had_due_jobs, progress))
    }

    /// Collects due jobs and marks the first batch as running under one lock.
    fn prepare_due_jobs<'a>(
        &self,
        jobs: &'a [BackgroundJob],
        max_concurrent_tasks: NonZeroUsize,
    ) -> (Vec<&'a BackgroundJob>, usize) {
        metrics::RECONCILE_SCHEDULER_TASK_QUEUE_SIZE.set(jobs.len() as i64);
        let now = timestamp_millis();
        let limit = max_concurrent_tasks.get();
        let mut attempts = self.attempts.lock().unwrap();
        let mut due = Vec::new();
        for job in jobs {
            if let Some(Action::SplitShard(split)) = &placement(job).action
                && split.wait_for_move_until.is_some_and(|until| now < until)
            {
                continue;
            }
            let status = attempts.entry(job.id).or_default();
            if status.fire_at > now {
                continue;
            }
            if due.len() < limit {
                status.running = true;
            }
            due.push(job);
        }
        let initial_count = due.len().min(limit);
        (due, initial_count)
    }

    /// Returns whether the Root job table was updated. A write error
    /// schedules a retry and is returned for cache recovery.
    async fn apply_step_result(&self, job: &BackgroundJob, result: Result<Step>) -> Result<bool> {
        let (updated, finished) = match result {
            Ok(Step::Pending(reason)) => {
                self.defer(job.id, reason.to_owned(), RetryDelay::Pending);
                return Ok(false);
            }
            Err(error) => {
                placement(job).action.as_ref().unwrap().record_retry();
                self.defer(job.id, error.to_string(), RetryDelay::Backoff);
                return Ok(false);
            }
            Ok(Step::Started) => (PlacementJob { started: true, ..placement(job).clone() }, None),
            Ok(Step::Prepared(action)) => {
                (PlacementJob { action: Some(action), ..placement(job).clone() }, None)
            }
            Ok(Step::Finished(kind, detail)) => {
                let mut updated = placement(job).clone();
                updated.outcome = Some(Outcome {
                    kind: kind as i32,
                    detail: detail.into(),
                    finished_at: timestamp_millis(),
                });
                (updated, Some(kind))
            }
        };
        let new = BackgroundJob { id: job.id, job: Some(Job::Placement(updated)) };
        if let Err(error) = self.ctx.bg_jobs.replace_schedule_job(job, new).await {
            self.defer(job.id, error.to_string(), RetryDelay::Backoff);
            return Err(error);
        }
        self.attempts.lock().unwrap().remove(&job.id);
        if let Some(kind) = finished {
            self.ctx.record_completion_cooldown(placement(job), kind);
        }
        Ok(true)
    }

    async fn plan_next_actions(
        &self,
        schema: &Schema,
        options: &BalanceConfig,
    ) -> Result<Vec<Plan>> {
        let mut view = self.ctx.cluster_view(schema).await?;
        let config = options.effective_root(&self.ctx.cfg);
        let (plans, mut balance) =
            plan_actions(&config, &self.ctx.cluster_stats, &mut view, options).await;
        let fresh = BalanceDimension::REQUESTS
            .map(|kind| balance.thresholds(Policy::Placement(kind)).is_some());
        let mut previous = self.balance.lock().unwrap();
        balance.retain_thresholds(&previous);
        self.record_request_loads(&balance, fresh);
        *previous = balance;
        Ok(plans)
    }

    async fn apply_plan(&self, schema: &Schema, plan: Plan) -> Result<bool> {
        match plan {
            Plan::Placement(mut job) => {
                let now = timestamp_millis();
                if let Some(Action::MoveShard(movement)) = &mut job.action
                    && let Some(previous) =
                        self.ctx.bg_jobs.split_awaiting_move(&movement.desc, now)
                {
                    movement.merge_phase = Some(MoveMerge::AfterCopy(()));
                    job.created_at = placement(&previous).created_at;
                    let next = BackgroundJob { id: previous.id, job: Some(Job::Placement(job)) };
                    self.ctx.bg_jobs.replace_schedule_job(&previous, next).await?;
                    self.attempts.lock().unwrap().remove(&previous.id);
                    return Ok(true);
                }
                job.created_at = now;
                self.ctx
                    .bg_jobs
                    .submit(BackgroundJob { id: 0, job: Some(Job::Placement(job)) }, false)
                    .await?;
                Ok(true)
            }
            Plan::CreateGroup => {
                self.ctx.bg_jobs.submit_create_group_job().await?;
                Ok(true)
            }
            Plan::FinishNodeMaintenance(node) => {
                let mut drained = node.clone();
                drained.status = if node.status() == NodeStatus::Evacuating {
                    NodeStatus::Evacuated
                } else {
                    NodeStatus::Drained
                } as i32;
                // The compare-and-set preserves a concurrent node status change.
                schema.replace_node(&node, &drained).await?;
                Ok(false)
            }
        }
    }

    fn defer(&self, id: u64, reason: String, delay: RetryDelay) {
        let mut attempts = self.attempts.lock().unwrap();
        let status = attempts.entry(id).or_default();
        status.running = false;
        status.waiting = Some(reason);
        let seconds = match delay {
            RetryDelay::Pending => {
                status.retry_count = 0;
                1
            }
            RetryDelay::Backoff => {
                let seconds = (1_u64 << status.retry_count.min(5)).min(30);
                status.retry_count = status.retry_count.saturating_add(1);
                seconds
            }
        };
        status.fire_at = timestamp_millis().saturating_add(seconds * 1000);
    }

    fn record_request_loads(&self, balance: &BalanceSnapshot, fresh: [bool; 2]) {
        if self.ctx.cfg.enable_node_request_balance {
            for (kind, fresh) in BalanceDimension::REQUESTS.into_iter().zip(fresh) {
                metrics::record_request_load(
                    kind,
                    balance.thresholds(Policy::Placement(kind)),
                    fresh,
                );
            }
        }
    }
}

impl ScheduleContext {
    pub(crate) fn new(
        shared: Arc<RootShared>,
        alloc: Arc<Allocator>,
        heartbeat_queue: Arc<HeartbeatQueue>,
        cluster_stats: Arc<ClusterStats>,
        bg_jobs: Arc<Jobs>,
        cfg: RootConfig,
    ) -> Self {
        Self {
            shared,
            alloc,
            heartbeat_queue,
            cluster_stats,
            bg_jobs,
            cooldowns: Default::default(),
            cfg,
        }
    }

    async fn check_term(&self, schema: &Schema, term: u64) -> Result<()> {
        if schema.term().await? != term {
            return Err(Error::NotRootLeader(RootDesc::default(), 0, None));
        }
        Ok(())
    }

    fn record_completion_cooldown(&self, job: &PlacementJob, kind: OutcomeKind) {
        let Some(Action::TransferLeader(transfer)) = job.action.as_ref() else { return };
        let key = match kind {
            OutcomeKind::Succeeded
                if self.cfg.enable_node_request_balance && transfer.draining_node.is_none() =>
            {
                CooldownKey::LeaderTarget { group: transfer.group, replica: transfer.source }
            }
            OutcomeKind::Failed => {
                CooldownKey::FailedLeaderTarget { group: transfer.group, replica: transfer.target }
            }
            _ => return,
        };
        self.cooldowns.record_until(key, Instant::now() + Duration::from_secs(30));
    }

    async fn cluster_view(&self, schema: &Schema) -> Result<ClusterView> {
        let nodes = schema.list_node().await?;
        let groups = schema.list_group().await?;
        let states = schema.list_replica_state().await?;
        let available =
            nodes.iter().filter(|node| self.alloc.schedulable(node)).map(|node| node.id).collect();
        let mut view = ClusterView::new(
            nodes,
            groups,
            states,
            available,
            &self.cluster_stats,
            Duration::from_secs(self.cfg.liveness_threshold_sec),
        );
        // This scheduler runs inside the active Root service. Its own serving
        // node is known even before the first cluster heartbeat after election.
        view.root_leader = Some(self.shared.node_ident.node_id);
        (view.creating, view.unpublished) = self.bg_jobs.creating_groups();
        let mut jobs = self.bg_jobs.placement_jobs();
        jobs.sort_unstable_by_key(|job| job.id);
        for job in jobs {
            let Some(Job::Placement(task)) = job.job else { unreachable!() };
            view.track_placement(task.action.unwrap());
        }
        view.cooldowns = self.cooldowns.active_at(Instant::now());
        Ok(view)
    }
}

fn placement(job: &BackgroundJob) -> &PlacementJob {
    match &job.job {
        Some(Job::Placement(task)) => task,
        _ => unreachable!("expected a placement job"),
    }
}
