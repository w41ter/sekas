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

#[cfg(test)]
mod acl_tests;
mod eval;
pub mod fsm;
mod local_txn;
pub(crate) mod metrics;
mod move_shard;
mod pending;
pub mod retry;
mod shard_size;
mod state;
mod traffic;
mod write_view;

use std::sync::atomic::AtomicI32;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Instant;

use futures::channel::mpsc;
use log::{info, trace, warn};
use sekas_api::Epoch;
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::*;
use sekas_client::trace::{TraceFutureExt, local_span, span_name};
use serde::Serialize;

use self::eval::latch::{LatchMode, RowLatchAcquisition, RowLatchGuard, RowLatches, write_keys};
pub(crate) use self::eval::merge_scan_response;
use self::fsm::WatchEvent;
use self::local_txn::{LocalTxnManager, PendingLocalTxnGuard};
use self::metrics::{LockMetrics, WriteMetrics, WriteStage};
use self::pending::{PendingMutationOverlay, ProposalWatcher};
use self::shard_size::ShardSizeCache;
pub use self::state::{LeaseState, LeaseStateObserver};
use self::write_view::{PendingWriteView, WriteEvalContext};
use crate::constants::ROOT_GROUP_ID;
use crate::engine::{GroupEngine, WriteBatch};
use crate::error::BusyReason;
use crate::node::txn_resolver::{ResolverWaitState, TxnRef, TxnResolver};
use crate::raftgroup::metrics::REPLICA_ROW_LATCH_ACQUIRE_DURATION_SECONDS;
use crate::raftgroup::{
    RaftGroup, ReadPolicy, WorkerPerfContext, perf_point_micros, write_initial_state,
};
use crate::read_io::ReadIo;
use crate::replica::eval::WriteEvalResult;
use crate::schedule::{MoveReplicasProvider, validate_move_replicas};
use crate::serverpb::v1::*;
use crate::{Error, RaftConfig, ReplicaConfig, Result};

#[derive(Debug, Default, Clone, Serialize)]
pub struct ReplicaPerfContext {
    pub raft: Box<WorkerPerfContext>,
    pub take_acl_guard: u64,
    pub propose: u64,
}

pub struct ReplicaInfo {
    pub replica_id: u64,
    pub group_id: u64,
    pub node_id: u64,
    local_state: AtomicI32,
}

#[allow(dead_code)]
enum MetaAclLockGuard<'a> {
    Read(tokio::sync::RwLockReadGuard<'a, ()>),
    Write(tokio::sync::RwLockWriteGuard<'a, ()>),
}

struct MetaAclGuard<'a> {
    guard: Option<MetaAclLockGuard<'a>>,
    metrics: &'static LockMetrics,
    acquired_at: Instant,
}

impl Drop for MetaAclGuard<'_> {
    fn drop(&mut self) {
        let held = self.acquired_at.elapsed();
        drop(self.guard.take());
        self.metrics.hold.observe(held.as_secs_f64());
    }
}

/// ExecCtx contains the required infos during request execution.
#[derive(Default, Clone)]
pub struct ExecCtx {
    pub group_id: u64,
    pub replica_id: u64,

    /// Shard ID and destination migration epoch carried by a forwarded request.
    forwarded_shard: Option<(u64, u64)>,
    /// The group epoch carried in this request.
    pub epoch: u64,
    /// Admission term of a fixed control-plane step, when requested by Root.
    pub expected_term: Option<u64>,

    /// The current term of leader.
    pub current_term: u64,

    pub watch_event_sender: Option<WatchEventSender>,

    /// The move shard desc, filled by `check_request_early`.
    move_shard_desc: Option<MoveShardDesc>,
    /// Keep tombstones until the source merges both sides of a moving shard
    /// scan.
    pub(crate) scan_with_tombstones: bool,
    pub(crate) scan_through_key: Option<Vec<u8>>,
    /// Completion point for resolver-issued cleanup on the current local
    /// replica.
    intent_cleanup: Option<IntentCleanupWait>,
}

#[derive(Clone, Debug)]
pub struct PartialForward {
    pub response: Response,
    pub parts: Vec<ForwardPart>,
}

#[derive(Clone, Debug)]
pub struct ForwardPart {
    pub indexes: Vec<usize>,
    pub request: Request,
    pub forward_ctx: crate::node::move_shard::ForwardCtx,
}

type WatchEventSender = mpsc::UnboundedSender<WatchEvent>;
type WatcherSender = std::sync::mpsc::Sender<((u64, Box<[u8]>), WatchEventSender)>;

pub struct Replica
where
    Self: Send,
{
    info: Arc<ReplicaInfo>,
    group_engine: GroupEngine,
    read_io: Arc<ReadIo>,
    raft_group: RaftGroup,
    watcher_sender: WatcherSender,
    lease_state: Arc<Mutex<LeaseState>>,
    move_replicas_provider: Arc<MoveReplicasProvider>,
    meta_acl: Arc<tokio::sync::RwLock<()>>,
    latch_mgr: RowLatches,
    txn_resolver: Arc<TxnResolver>,
    local_txn_mgr: LocalTxnManager,
    pending_overlay: PendingMutationOverlay,
    write_view: PendingWriteView,
    traffic: traffic::ReplicaTraffic,
    shard_sizes: Mutex<ShardSizeCache>,
    sekas_client: sekas_client::SekasClient,
    cfg: ReplicaConfig,
}

impl Replica {
    /// Create new instance of the specified raft group.
    pub async fn create(
        replica_id: u64,
        target_desc: &GroupTopology,
        raft_config: &RaftConfig,
        raft_engine: &raft_engine::Engine,
    ) -> Result<()> {
        if target_desc.id == ROOT_GROUP_ID {
            for shard in &target_desc.shards {
                validate_shard_placement(target_desc.id, shard)?;
            }
        }
        let eval_results = target_desc
            .shards
            .iter()
            .cloned()
            .map(eval::add_shard)
            .map(eval::WriteEvalResult::into_eval_result_without_writes)
            .collect::<Vec<_>>();
        write_initial_state(
            raft_config,
            raft_engine,
            replica_id,
            target_desc.replicas.clone(),
            eval_results,
        )
        .await?;
        Ok(())
    }

    /// Open the existed replica of raft group.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        info: Arc<ReplicaInfo>,
        lease_state: Arc<Mutex<LeaseState>>,
        raft_group: RaftGroup,
        group_engine: GroupEngine,
        read_io: Arc<ReadIo>,
        sekas_client: sekas_client::SekasClient,
        txn_resolver: Arc<TxnResolver>,
        move_replicas_provider: Arc<MoveReplicasProvider>,
        watcher_sender: WatcherSender,
        cfg: ReplicaConfig,
    ) -> Self {
        let pending_overlay = PendingMutationOverlay::default();
        let write_view = PendingWriteView::new(pending_overlay.clone());
        Replica {
            info,
            group_engine,
            read_io,
            raft_group,
            lease_state,
            watcher_sender,
            move_replicas_provider,
            meta_acl: Arc::default(),
            latch_mgr: RowLatches::default(),
            txn_resolver,
            local_txn_mgr: LocalTxnManager::default(),
            pending_overlay,
            write_view,
            traffic: traffic::ReplicaTraffic::default(),
            shard_sizes: Mutex::default(),
            sekas_client,
            cfg,
        }
    }

    /// Shutdown this replicas with the newer `GroupTopology`.
    pub async fn shutdown(&self, _actual_desc: &GroupTopology) -> Result<()> {
        // TODO(walter) check actual desc.
        self.info.terminate();

        {
            let mut lease_state = self.lease_state.lock().unwrap();
            lease_state.terminate();
        }
        self.raft_group.terminate().await;

        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum IntentCleanupWait {
    Appended,
    Applied,
}

impl Replica {
    /// Execute a group request. The caller drives data writes to completion
    /// so an enqueued proposal retains its latches and its apply receipt.
    pub(crate) async fn execute(
        &self,
        exec_ctx: &mut ExecCtx,
        request: &Request,
    ) -> Result<Response> {
        self.execute_request(exec_ctx, request, false).await
    }

    pub(crate) fn execute_intent_cleanup<'a>(
        &'a self,
        origin: &'a ExecCtx,
        request: &'a Request,
        wait: IntentCleanupWait,
    ) -> futures::future::BoxFuture<'a, Result<Response>> {
        Box::pin(async move {
            let mut ctx = ExecCtx {
                epoch: self.epoch(),
                forwarded_shard: origin.forwarded_shard,
                expected_term: (wait == IntentCleanupWait::Appended && origin.current_term != 0)
                    .then_some(origin.current_term),
                intent_cleanup: Some(wait),
                ..Default::default()
            };
            self.execute(&mut ctx, request).await
        })
    }

    /// Execute without waiting for the metadata lock.
    pub(crate) async fn try_execute(
        &self,
        mut exec_ctx: ExecCtx,
        request: &Request,
    ) -> Result<Response> {
        self.execute_request(&mut exec_ctx, request, true).await
    }

    async fn execute_request(
        &self,
        exec_ctx: &mut ExecCtx,
        request: &Request,
        try_acl: bool,
    ) -> Result<Response> {
        exec_ctx.scan_through_key = None;
        let acl_guard = self.admit(exec_ctx, request, try_acl).await?;
        match request {
            request if is_data_write(request) => {
                self.execute_write(exec_ctx, request, acl_guard, try_acl).await
            }
            Request::Get(req) => self.execute_get(exec_ctx, req, acl_guard).await,
            Request::Scan(req) => {
                self.execute_scan(exec_ctx, request, req, acl_guard, try_acl).await
            }
            _ => {
                self.evaluate_command(exec_ctx, request, acl_guard)
                    .in_trace(span_name::REPLICA_EVALUATE_COMMAND)
                    .await
            }
        }
    }

    async fn admit<'a>(
        &'a self,
        exec_ctx: &mut ExecCtx,
        request: &Request,
        try_acl: bool,
    ) -> Result<MetaAclGuard<'a>> {
        if self.info.is_terminated() {
            return Err(Error::GroupNotFound(self.info.group_id));
        }
        let acl_guard = self.take_request_acl(is_change_meta_request(request), try_acl).await?;
        {
            let _span = local_span(span_name::REPLICA_CHECK_REQUEST_EARLY);
            self.check_request_early(exec_ctx, request)?;
        }
        Ok(acl_guard)
    }

    async fn execute_get(
        &self,
        exec_ctx: &ExecCtx,
        req: &ShardGetRequest,
        acl_guard: MetaAclGuard<'_>,
    ) -> Result<Response> {
        self.local_txn_mgr
            .before_read(req.start_version)
            .in_trace(span_name::REPLICA_LOCAL_TXN_BEFORE_READ)
            .await;
        let (mut value, intent) = eval::get(&self.read_io, exec_ctx, &self.group_engine, req)
            .in_trace(span_name::REPLICA_EVAL_GET)
            .await?;
        let table_id = if intent.is_some() {
            Some(self.group_engine.shard_desc(req.shard_id)?.table_id)
        } else {
            None
        };
        drop(acl_guard);
        if let Some(intent) = intent {
            let decisions = self
                .txn_resolver
                .resolve(
                    exec_ctx,
                    vec![TxnRef::new(req.shard_id, table_id, &req.user_key, &intent)],
                    ResolverWaitState::TxnDecided,
                )
                .in_trace(span_name::REPLICA_RESOLVE_READ_INTENT)
                .await?;
            if let Some(committed) =
                eval::committed_intent_value(&intent, decisions[&intent.start_version])
                    .filter(|committed| committed.version <= req.start_version)
            {
                if value.as_ref().is_none_or(|old| old.version <= committed.version) {
                    value = Some(committed);
                }
            }
        }
        Ok(Response::Get(ShardGetResponse { value }))
    }

    async fn execute_scan<'a>(
        &'a self,
        exec_ctx: &mut ExecCtx,
        request: &Request,
        req: &ShardScanRequest,
        mut acl_guard: MetaAclGuard<'a>,
        try_acl: bool,
    ) -> Result<Response> {
        self.local_txn_mgr
            .before_read(req.start_version)
            .in_trace(span_name::REPLICA_LOCAL_TXN_BEFORE_READ)
            .await;
        let mut resume = None;
        loop {
            let candidates =
                eval::scan(&self.read_io, exec_ctx, &self.group_engine, req, resume.as_deref())
                    .in_trace(span_name::REPLICA_EVAL_SCAN)
                    .await?;
            let through = candidates.through.clone();
            let blockers = if candidates.has_intents() {
                let table_id = self.group_engine.shard_desc(req.shard_id)?.table_id;
                candidates.blockers(req.shard_id, table_id)
            } else {
                Vec::new()
            };
            drop(acl_guard);
            let decisions = if blockers.is_empty() {
                Default::default()
            } else {
                self.txn_resolver
                    .resolve(exec_ctx, blockers, ResolverWaitState::TxnDecided)
                    .in_trace(span_name::REPLICA_RESOLVE_READ_INTENT)
                    .await?
            };
            let response = candidates.finish(req, exec_ctx.scan_with_tombstones, &decisions);
            if !response.has_more || !response.data.is_empty() {
                exec_ctx.scan_through_key = through;
                return Ok(Response::Scan(response));
            }
            // Existing range clients advance using the last returned row.
            resume = through;
            acl_guard = self.admit(exec_ctx, request, try_acl).await?;
        }
    }

    /// Read the applied node catalog for address discovery before Root has a
    /// leader.
    pub(crate) async fn scan_bootstrap_nodes(&self) -> Result<Vec<ValueSet>> {
        use sekas_schema::system::table;
        use sekas_schema::system::txn::TXN_MAX_VERSION;

        let _acl = self.take_read_acl_guard().await;
        if self.info.is_terminated() {
            return Err(Error::GroupNotFound(self.info.group_id));
        }
        let request = ShardScanRequest {
            shard_id: table::shard_id(table::NODE_ID),
            start_version: TXN_MAX_VERSION,
            ignore_txn_intent: true,
            ..Default::default()
        };
        let candidates =
            eval::scan(&self.read_io, &ExecCtx::default(), &self.group_engine, &request, None)
                .await?;
        Ok(candidates.response.data)
    }

    pub async fn on_leader(&self, source: &'static str, immediate: bool) -> Result<Option<u64>> {
        use futures::future::poll_fn;

        if self.info.is_terminated() {
            return Err(Error::NotLeader(self.info.group_id, 0, None));
        }

        poll_fn(|ctx| {
            let mut lease_state = self.lease_state.lock().unwrap();
            if lease_state.is_ready_for_serving() {
                Poll::Ready(Ok(Some(lease_state.replica_state.term)))
            } else if immediate {
                Poll::Ready(Ok(None))
            } else if self.info.is_terminated() {
                Poll::Ready(Err(Error::NotLeader(self.info.group_id, 0, None)))
            } else {
                lease_state.leader_subscribers.insert(source, ctx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }

    /// Check if the leader still hold the lease?
    pub async fn check_lease(&self) -> Result<()> {
        {
            let _span = local_span(span_name::REPLICA_CHECK_LEADER_EARLY);
            self.check_leader_early()?;
        }
        self.raft_group
            .read(ReadPolicy::ReadIndex)
            .in_trace(span_name::REPLICA_CHECK_LEASE_READ_INDEX)
            .await?;
        Ok(())
    }

    #[inline]
    pub fn replica_info(&self) -> Arc<ReplicaInfo> {
        self.info.clone()
    }

    #[inline]
    pub fn epoch(&self) -> u64 {
        self.lease_state.lock().unwrap().descriptor.epoch
    }

    #[inline]
    pub fn raft_node(&self) -> RaftGroup {
        self.raft_group.clone()
    }

    #[inline]
    pub fn topology(&self) -> GroupTopology {
        self.group_engine.topology()
    }

    pub fn group_desc(&self) -> GroupDesc {
        self.lease_state.lock().unwrap().descriptor.clone()
    }

    pub async fn advance_gc_version(&self, version: u64) -> Result<bool> {
        if self.group_desc().gc_version >= version {
            return Ok(false);
        }
        let Some(term) = self.on_leader("advance gc version", true).await? else {
            return Ok(false);
        };
        let op = Box::new(SyncOp {
            advance_gc_version: Some(AdvanceGcVersion { version }),
            ..Default::default()
        });
        self.raft_group
            .propose(EvalResult { op: Some(op), ..Default::default() }, term)?
            .wait_result()
            .await?;
        Ok(true)
    }

    pub(crate) async fn delete_chunks(
        &self,
        scan_epoch: u64,
        shard_id: u64,
        keys: &[(Vec<u8>, u64)],
    ) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }

        let _acl_guard = self.take_read_acl_guard().await;
        let (term, shard) = {
            let state = self.lease_state.lock().unwrap();
            if !state.is_ready_for_serving() {
                return Err(Error::NotLeader(
                    self.info.group_id,
                    state.replica_state.term,
                    state.leader_descriptor(),
                ));
            }
            let shard = self.group_engine.with_metadata(|group| {
                // A split can keep the shard ID while moving keys to a different range.
                if group.desc.epoch != scan_epoch {
                    return Err(Error::EpochNotMatch(group.topology()));
                }
                if state.has_shard_moving() {
                    return Err(Error::ServiceIsBusy(BusyReason::Moving));
                }
                group.shard(shard_id).cloned().ok_or(Error::ShardNotFound(shard_id))
            })?;
            (state.replica_state.term, shard)
        };

        let mut wb = WriteBatch::default();
        for (key, version) in keys {
            wb.delete_version(&shard, key, *version);
        }

        let eval_result = EvalResult::with_batch(wb.data().to_owned());
        self.raft_group.propose(eval_result, term)?.wait_result().await
    }

    #[inline]
    pub fn replica_state(&self) -> ReplicaState {
        self.lease_state.lock().unwrap().replica_state
    }

    #[inline]
    pub(crate) fn group_engine(&self) -> GroupEngine {
        self.group_engine.clone()
    }

    pub(crate) fn read_io(&self) -> &ReadIo {
        &self.read_io
    }

    #[inline]
    pub(crate) fn client(&self) -> sekas_client::SekasClient {
        self.sekas_client.clone()
    }

    #[inline]
    pub fn move_shard_state(&self) -> Option<MoveShardState> {
        self.lease_state.lock().unwrap().move_shard_state.clone()
    }

    #[inline]
    pub fn schedule_state(&self) -> ScheduleState {
        let lease = self.lease_state.lock().unwrap();
        let mut state = lease.schedule_state.clone();
        state.group_id = self.info.group_id;
        if state.incoming_replicas.is_empty()
            && state.outgoing_replicas.is_empty()
            && state.replica_repair.is_none()
        {
            state.epoch = lease.descriptor.epoch;
        }
        state
    }

    pub async fn monitor(&self) -> Result<ReplicaPerfContext> {
        let take_acl_guard = perf_point_micros();
        let _acl_guard = self.take_read_acl_guard().await;
        let propose = perf_point_micros();
        let raft = self.raft_group.monitor().await?;
        Ok(ReplicaPerfContext { take_acl_guard, propose, raft })
    }

    pub(crate) fn record_traffic(&self, request: &Request, response: &Response) {
        self.traffic.record(request, response);
    }

    /// Collect one stats sample from the serving leader.
    pub async fn collect_group_stats(self: &Arc<Self>) -> Option<GroupStats> {
        let (group_epoch, mut shards, term) = {
            let state = self.lease_state.lock().unwrap();
            if self.info.is_terminated() || !state.is_ready_for_serving() {
                return None;
            }
            let term = state.replica_state.term;
            let (epoch, shards) = self.group_engine.with_metadata(|metadata| {
                (metadata.desc.epoch, metadata.shards.values().cloned().collect::<Vec<_>>())
            });
            self.shard_sizes.lock().unwrap().reconcile(term, epoch, &self.group_engine);
            (epoch, shards, term)
        };
        let elapsed_nanos = self.traffic.elapsed_nanos();
        let shard_count = shards.len() as u64;
        shards.sort_unstable_by_key(|shard| shard.id);
        let replica = self.clone();
        let shard_stats = sekas_runtime::spawn_blocking(move || {
            replica.collect_shard_stats(term, group_epoch, shards)
        })
        .await
        .map_err(Error::from)
        .ok()?;
        let replication_progress = self.collect_replication_progress(term).await;

        let state = self.lease_state.lock().unwrap();
        if self.info.is_terminated()
            || !state.is_ready_for_serving()
            || state.replica_state.term != term
            || state.descriptor.epoch != group_epoch
        {
            return None;
        }
        Some(GroupStats {
            group_id: self.info.group_id,
            shard_count,
            read_qps: 0.,
            write_qps: 0.,
            shard_stats,
            sample: Some(GroupStatsSample {
                group_epoch,
                replica_id: self.info.replica_id,
                term,
                elapsed_nanos,
                shard_migration: reported_migration(&state),
                replication_progress,
            }),
        })
    }

    fn collect_shard_stats(
        &self,
        term: u64,
        group_epoch: u64,
        shards: Vec<ShardDesc>,
    ) -> Vec<ShardStats> {
        let mut stats = Vec::with_capacity(shards.len());
        stats.extend(shards.into_iter().filter_map(|shard| {
            let traffic = Some(self.traffic.snapshot(shard.id));
            let shard_size = self
                .cached_shard_size(term, &shard)
                .or_else(|| self.sample_shard_size(term, group_epoch, &shard))?;
            Some(ShardStats {
                shard_id: shard.id,
                table_id: shard.table_id,
                shard_size,
                traffic,
                range: shard.range,
            })
        }));
        self.traffic.retain_shards(|shard_id| self.group_engine.shard_desc(shard_id).is_ok());
        stats
    }

    async fn collect_replication_progress(&self, term: u64) -> Option<LeaderReplicationProgress> {
        let raft = self.raft_group.raft_group_state().await?;
        if raft.hs.term != term || raft.ss.raft_state != raft::StateRole::Leader {
            return None;
        }
        let followers = raft
            .peers
            .into_iter()
            .filter(|(id, _)| *id != self.info.replica_id)
            .map(|(replica_id, peer)| FollowerReplicationProgress {
                replica_id,
                matched: peer.matched,
                recent_active: peer.recent_active,
                receiving_snapshot: peer.receiving_snapshot,
            })
            .collect();
        Some(LeaderReplicationProgress { last_index: raft.last_index, followers })
    }
}

type EvaluatedWrite =
    (Option<WriteEvalResult>, Response, Vec<ForwardPart>, Option<PendingLocalTxnGuard>);

pub(crate) fn is_data_write(request: &Request) -> bool {
    matches!(
        request,
        Request::Write(_)
            | Request::LocalTxnWrite(_)
            | Request::WriteIntent(_)
            | Request::CommitIntent(_)
            | Request::ClearIntent(_)
    )
}

fn evaluated_response(response: Response, parts: Vec<ForwardPart>) -> Result<Response> {
    if parts.is_empty() {
        Ok(response)
    } else {
        Err(Error::PartialForward(PartialForward { response, parts }))
    }
}

fn reported_migration(state: &LeaseState) -> Option<GroupShardMigration> {
    use group_shard_migration::Phase;
    let migration = state.move_shard_state.as_ref()?;
    let phase = match MoveShardStep::try_from(migration.step).ok()? {
        MoveShardStep::Prepare => Phase::Prepare,
        MoveShardStep::Moving => Phase::Moving,
        MoveShardStep::Moved => Phase::Moved,
        MoveShardStep::Finished | MoveShardStep::Aborted => return None,
    };
    Some(GroupShardMigration { desc: migration.move_shard.clone(), phase: phase as i32 })
}

impl Replica {
    async fn take_request_acl(&self, exclusive: bool, try_acl: bool) -> Result<MetaAclGuard<'_>> {
        if try_acl {
            self.try_take_acl_guard(exclusive).ok_or(Error::ServiceIsBusy(BusyReason::AclGuard))
        } else {
            Ok(self
                .take_timed_acl_guard(exclusive)
                .in_trace(span_name::REPLICA_TAKE_ACL_GUARD)
                .await)
        }
    }

    /// Keeps ACL admission on an immediate grant. A queued request reacquires
    /// ACL after its latch is granted, and the caller revalidates before use.
    async fn acquire_row_latches<'a>(
        &'a self,
        keys: Vec<ShardKey>,
        mode: LatchMode,
        acl_guard: MetaAclGuard<'a>,
        try_acl: bool,
    ) -> Result<(RowLatchGuard<'a>, MetaAclGuard<'a>)> {
        debug_assert!(matches!(acl_guard.guard, Some(MetaAclLockGuard::Read(_))));
        let latch_timer = REPLICA_ROW_LATCH_ACQUIRE_DURATION_SECONDS.start_timer();
        match self.latch_mgr.register(keys, mode) {
            RowLatchAcquisition::Granted(latches) => Ok((latches, acl_guard)),
            RowLatchAcquisition::Queued(waiter) => {
                drop(acl_guard);
                let latches = waiter.wait().await;
                drop(latch_timer);
                let acl_guard = self.take_request_acl(false, try_acl).await?;
                Ok((latches, acl_guard))
            }
        }
    }

    #[inline]
    async fn take_write_acl_guard(&self) -> MetaAclGuard<'_> {
        self.take_timed_acl_guard(true).await
    }

    #[inline]
    async fn take_read_acl_guard(&self) -> MetaAclGuard<'_> {
        self.take_timed_acl_guard(false).await
    }

    async fn take_timed_acl_guard(&self, exclusive: bool) -> MetaAclGuard<'_> {
        let metrics = metrics::metadata_lock(exclusive);
        let start = Instant::now();
        let guard = if exclusive {
            MetaAclLockGuard::Write(self.meta_acl.write().await)
        } else {
            MetaAclLockGuard::Read(self.meta_acl.read().await)
        };
        let acquired_at = Instant::now();
        metrics.wait.observe((acquired_at - start).as_secs_f64());
        MetaAclGuard { guard: Some(guard), metrics, acquired_at }
    }

    #[inline]
    fn try_take_acl_guard(&self, exclusive: bool) -> Option<MetaAclGuard<'_>> {
        let guard = if exclusive {
            MetaAclLockGuard::Write(self.meta_acl.try_write().ok()?)
        } else {
            MetaAclLockGuard::Read(self.meta_acl.try_read().ok()?)
        };
        Some(MetaAclGuard {
            guard: Some(guard),
            acquired_at: Instant::now(),
            metrics: metrics::metadata_lock(exclusive),
        })
    }

    /// Delegates the eval method for the given `Request`.
    async fn evaluate_command(
        &self,
        exec_ctx: &ExecCtx,
        request: &Request,
        _acl_guard: MetaAclGuard<'_>,
    ) -> Result<Response> {
        if let Request::InspectGroup(request) = request {
            self.check_lease().await?;
            let learner_progress = match request.learner_id {
                Some(id) => self
                    .raft_group
                    .raft_group_state()
                    .await
                    .filter(|raft| {
                        raft.hs.term == exec_ctx.current_term
                            && raft.ss.raft_state == raft::StateRole::Leader
                    })
                    .and_then(|raft| {
                        let peer = raft.peers.get(&id)?;
                        Some(LearnerProgress {
                            receiving_snapshot: peer.receiving_snapshot,
                            has_progress: peer.recent_active || peer.matched != 0,
                            caught_up: peer.is_caught_up(raft.committed),
                        })
                    }),
                None => None,
            };
            let state = self.lease_state.lock().unwrap();
            if !state.is_ready_for_serving() || state.replica_state.term != exec_ctx.current_term {
                return Err(Error::NotLeader(
                    self.info.group_id,
                    state.replica_state.term,
                    state.leader_descriptor(),
                ));
            }
            return Ok(Response::InspectGroup(InspectGroupResponse {
                group: Some(self.topology()),
                leader_id: self.info.replica_id,
                term: exec_ctx.current_term,
                shard_migration: reported_migration(&state),
                learner_progress,
            }));
        }
        let (batch, response, forwards) = match request {
            Request::QueryIntent(req) => {
                let (resp, forwards) =
                    eval::query_intent(&self.read_io, exec_ctx, &self.group_engine, req).await?;
                (None, Response::QueryIntent(resp), forwards)
            }
            Request::WatchKey(req) => {
                self.local_txn_mgr.before_read(req.version).await;
                let shard_id = req.shard_id;
                let user_key = Box::from(req.key.as_slice());
                let watcher = exec_ctx
                    .watch_event_sender
                    .clone()
                    .expect("The watch_event_sender must exists for WatchKeyRequest");
                self.watcher_sender
                    .send(((shard_id, user_key), watcher))
                    .expect("The FSM must be existence");
                (None, Response::WatchKey(WatchKeyResponse::default()), vec![])
            }
            Request::CreateShard(req) => {
                // TODO(walter) check the existing of shard.
                let shard = req
                    .shard
                    .as_ref()
                    .cloned()
                    .ok_or_else(|| Error::InvalidArgument("CreateShard::shard".into()))?;
                let existing = self.group_engine.shard_desc(shard.id).ok();
                if !existing.as_ref().is_some_and(|owned| owned.same_partition(&shard)) {
                    validate_shard_placement(self.info.group_id, &shard)?;
                }
                let eval_result = if existing.is_some() {
                    warn!(
                        "shard {} already exists, ignore duplicated create shard request. replica={} group={}",
                        shard.id, self.info.replica_id, self.info.group_id,
                    );
                    None
                } else {
                    Some(eval::add_shard(shard))
                };
                let resp = CreateShardResponse {};
                (eval_result, Response::CreateShard(resp), vec![])
            }
            Request::DeleteShard(req) => match self.group_engine.shard_desc(req.shard_id) {
                Ok(shard) => {
                    check_shard_removable(self.info.group_id, &shard)?;
                    (
                        Some(eval::delete_shard(req.shard_id)),
                        Response::DeleteShard(DeleteShardResponse {}),
                        vec![],
                    )
                }
                Err(Error::ShardNotFound(_)) => {
                    (None, Response::DeleteShard(DeleteShardResponse {}), vec![])
                }
                Err(err) => return Err(err),
            },
            Request::ChangeReplicas(req) => {
                if let Some(change) = &req.change_replicas {
                    self.raft_group.change_config(change.clone(), exec_ctx.current_term).await?;
                }
                let resp = ChangeReplicasResponse {};
                (None, Response::ChangeReplicas(resp), vec![])
            }
            Request::AcceptShard(req) => {
                let shard = req.shard_desc.as_ref().ok_or_else(|| {
                    Error::InvalidArgument("accept shard has no description".into())
                })?;
                let migration = req.move_shard_desc(self.info.group_id, exec_ctx.epoch);
                let eval_result = match self.group_engine.owned_shard(shard.id) {
                    Some(existing) if existing.same_partition(shard) => None,
                    Some(_) => {
                        return Err(Error::InvalidArgument(
                            "shard already exists with a different range".into(),
                        ));
                    }
                    None if exec_ctx.move_shard_desc.as_ref() == Some(&migration) => None,
                    None => {
                        validate_shard_move(&migration)?;
                        Some(eval::accept_shard(migration))
                    }
                };
                let resp = AcceptShardResponse {};
                (eval_result, Response::AcceptShard(resp), vec![])
            }
            Request::Transfer(req) => {
                info!(
                    "transfer leadership to {}. replica={}, group={}",
                    req.transferee, self.info.replica_id, self.info.group_id
                );
                if !self.group_desc().replicas.iter().any(|replica| {
                    replica.id == req.transferee && replica.role == ReplicaRole::Voter as i32
                }) {
                    return Err(Error::InvalidArgument("transfer target is not a voter".into()));
                }
                let accepted = self
                    .raft_group
                    .transfer_leader(req.transferee, exec_ctx.current_term, req.only_if_caught_up)
                    .await?;
                (None, Response::Transfer(TransferResponse { rejected: !accepted }), vec![])
            }
            Request::SplitShard(req) => {
                validate_shard_repartition(self.info.group_id)
                    .map_err(|reason| Error::InvalidArgument(reason.into()))?;
                let eval_result = if req.split_key.is_some() {
                    eval::split_shard(&self.group_engine, req)?
                } else {
                    let engine = self.group_engine();
                    let req = req.clone();
                    sekas_runtime::spawn_blocking(move || eval::split_shard(&engine, &req))
                        .await??
                };
                (Some(eval_result), Response::SplitShard(SplitShardResponse {}), vec![])
            }
            Request::GetSplitKey(req) => {
                let engine = self.group_engine();
                let req = req.clone();
                let resp =
                    sekas_runtime::spawn_blocking(move || eval::get_split_key(&engine, &req))
                        .await??;
                (None, Response::GetSplitKey(resp), vec![])
            }
            Request::MergeShard(req) => {
                validate_shard_repartition(self.info.group_id)
                    .map_err(|reason| Error::InvalidArgument(reason.into()))?;
                let eval_result = eval::merge_shard(&self.group_engine, req)?;
                (Some(eval_result), Response::MergeShard(MergeShardResponse {}), vec![])
            }
            Request::InspectGroup(_) => unreachable!("inspection is handled before evaluation"),
            Request::MoveReplicas(req) => {
                self.move_replicas_provider.assign(exec_ctx.epoch, exec_ctx.current_term, req)?;
                (None, Response::MoveReplicas(MoveReplicasResponse {}), vec![])
            }
            _ => unreachable!("data writes are handled by execute_write"),
        };
        if let Some(batch) = batch {
            let batch = batch.into_eval_result(&self.group_engine)?;
            self.raft_group.propose(batch, exec_ctx.current_term)?.wait_result().await?;
        }
        evaluated_response(response, forwards)
    }

    async fn execute_write<'a>(
        &'a self,
        exec_ctx: &mut ExecCtx,
        request: &Request,
        acl_guard: MetaAclGuard<'a>,
        try_acl: bool,
    ) -> Result<Response> {
        let is_cleanup = matches!(request, Request::CommitIntent(_) | Request::ClearIntent(_));
        let keys = write_keys(request);
        if is_cleanup {
            if exec_ctx.intent_cleanup.is_some() {
                self.check_write_keys(&keys)?;
            }
            // Publish the decision after admission, before waiting to mutate.
            self.txn_resolver.observe_cleanup_request(request)?;
        }
        let mode = if is_cleanup { LatchMode::Cleanup } else { LatchMode::Write };
        let (mut latches, mut acl_guard) =
            self.acquire_row_latches(keys, mode, acl_guard, try_acl).await?;
        self.check_request_early(exec_ctx, request)?;
        if exec_ctx.forwarded_shard.is_some() || exec_ctx.intent_cleanup.is_some() {
            self.check_write_keys(latches.keys())?;
        }

        let write_metrics = WriteMetrics::for_request(request);
        let evaluation = write_metrics.timer(WriteStage::Evaluate);
        let mut write_ctx = self.write_view.context(
            &self.group_engine,
            &self.read_io,
            write_metrics,
            exec_ctx.current_term,
        );
        if let Request::LocalTxnWrite(req) = request {
            eval::validate_local_txn(exec_ctx, &self.group_engine, req)?;
        }
        let moving_shard = exec_ctx.move_shard_desc.as_ref().map(|desc| desc.get_shard_id());
        if !is_cleanup {
            write_ctx.capture_inputs(latches.keys(), moving_shard, true).await?;
            let own_start = match request {
                Request::WriteIntent(req) => Some(req.start_version),
                _ => None,
            };
            let mut blockers = Vec::new();
            let mut pending_prepares = Vec::new();
            for (key, input) in write_ctx.captured_inputs() {
                if let Some(intent) =
                    input.intent.as_ref().filter(|intent| Some(intent.start_version) != own_start)
                {
                    blockers.push(TxnRef::new(key.shard_id, None, &key.user_key, intent));
                    if let Some(watcher) = &input.pending {
                        pending_prepares.push(watcher.clone());
                    }
                }
            }
            if !blockers.is_empty() {
                let _resolve = write_metrics.timer(WriteStage::ResolveIntent);
                let term = exec_ctx.current_term;
                let epoch = self.epoch();
                let move_shard_desc = exec_ctx.move_shard_desc.clone();
                // Cleanup can mutate these rows while the writer waits. Keep
                // the writer's positions so overlapping writes cannot pass it.
                drop(acl_guard);
                let parked = latches.park();
                let resolved = async {
                    for watcher in pending_prepares {
                        write_ctx.wait_pending_intent(watcher).await?;
                    }
                    self.txn_resolver
                        .resolve(exec_ctx, blockers, ResolverWaitState::IntentResolved)
                        .await
                }
                .await;

                latches = parked.resume().await;
                acl_guard = self.admit(exec_ctx, request, try_acl).await?;
                if exec_ctx.current_term != term {
                    let state = self.lease_state.lock().unwrap();
                    return Err(Error::NotLeader(
                        self.info.group_id,
                        state.replica_state.term,
                        state.leader_descriptor(),
                    ));
                }
                if self.epoch() != epoch || exec_ctx.move_shard_desc != move_shard_desc {
                    return Err(Error::ServiceIsBusy(BusyReason::Moving));
                }
                if exec_ctx.forwarded_shard.is_some() {
                    self.check_write_keys(latches.keys())?;
                }
                let decisions = resolved?;
                write_ctx.resolve_inputs(own_start, &decisions);
            }
        }
        let evaluated = async {
            if is_cleanup {
                write_ctx.capture_inputs(latches.keys(), moving_shard, false).await?;
            }
            self.evaluate_write(exec_ctx, request, &mut write_ctx).await
        }
        .await;
        // An async prepare can stay queued or retain its queue position while
        // waiting for an intent past its deadline. Check it before proposing.
        // TODO: Cancel latch and intent waits at the async prepare deadline.
        if let Request::WriteIntent(req) = request
            && req.async_commit
            && req.deadline_ms <= sekas_rock::time::timestamp_millis()
        {
            return Err(Error::DeadlineExceeded("async prepare deadline exceeded".into()));
        }
        drop(evaluation);

        let (response, forwards) = match evaluated {
            Ok((Some(batch), response, forwards, pending_txn)) => {
                let result =
                    self.overlay_propose(exec_ctx, batch, latches, acl_guard, write_metrics).await;
                if let Some(txn) = pending_txn {
                    let _finalize = write_metrics.timer(WriteStage::FinalizeLocalTxn);
                    txn.finish().await;
                }
                result?;
                (response, forwards)
            }
            other => {
                // A failed CAS or duplicate cleanup can read an appended entry
                // without producing an entry of its own.
                drop(latches);
                drop(acl_guard);
                // A resolver cleanup may find the target already hidden by an
                // earlier cleanup's current-term overlay.
                if exec_ctx.intent_cleanup != Some(IntentCleanupWait::Appended) {
                    write_ctx.take_dependencies().wait_for_write(write_metrics).await?;
                }
                let (_, response, forwards, _) = other?;
                (response, forwards)
            }
        };
        evaluated_response(response, forwards)
    }

    fn check_write_keys(&self, keys: &[ShardKey]) -> Result<()> {
        for key in keys {
            let shard = self.group_engine.shard_desc(key.shard_id)?;
            if !sekas_schema::shard::belong_to(&shard, &key.user_key) {
                return Err(Error::EpochNotMatch(self.topology()));
            }
        }
        Ok(())
    }

    async fn evaluate_write(
        &self,
        exec_ctx: &ExecCtx,
        request: &Request,
        write_ctx: &mut WriteEvalContext<'_>,
    ) -> Result<EvaluatedWrite> {
        let evaluated = match request {
            Request::Write(req) => {
                let (eval_result, resp) = eval::batch_write(exec_ctx, write_ctx, req)
                    .in_trace(span_name::REPLICA_EVAL_WRITE)
                    .await?;
                (eval_result, Response::Write(resp), vec![], None)
            }
            Request::LocalTxnWrite(req) => {
                let previous = eval::read_local_txn(write_ctx, req)?;
                let min_commit_version = previous
                    .iter()
                    .flatten()
                    .map(|value| value.version.saturating_add(1))
                    .max()
                    .unwrap_or_default()
                    .max(req.commit_version);
                let pending_txn_guard = self
                    .local_txn_mgr
                    .begin_commit(min_commit_version)
                    .in_trace(span_name::REPLICA_LOCAL_TXN_BEGIN_COMMIT)
                    .await;
                let local_txn_result =
                    eval::local_txn_write(req, pending_txn_guard.commit_version(), previous);
                match local_txn_result {
                    Ok((eval_result, resp)) => {
                        let pending_txn_guard_opt = if eval_result.is_some() {
                            Some(pending_txn_guard)
                        } else {
                            pending_txn_guard.abort().await;
                            None
                        };
                        (eval_result, Response::LocalTxnWrite(resp), vec![], pending_txn_guard_opt)
                    }
                    Err(err) => {
                        pending_txn_guard.abort().await;
                        return Err(err);
                    }
                }
            }
            Request::WriteIntent(req) => {
                let (eval_result, resp, forwards) = eval::write_intent(exec_ctx, write_ctx, req)
                    .in_trace(span_name::REPLICA_EVAL_WRITE)
                    .await?;
                (eval_result, Response::WriteIntent(resp), forwards, None)
            }
            Request::CommitIntent(req) => {
                let (eval_result, resp, forwards) = eval::commit_intent(exec_ctx, write_ctx, req)
                    .in_trace(span_name::REPLICA_EVAL_WRITE)
                    .await?;
                (eval_result, Response::CommitIntent(resp), forwards, None)
            }
            Request::ClearIntent(req) => {
                let (eval_result, resp, forwards) = eval::clear_intent(exec_ctx, write_ctx, req)
                    .in_trace(span_name::REPLICA_EVAL_WRITE)
                    .await?;
                (eval_result, Response::ClearIntent(resp), forwards, None)
            }
            _ => unreachable!("only data writes acquire row latches"),
        };
        Ok(evaluated)
    }

    async fn overlay_propose(
        &self,
        exec_ctx: &ExecCtx,
        eval_result: WriteEvalResult,
        latches: RowLatchGuard<'_>,
        acl_guard: MetaAclGuard<'_>,
        write_metrics: WriteMetrics,
    ) -> Result<()> {
        let prepare = write_metrics.timer(WriteStage::PrepareProposal);
        let pending_mutations = eval_result.pending_mutations();
        let mut proposal = {
            let _span = local_span(span_name::REPLICA_WRITE_PREPARE_PROPOSAL);
            let eval_result = eval_result.into_eval_result(&self.group_engine)?;
            self.raft_group.propose(eval_result, exec_ctx.current_term)?
        };
        drop(prepare);

        let raft = write_metrics.timer(WriteStage::RaftResult);
        let entry = proposal.wait_appended().await?;
        let watcher = ProposalWatcher::new(entry);
        self.pending_overlay.insert_batch(&pending_mutations, &watcher);
        let overlay_inserted = (!pending_mutations.is_empty()).then(Instant::now);
        // The next holder must see this batch in the engine or the overlay.
        drop(latches);
        drop(acl_guard);

        let finish = async move |overlay: &PendingMutationOverlay,
                                 barrier: Option<&crate::TestingBarrier>| {
            if let Some(barrier) = barrier {
                barrier.on_reached().await;
            }
            let result = proposal.wait_result().await;
            drop(raft);

            let _cleanup = write_metrics.timer(WriteStage::OverlayCleanup);
            overlay.remove_batch(&pending_mutations, entry, result.is_ok());
            if let Some(inserted) = overlay_inserted {
                write_metrics.observe(WriteStage::OverlayResident, inserted.elapsed());
            }
            watcher.complete_result(result)
        };
        let barrier = &self.cfg.testing_knobs.after_overlay_insert;
        if exec_ctx.intent_cleanup == Some(IntentCleanupWait::Appended) {
            let group_id = self.info.group_id;
            let overlay = self.pending_overlay.clone();
            let barrier = barrier.clone();
            sekas_runtime::spawn_detached(async move {
                if let Err(err) = finish(&overlay, barrier.as_deref()).await {
                    trace!("group {group_id} appended intent cleanup failed to apply: {err}");
                }
            });
            return Ok(());
        }
        finish(&self.pending_overlay, barrier.as_deref()).await
    }

    fn check_request_early(&self, exec_ctx: &mut ExecCtx, req: &Request) -> Result<()> {
        let group_id = self.info.group_id;
        if self.info.is_terminated() {
            return Err(Error::GroupNotFound(group_id));
        }
        exec_ctx.group_id = group_id;
        exec_ctx.replica_id = self.info.replica_id;
        let lease_state = self.lease_state.lock().unwrap();
        exec_ctx.current_term = lease_state.replica_state.term;
        if !lease_state.is_raft_leader() {
            Err(Error::NotLeader(
                group_id,
                lease_state.applied_term,
                lease_state.leader_descriptor(),
            ))
        } else if !lease_state.is_log_term_matched() {
            // Replica has just been elected as the leader, and there are still exists
            // unapplied WALs, so the freshness of metadata cannot be
            // guaranteed.
            Err(Error::GroupNotReady(group_id))
        } else if matches!(req, Request::InspectGroup(_)) {
            Ok(())
        } else if exec_ctx.expected_term.is_some_and(|term| term != exec_ctx.current_term)
            || (exec_ctx.expected_term.is_some() && exec_ctx.epoch != lease_state.descriptor.epoch)
        {
            Err(Error::EpochNotMatch(self.topology()))
        } else if lease_state.has_shard_moving()
            && (changes_group_epoch(req) || matches!(req, Request::MoveReplicas(_)))
            && !matches!(req, Request::AcceptShard(request)
                if lease_state.is_same_shard_moving(&request.move_shard_desc(group_id, exec_ctx.epoch)))
        {
            Err(Error::ServiceIsBusy(BusyReason::Moving))
        } else if matches!(req, Request::AcceptShard(_)) && lease_state.has_joint_config() {
            Err(Error::ServiceIsBusy(BusyReason::PendingConfigChange))
        } else if let Some((shard_id, dest_group_epoch)) = exec_ctx.forwarded_shard {
            if lease_state.move_shard_state.as_ref().is_some_and(|state| {
                state.get_shard_id() == shard_id
                    && !state.matches_forward(group_id, dest_group_epoch)
            }) {
                return Err(Error::EpochNotMatch(self.topology()));
            }
            Ok(())
        } else if exec_ctx.epoch < lease_state.descriptor.epoch {
            trace!(
                "request epoch {} less than local epoch {}, group: {}, replica: {}",
                Epoch(exec_ctx.epoch),
                Epoch(lease_state.descriptor.epoch),
                self.info.group_id,
                self.info.replica_id
            );
            Err(Error::EpochNotMatch(self.topology()))
        } else {
            // If the current replica is the leader and has applied data in the current
            // term, it is expected that the input epoch should not be larger
            // than the leaders.
            debug_assert_eq!(
                exec_ctx.epoch,
                lease_state.descriptor.epoch,
                "input epoch {}, lease descriptor epoch {}",
                Epoch(exec_ctx.epoch),
                Epoch(lease_state.descriptor.epoch)
            );
            if let Request::MoveReplicas(req) = req {
                validate_move_replicas(&lease_state.descriptor.replicas, req)?;
            }
            let moving_digest =
                lease_state.move_shard_state.as_ref().and_then(|m| m.move_shard.clone());
            exec_ctx.move_shard_desc = moving_digest;
            Ok(())
        }
    }

    fn check_leader_early(&self) -> Result<()> {
        let lease_state = self.lease_state.lock().unwrap();
        if !lease_state.is_ready_for_serving() {
            Err(Error::NotLeader(
                self.info.group_id,
                lease_state.applied_term,
                lease_state.leader_descriptor(),
            ))
        } else {
            Ok(())
        }
    }
}

impl ReplicaInfo {
    pub fn new(replica_desc: &ReplicaDesc, group_id: u64, local_state: ReplicaLocalState) -> Self {
        let replica_id = replica_desc.id;
        let node_id = replica_desc.node_id;
        ReplicaInfo {
            replica_id,
            node_id,
            group_id,
            local_state: AtomicI32::new(local_state.into()),
        }
    }

    #[inline]
    pub fn local_state(&self) -> ReplicaLocalState {
        use std::sync::atomic::Ordering;
        ReplicaLocalState::try_from(self.local_state.load(Ordering::Acquire)).unwrap()
    }

    #[inline]
    pub fn is_terminated(&self) -> bool {
        self.local_state() == ReplicaLocalState::Terminated
    }

    #[inline]
    pub fn terminate(&self) {
        use std::sync::atomic::Ordering;

        const TERMINATED: i32 = ReplicaLocalState::Terminated as i32;
        let mut local_state: i32 = self.local_state().into();
        while local_state != TERMINATED {
            match self.local_state.compare_exchange(
                local_state,
                TERMINATED,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(new_state) => local_state = new_state,
            }
        }
    }

    pub fn as_normal_state(&self) {
        use std::sync::atomic::Ordering;

        let local_state: i32 = self.local_state().into();
        debug_assert_eq!(local_state, ReplicaLocalState::Initial as i32);
        self.local_state.store(ReplicaLocalState::Normal as i32, Ordering::SeqCst);
    }
}

impl ExecCtx {
    pub fn with_epoch(epoch: u64) -> Self {
        ExecCtx { epoch, ..Default::default() }
    }

    pub fn forward(shard_id: u64, dest_group_epoch: u64) -> Self {
        ExecCtx { forwarded_shard: Some((shard_id, dest_group_epoch)), ..Default::default() }
    }

    pub fn reset(&mut self) {
        self.move_shard_desc = None;
    }
}

fn validate_shard_placement(group: u64, shard: &ShardDesc) -> Result<()> {
    if group == ROOT_GROUP_ID && !sekas_schema::system::unity_table_shards().contains(shard) {
        return Err(Error::InvalidArgument(format!(
            "shard {} does not belong to the Root Group",
            shard.id
        )));
    }
    Ok(())
}

fn check_shard_removable(group: u64, shard: &ShardDesc) -> Result<()> {
    if group == ROOT_GROUP_ID
        && sekas_schema::system::unity_table_shards()
            .iter()
            .any(|root| root.table_id == shard.table_id)
    {
        return Err(Error::InvalidArgument(format!(
            "shard {} is fixed in the Root Group",
            shard.id
        )));
    }
    Ok(())
}

pub(crate) fn validate_shard_move(desc: &MoveShardDesc) -> Result<()> {
    let shard = desc.get_shard_desc();
    validate_shard_placement(desc.dest_group_id, shard)?;
    check_shard_removable(desc.src_group_id, shard)
}

pub(crate) fn validate_shard_repartition(group: u64) -> std::result::Result<(), &'static str> {
    if group == ROOT_GROUP_ID {
        return Err("Root Group shards cannot be split or merged");
    }
    Ok(())
}

fn is_change_meta_request(request: &Request) -> bool {
    match request {
        Request::ChangeReplicas(_)
        | Request::CreateShard(_)
        | Request::DeleteShard(_)
        | Request::AcceptShard(_)
        | Request::Transfer(_)
        | Request::SplitShard(_)
        | Request::MergeShard(_) => true,
        Request::Get(_)
        | Request::Write(_)
        | Request::Scan(_)
        | Request::LocalTxnWrite(_)
        | Request::WriteIntent(_)
        | Request::CommitIntent(_)
        | Request::ClearIntent(_)
        | Request::QueryIntent(_)
        | Request::GetSplitKey(_)
        | Request::InspectGroup(_)
        | Request::MoveReplicas(_)
        | Request::WatchKey(_) => false,
    }
}

fn changes_group_epoch(request: &Request) -> bool {
    is_change_meta_request(request) && !matches!(request, Request::Transfer(_))
}
