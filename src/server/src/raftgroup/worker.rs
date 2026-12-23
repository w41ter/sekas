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

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::channel::{mpsc, oneshot};
use futures::stream::FusedStream;
use futures::{FutureExt, SinkExt, StreamExt};
use log::{debug, info, warn};
use raft::prelude::*;
use raft::{AsyncAppend, ProgressState, SnapshotToApply, SoftState, StateRole};
use sekas_api::server::v1::{ChangeReplicas, RaftRole, ReplicaDesc};
use sekas_runtime::TaskGroup;
use sekas_runtime::time::{Interval, MissedTickBehavior, interval};

use super::applier::ReplicaCache;
use super::fsm::StateMachine;
use super::group::report_unreachable;
use super::io::{ChannelManager, LogReader, LogWriter, PeerSender};
use super::metrics::*;
use super::monitor::WorkerPerfContext;
use super::node::RaftNode;
use super::snap::apply::download_and_ingest_snapshot;
use super::{RaftManager, ReadPolicy};
use crate::engine::PreparedGroupSnapshot;
use crate::error::BusyReason;
use crate::raftgroup::monitor::record_perf_point;
use crate::replica::fsm::GroupStateMachine;
use crate::serverpb::v1::{EntryId, EvalResult, RaftMessage};
use crate::{Error, RaftConfig, Result, record_latency};

// Leave room below the RPC hard limit for protobuf envelopes and future
// transport metadata. Oversized MsgAppend messages are split on entry
// boundaries before they reach the network stream.
const MAX_RAFT_TRANSPORT_MESSAGE_SIZE: usize = sekas_api::MAX_RPC_MESSAGE_SIZE - 1024 * 1024;

pub(crate) enum Request {
    Read {
        policy: ReadPolicy,
        sender: oneshot::Sender<Result<()>>,
    },
    Propose {
        eval_result: EvalResult,
        queued: QueuedRequest,
        /// The term in which the command was evaluated.
        term: u64,
        append: oneshot::Sender<EntryId>,
        apply: oneshot::Sender<Result<()>>,
    },
    CreateSnapshot(oneshot::Sender<Result<Vec<u8>>>),
    CreateSnapshotFinished(Result<Vec<u8>>),
    SnapshotPrepared {
        result: Result<Box<PreparedGroupSnapshot>>,
        started: Instant,
    },
    ChangeConfig {
        change: ChangeReplicas,
        term: u64,
        sender: oneshot::Sender<Result<()>>,
    },
    Transfer {
        transferee: u64,
        term: u64,
        only_if_caught_up: bool,
        sender: oneshot::Sender<Result<bool>>,
    },
    Message(RaftMessage),
    AsyncAppendSent {
        to: u64,
        id: u64,
        last: Option<u64>,
    },
    Unreachable {
        target_id: u64,
    },
    State(oneshot::Sender<RaftGroupState>),
    Monitor(oneshot::Sender<Box<WorkerPerfContext>>),
}

pub struct PeerState {
    /// How much state is matched.
    pub matched: u64,
    /// The next index to apply
    pub next_idx: u64,

    /// Committed index in raft_log
    pub committed_index: u64,

    pub might_lost: bool,
    pub recent_active: bool,
    pub receiving_snapshot: bool,
}

impl PeerState {
    pub(crate) fn is_caught_up(&self, committed: u64) -> bool {
        !self.might_lost && self.matched >= committed
    }
}

#[derive(Default)]
pub struct RaftGroupState {
    /// The hardstate of the raft, representing voted state.
    pub hs: HardState,
    /// The softstate of the raft, representing proposed state.
    pub ss: SoftState,
    /// The index of the last entry which has been applied.
    pub applied: u64,
    /// The index of the last entry which has been committed.
    pub committed: u64,
    /// The first index of log entries.
    pub first_index: u64,
    /// The last index of log entries in storage.
    pub last_index: u64,

    pub peers: HashMap<u64, PeerState>,
}

/// An abstraction for observing raft roles and state changes.
pub trait StateObserver: Send {
    fn on_state_updated(&mut self, leader_id: u64, voted_for: u64, term: u64, role: RaftRole);
}

struct AdvanceImpl<'a> {
    group_id: u64,
    desc: ReplicaDesc,
    peer_senders: &'a mut HashMap<u64, PeerSender>,
    trans_mgr: &'a Arc<ChannelManager>,
    request_sender: &'a mpsc::Sender<Request>,
    observer: &'a mut Box<dyn StateObserver>,
    replica_cache: &'a mut ReplicaCache,
}

impl<'a> super::node::AdvanceTemplate for AdvanceImpl<'a> {
    fn send_messages(&mut self, msgs: Vec<Message>) {
        let mut separated_msgs: HashMap<u64, Vec<Message>> = HashMap::default();
        for msg in msgs {
            separated_msgs.entry(msg.to).or_default().push(msg);
        }
        for (target_id, msgs) in separated_msgs {
            let to_replica = match self.replica_cache.get(target_id) {
                Some(to_replica) => to_replica,
                None => {
                    warn!(
                        "send message to unknown target. group={}, target={target_id}",
                        self.group_id
                    );
                    continue;
                }
            };
            let sender = self
                .peer_senders
                .entry(target_id)
                .or_insert_with(|| PeerSender::new(self.trans_mgr.clone()));
            let messages = batch_raft_messages(self.group_id, self.desc, to_replica, msgs);
            sender.send_messages(messages, |queued| {
                if !queued {
                    report_unreachable(self.request_sender, target_id);
                }
            });
        }
    }

    fn on_state_updated(&mut self, leader_id: u64, voted_for: u64, term: u64, role: RaftRole) {
        self.observer.on_state_updated(leader_id, voted_for, term, role);
    }

    fn mut_replica_cache(&mut self) -> &mut ReplicaCache {
        self.replica_cache
    }
}

fn batch_raft_messages(
    group_id: u64,
    from_replica: ReplicaDesc,
    to_replica: ReplicaDesc,
    messages: Vec<Message>,
) -> Vec<(RaftMessage, usize)> {
    batch_raft_messages_with_limit(
        group_id,
        from_replica,
        to_replica,
        messages,
        MAX_RAFT_TRANSPORT_MESSAGE_SIZE,
    )
}

fn batch_raft_messages_with_limit(
    group_id: u64,
    from_replica: ReplicaDesc,
    to_replica: ReplicaDesc,
    messages: Vec<Message>,
    max_batch_len: usize,
) -> Vec<(RaftMessage, usize)> {
    use prost::Message as _;

    let new_batch = || RaftMessage {
        group_id,
        from_replica: Some(from_replica),
        to_replica: Some(to_replica),
        messages: Vec::new(),
    };
    let mut batches = Vec::new();
    let mut batch = new_batch();
    let mut batch_len = batch.encoded_len();
    // A protobuf length delimiter is at most ten bytes for usize-sized values.
    // Reserving that full width makes this bound independent of the eventual
    // encoded message length.
    let max_message_len =
        max_batch_len.saturating_sub(batch_len).saturating_sub(1).saturating_sub(10);

    for message in
        messages.into_iter().flat_map(|message| split_append_message(message, max_message_len))
    {
        let message_len = message.encoded_len();
        // `messages` is field 4, whose protobuf tag occupies one byte.
        let field_len = 1 + prost::length_delimiter_len(message_len) + message_len;
        if !batch.messages.is_empty() && batch_len.saturating_add(field_len) > max_batch_len {
            batches.push((batch, batch_len));
            batch = new_batch();
            batch_len = batch.encoded_len();
        }
        batch_len = batch_len.saturating_add(field_len);
        batch.messages.push(message);
    }

    if !batch.messages.is_empty() {
        if batch_len > max_batch_len {
            warn!(
                "raft message exceeds transport limit. group={group_id}, from={}, to={}, size={batch_len}",
                from_replica.id, to_replica.id
            );
        }
        batches.push((batch, batch_len));
    }
    batches
}

fn split_append_message(mut message: Message, max_encoded_len: usize) -> Vec<Message> {
    use prost::Message as _;

    if message.get_msg_type() != MessageType::MsgAppend
        || message.entries.len() <= 1
        || message.encoded_len() <= max_encoded_len
    {
        return vec![message];
    }

    let entries = message.take_entries();
    let mut chunks = Vec::new();
    let mut chunk = message.clone();
    let mut chunk_len = chunk.encoded_len();

    for entry in entries {
        // `entries` is field 7 in eraftpb.Message, so its protobuf tag is one byte.
        let entry_len = entry.encoded_len();
        let field_len = 1 + prost::length_delimiter_len(entry_len) + entry_len;
        if !chunk.entries.is_empty() && chunk_len.saturating_add(field_len) > max_encoded_len {
            let previous = chunk.entries.last().expect("non-empty append chunk");
            let previous_index = previous.index;
            let previous_term = previous.term;
            chunks.push(chunk);

            chunk = message.clone();
            chunk.index = previous_index;
            chunk.log_term = previous_term;
            chunk_len = chunk.encoded_len();
        }
        chunk_len = chunk_len.saturating_add(field_len);
        chunk.entries.push(entry);
    }
    if !chunk.entries.is_empty() {
        chunks.push(chunk);
    }
    chunks
}

/// A structure wraps raft node execution logics.
pub struct RaftWorker {
    cfg: RaftConfig,
    request_sender: mpsc::Sender<Request>,
    request_receiver: mpsc::Receiver<Request>,

    group_id: u64,
    desc: ReplicaDesc,
    raft_node: RaftNode<GroupStateMachine>,
    log_reader: LogReader,

    peer_senders: HashMap<u64, PeerSender>,
    trans_mgr: Arc<ChannelManager>,
    observer: Box<dyn StateObserver>,
    replica_cache: ReplicaCache,

    task_group: TaskGroup,
    manual_snapshot: Option<oneshot::Sender<Result<Vec<u8>>>>,
}

#[derive(Default)]
struct WorkerContext {
    accumulated_bytes: usize,
    perf_ctx: WorkerPerfContext,
    monitors: Vec<oneshot::Sender<Box<WorkerPerfContext>>>,
}

impl RaftWorker {
    pub async fn open(
        group_id: u64,
        replica_id: u64,
        node_id: u64,
        state_machine: GroupStateMachine,
        raft_mgr: &RaftManager,
        mut observer: Box<dyn StateObserver>,
    ) -> Result<Self> {
        let desc = ReplicaDesc { id: replica_id, node_id, ..Default::default() };
        let mut replica_cache = ReplicaCache::default();
        replica_cache.insert(desc);
        replica_cache.batch_insert(&state_machine.descriptor().replicas);
        let raft_node = RaftNode::new(group_id, replica_id, raft_mgr, state_machine).await?;

        let (request_sender, request_receiver) = mpsc::channel(raft_mgr.cfg.max_inflight_requests);

        observer.on_state_updated(
            raft_node.raft().leader_id,
            raft_node.raft().vote,
            raft_node.raft().term,
            RaftRole::Follower,
        );

        Ok(RaftWorker {
            cfg: raft_mgr.cfg.clone(),
            request_sender,
            request_receiver,
            group_id,
            desc,
            raft_node,
            log_reader: raft_mgr.log_reader.clone(),
            peer_senders: HashMap::new(),
            trans_mgr: raft_mgr.transport_mgr.clone(),
            observer,
            replica_cache,
            task_group: TaskGroup::default(),
            manual_snapshot: None,
        })
    }

    #[inline]
    pub(super) fn request_sender(&self) -> mpsc::Sender<Request> {
        self.request_sender.clone()
    }

    /// Poll requests and messages, forward both to `RaftNode`, and advance
    /// `RaftNode`.
    pub async fn run(mut self, log_writer: LogWriter) -> Result<()> {
        debug!("group {} replica {} raft worker is running", self.group_id, self.desc.id);

        let mut log_writer = log_writer;
        // WARNING: the underlying instant isn't steady.
        let mut interval = interval(Duration::from_millis(self.cfg.tick_interval_ms));
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        while !self.request_receiver.is_terminated() {
            let mut ctx = WorkerContext::default();
            self.receive_requests(&mut ctx, &mut interval, &mut log_writer).await?;
            if ctx.perf_ctx.num_proposal != 0
                && let Some(barrier) = &self.cfg.testing_knobs.before_proposal_advance
            {
                barrier.on_reached().await;
            }
            self.dispatch(&mut ctx, &mut log_writer).await?;
            self.finish_round(ctx);
        }

        debug!("group {} replica {} raft worker is quit", self.group_id, self.desc.id);

        Ok(())
    }

    async fn receive_requests(
        &mut self,
        ctx: &mut WorkerContext,
        interval: &mut Interval,
        writer: &mut LogWriter,
    ) -> Result<()> {
        let has_ready = self.raft_node.has_ready();
        let mut first = sekas_runtime::select! {
            biased;
            _ = interval.tick() => {
                self.raft_node.tick();
                self.compact_log(ctx, writer).await?;
                None
            },
            () = std::future::ready(()), if has_ready => None,
            request = self.request_receiver.next() => request,
        };
        if !has_ready {
            record_perf_point(&mut ctx.perf_ctx.wake);
        }

        record_latency!(&RAFTGROUP_WORKER_CONSUME_REQUESTS_DURATION_SECONDS);
        record_perf_point(&mut ctx.perf_ctx.consume_requests);
        while let Some(request) = first.take().or_else(|| self.request_receiver.try_recv().ok()) {
            if self.handle_request(ctx, request)?.is_break()
                || ctx.accumulated_bytes >= self.cfg.max_io_batch_size as usize
            {
                break;
            }
        }
        Ok(())
    }

    async fn dispatch(&mut self, ctx: &mut WorkerContext, writer: &mut LogWriter) -> Result<()> {
        RAFTGROUP_WORKER_ACCUMULATED_BYTES_SIZE.observe(ctx.accumulated_bytes as f64);
        RAFTGROUP_WORKER_ADVANCE_TOTAL.inc();
        let mut template = AdvanceImpl {
            group_id: self.group_id,
            desc: self.desc,
            peer_senders: &mut self.peer_senders,
            trans_mgr: &self.trans_mgr,
            request_sender: &self.request_sender,
            observer: &mut self.observer,
            replica_cache: &mut self.replica_cache,
        };
        let work = {
            record_latency!(&RAFTGROUP_WORKER_ADVANCE_DURATION_SECONDS);
            self.raft_node.advance(&mut ctx.perf_ctx.advance, &mut template)?
        };
        if let Some(mut work) = work {
            if let Some(batch) = work.batch {
                record_perf_point(&mut ctx.perf_ctx.write);
                ctx.perf_ctx.num_writes = work.entry_count;
                writer.write(batch, work.sync).await?;
            }
            let async_appends = work.ready.take_async_appends();
            {
                record_latency!(&RAFTGROUP_WORKER_POST_ADVANCE_DURATION_SECONDS);
                self.raft_node.post_advance(&mut ctx.perf_ctx.advance, work.ready, &mut template);
            }
            for append in async_appends {
                self.start_async_append(append);
            }
        }

        if let Some(request) = self.raft_node.take_snapshot_to_apply() {
            self.start_snapshot_preparation(request);
        }

        if let Some(min_index) = self.raft_node.mut_store().take_snapshot_create_request() {
            self.start_snapshot_create(min_index);
        }

        Ok(())
    }

    fn start_async_append(&mut self, append: AsyncAppend) {
        let AsyncAppend { id, mut message, end_index, max_size } = append;
        let to = message.to;
        let Some(target) = self.replica_cache.get(to) else {
            self.raft_node.on_async_append_sent(to, id, None);
            return;
        };
        let group_id = self.group_id;
        let source = self.desc;
        let sender = self
            .peer_senders
            .entry(to)
            .or_insert_with(|| PeerSender::new(self.trans_mgr.clone()))
            .clone();
        let first = message.index + 1;
        // This fresh bounded sender reserves a slot for the single completion.
        let mut completion = self.request_sender.clone();
        let submitted = self.log_reader.try_submit_append(source.id, first..end_index, max_size, move |result| {
            if completion.is_closed() {
                return;
            }
            let mut complete = |last| {
                if let Err(err) = completion.try_send(Request::AsyncAppendSent { to, id, last }) {
                    debug_assert!(err.is_disconnected());
                }
            };
            match result {
                Ok(entries) => {
                    let last = entries.last().unwrap().index;
                    message.set_entries(entries);
                    let messages = batch_raft_messages(group_id, source, target, vec![message]);
                    sender.send_messages(messages, |queued| complete(queued.then_some(last)));
                }
                Err(Error::RaftEngine(raft_engine::Error::EntryCompacted | raft_engine::Error::EntryNotFound)) => complete(None),
                Err(err) => {
                    warn!(
                        "group {group_id} replica {} read async Append to {to} [{first}, {end_index}): {err}",
                        source.id
                    );
                    complete(None);
                }
            }
        });
        if let Err(err) = submitted {
            if !matches!(err, Error::ServiceIsBusy(BusyReason::RequestChannelFulled)) {
                warn!("group {group_id} replica {} submit async Append to {to}: {err}", source.id);
            }
            self.raft_node.on_async_append_sent(to, id, None);
        }
    }

    fn start_snapshot_preparation(&mut self, request: SnapshotToApply) {
        let Some(source) = self.replica_cache.get(request.source_replica_id) else {
            self.raft_node.snapshot_preparation_failed(Error::InvalidData(format!(
                "unknown snapshot source {}",
                request.source_replica_id
            )));
            return;
        };
        let snapshots = self.raft_node.mut_store().snapshot_manager().clone();
        let engine = self.raft_node.mut_state_machine().snapshot_engine();
        let prepare = download_and_ingest_snapshot(
            self.desc.id,
            snapshots,
            self.trans_mgr.clone(),
            source,
            request.snapshot,
            engine,
        );
        let mut sender = self.request_sender.clone();
        let started = Instant::now();
        self.task_group.add_task(sekas_runtime::spawn(async move {
            let result = AssertUnwindSafe(prepare)
                .catch_unwind()
                .await
                .unwrap_or_else(|_| {
                    Err(Error::InvalidData("snapshot preparation task panicked".into()))
                })
                .map(Box::new);
            let _ = sender.send(Request::SnapshotPrepared { result, started }).await;
        }));
    }

    fn start_snapshot_create(&mut self, min_index: u64) {
        let snapshots = self.raft_node.mut_store().snapshot_manager().clone();
        let handle = super::snap::dispatch_creating_snap_task(
            self.desc.id,
            self.request_sender.clone(),
            self.raft_node.mut_state_machine(),
            snapshots,
            min_index,
        );
        self.task_group.add_task(handle);
    }

    fn finish_round(&self, mut ctx: WorkerContext) {
        record_perf_point(&mut ctx.perf_ctx.finish);
        ctx.perf_ctx.accumulated_bytes = ctx.accumulated_bytes;
        for sender in ctx.monitors {
            sender.send(Box::new(ctx.perf_ctx.clone())).unwrap_or_default();
        }
    }

    fn handle_request(
        &mut self,
        ctx: &mut WorkerContext,
        request: Request,
    ) -> Result<ControlFlow<()>> {
        ctx.perf_ctx.num_requests += 1;
        match request {
            Request::Propose { eval_result, queued, term, append, apply } => {
                let start = queued.started;
                queued.dequeue(&PROPOSAL_QUEUE_DURATION);
                self.handle_proposal(ctx, eval_result, start, term, append, apply)
            }
            Request::Read { policy, sender } => self.handle_read(policy, sender),
            Request::ChangeConfig { change, term, sender } => {
                self.handle_conf_change(change, term, sender)
            }
            Request::CreateSnapshot(sender) => {
                match self.raft_node.mut_store().request_manual_snapshot() {
                    Ok(()) => self.manual_snapshot = Some(sender),
                    Err(error) => {
                        let _ = sender.send(Err(error));
                    }
                }
            }
            Request::CreateSnapshotFinished(result) => {
                self.raft_node.mut_store().snapshot_creation_finished();
                if let Some(sender) = self.manual_snapshot.take() {
                    let _ = sender.send(result);
                }
            }
            Request::Transfer { transferee, term, only_if_caught_up, sender } => {
                let result = self.raft_node.transfer_leader(transferee, term, only_if_caught_up);
                let _ = sender.send(result);
            }
            Request::Message(msg) => {
                self.handle_msg(ctx, msg)?;
            }
            Request::AsyncAppendSent { to, id, last } => {
                self.raft_node.on_async_append_sent(to, id, last);
            }
            Request::Unreachable { target_id } => {
                self.raft_node.report_unreachable(target_id);
            }
            Request::SnapshotPrepared { result, started } => {
                self.raft_node.on_snapshot_prepared(result.map(|snapshot| *snapshot), started)?;
                // Persist the restore before stepping another request.
                return Ok(ControlFlow::Break(()));
            }
            Request::State(sender) => {
                let store = self.raft_node.mut_store();
                let first_index = store.first_index().unwrap();
                let last_index = store.last_index().unwrap();
                sender.send(self.raft_group_state(first_index, last_index)).unwrap_or_default();
            }
            Request::Monitor(sender) => {
                ctx.monitors.push(sender);
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    fn handle_msg(&mut self, ctx: &mut WorkerContext, raft_msg: RaftMessage) -> Result<()> {
        let from_replica = raft_msg.from_replica.unwrap();
        self.replica_cache.insert(from_replica);
        for msg in raft_msg.messages {
            ctx.accumulated_bytes += msg.entries.iter().map(|e| e.data.len()).sum::<usize>();
            ctx.perf_ctx.num_step_msg += 1;
            self.raft_node.step(msg)?;
        }
        Ok(())
    }

    fn handle_proposal(
        &mut self,
        ctx: &mut WorkerContext,
        eval_result: EvalResult,
        start: Instant,
        term: u64,
        append: oneshot::Sender<EntryId>,
        apply: oneshot::Sender<Result<()>>,
    ) {
        use prost::Message;

        let data = eval_result.encode_to_vec();
        ctx.accumulated_bytes += data.len();
        ctx.perf_ctx.num_proposal += 1;
        self.raft_node.propose(data, vec![], term, append, apply);
        RAFTGROUP_WORKER_REQUEST_IN_QUEUE_DURATION_SECONDS.observe(elapsed_seconds(start));
    }

    fn handle_conf_change(
        &mut self,
        change: ChangeReplicas,
        term: u64,
        sender: oneshot::Sender<Result<()>>,
    ) {
        info!("group {} replica {} handle conf change {change:?}", self.group_id, self.desc.id);
        let cc = super::encode_to_conf_change(change);
        self.raft_node.propose_conf_change(vec![], cc, term, sender);
    }

    fn handle_read(&mut self, policy: ReadPolicy, sender: oneshot::Sender<Result<()>>) {
        match policy {
            ReadPolicy::Relaxed => {
                panic!("not support");
            }
            ReadPolicy::LeaseRead => {
                self.raft_node.lease_read(sender);
            }
            ReadPolicy::ReadIndex => {
                self.raft_node.read_index(sender);
            }
        }
    }

    async fn compact_log(&mut self, ctx: &mut WorkerContext, writer: &mut LogWriter) -> Result<()> {
        record_latency!(&RAFTGROUP_WORKER_COMPACT_LOG_DURATION_SECONDS);
        record_perf_point(&mut ctx.perf_ctx.compact_log);
        let flushed = self.raft_node.mut_state_machine().flushed_apply_state();

        let status = self.raft_node.raft_status();
        let retain_from = if status.ss.raft_state == StateRole::Leader {
            status.progress.and_then(|p| p.iter().map(|(_, p)| p.matched).min())
        } else {
            None
        };

        self.raft_node
            .mut_store()
            .compact_log(retain_from.unwrap_or(flushed.index), flushed, writer)
            .await
    }

    fn raft_group_state(&self, first_index: u64, last_index: u64) -> RaftGroupState {
        let status = self.raft_node.raft_status();
        let mut peer_states = HashMap::new();
        if let Some(tracker) = status.progress {
            for (id, progress) in tracker.iter() {
                let state = PeerState {
                    matched: progress.matched,
                    next_idx: progress.next_idx,
                    committed_index: progress.next_idx,
                    might_lost: progress.might_lost,
                    recent_active: progress.recent_active,
                    receiving_snapshot: progress.state == ProgressState::Snapshot,
                };
                peer_states.insert(*id, state);
            }
        }

        RaftGroupState {
            hs: status.hs,
            ss: status.ss,
            applied: status.applied,
            committed: self.raft_node.committed_index(),
            first_index,
            last_index,
            peers: peer_states,
        }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message as _;

    use super::*;

    #[test]
    fn raft_transport_batches_stay_within_grpc_message_limit() {
        let from = ReplicaDesc { id: 1, node_id: 1, ..Default::default() };
        let to = ReplicaDesc { id: 2, node_id: 2, ..Default::default() };
        let messages = (0..100)
            .map(|index| Message { index, context: vec![0; 64 * 1024], ..Default::default() })
            .collect::<Vec<_>>();

        let max_batch_len = 1024 * 1024;
        let batches = batch_raft_messages_with_limit(7, from, to, messages, max_batch_len);
        assert!(batches.len() > 1);
        assert!(
            batches
                .iter()
                .all(|(batch, bytes)| *bytes == batch.encoded_len() && *bytes <= max_batch_len)
        );
        assert_eq!(
            batches
                .into_iter()
                .flat_map(|(batch, _)| batch.messages)
                .map(|message| message.index)
                .collect::<Vec<_>>(),
            (0..100).collect::<Vec<_>>()
        );
    }

    #[test]
    fn oversized_append_is_split_on_entry_boundaries() {
        let from = ReplicaDesc { id: 1, node_id: 1, ..Default::default() };
        let to = ReplicaDesc { id: 2, node_id: 2, ..Default::default() };
        let entries = (11..15)
            .map(|index| Entry {
                index,
                term: if index < 13 { 2 } else { 3 },
                data: vec![0; 64 * 1024],
                ..Default::default()
            })
            .collect();
        let message = Message {
            msg_type: MessageType::MsgAppend.into(),
            to: 2,
            from: 1,
            term: 3,
            log_term: 2,
            index: 10,
            commit: 14,
            entries,
            ..Default::default()
        };

        let max_batch_len = 128 * 1024;
        let batches = batch_raft_messages_with_limit(7, from, to, vec![message], max_batch_len);
        assert!(
            batches
                .iter()
                .all(|(batch, bytes)| *bytes == batch.encoded_len() && *bytes <= max_batch_len)
        );
        let chunks = batches.into_iter().flat_map(|(batch, _)| batch.messages).collect::<Vec<_>>();
        assert!(chunks.len() > 1);

        let mut previous_index = 10;
        let mut previous_term = 2;
        let mut entry_indices = Vec::new();
        for chunk in &chunks {
            assert_eq!(chunk.get_msg_type(), MessageType::MsgAppend);
            assert_eq!(chunk.index, previous_index);
            assert_eq!(chunk.log_term, previous_term);
            assert_eq!((chunk.from, chunk.to, chunk.term, chunk.commit), (1, 2, 3, 14));
            entry_indices.extend(chunk.entries.iter().map(|entry| entry.index));
            let last = chunk.entries.last().unwrap();
            previous_index = last.index;
            previous_term = last.term;
        }
        assert_eq!(entry_indices, vec![11, 12, 13, 14]);
    }
}
