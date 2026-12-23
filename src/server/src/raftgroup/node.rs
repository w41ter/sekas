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

use std::time::Instant;

use futures::channel::oneshot;
use log::trace;
use raft::prelude::*;
use raft::{ConfChangeI, ProgressState, SnapshotApplyResult, SnapshotToApply, StateRole};
use raft_engine::LogBatch;
use sekas_api::server::v1::RaftRole;

use super::applier::{Applier, ReplicaCache};
use super::fsm::StateMachine;
use super::metrics::{
    PROPOSAL_SIZE, RAFTGROUP_PROPOSE_BYTES_TOTAL, RAFTGROUP_SNAPSHOT_RESTORE_TOTAL,
    SNAPSHOT_RESTORE_DURATION, elapsed_seconds,
};
use super::monitor::{AdvancePerfContext, record_perf_point};
use super::storage::Storage;
use super::{RaftManager, leader_transfer_lag};
use crate::error::BusyReason;
use crate::serverpb::v1::{ApplyState, EntryId};
use crate::{Error, Result};

pub(super) struct ReadyToAdvance {
    pub(super) ready: Ready,
    pub(super) batch: Option<LogBatch>,
    pub(super) sync: bool,
    pub(super) entry_count: usize,
}

pub(super) trait AdvanceTemplate {
    fn send_messages(&mut self, msgs: Vec<Message>);

    fn on_state_updated(&mut self, leader_id: u64, voted_for: u64, term: u64, role: RaftRole);

    fn mut_replica_cache(&mut self) -> &mut ReplicaCache;
}

pub struct RaftNode<M: StateMachine> {
    group_id: u64,

    lease_read_requests: Vec<oneshot::Sender<Result<()>>>,
    read_index_requests: Vec<oneshot::Sender<Result<()>>>,
    read_states: Vec<ReadState>,

    raw_node: RawNode<Storage>,
    applier: Applier<M>,
    snapshot_restore_started: Option<Instant>,
}

impl<M> RaftNode<M>
where
    M: StateMachine,
{
    pub async fn new(
        group_id: u64,
        replica_id: u64,
        mgr: &RaftManager,
        state_machine: M,
        applied: ApplyState,
    ) -> Result<Self> {
        let cfg = &mgr.cfg;
        let conf_state = super::conf_state_from_group_descriptor(&state_machine.descriptor())?;
        let raft_cfg = cfg.clone();
        let snap_mgr = mgr.snap_mgr.clone();
        let (storage, repair) = mgr
            .log_reader
            .clone()
            .submit(move |engine| {
                Storage::recover(&raft_cfg, replica_id, applied, conf_state, engine, snap_mgr)
            })
            .await?
            .await??;
        if let Some(repair) = repair {
            mgr.log_writer.clone().write(repair, true).await?;
        }

        let config = cfg.to_raft_config(replica_id, applied.index);
        let raw_node = RawNode::new(&config, storage)?;
        let applier = Applier::new(group_id, state_machine, applied.index);
        Ok(RaftNode {
            group_id,
            lease_read_requests: Vec::default(),
            read_index_requests: Vec::default(),
            read_states: Vec::default(),
            raw_node,
            applier,
            snapshot_restore_started: None,
        })
    }

    pub fn propose(
        &mut self,
        data: Vec<u8>,
        context: Vec<u8>,
        term: u64,
        append: oneshot::Sender<EntryId>,
        apply: oneshot::Sender<Result<()>>,
    ) {
        if let Err(err) = self.check_proposal_early(term, false) {
            let _ = apply.send(Err(err));
            return;
        }

        let payload_len = data.len();
        if let Err(err) = self.raw_node.propose(context, data) {
            let err = if matches!(err, raft::Error::ProposalDropped) {
                Error::ServiceIsBusy(BusyReason::ProposalDropped)
            } else {
                err.into()
            };
            let _ = apply.send(Err(err));
            return;
        }
        RAFTGROUP_PROPOSE_BYTES_TOTAL.inc_by(payload_len as u64);
        PROPOSAL_SIZE.observe(payload_len as f64);

        let index = self.raw_node.raft.raft_log.last_index();
        let term = self.raw_node.raft.term;
        self.applier.delegate_proposal_context(index, term, apply);
        let _ = append.send(EntryId { index, term });
    }

    pub fn propose_conf_change(
        &mut self,
        context: Vec<u8>,
        cc: impl ConfChangeI,
        term: u64,
        sender: oneshot::Sender<Result<()>>,
    ) {
        if let Err(err) = self.check_proposal_early(term, true) {
            sender.send(Err(err)).unwrap_or_default();
            return;
        }

        if let Err(err) = self.raw_node.propose_conf_change(context, cc) {
            if matches!(err, raft::Error::ProposalDropped) {
                sender
                    .send(Err(Error::ServiceIsBusy(BusyReason::ProposalDropped)))
                    .unwrap_or_default();
            } else {
                sender.send(Err(err.into())).unwrap_or_default();
            }
            return;
        }

        let index = self.raw_node.raft.raft_log.last_index();
        let term = self.raw_node.raft.term;
        self.applier.delegate_proposal_context(index, term, sender);
    }

    pub fn check_proposal_early(
        &self,
        proposal_term: u64,
        check_config_change: bool,
    ) -> Result<()> {
        // See `raft-rs/src/raft.rs`:`step_leader` for details.
        if self.raw_node.raft.state != StateRole::Leader || proposal_term != self.raw_node.raft.term
        {
            Err(Error::NotLeader(self.group_id, self.raw_node.raft.term, None))
        } else if self.raw_node.raft.lead_transferee.is_some() {
            Err(Error::ServiceIsBusy(BusyReason::Transfering))
        } else if check_config_change && self.has_pending_config_change() {
            Err(Error::ServiceIsBusy(BusyReason::PendingConfigChange))
        } else {
            Ok(())
        }
    }

    #[inline]
    pub fn lease_read(&mut self, sender: oneshot::Sender<Result<()>>) {
        if let Err(err) = self.check_read_request() {
            sender.send(Err(err)).unwrap_or_default();
            return;
        }

        self.lease_read_requests.push(sender);
    }

    #[inline]
    pub fn read_index(&mut self, sender: oneshot::Sender<Result<()>>) {
        if let Err(err) = self.check_read_request() {
            sender.send(Err(err)).unwrap_or_default();
            return;
        }
        self.read_index_requests.push(sender);
    }

    fn check_read_request(&self) -> Result<()> {
        if self.raft().state != StateRole::Leader {
            Err(Error::NotLeader(self.group_id, self.raft().term, None))
        } else if !self.raft().commit_to_current_term() {
            Err(Error::GroupNotReady(self.group_id))
        } else {
            Ok(())
        }
    }

    pub(super) fn transfer_leader(
        &mut self,
        transferee: u64,
        term: u64,
        only_if_caught_up: bool,
    ) -> Result<bool> {
        let raft = self.raft();
        if raft.state != StateRole::Leader || term != raft.term {
            return Err(Error::NotLeader(self.group_id, raft.term, None));
        } else if self.has_pending_config_change() {
            return Err(Error::ServiceIsBusy(BusyReason::PendingConfigChange));
        } else if let Some(last_transferee) = raft.lead_transferee {
            // The transferee is already the current lead transferee, so the transfer is in
            // progress.
            return Ok(last_transferee == transferee);
        }

        // Only transfer to a voter.
        let Some(progress) = raft.prs().get(transferee) else { return Ok(false) };
        if !raft.prs().conf().voters().contains(transferee) {
            return Ok(false);
        }

        if only_if_caught_up
            && leader_transfer_lag(
                raft.raft_log.last_index(),
                progress.matched,
                progress.recent_active,
                progress.state == ProgressState::Snapshot,
            )
            .is_none()
        {
            return Ok(false);
        }
        self.raw_node.transfer_leader(transferee);
        Ok(true)
    }

    #[inline]
    pub fn report_unreachable(&mut self, target_id: u64) {
        self.raw_node.report_unreachable(target_id);
    }

    #[inline]
    pub fn tick(&mut self) {
        self.raw_node.tick();
    }

    #[inline]
    pub fn step(&mut self, msg: Message) -> Result<(), raft::Error> {
        match self.raw_node.step(msg) {
            Ok(()) | Err(raft::Error::StepPeerNotFound) => Ok(()),
            Err(e) => Err(e),
        }
    }

    pub(super) fn on_snapshot_prepared(
        &mut self,
        result: Result<M::Snapshot>,
        started: Instant,
    ) -> Result<()> {
        let prepared = match result {
            Ok(prepared) => prepared,
            Err(err) => {
                self.snapshot_preparation_failed(err);
                return Ok(());
            }
        };

        // Publication may already be durable on error. Stop the worker so
        // recovery can reopen the CF recorded in RocksDB before restoring Raft.
        self.applier.apply_snapshot(prepared)?;
        self.raw_node.finish_snapshot_apply(SnapshotApplyResult::Applied);
        self.snapshot_restore_started = Some(started);
        Ok(())
    }

    pub(super) fn snapshot_preparation_failed(&mut self, err: Error) {
        log::warn!("group {} prepare snapshot: {err}", self.group_id);
        let outcome = match err {
            Error::SnapshotRejected(_) => SnapshotApplyResult::Rejected,
            _ => SnapshotApplyResult::Retry,
        };
        self.raw_node.finish_snapshot_apply(outcome);
    }

    fn advance_read_requests(&mut self) {
        if !self.lease_read_requests.is_empty() {
            let requests = std::mem::take(&mut self.lease_read_requests);
            let request_ctx = self.applier.delegate_read_requests(requests);
            self.read_states.push(ReadState { index: self.committed_index(), request_ctx });
        }

        if !self.read_index_requests.is_empty() {
            let requests = std::mem::take(&mut self.read_index_requests);
            let request_ctx = self.applier.delegate_read_requests(requests);
            self.raw_node.read_index(request_ctx);
        }
    }

    #[inline]
    pub fn has_ready(&mut self) -> bool {
        self.raw_node.has_ready()
    }

    /// Process Ready and prepare any log write. Persist the write if present,
    /// then call `post_advance` before processing more Raft requests.
    pub(super) async fn advance(
        &mut self,
        perf_ctx: &mut AdvancePerfContext,
        template: &mut impl AdvanceTemplate,
    ) -> Result<Option<ReadyToAdvance>> {
        self.advance_read_requests();
        if !self.raw_node.has_ready() {
            if !self.read_states.is_empty() {
                self.applier.apply_read_states(std::mem::take(&mut self.read_states));
            }
            return Ok(None);
        }

        record_perf_point(&mut perf_ctx.take_ready);
        let mut ready = self.raw_node.ready();
        if let Some(ss) = ready.ss() {
            let state = match ss.raft_state {
                StateRole::Candidate => RaftRole::Candidate,
                StateRole::Follower => RaftRole::Follower,
                StateRole::PreCandidate => RaftRole::PreCandidate,
                StateRole::Leader => RaftRole::Leader,
            };
            let term = self.raw_node.raft.term;
            template.on_state_updated(ss.leader_id, self.raw_node.raft.vote, term, state);
            if state != RaftRole::Leader {
                self.applier.reject_read_requests(term);
                drop(ready.take_read_states());
            }
        }

        if !ready.messages().is_empty() {
            record_perf_point(&mut perf_ctx.send_message);
            template.send_messages(ready.take_messages());
        }

        let entry_count = ready.entries().len();
        let (batch, sync) = if ready.snapshot().is_empty() {
            self.handle_apply(perf_ctx, template, &mut ready).await;
            if entry_count == 0 && ready.hs().is_none() {
                (None, false)
            } else {
                let entries = ready.take_entries();
                let (batch, sync) = self.mut_store().append(&entries, ready.hs());
                (Some(batch), sync)
            }
        } else {
            assert!(ready.entries().is_empty() && ready.committed_entries().is_empty());
            let metadata = ready.snapshot().get_metadata();
            let boundary = EntryId { index: metadata.index, term: metadata.term };
            let hard_state = self.raft().hard_state();
            let batch = self.mut_store().restore_snapshot(boundary, hard_state)?;
            (Some(batch), true)
        };
        Ok(Some(ReadyToAdvance { ready, batch, sync, entry_count }))
    }

    pub(super) fn on_log_fetched(&mut self, context: raft::GetEntriesContext) {
        self.raw_node.on_entries_fetched(context);
    }

    pub(super) fn take_snapshot_to_apply(&mut self) -> Option<SnapshotToApply> {
        self.raw_node.take_snapshot_to_apply()
    }

    pub(super) fn post_advance(
        &mut self,
        perf_ctx: &mut AdvancePerfContext,
        mut ready: Ready,
        template: &mut impl AdvanceTemplate,
    ) {
        let number = ready.number();
        let restored_index = ready.snapshot().get_metadata().index;
        let messages = ready.take_persisted_messages();
        self.raw_node.advance_append_async(ready);
        self.raw_node.on_persist_ready(number);
        if restored_index != 0 {
            debug_assert_eq!(self.applier.applied_index(), restored_index);
            self.raw_node.advance_apply_to(restored_index);
            self.mut_store().post_apply(restored_index);
            let desc = self.applier.mut_state_machine().descriptor();
            template.mut_replica_cache().batch_insert(&desc.replicas);
            RAFTGROUP_SNAPSHOT_RESTORE_TOTAL.inc();
            if let Some(started) = self.snapshot_restore_started.take() {
                SNAPSHOT_RESTORE_DURATION.observe(elapsed_seconds(started));
            }
        }
        if !messages.is_empty() {
            record_perf_point(&mut perf_ctx.send_message);
            template.send_messages(messages);
        }
    }

    #[inline]
    pub fn mut_store(&mut self) -> &mut Storage {
        self.raw_node.raft.mut_store()
    }

    #[inline]
    pub fn mut_state_machine(&mut self) -> &mut M {
        self.applier.mut_state_machine()
    }

    #[inline]
    pub fn raft(&self) -> &Raft<Storage> {
        &self.raw_node.raft
    }

    #[inline]
    pub fn raft_status(&self) -> raft::Status<'_> {
        self.raw_node.status()
    }

    #[inline]
    pub fn committed_index(&self) -> u64 {
        self.raw_node.raft.raft_log.committed
    }

    async fn handle_apply(
        &mut self,
        perf_ctx: &mut AdvancePerfContext,
        template: &mut impl AdvanceTemplate,
        ready: &mut Ready,
    ) {
        if !self.read_states.is_empty() {
            self.applier.apply_read_states(std::mem::take(&mut self.read_states));
        }

        if !ready.read_states().is_empty() {
            self.applier.apply_read_states(ready.take_read_states());
        }

        if !ready.committed_entries().is_empty() {
            trace!("{} apply committed entries {}", self.group_id, ready.committed_entries().len());
            let replica_cache = template.mut_replica_cache();
            let applied = self
                .applier
                .apply_entries(
                    &mut perf_ctx.applier,
                    &mut self.raw_node,
                    replica_cache,
                    ready.take_committed_entries(),
                )
                .await;
            self.raw_node.advance_apply_to(applied);

            let last_applied_index = self.applier.applied_index();
            self.raw_node.mut_store().post_apply(last_applied_index);
        }
    }

    /// Check for pending config changes.
    ///
    /// The underlying raft-rs will convert the proposal to a normal entry if
    /// there is an ongoing config change. We check before propose to avoid
    /// it.
    fn has_pending_config_change(&self) -> bool {
        // Possible unapplied conf change.
        if self.raw_node.raft.has_pending_conf() {
            return true;
        }

        // Must transition out of joint config first.
        let prs = self.raw_node.raft.prs();
        let conf_state = prs.conf().to_conf_state();
        if !conf_state.voters_outgoing.is_empty() {
            // It equals to already joint.
            return true;
        }

        false
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use raft_engine::Engine;
    use sekas_api::server::v1::{GroupDesc, NodeDesc, ReplicaDesc, ReplicaRole};
    use sekas_runtime::ExecutorOwner;

    use super::*;
    use crate::RaftConfig;
    use crate::node::RaftRouteTable;
    use crate::raftgroup::io::LogWriter;
    use crate::raftgroup::{AddressResolver, ChannelManager, SnapManager, write_initial_state};
    use crate::serverpb::v1::{ApplyState, SnapshotMeta};

    fn create_snapshot(snap_mgr: &SnapManager, replica_id: u64, index: u64, term: u64) {
        let snap_dir = snap_mgr.create(replica_id);
        let meta = SnapshotMeta {
            apply_state: Some(ApplyState { index, term }),
            group_desc: Some(GroupDesc::default()),
            ..Default::default()
        };
        snap_mgr.install(replica_id, &snap_dir, &meta);
    }

    struct MockedAddressResolver {}

    #[crate::async_trait]
    impl AddressResolver for MockedAddressResolver {
        async fn resolve(&self, _: u64) -> crate::Result<NodeDesc> {
            todo!()
        }
    }

    struct CheckIndexStateMachine {
        applied: ApplyState,
    }

    impl StateMachine for CheckIndexStateMachine {
        type Snapshot = ApplyState;

        fn start_plug(&mut self) -> crate::Result<()> {
            Ok(())
        }

        async fn apply(
            &mut self,
            index: u64,
            term: u64,
            _: crate::raftgroup::ApplyEntry,
        ) -> crate::Result<()> {
            assert_eq!(self.applied.index + 1, index);
            self.applied = ApplyState { index, term };
            Ok(())
        }

        fn finish_plug(&mut self) -> crate::Result<()> {
            Ok(())
        }

        fn apply_snapshot(&mut self, snapshot: ApplyState) -> Result<ApplyState> {
            self.applied = snapshot;
            Ok(self.applied)
        }

        fn snapshot_builder(&self) -> Box<dyn crate::raftgroup::SnapshotBuilder> {
            todo!()
        }

        fn descriptor(&self) -> sekas_api::server::v1::GroupDesc {
            // Only one member, so the node will become leader immediately.
            GroupDesc {
                id: 1,
                epoch: 1,
                replicas: vec![ReplicaDesc {
                    id: 1,
                    role: ReplicaRole::Voter as i32,
                    ..Default::default()
                }],
                ..Default::default()
            }
        }
    }

    #[derive(Default)]
    struct AdvanceTemplateImpl {
        replica_cache: ReplicaCache,
        messages: Vec<Message>,
    }

    impl AdvanceTemplate for AdvanceTemplateImpl {
        fn send_messages(&mut self, messages: Vec<Message>) {
            self.messages.extend(messages);
        }

        fn on_state_updated(&mut self, _: u64, _: u64, _: u64, _: RaftRole) {}

        fn mut_replica_cache(&mut self) -> &mut ReplicaCache {
            &mut self.replica_cache
        }
    }

    fn create_raft_manager(path: &std::path::Path) -> RaftManager {
        let cfg = raft_engine::Config {
            dir: path.join("db").to_str().unwrap().to_owned(),
            ..Default::default()
        };
        let engine = Arc::new(Engine::open(cfg).unwrap());
        let snap_mgr = SnapManager::new(path.join("snap"));
        let resolver = Arc::new(MockedAddressResolver {});
        let transport_mgr = Arc::new(ChannelManager::new(resolver, RaftRouteTable::new()));
        let log_writer = LogWriter::new(64 << 10, engine.clone(), None);
        let log_reader = super::super::io::LogReader::new(engine.clone()).unwrap();
        RaftManager {
            cfg: RaftConfig::default(),
            engine,
            transport_mgr,
            snap_mgr,
            log_writer,
            log_reader,
            _task_handle: None,
        }
    }

    async fn advance_until_idle(node: &mut RaftNode<CheckIndexStateMachine>, mgr: &RaftManager) {
        let mut template = AdvanceTemplateImpl::default();
        let mut perf_ctx = AdvancePerfContext::default();
        while let Some(work) = node.advance(&mut perf_ctx, &mut template).await.unwrap() {
            if let Some(mut batch) = work.batch {
                mgr.engine.write(&mut batch, work.sync).unwrap();
            }
            node.post_advance(&mut perf_ctx, work.ready, &mut template);
        }
        assert!(node.take_snapshot_to_apply().is_none());
    }

    #[test]
    fn stepdown_rejects_pending_reads_but_waits_for_proposal() {
        let owner = ExecutorOwner::new(1);
        owner.executor().block_on(async {
            let dir = crate::testutil::TempDir::new("raftgroup-stepdown").unwrap();
            let mgr = create_raft_manager(dir.path());
            write_initial_state(&mgr.cfg, &mgr.engine, 1, vec![], vec![]).unwrap();
            let state_machine = CheckIndexStateMachine { applied: ApplyState::default() };
            let mut node =
                RaftNode::new(1, 1, &mgr, state_machine, ApplyState::default()).await.unwrap();
            node.raw_node.campaign().unwrap();

            let (early_read, mut early_result) = oneshot::channel();
            node.read_index(early_read);
            advance_until_idle(&mut node, &mgr).await;
            assert!(matches!(early_result.try_recv().unwrap(), Some(Err(Error::GroupNotReady(1)))));

            let (read, mut result) = oneshot::channel();
            node.read_index(read);
            advance_until_idle(&mut node, &mgr).await;
            assert!(matches!(result.try_recv().unwrap(), Some(Ok(()))));

            // Add a second voter without delivering its quorum responses.
            let mut change = ConfChange::default();
            change.set_change_type(ConfChangeType::AddNode);
            change.node_id = 2;
            node.raw_node.apply_conf_change(&change).unwrap();
            let term = node.raft().term;

            let (append, rejected_append) = oneshot::channel();
            let (apply, rejected_apply) = oneshot::channel();
            let last_index = node.raft().raft_log.last_index();
            node.raw_node.raft.lead_transferee = Some(2);
            node.propose(vec![], vec![], term, append, apply);
            assert!(rejected_append.await.is_err());
            assert!(matches!(
                rejected_apply.await,
                Ok(Err(Error::ServiceIsBusy(BusyReason::Transfering)))
            ));
            assert_eq!(node.raft().raft_log.last_index(), last_index);
            node.raw_node.raft.abort_leader_transfer();

            let (read, mut read_result) = oneshot::channel();
            node.read_index(read);
            let (append, appended) = oneshot::channel();
            let (proposal, mut proposal_result) = oneshot::channel();
            node.propose(vec![], vec![], term, append, proposal);
            let index = node.raft().raft_log.last_index();
            assert_eq!(appended.await.unwrap(), EntryId { index, term });
            let (append, appended) = oneshot::channel();
            let (replaced, mut replaced_result) = oneshot::channel();
            node.propose(vec![], vec![], term, append, replaced);
            assert_eq!(appended.await.unwrap(), EntryId { index: index + 1, term });
            advance_until_idle(&mut node, &mgr).await;
            assert_eq!(node.raft().pending_read_count(), 1);
            assert!(proposal_result.try_recv().unwrap().is_none());

            let (queued_read, mut queued_result) = oneshot::channel();
            node.read_index(queued_read);
            let mut check_quorum = Message::default();
            check_quorum.set_msg_type(MessageType::MsgCheckQuorum);
            node.raw_node.raft.step(check_quorum.clone()).unwrap();
            node.raw_node.raft.step(check_quorum).unwrap();
            assert_eq!(node.raft().state, StateRole::Follower);
            assert_eq!(node.raft().term, term);
            advance_until_idle(&mut node, &mgr).await;

            for result in [&mut read_result, &mut queued_result] {
                assert!(matches!(
                    result.try_recv().unwrap(),
                    Some(Err(Error::NotLeader(1, actual, None))) if actual == term
                ));
            }
            assert!(proposal_result.try_recv().unwrap().is_none());

            let mut heartbeat =
                Message { from: 2, to: 1, term: term + 1, commit: index, ..Default::default() };
            heartbeat.set_msg_type(MessageType::MsgHeartbeat);
            node.step(heartbeat).unwrap();
            advance_until_idle(&mut node, &mgr).await;
            assert!(matches!(proposal_result.try_recv().unwrap(), Some(Ok(()))));

            let mut append = Message {
                from: 2,
                to: 1,
                term: term + 1,
                index,
                log_term: term,
                commit: index,
                ..Default::default()
            };
            append.set_msg_type(MessageType::MsgAppend);
            append.mut_entries().push(Entry {
                index: index + 1,
                term: term + 1,
                ..Default::default()
            });
            node.step(append).unwrap();
            advance_until_idle(&mut node, &mgr).await;
            assert!(replaced_result.try_recv().unwrap().is_none());

            let mut heartbeat =
                Message { from: 2, to: 1, term: term + 1, commit: index + 1, ..Default::default() };
            heartbeat.set_msg_type(MessageType::MsgHeartbeat);
            node.step(heartbeat).unwrap();
            advance_until_idle(&mut node, &mgr).await;
            assert!(matches!(
                replaced_result.try_recv().unwrap(),
                Some(Err(Error::NotLeader(1, actual, None))) if actual == term + 1
            ));
        });
    }

    #[test]
    fn registering_proposal_rejects_the_replaced_suffix() {
        let owner = ExecutorOwner::new(1);
        owner.executor().block_on(async {
            let dir = crate::testutil::TempDir::new("raftgroup-replaced-proposals").unwrap();
            let mgr = create_raft_manager(dir.path());
            write_initial_state(&mgr.cfg, &mgr.engine, 1, vec![], vec![]).unwrap();
            let state_machine = CheckIndexStateMachine { applied: ApplyState::default() };
            let mut node =
                RaftNode::new(1, 1, &mgr, state_machine, ApplyState::default()).await.unwrap();
            node.raw_node.campaign().unwrap();
            advance_until_idle(&mut node, &mgr).await;
            let term = node.raft().term;

            let (prefix, mut prefix_result) = oneshot::channel();
            node.propose(vec![], vec![], term, oneshot::channel().0, prefix);
            let replacement_index = node.raft().raft_log.last_index() + 1;
            let mut replaced_results = Vec::new();
            // Represent pending receipts from the previous log suffix.
            for index in replacement_index..replacement_index + 3 {
                let (sender, receiver) = oneshot::channel();
                node.applier.delegate_proposal_context(index, term - 1, sender);
                replaced_results.push(receiver);
            }

            let (replacement, mut replacement_result) = oneshot::channel();
            node.propose(vec![], vec![], term, oneshot::channel().0, replacement);
            for mut result in replaced_results {
                assert!(matches!(
                    result.try_recv().unwrap(),
                    Some(Err(Error::NotLeader(1, actual, None))) if actual == term
                ));
            }
            assert!(prefix_result.try_recv().unwrap().is_none());
            assert!(replacement_result.try_recv().unwrap().is_none());
            advance_until_idle(&mut node, &mgr).await;
            assert!(matches!(prefix_result.try_recv().unwrap(), Some(Ok(()))));
            assert!(matches!(replacement_result.try_recv().unwrap(), Some(Ok(()))));
        });
    }

    #[test]
    fn snapshot_ready_waits_for_persist_before_acknowledging() {
        let owner = ExecutorOwner::new(1);
        owner.executor().block_on(async {
            let dir = crate::testutil::TempDir::new("raftgroup-snapshot-ready").unwrap();
            let mgr = create_raft_manager(dir.path());
            write_initial_state(&mgr.cfg, &mgr.engine, 1, vec![], vec![]).unwrap();
            let state_machine = CheckIndexStateMachine { applied: ApplyState::default() };
            let mut node =
                RaftNode::new(1, 1, &mgr, state_machine, ApplyState::default()).await.unwrap();
            let mut template = AdvanceTemplateImpl::default();
            let mut perf_ctx = AdvancePerfContext::default();

            let snapshot = ApplyState { index: 50, term: 1 };
            let (before, mut before_result) = oneshot::channel();
            let (boundary, mut boundary_result) = oneshot::channel();
            let (after, mut after_result) = oneshot::channel();
            node.applier.delegate_proposal_context(49, 1, before);
            node.applier.delegate_proposal_context(50, 1, boundary);
            node.applier.delegate_proposal_context(51, 3, after);
            let mut message = Message { from: 2, to: 1, term: 3, ..Default::default() };
            message.set_msg_type(MessageType::MsgSnapshot);
            let metadata = message.mut_snapshot().mut_metadata();
            metadata.index = snapshot.index;
            metadata.term = snapshot.term;
            metadata.mut_conf_state().voters = vec![1, 2];
            node.step(message).unwrap();

            let work = node.advance(&mut perf_ctx, &mut template).await.unwrap().unwrap();
            let mut batch = work.batch.unwrap();
            mgr.engine.write(&mut batch, work.sync).unwrap();
            node.post_advance(&mut perf_ctx, work.ready, &mut template);
            assert!(node.take_snapshot_to_apply().is_some());
            assert!(before_result.try_recv().unwrap().is_none());
            assert!(boundary_result.try_recv().unwrap().is_none());
            template.messages.clear();

            node.on_snapshot_prepared(Ok(snapshot), Instant::now()).unwrap();
            assert_eq!(node.applier.applied_index(), snapshot.index);
            for (index, result) in [(49, &mut before_result), (50, &mut boundary_result)] {
                let Some(Err(err)) = result.try_recv().unwrap() else {
                    panic!("missing unknown outcome at {index}");
                };
                assert!(matches!(
                    err,
                    Error::ProposalOutcomeUnknown { group_id: 1, index: actual, term: 1 }
                        if actual == index
                ));
                let message = err.to_string();
                for client_error in [
                    sekas_client::Error::from(vaelo::Status::from(err)),
                    sekas_client::Error::from(sekas_api::server::v1::Error::from(
                        Error::ProposalOutcomeUnknown { group_id: 1, index, term: 1 },
                    )),
                ] {
                    assert!(matches!(
                        client_error,
                        sekas_client::Error::Internal(actual) if actual.to_string() == message
                    ));
                }
            }
            assert!(after_result.try_recv().unwrap().is_none());
            let work = node.advance(&mut perf_ctx, &mut template).await.unwrap().unwrap();
            let mut batch = work.batch.unwrap();
            assert!(work.sync);
            assert!(template.messages.is_empty());
            assert!(node.raft().raft_log.persisted < snapshot.index);
            assert!(node.raft().raft_log.applied < snapshot.index);

            mgr.engine.write(&mut batch, work.sync).unwrap();
            node.post_advance(&mut perf_ctx, work.ready, &mut template);
            assert_eq!(node.raft().raft_log.persisted, snapshot.index);
            assert_eq!(node.raft().raft_log.applied, snapshot.index);
            let [ack] = template.messages.as_slice() else { panic!("missing snapshot ack") };
            assert_eq!(ack.get_msg_type(), MessageType::MsgAppendResponse);
            assert_eq!((ack.to, ack.index, ack.reject), (2, snapshot.index, false));

            let mut append = Message {
                from: 2,
                to: 1,
                term: 3,
                index: snapshot.index,
                log_term: snapshot.term,
                commit: snapshot.index + 1,
                ..Default::default()
            };
            append.set_msg_type(MessageType::MsgAppend);
            append.mut_entries().push(Entry {
                index: snapshot.index + 1,
                term: 3,
                ..Default::default()
            });
            node.step(append).unwrap();
            advance_until_idle(&mut node, &mgr).await;
            assert!(matches!(after_result.try_recv().unwrap(), Some(Ok(()))));
        });
    }

    /// After restoring the state machine data from the snapshot, the index of
    /// the submitted apply task must be monotonically increasing (the first
    /// one should be equal to snapshot.index + 1).
    #[test]
    fn recover_from_snapshot_with_consistent_applied_index() {
        let owner = ExecutorOwner::new(1);
        owner.executor().block_on(async {
            let dir = crate::testutil::TempDir::new("raftgroup-partial-recover-snapshot").unwrap();
            let raft_mgr = create_raft_manager(dir.path());
            let engine = &raft_mgr.engine;
            let snap_mgr = &raft_mgr.snap_mgr;

            write_initial_state(&RaftConfig::default(), engine, 1, vec![], vec![]).unwrap();
            let mut storage = Storage::open(
                &RaftConfig::default(),
                1,
                ApplyState::default(),
                ConfState::default(),
                engine.clone(),
                snap_mgr.clone(),
            )
            .await
            .unwrap();
            let mut batch = storage
                .restore_snapshot(
                    EntryId { index: 50, term: 1 },
                    HardState { term: 1, vote: 0, commit: 50 },
                )
                .unwrap();
            engine.write(&mut batch, true).unwrap();

            let hard_state = HardState { term: 1, vote: 1, commit: 100 };
            let entries: Vec<_> =
                (51..=100).map(|index| Entry { index, term: 1, ..Default::default() }).collect();
            let (mut batch, sync) = storage.append(&entries, Some(&hard_state));
            engine.write(&mut batch, sync).unwrap();

            create_snapshot(snap_mgr, 1, 75, 1);
            let state_machine =
                CheckIndexStateMachine { applied: ApplyState { index: 50, term: 1 } };
            let applied = state_machine.applied;
            let mut node = RaftNode::new(1, 1, &raft_mgr, state_machine, applied).await.unwrap();
            assert_eq!(node.mut_state_machine().applied.index, 50);
            node.raw_node.campaign().unwrap();

            advance_until_idle(&mut node, &raft_mgr).await;
            assert!(node.mut_state_machine().applied.index >= 100);
        });
    }
}
