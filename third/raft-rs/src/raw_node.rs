// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The raw node of the raft module.
//!
//! This module contains the value types for the node and it's connection to other
//! nodes but not the raft consensus itself. Generally, you'll interact with the
//! RawNode first and use it to access the inner workings of the consensus protocol.

use std::{collections::VecDeque, mem};

use log::info;
use protobuf::Message as PbMessage;
use raft_proto::ConfChangeI;

use crate::eraftpb::{ConfState, Entry, EntryType, HardState, Message, MessageType, Snapshot};
use crate::errors::{Error, Result};
use crate::raft::{AsyncAppend, SnapshotApplyResult, SnapshotToApply};
use crate::read_only::ReadState;
use crate::{config::Config, StateRole};
use crate::{storage::GetEntriesFor, GetEntriesContext, Raft, SoftState, Status, Storage};

/// Represents a Peer node in the cluster.
#[derive(Debug, Default)]
pub struct Peer {
    /// The ID of the peer.
    pub id: u64,
    /// If there is context associated with the peer (like connection information), it can be
    /// serialized and stored here.
    pub context: Option<Vec<u8>>,
}

/// The status of the snapshot.
#[derive(Debug, PartialEq, Eq, Copy, Clone)]
pub enum SnapshotStatus {
    /// Represents that the snapshot is finished being created.
    Finish,
    /// Indicates that the snapshot failed to build or is not ready.
    Failure,
}

/// Checks if certain message type should be used internally.
pub fn is_local_msg(t: MessageType) -> bool {
    matches!(
        t,
        MessageType::MsgHup
            | MessageType::MsgBeat
            | MessageType::MsgUnreachable
            | MessageType::MsgSnapStatus
            | MessageType::MsgCheckQuorum
    )
}

fn is_response_msg(t: MessageType) -> bool {
    matches!(
        t,
        MessageType::MsgAppendResponse
            | MessageType::MsgRequestVoteResponse
            | MessageType::MsgHeartbeatResponse
            | MessageType::MsgUnreachable
            | MessageType::MsgRequestPreVoteResponse
    )
}

/// For a given snapshot, determine if it's empty or not.
#[deprecated(since = "0.6.0", note = "Please use `Snapshot::is_empty` instead")]
pub fn is_empty_snap(s: &Snapshot) -> bool {
    s.is_empty()
}

/// Ready encapsulates the entries and messages that are ready to read,
/// be saved to stable storage, committed or sent to other peers.
#[derive(Default, Debug, PartialEq)]
pub struct Ready {
    number: u64,

    ss: Option<SoftState>,

    hs: Option<HardState>,

    read_states: Vec<ReadState>,

    entries: Vec<Entry>,

    snapshot: Snapshot,

    is_persisted_msg: bool,

    light: LightReady,

    async_appends: Vec<AsyncAppend>,

    must_sync: bool,
}

impl Ready {
    /// The number of current Ready.
    /// It is used for identifying the different Ready and ReadyRecord.
    #[inline]
    pub fn number(&self) -> u64 {
        self.number
    }

    /// The current volatile state of a Node.
    /// SoftState will be None if there is no update.
    /// It is not required to consume or store SoftState.
    #[inline]
    pub fn ss(&self) -> Option<&SoftState> {
        self.ss.as_ref()
    }

    /// The current state of a Node to be saved to stable storage.
    /// HardState will be None state if there is no update.
    #[inline]
    pub fn hs(&self) -> Option<&HardState> {
        self.hs.as_ref()
    }

    /// ReadStates specifies the state for read only query.
    #[inline]
    pub fn read_states(&self) -> &Vec<ReadState> {
        &self.read_states
    }

    /// Take the ReadStates.
    #[inline]
    pub fn take_read_states(&mut self) -> Vec<ReadState> {
        mem::take(&mut self.read_states)
    }

    /// Entries specifies entries to be saved to stable storage.
    #[inline]
    pub fn entries(&self) -> &Vec<Entry> {
        &self.entries
    }

    /// Take the Entries.
    #[inline]
    pub fn take_entries(&mut self) -> Vec<Entry> {
        mem::take(&mut self.entries)
    }

    /// Snapshot specifies the snapshot to be saved to stable storage.
    #[inline]
    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    /// CommittedEntries specifies entries to be committed to a
    /// store/state-machine. These have previously been committed to stable
    /// store.
    #[inline]
    pub fn committed_entries(&self) -> &Vec<Entry> {
        self.light.committed_entries()
    }

    /// Take the CommitEntries.
    #[inline]
    pub fn take_committed_entries(&mut self) -> Vec<Entry> {
        self.light.take_committed_entries()
    }

    /// Messages specifies outbound messages to be sent.
    /// If it contains a MsgSnap message, the application MUST report back to raft
    /// when the snapshot has been received or has failed by calling ReportSnapshot.
    #[inline]
    pub fn messages(&self) -> &[Message] {
        if !self.is_persisted_msg {
            self.light.messages()
        } else {
            &[]
        }
    }

    /// Take the Messages.
    #[inline]
    pub fn take_messages(&mut self) -> Vec<Message> {
        if !self.is_persisted_msg {
            self.light.take_messages()
        } else {
            Vec::new()
        }
    }

    /// Persisted Messages specifies outbound messages to be sent AFTER the HardState,
    /// Entries and Snapshot are persisted to stable storage.
    #[inline]
    pub fn persisted_messages(&self) -> &[Message] {
        if self.is_persisted_msg {
            self.light.messages()
        } else {
            &[]
        }
    }

    /// Take the Persisted Messages.
    #[inline]
    pub fn take_persisted_messages(&mut self) -> Vec<Message> {
        if self.is_persisted_msg {
            self.light.take_messages()
        } else {
            Vec::new()
        }
    }

    /// Take deferred Appends to load and send after handling this Ready.
    /// Report each outcome via [`RawNode::on_async_append_sent`].
    pub fn take_async_appends(&mut self) -> Vec<AsyncAppend> {
        mem::take(&mut self.async_appends)
    }

    /// MustSync is false if and only if
    /// 1. no HardState or only its commit is different from before
    /// 2. no Entries and Snapshot
    /// If it's false, an asynchronous write of HardState is permissible before calling
    /// [`RawNode::on_persist_ready`] or [`RawNode::advance`] or its families.
    #[inline]
    pub fn must_sync(&self) -> bool {
        self.must_sync
    }
}

/// ReadyRecord encapsulates some needed data from the corresponding Ready.
#[derive(Default, Debug, PartialEq)]
struct ReadyRecord {
    number: u64,
    // (index, term) of the last entry from the entries in Ready
    last_entry: Option<(u64, u64)>,
    // (index, term) of the snapshot in Ready
    snapshot: Option<(u64, u64)>,
}

/// LightReady encapsulates the commit index, committed entries and
/// messages that are ready to be applied or be sent to other peers.
#[derive(Default, Debug, PartialEq)]
pub struct LightReady {
    commit_index: Option<u64>,
    committed_entries: Vec<Entry>,
    messages: Vec<Message>,
}

impl LightReady {
    /// The current commit index.
    /// It will be None state if there is no update.
    /// It is not required to save it to stable storage.
    #[inline]
    pub fn commit_index(&self) -> Option<u64> {
        self.commit_index
    }

    /// CommittedEntries specifies entries to be committed to a
    /// store/state-machine. These have previously been committed to stable
    /// store.
    #[inline]
    pub fn committed_entries(&self) -> &Vec<Entry> {
        &self.committed_entries
    }

    /// Take the CommittedEntries.
    #[inline]
    pub fn take_committed_entries(&mut self) -> Vec<Entry> {
        mem::take(&mut self.committed_entries)
    }

    /// Messages specifies outbound messages to be sent.
    #[inline]
    pub fn messages(&self) -> &[Message] {
        &self.messages
    }

    /// Take the Messages.
    #[inline]
    pub fn take_messages(&mut self) -> Vec<Message> {
        mem::take(&mut self.messages)
    }
}

/// RawNode is a thread-unsafe Node.
/// The methods of this struct correspond to the methods of Node and are described
/// more fully there.
pub struct RawNode<T: Storage> {
    /// The internal raft state.
    pub raft: Raft<T>,
    prev_ss: SoftState,
    prev_hs: HardState,
    // Current max number of Record and ReadyRecord.
    max_number: u64,
    records: VecDeque<ReadyRecord>,
    // Index which the given committed entries should start from.
    commit_since_index: u64,
}

impl<T: Storage> RawNode<T> {
    /// Takes the incoming snapshot for the application to apply asynchronously.
    pub fn take_snapshot_to_apply(&mut self) -> Option<SnapshotToApply> {
        self.raft.take_snapshot_to_apply()
    }

    /// Complete the one dispatched apply. On success, persist the snapshot Ready
    /// before stepping more messages.
    pub fn finish_snapshot_apply(&mut self, result: SnapshotApplyResult) {
        self.raft.finish_snapshot_apply(result);
    }

    #[allow(clippy::new_ret_no_self)]
    /// Create a new RawNode given some [`Config`].
    pub fn new(config: &Config, store: T) -> Result<Self> {
        assert_ne!(config.id, 0, "config.id must not be zero");
        let r = Raft::new(config, store)?;
        let mut rn = RawNode {
            raft: r,
            prev_hs: Default::default(),
            prev_ss: Default::default(),
            max_number: 0,
            records: VecDeque::new(),
            commit_since_index: config.applied,
        };
        rn.prev_hs = rn.raft.hard_state();
        rn.prev_ss = rn.raft.soft_state();
        info!("raft_id={} RawNode created", rn.raft.id);
        Ok(rn)
    }

    /// Sets priority of node.
    #[inline]
    pub fn set_priority(&mut self, priority: i64) {
        self.raft.set_priority(priority);
    }

    /// Tick advances the internal logical clock by a single tick.
    ///
    /// Returns true to indicate that there will probably be some readiness which
    /// needs to be handled.
    pub fn tick(&mut self) -> bool {
        self.raft.tick()
    }

    /// Campaign causes this RawNode to transition to candidate state.
    pub fn campaign(&mut self) -> Result<()> {
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgHup);
        self.raft.step(m)
    }

    /// Propose proposes data to be appended to the raft log.
    pub fn propose(&mut self, context: Vec<u8>, data: Vec<u8>) -> Result<()> {
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgPropose);
        m.from = self.raft.id;
        let mut e = Entry::default();
        e.data = data.into();
        e.context = context.into();
        m.set_entries(vec![e].into());
        self.raft.step(m)
    }

    /// Broadcast heartbeats to all the followers.
    ///
    /// If it's not leader, nothing will happen.
    pub fn ping(&mut self) {
        self.raft.ping()
    }

    /// ProposeConfChange proposes a config change.
    ///
    /// If the node enters joint state with `auto_leave` set to true, it's
    /// caller's responsibility to propose an empty conf change again to force
    /// leaving joint state.
    pub fn propose_conf_change(&mut self, context: Vec<u8>, cc: impl ConfChangeI) -> Result<()> {
        let (data, ty) = if let Some(cc) = cc.as_v1() {
            (cc.write_to_bytes()?, EntryType::EntryConfChange)
        } else {
            (cc.as_v2().write_to_bytes()?, EntryType::EntryConfChangeV2)
        };
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgPropose);
        let mut e = Entry::default();
        e.set_entry_type(ty);
        e.data = data.into();
        e.context = context.into();
        m.set_entries(vec![e].into());
        self.raft.step(m)
    }

    /// Applies a config change to the local node. The app must call this when it
    /// applies a configuration change, except when it decides to reject the
    /// configuration change, in which case no call must take place.
    pub fn apply_conf_change(&mut self, cc: &impl ConfChangeI) -> Result<ConfState> {
        self.raft.apply_conf_change(&cc.as_v2())
    }

    /// Step advances the state machine using the given message.
    pub fn step(&mut self, m: Message) -> Result<()> {
        // Ignore unexpected local messages receiving over network
        if is_local_msg(m.get_msg_type()) {
            return Err(Error::StepLocalMsg);
        }
        if self.raft.prs().get(m.from).is_some() || !is_response_msg(m.get_msg_type()) {
            return self.raft.step(m);
        }
        Err(Error::StepPeerNotFound)
    }

    /// A callback when entries are fetched asynchronously.
    /// The context should provide the context passed from Storage.entries().
    /// See more in the comment of Storage.entries().
    ///
    /// # Panics
    ///
    /// Panics if passed with the context of context.can_async() == false
    pub fn on_entries_fetched(&mut self, context: GetEntriesContext) {
        match context.0 {
            GetEntriesFor::SendAppend {
                to,
                term,
                aggressively,
            } => {
                if self.raft.term != term || self.raft.state != StateRole::Leader {
                    // term or leadership has changed
                    return;
                }
                if self.raft.prs().get(to).is_none() {
                    // the peer has been removed, do nothing
                    return;
                }

                if aggressively {
                    self.raft.send_append_aggressively(to)
                } else {
                    self.raft.send_append(to)
                }
            }
            GetEntriesFor::Empty(can_async) if can_async => {}
            _ => panic!("shouldn't call callback on non-async context"),
        }
    }

    /// Report an async Append's last queued entry, or `None` if sending failed.
    /// Follower acknowledgments continue to arrive as ordinary Raft messages.
    pub fn on_async_append_sent(&mut self, to: u64, id: u64, last: Option<u64>) {
        self.raft.on_async_append_sent(to, id, last);
    }

    /// Generates a LightReady that has the committed entries and messages but no commit index.
    fn gen_light_ready(&mut self) -> LightReady {
        let mut rd = LightReady::default();
        let max_size = Some(self.raft.max_committed_size_per_ready);
        let raft = &mut self.raft;
        rd.committed_entries = raft
            .raft_log
            .next_entries_since(self.commit_since_index, max_size)
            .unwrap_or_default();
        // Update raft uncommitted entries size
        raft.reduce_uncommitted_size(&rd.committed_entries);
        if let Some(e) = rd.committed_entries.last() {
            assert!(self.commit_since_index < e.get_index());
            self.commit_since_index = e.get_index();
        }

        if !raft.msgs.is_empty() {
            rd.messages = mem::take(&mut raft.msgs);
        }

        rd
    }

    /// Returns the outstanding work that the application needs to handle.
    ///
    /// This includes appending and applying entries or a snapshot, updating the HardState,
    /// and sending messages. The returned `Ready` *MUST* be handled and subsequently
    /// passed back via `advance` or its families. Before that, *DO NOT* call any function like
    /// `step`, `propose`, `campaign` to change internal state.
    ///
    /// [`Self::has_ready`] should be called first to check if it's necessary to handle the ready.
    pub fn ready(&mut self) -> Ready {
        let raft = &mut self.raft;

        self.max_number += 1;
        let mut rd = Ready {
            number: self.max_number,
            ..Default::default()
        };
        let mut rd_record = ReadyRecord {
            number: self.max_number,
            ..Default::default()
        };
        if self.prev_ss.raft_state != StateRole::Leader && raft.state == StateRole::Leader {
            // The vote msg which makes this peer become leader has been sent after persisting.
            // So the remaining records must be generated during being candidate which can not
            // have last_entry and snapshot(if so, it should become follower).
            for record in self.records.drain(..) {
                assert_eq!(record.last_entry, None);
                assert_eq!(record.snapshot, None);
            }
        }

        let ss = raft.soft_state();
        if ss != self.prev_ss {
            rd.ss = Some(ss);
        }
        let hs = raft.hard_state();
        if hs != self.prev_hs {
            if hs.vote != self.prev_hs.vote || hs.term != self.prev_hs.term {
                rd.must_sync = true;
            }
            rd.hs = Some(hs);
        }

        if !raft.read_states.is_empty() {
            rd.read_states = mem::take(&mut raft.read_states);
        }

        if let Some(snapshot) = &raft.raft_log.unstable_snapshot() {
            rd.snapshot = snapshot.clone();
            assert!(self.commit_since_index <= rd.snapshot.get_metadata().index);
            self.commit_since_index = rd.snapshot.get_metadata().index;
            // If there is a snapshot, the latter entries can not be persisted
            // so there is no committed entries.
            assert!(
                !raft
                    .raft_log
                    .has_next_entries_since(self.commit_since_index),
                "has snapshot but also has committed entries since {}",
                self.commit_since_index
            );
            rd_record.snapshot = Some((
                rd.snapshot.get_metadata().index,
                rd.snapshot.get_metadata().term,
            ));
            rd.must_sync = true;
        }

        rd.entries = raft.raft_log.unstable_entries().to_vec();
        if let Some(e) = rd.entries.last() {
            // If the last entry exists, the entries must not empty, vice versa.
            rd.must_sync = true;
            rd_record.last_entry = Some((e.get_index(), e.get_term()));
        }

        // Leader can send messages immediately to make replication concurrently.
        // For more details, check raft thesis 10.2.1.
        rd.is_persisted_msg = raft.state != StateRole::Leader;
        rd.async_appends = mem::take(&mut raft.r.async_appends);
        rd.light = self.gen_light_ready();
        self.records.push_back(rd_record);
        rd
    }

    /// HasReady called when RawNode user need to check if any Ready pending.
    pub fn has_ready(&self) -> bool {
        let raft = &self.raft;
        if !raft.msgs.is_empty() || !raft.r.async_appends.is_empty() {
            return true;
        }

        if raft.soft_state() != self.prev_ss {
            return true;
        }
        if raft.hard_state() != self.prev_hs {
            return true;
        }

        if !raft.read_states.is_empty() {
            return true;
        }

        if !raft.raft_log.unstable_entries().is_empty() {
            return true;
        }

        if self.snap().map_or(false, |s| !s.is_empty()) {
            return true;
        }

        if raft
            .raft_log
            .has_next_entries_since(self.commit_since_index)
        {
            return true;
        }

        false
    }

    fn commit_ready(&mut self, rd: Ready) {
        if let Some(ss) = rd.ss {
            self.prev_ss = ss;
        }
        if let Some(hs) = rd.hs {
            self.prev_hs = hs;
        }
        let rd_record = self.records.back().unwrap();
        assert!(rd_record.number == rd.number);
        let raft = &mut self.raft;
        if let Some((index, _)) = rd_record.snapshot {
            raft.raft_log.stable_snap(index);
        }
        if let Some((index, term)) = rd_record.last_entry {
            raft.raft_log.stable_entries(index, term);
        }
    }

    fn commit_apply(&mut self, applied: u64) {
        self.raft.commit_apply(applied);
    }

    /// Notifies that the ready of this number has been persisted.
    ///
    /// Since Ready must be persisted in order, calling this function implicitly means
    /// all readies with numbers smaller than this one have been persisted.
    ///
    /// [`Self::has_ready`] and [`Self::ready`] should be called later to handle further
    /// updates that become valid after ready being persisted.
    pub fn on_persist_ready(&mut self, number: u64) {
        let (mut index, mut term) = (0, 0);
        let mut snap_index = 0;
        while let Some(record) = self.records.front() {
            if record.number > number {
                break;
            }
            let record = self.records.pop_front().unwrap();

            if let Some((i, _)) = record.snapshot {
                snap_index = i;
                index = 0;
                term = 0;
            }

            if let Some((i, t)) = record.last_entry {
                index = i;
                term = t;
            }
        }
        if snap_index != 0 {
            self.raft.on_persist_snap(snap_index);
        }
        if index != 0 {
            self.raft.on_persist_entries(index, term);
        }
    }

    /// Advances the ready after fully processing it.
    ///
    /// Fully processing a ready requires to persist snapshot, entries and hard states, apply all
    /// committed entries, send all messages.
    ///
    /// Returns the LightReady that contains commit index, committed entries and messages. [`LightReady`]
    /// contains updates that are only valid after persisting last ready. It should also be fully processed.
    /// Then [`Self::advance_apply`] or [`Self::advance_apply_to`] should be used later to update applying
    /// progress.
    pub fn advance(&mut self, rd: Ready) -> LightReady {
        let applied = self.commit_since_index;
        let light_rd = self.advance_append(rd);
        self.advance_apply_to(applied);
        light_rd
    }

    /// Advances the ready without applying committed entries. [`Self::advance_apply`] or
    /// [`Self::advance_apply_to`] should be used later to update applying progress.
    ///
    /// Returns the LightReady that contains commit index, committed entries and messages.
    ///
    /// Since Ready must be persisted in order, calling this function implicitly means
    /// all ready collected before have been persisted.
    #[inline]
    pub fn advance_append(&mut self, rd: Ready) -> LightReady {
        self.commit_ready(rd);
        self.on_persist_ready(self.max_number);
        let mut light_rd = self.gen_light_ready();
        if self.raft.state != StateRole::Leader && !light_rd.messages().is_empty() {
            fatal!(self.raft.id, "not leader but has new msg after advance");
        }
        // Set commit index if it's updated
        let hard_state = self.raft.hard_state();
        if hard_state.commit > self.prev_hs.commit {
            light_rd.commit_index = Some(hard_state.commit);
            self.prev_hs.commit = hard_state.commit;
        } else {
            assert!(hard_state.commit == self.prev_hs.commit);
            light_rd.commit_index = None;
        }
        assert_eq!(hard_state, self.prev_hs, "hard state != prev_hs");
        light_rd
    }

    /// Same as [`Self::advance_append`] except that it allows to only store the updates in cache.
    /// [`Self::on_persist_ready`] should be used later to update the persisting progress.
    ///
    /// Raft works on an assumption persisted updates should not be lost, which usually requires expensive
    /// operations like `fsync`. `advance_append_async` allows you to control the rate of such operations and
    /// get a reasonable batch size. However, it's still required that the updates can be read by raft from the
    /// `Storage` trait before calling `advance_append_async`.
    #[inline]
    pub fn advance_append_async(&mut self, rd: Ready) {
        self.commit_ready(rd);
    }

    /// Advance apply to the index of the last committed entries given before.
    #[inline]
    pub fn advance_apply(&mut self) {
        self.commit_apply(self.commit_since_index);
    }

    /// Advance apply to the passed index.
    #[inline]
    pub fn advance_apply_to(&mut self, applied: u64) {
        self.commit_apply(applied);
    }

    /// Grabs the snapshot from the raft if available.
    #[inline]
    pub fn snap(&self) -> Option<&Snapshot> {
        self.raft.snap()
    }

    /// Status returns the current status of the given group.
    #[inline]
    pub fn status(&self) -> Status<'_> {
        Status::new(&self.raft)
    }

    /// ReportUnreachable reports the given node is not reachable for the last send.
    pub fn report_unreachable(&mut self, id: u64) {
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgUnreachable);
        m.from = id;
        // we don't care if it is ok actually
        let _ = self.raft.step(m);
    }

    /// ReportSnapshot reports the status of the sent snapshot.
    pub fn report_snapshot(&mut self, id: u64, index: u64, status: SnapshotStatus) {
        let rej = status == SnapshotStatus::Failure;
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgSnapStatus);
        m.from = id;
        m.index = index;
        m.reject = rej;
        // we don't care if it is ok actually
        let _ = self.raft.step(m);
    }

    /// Request a snapshot from a leader.
    /// The snapshot's index must be greater or equal to the request_index (last_index) or
    /// the leader's term must be greater than the request term (last_index's term).
    pub fn request_snapshot(&mut self) -> Result<()> {
        self.raft.request_snapshot()
    }

    /// TransferLeader tries to transfer leadership to the given transferee.
    pub fn transfer_leader(&mut self, transferee: u64) {
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgTransferLeader);
        m.from = transferee;
        let _ = self.raft.step(m);
    }

    /// ReadIndex requests a read state. The read state will be set in ready.
    /// Read State has a read index. Once the application advances further than the read
    /// index, any linearizable read requests issued before the read request can be
    /// processed safely. The read state will have the same rctx attached.
    pub fn read_index(&mut self, rctx: Vec<u8>) {
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgReadIndex);
        let mut e = Entry::default();
        e.data = rctx.into();
        m.set_entries(vec![e].into());
        let _ = self.raft.step(m);
    }

    /// Returns the store as an immutable reference.
    #[inline]
    pub fn store(&self) -> &T {
        self.raft.store()
    }

    /// Returns the store as a mutable reference.
    #[inline]
    pub fn mut_store(&mut self) -> &mut T {
        self.raft.mut_store()
    }

    /// Set whether skip broadcast empty commit messages at runtime.
    #[inline]
    pub fn skip_bcast_commit(&mut self, skip: bool) {
        self.raft.skip_bcast_commit(skip)
    }

    /// Set whether to batch append msg at runtime.
    #[inline]
    pub fn set_batch_append(&mut self, batch_append: bool) {
        self.raft.set_batch_append(batch_append)
    }
}

#[cfg(test)]
mod test {
    use crate::eraftpb::MessageType;
    use crate::SnapshotApplyResult;

    use super::is_local_msg;

    #[test]
    fn test_is_local_msg() {
        let tests = vec![
            (MessageType::MsgHup, true),
            (MessageType::MsgBeat, true),
            (MessageType::MsgUnreachable, true),
            (MessageType::MsgSnapStatus, true),
            (MessageType::MsgCheckQuorum, true),
            (MessageType::MsgPropose, false),
            (MessageType::MsgAppend, false),
            (MessageType::MsgAppendResponse, false),
            (MessageType::MsgRequestVote, false),
            (MessageType::MsgRequestVoteResponse, false),
            (MessageType::MsgSnapshot, false),
            (MessageType::MsgHeartbeat, false),
            (MessageType::MsgHeartbeatResponse, false),
            (MessageType::MsgTransferLeader, false),
            (MessageType::MsgTimeoutNow, false),
            (MessageType::MsgReadIndex, false),
            (MessageType::MsgReadIndexResp, false),
            (MessageType::MsgRequestPreVote, false),
            (MessageType::MsgRequestPreVoteResponse, false),
        ];
        for (msg_type, result) in tests {
            assert_eq!(is_local_msg(msg_type), result);
        }
    }

    #[test]
    fn async_snapshot_apply_survives_new_leader() {
        use super::{Config, Entry, Message, RawNode};
        use crate::storage::MemStorage;

        let store = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
        let mut node = RawNode::new(&Config::new(2), store.clone()).unwrap();
        let message = |kind, from, term| {
            let mut msg = Message {
                from,
                to: 2,
                term,
                ..Default::default()
            };
            msg.set_msg_type(kind);
            msg
        };
        let snapshot = |from, term, index| {
            let mut msg = message(MessageType::MsgSnapshot, from, term);
            let meta = msg.mut_snapshot().mut_metadata();
            meta.index = index;
            meta.term = term;
            meta.mut_conf_state().mut_voters().extend([1, 2, 3]);
            msg
        };
        let persist = |node: &mut RawNode<MemStorage>, ready: super::Ready| {
            {
                let mut disk = store.wl();
                if let Some(hs) = ready.hs() {
                    disk.set_hardstate(hs.clone());
                }
                if !ready.snapshot().is_empty() {
                    disk.apply_snapshot(ready.snapshot().clone()).unwrap();
                }
                disk.append(ready.entries()).unwrap();
            }
            node.advance_append(ready);
        };

        let first = snapshot(1, 2, 10);
        node.step(first.clone()).unwrap();
        let ready = node.ready();
        assert!(ready.snapshot().is_empty());
        assert_eq!(ready.persisted_messages()[0].applying_snapshot, 10);
        persist(&mut node, ready);
        let apply = node.take_snapshot_to_apply().unwrap();
        assert_eq!(apply.source_replica_id, 1);
        assert_eq!(apply.snapshot, *first.get_snapshot());

        node.step(first).unwrap();
        let ready = node.ready();
        assert_eq!(ready.persisted_messages()[0].applying_snapshot, 10);
        persist(&mut node, ready);
        assert!(node.take_snapshot_to_apply().is_none());

        node.step(message(MessageType::MsgRequestVote, 3, 3))
            .unwrap();
        let ready = node.ready();
        let hs = ready.hs().unwrap();
        assert_eq!((hs.term, hs.vote, hs.commit), (3, 3, 0));
        assert!(!ready.persisted_messages()[0].reject);
        persist(&mut node, ready);

        let second = snapshot(3, 3, 12);
        node.step(second.clone()).unwrap();
        node.step(message(MessageType::MsgHeartbeat, 3, 3)).unwrap();
        let mut append = message(MessageType::MsgAppend, 3, 3);
        append.set_entries(
            vec![Entry {
                index: 1,
                term: 3,
                ..Default::default()
            }]
            .into(),
        );
        node.step(append.clone()).unwrap();
        let ready = node.ready();
        assert!(ready.entries().is_empty());
        assert_eq!(ready.persisted_messages().len(), 3);
        assert!(ready
            .persisted_messages()
            .iter()
            .all(|msg| { msg.term == 3 && msg.applying_snapshot == 10 }));
        let response = &ready.persisted_messages()[2];
        assert_eq!(response.get_msg_type(), MessageType::MsgAppendResponse);
        assert!(response.reject);
        persist(&mut node, ready);
        assert!(node.take_snapshot_to_apply().is_none());
        assert_eq!(node.raft.raft_log.last_index(), 0);

        node.finish_snapshot_apply(SnapshotApplyResult::Applied);
        let ready = node.ready();
        assert_eq!(ready.snapshot().get_metadata().index, 10);
        let hs = ready.hs().unwrap();
        assert_eq!((hs.term, hs.vote, hs.commit), (3, 3, 10));
        assert!(ready.persisted_messages().is_empty());
        persist(&mut node, ready);
        node.advance_apply_to(10);

        node.step(second.clone()).unwrap();
        let ready = node.ready();
        persist(&mut node, ready);
        assert!(node.take_snapshot_to_apply().is_some());
        node.finish_snapshot_apply(SnapshotApplyResult::Retry);
        assert!(!node.has_ready());

        node.step(second.clone()).unwrap();
        let ready = node.ready();
        persist(&mut node, ready);
        assert_eq!(
            node.take_snapshot_to_apply().unwrap().snapshot,
            *second.get_snapshot()
        );
        node.finish_snapshot_apply(SnapshotApplyResult::Rejected);
        let ready = node.ready();
        let reply = &ready.persisted_messages()[0];
        assert_eq!(reply.get_msg_type(), MessageType::MsgHeartbeatResponse);
        assert!(reply.reject);
        assert!(reply.context.is_empty());
        assert_eq!((reply.term, reply.index), (3, 12));
        persist(&mut node, ready);

        append.index = 10;
        append.log_term = 2;
        append.set_entries(
            vec![Entry {
                index: 11,
                term: 3,
                ..Default::default()
            }]
            .into(),
        );
        node.step(append).unwrap();
        assert_eq!(node.ready().entries()[0].index, 11);
    }

    #[test]
    fn snapshot_rejection_raises_only_the_rejecting_peers_minimum_index() {
        use super::{Config, Entry, Message, RawNode};
        use crate::storage::MemStorage;

        let store = MemStorage::new_with_conf_state((vec![1, 2], vec![3]));
        {
            let mut disk = store.wl();
            disk.append(&[
                Entry {
                    index: 1,
                    term: 1,
                    ..Default::default()
                },
                Entry {
                    index: 2,
                    term: 1,
                    ..Default::default()
                },
            ])
            .unwrap();
            disk.commit_to(2).unwrap();
            disk.compact(2).unwrap();
        }
        let mut leader = RawNode::new(&Config::new(1), store).unwrap();
        leader.raft.become_candidate();
        leader.raft.become_leader();
        let term = leader.raft.term;
        leader.raft.msgs.clear();
        for peer in [2, 3] {
            let progress = leader.raft.mut_prs().get_mut(peer).unwrap();
            progress.next_idx = 1;
            progress.recent_active = true;
            leader.raft.send_append(peer);
        }

        let snapshot_offers = |leader: &mut RawNode<MemStorage>| {
            std::mem::take(&mut leader.raft.msgs)
                .into_iter()
                .map(|msg| {
                    assert_eq!(msg.get_msg_type(), MessageType::MsgSnapshot);
                    (msg.to, msg.get_snapshot().get_metadata().index)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(snapshot_offers(&mut leader), [(2, 2), (3, 2)]);
        let heartbeat_response = |from, index, reject| {
            let mut msg = Message {
                from,
                to: 1,
                term,
                index,
                reject,
                ..Default::default()
            };
            msg.set_msg_type(MessageType::MsgHeartbeatResponse);
            msg
        };
        leader.step(heartbeat_response(3, 2, true)).unwrap();
        leader.step(heartbeat_response(3, 1, true)).unwrap();
        for peer in [2, 3] {
            leader.step(heartbeat_response(peer, 2, false)).unwrap();
        }
        assert_eq!(snapshot_offers(&mut leader), [(2, 2), (3, 3)]);
    }

    #[test]
    fn async_snapshot_waits_for_heartbeat_after_busy_append_response() {
        use super::{Config, Message, RawNode};
        use crate::{storage::MemStorage, ProgressState};

        let store = MemStorage::new_with_conf_state((vec![1, 2], vec![]));
        let mut node = RawNode::new(&Config::new(1), store).unwrap();
        node.raft.become_candidate();
        node.raft.become_leader();
        let term = node.raft.term;
        let response = |kind, reject, index, applying_snapshot| {
            let mut msg = Message {
                from: 2,
                to: 1,
                term,
                reject,
                index,
                applying_snapshot,
                ..Default::default()
            };
            msg.set_msg_type(kind);
            msg
        };
        node.step(response(MessageType::MsgAppendResponse, true, 0, 11))
            .unwrap();
        let progress = node.raft.prs().get(2).unwrap();
        assert!(progress.recent_active);
        assert_eq!(progress.matched, 0);
        assert_eq!(progress.state, ProgressState::Snapshot);

        node.raft.msgs.clear();
        node.raft.bcast_append();
        node.raft.bcast_heartbeat();
        assert_eq!(node.raft.msgs.len(), 1);
        assert_eq!(node.raft.msgs[0].get_msg_type(), MessageType::MsgHeartbeat);
        assert_eq!(node.raft.msgs[0].index, 11);

        let heartbeat = MessageType::MsgHeartbeatResponse;
        node.step(response(heartbeat, true, 11, 0)).unwrap();
        node.step(response(heartbeat, false, 0, 0)).unwrap();
        node.step(response(heartbeat, false, 11, 11)).unwrap();
        assert_eq!(
            node.raft.prs().get(2).unwrap().state,
            ProgressState::Snapshot
        );
        // An idle reply can recover from a lost failure response or a receiver restart.
        node.step(response(heartbeat, false, 11, 0)).unwrap();
        assert_eq!(node.raft.prs().get(2).unwrap().state, ProgressState::Probe);
    }

    #[test]
    fn async_snapshot_defers_commit_from_rejected_vote() {
        use super::{Config, Entry, Message, RawNode};
        use crate::{eraftpb::HardState, storage::MemStorage};

        let store = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
        store
            .wl()
            .append(&[
                Entry {
                    index: 1,
                    term: 1,
                    ..Default::default()
                },
                Entry {
                    index: 2,
                    term: 1,
                    ..Default::default()
                },
                Entry {
                    index: 3,
                    term: 2,
                    ..Default::default()
                },
            ])
            .unwrap();
        store.wl().set_hardstate(HardState {
            term: 2,
            commit: 1,
            vote: 0,
        });
        let config = Config {
            applied: 1,
            ..Config::new(2)
        };
        let mut node = RawNode::new(&config, store).unwrap();

        let mut snapshot = Message {
            from: 1,
            to: 2,
            term: 2,
            ..Default::default()
        };
        snapshot.set_msg_type(MessageType::MsgSnapshot);
        let meta = snapshot.mut_snapshot().mut_metadata();
        meta.index = 4;
        meta.term = 2;
        meta.mut_conf_state().mut_voters().extend([1, 2, 3]);
        node.step(snapshot).unwrap();
        let ready = node.ready();
        node.advance_append(ready);
        assert!(node.take_snapshot_to_apply().is_some());

        let mut vote = Message {
            from: 3,
            to: 2,
            term: 3,
            index: 2,
            log_term: 1,
            commit: 2,
            commit_term: 1,
            ..Default::default()
        };
        vote.set_msg_type(MessageType::MsgRequestVote);
        node.step(vote).unwrap();
        let ready = node.ready();
        assert!(ready.persisted_messages()[0].reject);
        let hs = ready.hs().unwrap();
        assert_eq!((hs.term, hs.vote, hs.commit), (3, 0, 1));
        assert!(ready.committed_entries().is_empty());
    }

    #[test]
    fn follower_catches_up_after_restoring_snapshot_before_it_joined() {
        use super::{Config, Entry, EntryType, Message, PbMessage, RawNode};
        use crate::eraftpb::{ConfChangeType, ConfChangeV2};
        use crate::{new_conf_change_single, storage::MemStorage};

        let store = MemStorage::new();
        let mut follower = RawNode::new(&Config::new(2), store.clone()).unwrap();
        let leader_message = |kind| {
            let mut msg = Message {
                from: 1,
                to: 2,
                term: 2,
                ..Default::default()
            };
            msg.set_msg_type(kind);
            msg
        };

        let mut snapshot = leader_message(MessageType::MsgSnapshot);
        let meta = snapshot.mut_snapshot().mut_metadata();
        meta.index = 10;
        meta.term = 1;
        meta.mut_conf_state().mut_voters().push(1);
        follower.step(snapshot).unwrap();
        let ready = follower.ready();
        follower.advance_append(ready);
        assert!(follower.take_snapshot_to_apply().is_some());
        follower.finish_snapshot_apply(SnapshotApplyResult::Applied);
        let ready = follower.ready();
        assert_eq!(ready.snapshot().get_metadata().index, 10);
        assert!(follower.raft.prs().get(2).is_none());
        {
            let mut disk = store.wl();
            disk.apply_snapshot(ready.snapshot().clone()).unwrap();
            disk.set_hardstate(ready.hs().unwrap().clone());
        }
        let ack = &ready.persisted_messages()[0];
        assert_eq!(ack.get_msg_type(), MessageType::MsgAppendResponse);
        assert_eq!(ack.index, 10);
        assert!(!ack.reject);
        follower.advance(ready);

        let append_and_persist =
            |follower: &mut RawNode<MemStorage>, prev_index, prev_term, entries: Vec<Entry>| {
                let last_index = entries.last().unwrap().index;
                let mut append = leader_message(MessageType::MsgAppend);
                append.index = prev_index;
                append.log_term = prev_term;
                append.commit = last_index;
                append.set_entries(entries.into());
                follower.step(append).unwrap();
                let ready = follower.ready();
                {
                    let mut disk = store.wl();
                    disk.append(ready.entries()).unwrap();
                    disk.set_hardstate(ready.hs().unwrap().clone());
                }
                let ack = &ready.persisted_messages()[0];
                assert_eq!(ack.get_msg_type(), MessageType::MsgAppendResponse);
                assert_eq!(ack.index, last_index);
                assert!(!ack.reject);
                follower.advance_append(ready)
            };

        let before_join = Entry {
            index: 11,
            term: 2,
            data: b"before join".to_vec().into(),
            ..Default::default()
        };
        let after_persist = append_and_persist(&mut follower, 10, 1, vec![before_join.clone()]);
        assert_eq!(after_persist.committed_entries().as_slice(), &[before_join]);
        follower.advance_apply_to(11);
        assert_eq!(follower.raft.raft_log.applied, 11);
        assert!(follower.raft.prs().get(2).is_none());

        let mut change = ConfChangeV2::default();
        change
            .mut_changes()
            .push(new_conf_change_single(2, ConfChangeType::AddLearnerNode));
        let mut add_learner = Entry {
            index: 12,
            term: 2,
            data: change.write_to_bytes().unwrap().into(),
            ..Default::default()
        };
        add_learner.set_entry_type(EntryType::EntryConfChangeV2);
        let write = Entry {
            index: 13,
            term: 2,
            data: b"write".to_vec().into(),
            ..Default::default()
        };
        let after_persist = append_and_persist(
            &mut follower,
            11,
            2,
            vec![add_learner.clone(), write.clone()],
        );
        let entries = after_persist.committed_entries();
        assert_eq!(entries.as_slice(), &[add_learner, write]);
        let mut change = ConfChangeV2::default();
        change.merge_from_bytes(entries[0].get_data()).unwrap();
        let conf_state = follower.apply_conf_change(&change).unwrap();
        assert_eq!(conf_state.get_learners(), &[2]);
        assert!(follower.raft.prs().get(2).is_some());
        follower.advance_apply_to(entries[1].index);
        assert_eq!(follower.raft.raft_log.applied, 13);
    }
}
