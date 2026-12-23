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

use std::collections::{HashMap, VecDeque};

use futures::channel::oneshot;
use raft::prelude::{ConfChangeV2, Entry, EntryType};
use raft::{RawNode, ReadState};
use sekas_api::server::v1::ReplicaDesc;

use super::ApplyEntry;
use super::fsm::StateMachine;
use super::monitor::ApplierPerfContext;
use super::storage::Storage;
use crate::raftgroup::metrics::*;
use crate::raftgroup::monitor::record_perf_point;
use crate::serverpb::v1::{EntryId, EvalResult};
use crate::{Error, Result, record_latency};

struct ProposalContext {
    index: u64,
    term: u64,
    sender: oneshot::Sender<Result<()>>,
}

/// Cache the descriptor of other replicas in the same group.
#[derive(Clone, Default)]
pub(super) struct ReplicaCache {
    replicas: HashMap<u64, ReplicaDesc>,
}

/// Applier records the context of requests.
pub struct Applier<M: StateMachine> {
    group_id: u64,

    proposal_queue: VecDeque<ProposalContext>,

    next_read_state_index: usize,
    read_requests: HashMap<Vec<u8>, Vec<oneshot::Sender<Result<()>>>>,

    /// ReadStates has been ready but wait the entries to apply.
    read_states: Vec<ReadState>,

    last_applied_index: u64,
    state_machine: M,
}

impl<M: StateMachine> Applier<M> {
    pub fn new(group_id: u64, state_machine: M, applied_index: u64) -> Self {
        Applier {
            group_id,
            proposal_queue: VecDeque::default(),
            next_read_state_index: 0,
            read_requests: HashMap::default(),
            read_states: Vec::default(),
            last_applied_index: applied_index,
            state_machine,
        }
    }

    #[inline]
    pub fn delegate_proposal_context(
        &mut self,
        index: u64,
        term: u64,
        sender: oneshot::Sender<Result<()>>,
    ) {
        let ctx = ProposalContext { index, term, sender };

        while self.proposal_queue.back().is_some_and(|pending| pending.index >= index) {
            let pending = self.proposal_queue.pop_back().unwrap();
            let _ = pending.sender.send(Err(Error::NotLeader(self.group_id, term, None)));
        }
        self.proposal_queue.push_back(ctx);
    }

    pub fn delegate_read_requests(
        &mut self,
        requests: Vec<oneshot::Sender<Result<()>>>,
    ) -> Vec<u8> {
        let read_state_index = self.next_read_state_index;
        self.next_read_state_index += 1;

        let read_state_ctx: Vec<u8> = read_state_index.to_le_bytes().into();
        self.read_requests.insert(read_state_ctx.clone(), requests);
        read_state_ctx
    }

    pub(super) fn reject_read_requests(&mut self, term: u64) {
        self.read_states.clear();
        for request in self.read_requests.drain().flat_map(|(_, requests)| requests) {
            let _ = request.send(Err(Error::NotLeader(self.group_id, term, None)));
        }
    }

    /// Apply read states, cached if the target index haven't applied.
    pub fn apply_read_states(&mut self, mut read_states: Vec<ReadState>) {
        Self::response_read_states(
            &mut read_states,
            &mut self.read_requests,
            self.last_applied_index,
        );

        if !read_states.is_empty() {
            self.read_states.append(&mut read_states);
        }
    }

    #[inline]
    pub fn mut_state_machine(&mut self) -> &mut M {
        &mut self.state_machine
    }

    pub fn apply_snapshot(&mut self, snapshot: M::Snapshot) -> Result<()> {
        let applied = self.state_machine.apply_snapshot(snapshot)?;
        self.last_applied_index = applied.index;
        // The snapshot advances apply without providing individual proposal results.
        while self.proposal_queue.front().is_some_and(|pending| pending.index <= applied.index) {
            let pending = self.proposal_queue.pop_front().unwrap();
            let _ = pending.sender.send(Err(Error::ProposalOutcomeUnknown {
                group_id: self.group_id,
                index: pending.index,
                term: pending.term,
            }));
        }
        Ok(())
    }

    #[inline]
    pub fn applied_index(&self) -> u64 {
        self.last_applied_index
    }

    /// Apply entries and invoke proposal & read response.
    pub(super) async fn apply_entries(
        &mut self,
        perf_ctx: &mut ApplierPerfContext,
        raw_node: &mut RawNode<Storage>,
        replica_cache: &mut ReplicaCache,
        committed_entries: Vec<Entry>,
    ) -> u64 {
        record_latency!(&RAFTGROUP_WORKER_APPLY_DURATION_SECONDS);
        RAFTGROUP_WORKER_APPLY_ENTRIES_SIZE.observe(committed_entries.len() as f64);

        perf_ctx.num_committed = committed_entries.len();
        record_perf_point(&mut perf_ctx.start_plug);
        self.state_machine.start_plug().expect("start_plug");
        let mut entry_ids = Vec::with_capacity(committed_entries.len());
        for entry in committed_entries {
            if entry.index != self.last_applied_index + 1 && self.last_applied_index != 0 {
                panic!(
                    "group {} apply entries: log is not discontinuous, last applied index {}, entry index {}",
                    self.group_id, self.last_applied_index, entry.index
                );
            }

            self.last_applied_index = entry.index;
            entry_ids.push(EntryId::from(&entry));
            match entry.get_entry_type() {
                EntryType::EntryNormal if entry.data.is_empty() => {
                    self.state_machine
                        .apply(entry.index, entry.term, ApplyEntry::Empty)
                        .await
                        .expect("apply empty entry");
                }
                EntryType::EntryNormal => self.apply_normal_entry(entry).await,
                EntryType::EntryConfChange => panic!("ConfChangeV1 not supported"),
                EntryType::EntryConfChangeV2 => {
                    self.apply_conf_change(raw_node, replica_cache, entry).await
                }
            }
        }

        record_perf_point(&mut perf_ctx.finish_plug);
        self.state_machine.finish_plug().expect("finish_plug");

        record_perf_point(&mut perf_ctx.response_proposals);
        entry_ids
            .into_iter()
            .for_each(|EntryId { index, term }| self.response_proposal(index, term));

        // Since the `last_applied_index` updated, try advance cached read states.
        self.response_cached_read_states();
        self.last_applied_index
    }

    async fn apply_conf_change(
        &mut self,
        raw_node: &mut RawNode<Storage>,
        replica_cache: &mut ReplicaCache,
        entry: Entry,
    ) {
        use prost::Message;

        assert!(matches!(entry.get_entry_type(), EntryType::EntryConfChangeV2));

        let conf_change = if !entry.data.is_empty() {
            ConfChangeV2::decode(&*entry.data).expect("decode ConfChangeV2")
        } else {
            // This entry is generated by `AutoLeave`.
            ConfChangeV2::default()
        };

        let change_replicas = super::decode_from_conf_change(&conf_change);
        let auto_leave = conf_change.enter_joint();
        self.state_machine
            .apply(
                entry.index,
                entry.term,
                ApplyEntry::ConfigChange { change_replicas, auto_leave },
            )
            .await
            .expect("apply config change");
        let desc = self.state_machine.descriptor();
        let expected =
            super::conf_state_from_group_descriptor(&desc).expect("map group membership");
        let actual = raw_node.apply_conf_change(&conf_change).expect("apply Raft config change");
        assert!(
            raft::conf_state_eq(&expected, &actual),
            "group {} config at index {} differs from Raft: {expected:?} != {actual:?}",
            self.group_id,
            entry.index
        );
        replica_cache.batch_insert(&desc.replicas);
    }

    async fn apply_normal_entry(&mut self, entry: Entry) {
        use prost::Message;

        assert!(matches!(entry.get_entry_type(), EntryType::EntryNormal));

        let eval_result = EvalResult::decode(&*entry.data).expect("Entry::data is EvalResult");
        self.state_machine
            .apply(entry.index, entry.term, ApplyEntry::Proposal { eval_result })
            .await
            .expect("apply normal entry");
    }

    #[inline]
    fn response_proposal(&mut self, index: u64, term: u64) {
        if self.proposal_queue.front().map(|ctx| ctx.index == index).unwrap_or_default() {
            let ctx = self.proposal_queue.pop_front().unwrap();
            if ctx.term == term {
                // TODO(walter) support user defined result.
                ctx.sender.send(Ok(())).unwrap_or_default();
            } else {
                ctx.sender
                    .send(Err(Error::NotLeader(self.group_id, term, None)))
                    .unwrap_or_default();
            }
        }
    }

    #[inline]
    fn response_cached_read_states(&mut self) {
        Self::response_read_states(
            &mut self.read_states,
            &mut self.read_requests,
            self.last_applied_index,
        );
    }

    fn response_read_states(
        read_states: &mut Vec<ReadState>,
        read_requests: &mut HashMap<Vec<u8>, Vec<oneshot::Sender<Result<()>>>>,
        last_applied_index: u64,
    ) {
        for rs in read_states.extract_if(.., |rs| rs.index <= last_applied_index) {
            if let Some(requests) = read_requests.remove(&rs.request_ctx) {
                for request in requests {
                    request.send(Ok(())).unwrap_or_default();
                }
            }
        }
    }
}

impl ReplicaCache {
    #[inline]
    pub fn batch_insert(&mut self, replicas: &[ReplicaDesc]) {
        let cache = &mut self.replicas;
        for replica in replicas {
            cache.insert(replica.id, *replica);
        }
    }

    #[inline]
    pub fn insert(&mut self, replica: ReplicaDesc) {
        self.replicas.insert(replica.id, replica);
    }

    pub fn get(&self, replica_id: u64) -> Option<ReplicaDesc> {
        self.replicas.get(&replica_id).cloned()
    }
}
