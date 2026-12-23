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

use futures::channel::{mpsc, oneshot};
use futures::future::{FutureExt, Shared};
use sekas_api::server::v1::ChangeReplicas;
use sekas_client::trace::{TraceFutureExt, local_span, span_name};

use super::metrics::*;
use super::worker::{RaftGroupState, Request};
use super::{ReadPolicy, WorkerPerfContext};
use crate::error::BusyReason;
use crate::serverpb::v1::{EntryId, EvalResult, RaftMessage};
use crate::{Result, record_latency};

pub type ProposalReceiver = oneshot::Receiver<Result<()>>;

#[derive(Debug)]
pub struct ProposalFuture {
    start_at: Instant,
    appended: oneshot::Receiver<EntryId>,
    applied: ProposalReceiver,
}

impl ProposalFuture {
    /// Wait for the worker to append the entry to the local log.
    /// Call once before waiting for apply. A rejected proposal returns its
    /// error from the apply receipt.
    pub async fn wait_appended(&mut self) -> Result<EntryId> {
        if let Ok(entry) = (&mut self.appended).await {
            return Ok(entry);
        }
        let result = (&mut self.applied).await?;
        take_propose_metrics(self.start_at, result)?;
        Err(crate::Error::Canceled)
    }

    /// Wait for the state machine to apply the entry.
    pub async fn wait_result(self) -> Result<()> {
        let result = self.applied.in_trace(span_name::RAFTGROUP_PROPOSE_WAIT_RESULT).await?;
        take_propose_metrics(self.start_at, result)
    }
}

/// `RaftGroup` wraps the operations of raft.
#[derive(Clone)]
pub struct RaftGroup
where
    Self: Send,
{
    request_sender: mpsc::Sender<Request>,
    stopped: Shared<oneshot::Receiver<()>>,
}

impl RaftGroup {
    /// Open the existed raft group.
    pub(crate) fn open(sender: mpsc::Sender<Request>, stopped: oneshot::Receiver<()>) -> Self {
        RaftGroup { request_sender: sender, stopped: stopped.shared() }
    }

    /// Queue a proposal for replication.
    ///
    /// Capture `term` when checking the state used to build the proposal. The
    /// Raft worker checks it when it dequeues the request.
    ///
    /// The future resolves to [`Ok(())`] after the proposal is applied to the
    /// [`StateMachine`]. If a snapshot covers the proposal's log position
    /// before an apply receipt is available, the future reports an unknown
    /// commit outcome.
    ///
    /// TODO(walter) support return user defined error.
    pub fn propose(&self, eval_result: EvalResult, term: u64) -> Result<ProposalFuture> {
        let _span = local_span(span_name::RAFTGROUP_PROPOSE_ENQUEUE);
        let queued = QueuedRequest::new(&PROPOSALS_QUEUED);
        let start_at = queued.started;
        let (append, appended) = oneshot::channel();
        let (apply, applied) = oneshot::channel();
        self.send(Request::Propose { eval_result, queued, term, append, apply }).inspect_err(
            |_| {
                PROPOSAL_ENQUEUE_REJECTIONS.inc();
            },
        )?;
        Ok(ProposalFuture { start_at, appended, applied })
    }

    /// Execute reading operations with the specified read policy.
    pub async fn read(&self, policy: ReadPolicy) -> Result<()> {
        if matches!(policy, ReadPolicy::Relaxed) {
            Ok(())
        } else {
            record_latency!(take_read_metrics(policy));
            let (sender, receiver) = oneshot::channel();
            {
                let _span = local_span(span_name::RAFTGROUP_READ_ENQUEUE);
                self.send(Request::Read { policy, sender })?;
            }
            receiver
                .in_trace(match policy {
                    ReadPolicy::LeaseRead => span_name::RAFTGROUP_LEASE_READ_WAIT_RESULT,
                    ReadPolicy::ReadIndex => span_name::RAFTGROUP_READ_INDEX_WAIT_RESULT,
                    ReadPolicy::Relaxed => unreachable!(),
                })
                .await?
        }
    }

    /// Step raft messages.
    pub fn step(&self, msg: RaftMessage) -> Result<()> {
        self.send(Request::Message(msg))
    }

    pub async fn transfer_leader(
        &self,
        transferee: u64,
        term: u64,
        only_if_caught_up: bool,
    ) -> Result<bool> {
        RAFTGROUP_TRANSFER_LEADER_TOTAL.inc();
        let (sender, receiver) = oneshot::channel();
        self.send(Request::Transfer { transferee, term, only_if_caught_up, sender })?;
        receiver.await?
    }

    pub async fn change_config(&self, change: ChangeReplicas, term: u64) -> Result<()> {
        RAFTGROUP_CONFIG_CHANGE_TOTAL.inc();
        let (sender, receiver) = oneshot::channel();

        let request = Request::ChangeConfig { change, term, sender };
        self.send(request)?;

        receiver.await?
    }

    pub async fn raft_group_state(&self) -> Option<RaftGroupState> {
        let (sender, receiver) = oneshot::channel();
        let request = Request::State(sender);
        match self.request_sender.clone().try_send(request) {
            Ok(()) => {}
            Err(_) => return None,
        }

        match receiver.await {
            Ok(state) => Some(state),
            Err(_) => None,
        }
    }

    pub fn report_unreachable(&self, target_id: u64) {
        report_unreachable(&self.request_sender, target_id);
    }

    pub(crate) async fn create_snapshot(&self) -> Result<Vec<u8>> {
        let (sender, receiver) = oneshot::channel();
        self.send(Request::CreateSnapshot(sender))?;
        receiver.await?
    }

    pub async fn monitor(&self) -> Result<Box<WorkerPerfContext>> {
        let (sender, receiver) = oneshot::channel();
        if self.send(Request::Monitor(sender)).is_err() {
            return Err(crate::Error::ServiceIsBusy(BusyReason::RequestChannelFulled));
        }
        Ok(receiver.await?)
    }

    pub async fn terminate(&self) {
        self.request_sender.clone().close_channel();
        let _ = self.stopped.clone().await;
    }

    fn send(&self, req: Request) -> Result<()> {
        use crate::Error;

        if self.request_sender.clone().try_send(req).is_err() {
            // The target raft group is shutdown.
            return Err(Error::ServiceIsBusy(BusyReason::RequestChannelFulled));
        }

        Ok(())
    }
}

pub(super) fn report_unreachable(sender: &mpsc::Sender<Request>, target_id: u64) {
    RAFTGROUP_UNREACHABLE_TOTAL.inc();
    // A fresh sender has a reserved slot for this transport notification.
    if let Err(error) = sender.clone().try_send(Request::Unreachable { target_id }) {
        debug_assert!(error.is_disconnected());
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;

    use super::*;
    use crate::Error;

    #[sekas_macro::test]
    async fn append_reports_the_worker_rejection_and_closed_queue() {
        let (sender, mut requests) = mpsc::channel(1);
        let group = RaftGroup::open(sender, oneshot::channel().1);
        let mut proposal = group.propose(EvalResult::default(), 1).unwrap();
        let Request::Propose { append, apply, .. } = requests.next().await.unwrap() else {
            panic!("expected a queued proposal");
        };
        let _ = apply.send(Err(Error::ServiceIsBusy(BusyReason::Transfering)));
        drop(append);
        assert!(matches!(
            proposal.wait_appended().await,
            Err(Error::ServiceIsBusy(BusyReason::Transfering))
        ));

        drop(requests);
        assert!(matches!(
            group.propose(EvalResult::default(), 1),
            Err(Error::ServiceIsBusy(BusyReason::RequestChannelFulled))
        ));
    }
}
