// Copyright 2023 The Sekas Authors.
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
mod applier;
mod fsm;
mod group;
mod io;
pub(crate) mod metrics;
mod monitor;
mod node;
pub mod snap;
mod storage;
mod worker;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use raft::prelude::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeType, ConfChangeV2, ConfState,
};
use sekas_api::server::v1::*;
use sekas_runtime::{JoinHandle, TaskGroup};

pub use self::fsm::{ApplyEntry, SnapshotBuilder, StateMachine};
pub use self::group::{ProposalFuture, ProposalReceiver, RaftGroup};
pub use self::io::{AddressResolver, ChannelManager, retrive_snapshot};
use self::io::{LogReader, LogWriter};
pub use self::monitor::*;
pub use self::snap::SnapManager;
pub use self::storage::{destory as destory_storage, write_initial_state};
#[cfg(test)]
pub(crate) use self::worker::PeerState;
use self::worker::RaftWorker;
pub use self::worker::{RaftGroupState, StateObserver};
use crate::engine::GroupEngine;
use crate::raftgroup::io::start_purging_expired_files;
use crate::replica::fsm::GroupStateMachine;
use crate::serverpb::v1::ApplyState;
use crate::{Error, RaftConfig, Result};

/// The number of log entries a scheduled transfer may need to replicate.
const MAX_LEADER_TRANSFER_LAG: u64 = 100;

pub(crate) fn leader_transfer_lag(
    last_index: u64,
    matched: u64,
    recent_active: bool,
    receiving_snapshot: bool,
) -> Option<u64> {
    let lag = last_index.saturating_sub(matched);
    (recent_active && !receiving_snapshot && lag <= MAX_LEADER_TRANSFER_LAG).then_some(lag)
}

/// `ReadPolicy` is used to control `RaftNodeFacade::read` behavior.
#[derive(Debug, Clone, Copy)]
pub enum ReadPolicy {
    /// Do nothing
    Relaxed,
    /// Wait until all former committed entries be applied.
    LeaseRead,
    /// Like `ReadPolicy::LeaseRead`, but require exchange heartbeat with
    /// majority members before waiting.
    ReadIndex,
}

pub struct RaftManager {
    pub cfg: RaftConfig,
    engine: Arc<raft_engine::Engine>,
    log_writer: LogWriter,
    log_reader: LogReader,
    transport_mgr: Arc<ChannelManager>,
    snap_mgr: SnapManager,
    _task_handle: Option<JoinHandle<()>>,
}

impl RaftManager {
    pub(crate) async fn open(
        cfg: RaftConfig,
        engine: Arc<raft_engine::Engine>,
        snap_mgr: SnapManager,
        transport_mgr: Arc<ChannelManager>,
    ) -> Result<Self> {
        let log_reader = LogReader::new(engine.clone())?;
        let task_handle = start_purging_expired_files(engine.clone());
        let log_writer = LogWriter::new(
            cfg.max_io_batch_size,
            engine.clone(),
            cfg.engine_slow_io_threshold_ms.map(Duration::from_millis),
        );
        Ok(RaftManager {
            cfg,
            engine,
            transport_mgr,
            snap_mgr,
            log_writer,
            log_reader,
            _task_handle: Some(task_handle),
        })
    }

    #[inline]
    pub fn engine(&self) -> Arc<raft_engine::Engine> {
        self.engine.clone()
    }

    #[inline]
    pub fn snapshot_manager(&self) -> &SnapManager {
        &self.snap_mgr
    }

    #[inline]
    pub async fn list_groups(&self) -> Vec<u64> {
        self.engine.raft_groups()
    }

    pub(crate) async fn flushed_apply_state(&self, engine: GroupEngine) -> Result<ApplyState> {
        self.log_writer.clone().flushed_apply_state(engine).await
    }

    pub(crate) async fn start_raft_group(
        &self,
        group_id: u64,
        replica_id: u64,
        node_id: u64,
        state_machine: GroupStateMachine,
        applied: ApplyState,
        observer: Box<dyn StateObserver>,
        task_group: &TaskGroup,
    ) -> Result<RaftGroup> {
        let worker =
            RaftWorker::open(group_id, replica_id, node_id, state_machine, applied, self, observer)
                .await?;
        let (stopped_tx, stopped_rx) = futures::channel::oneshot::channel();
        let raft_group = RaftGroup::open(worker.request_sender(), stopped_rx);
        let log_writer = self.log_writer.clone();
        let task_handle = sekas_runtime::spawn(async move {
            if let Err(err) = worker.run(log_writer).await {
                // TODO(walter) handle result.
                panic!("run raft group worker: {err:?}");
            }
            let _ = stopped_tx.send(());
        });
        task_group.add_task(task_handle);
        Ok(raft_group)
    }
}

fn encode_to_conf_change(change_replicas: ChangeReplicas) -> ConfChangeV2 {
    use prost::Message;

    let mut conf_changes = vec![];
    for c in &change_replicas.changes {
        let change_type = match ChangeReplicaType::try_from(c.change_type).ok() {
            Some(ChangeReplicaType::Add) => ConfChangeType::AddNode,
            Some(ChangeReplicaType::Remove) => ConfChangeType::RemoveNode,
            Some(ChangeReplicaType::AddLearner) => ConfChangeType::AddLearnerNode,
            None => panic!("such change replica operation isn't supported"),
        };
        conf_changes
            .push(ConfChangeSingle { change_type: change_type.into(), node_id: c.replica_id });
    }

    ConfChangeV2 {
        transition: ConfChangeTransition::Auto.into(),
        context: change_replicas.encode_to_vec(),
        changes: conf_changes,
    }
}

fn decode_from_conf_change(conf_change: &ConfChangeV2) -> ChangeReplicas {
    use prost::Message;

    ChangeReplicas::decode(&*conf_change.context)
        .expect("ChangeReplicas is saved in ConfChangeV2::context")
}

pub(super) fn conf_state_from_group_descriptor(desc: &GroupDesc) -> Result<ConfState> {
    let mut cs = ConfState::default();
    let joint = desc.joint_config.is_some();
    let invalid = || Error::InvalidData(format!("invalid Raft membership for group {}", desc.id));
    let mut seen = HashSet::new();
    for replica in &desc.replicas {
        if !seen.insert(replica.id) {
            return Err(invalid());
        }
        match ReplicaRole::try_from(replica.role) {
            Ok(ReplicaRole::Voter) => {
                cs.voters.push(replica.id);
                if joint {
                    cs.voters_outgoing.push(replica.id);
                }
            }
            Ok(ReplicaRole::Learner) => cs.learners.push(replica.id),
            Ok(ReplicaRole::IncomingVoter) if joint => cs.voters.push(replica.id),
            Ok(ReplicaRole::DemotingVoter) if joint => cs.voters_outgoing.push(replica.id),
            _ => return Err(invalid()),
        }
    }
    if let Some(joint) = &desc.joint_config {
        if cs.voters_outgoing.is_empty()
            || joint
                .learners_next
                .iter()
                .any(|id| !cs.voters_outgoing.contains(id) || cs.voters.contains(id))
        {
            return Err(invalid());
        }
        cs.learners_next.clone_from(&joint.learners_next);
        cs.auto_leave = joint.auto_leave;
    }
    Ok(cs)
}
