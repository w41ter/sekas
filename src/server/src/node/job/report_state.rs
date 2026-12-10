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

use std::time::Duration;

use futures::StreamExt;
use futures::channel::mpsc;
use log::warn;
use sekas_api::server::v1::report_request::GroupUpdates;
use sekas_api::server::v1::{ReplicaState, ReportRequest, ScheduleState};
use sekas_client::RootClient;
use sekas_runtime::JoinHandle;

use crate::engine::GroupEngine;
use crate::node::metrics::take_report_metrics;
use crate::record_latency;
use crate::transport::TransportManager;

pub struct StateChannel {
    sender: mpsc::UnboundedSender<StateUpdate>,
    _worker_handle: Option<JoinHandle<()>>,
}

pub(crate) enum StateUpdate {
    Group(GroupEngine),
    Replica(ReplicaState),
    Schedule { group_id: u64, state: ScheduleState },
}

impl StateUpdate {
    pub(crate) fn into_report(self) -> GroupUpdates {
        match self {
            Self::Group(engine) => {
                let group = engine.topology();
                GroupUpdates { group_id: group.id, group_desc: Some(group), ..Default::default() }
            }
            Self::Replica(state) => GroupUpdates {
                group_id: state.group_id,
                replica_state: Some(state),
                ..Default::default()
            },
            Self::Schedule { group_id, state } => {
                GroupUpdates { group_id, schedule_state: Some(state), ..Default::default() }
            }
        }
    }
}

pub(crate) fn setup(transport_manager: &TransportManager) -> StateChannel {
    let (sender, receiver) = mpsc::unbounded();

    let client = transport_manager.root_client().clone();
    let task_handle = sekas_runtime::spawn(async move {
        report_state_worker(receiver, client).await;
    });

    StateChannel::new(sender, task_handle)
}

async fn report_state_worker(
    mut receiver: mpsc::UnboundedReceiver<StateUpdate>,
    root_client: RootClient,
) {
    while let Some(updates) = wait_state_updates(&mut receiver).await {
        let req = ReportRequest { updates };
        record_latency!(take_report_metrics());
        report_state_updates(&root_client, req).await;
    }
}

/// Wait until at least a new request is received or the channel is closed.
/// Returns `None` if the channel is closed.
async fn wait_state_updates(
    receiver: &mut mpsc::UnboundedReceiver<StateUpdate>,
) -> Option<Vec<GroupUpdates>> {
    use prost::Message;

    // TODO(walter) skip root group?
    if let Some(update) = receiver.next().await {
        let update = update.into_report();
        let mut size = update.encoded_len();
        let mut updates = vec![update];
        while size < 32 * 1024 {
            match receiver.try_recv() {
                Ok(update) => {
                    let update = update.into_report();
                    size += update.encoded_len();
                    updates.push(update);
                }
                _ => break,
            }
        }
        return Some(updates);
    }
    None
}

/// Issue report rpc request to root server.
///
/// This function is executed synchronously, and it will not affect normal
/// reporting, because a node has only a small number of replicas, and the
/// replica state changes are not frequent. Using a synchronous method can
/// simplify the sequence problem introduced by asynchronous reporting.
///
/// If one day you find that reporting has become a bottleneck, you can consider
/// optimizing this code.
async fn report_state_updates(root_client: &RootClient, request: ReportRequest) {
    let mut interval = 1;
    while let Err(e) = root_client.report(&request).await {
        warn!("report state updates: {e}");
        sekas_runtime::time::sleep(Duration::from_millis(interval)).await;
        interval = std::cmp::min(interval * 2, 120);
    }
}

impl StateChannel {
    fn new(sender: mpsc::UnboundedSender<StateUpdate>, task_handle: JoinHandle<()>) -> Self {
        StateChannel { sender, _worker_handle: Some(task_handle) }
    }

    #[cfg(test)]
    pub fn without_handle(sender: mpsc::UnboundedSender<StateUpdate>) -> Self {
        StateChannel { sender, _worker_handle: None }
    }

    #[inline]
    pub fn broadcast_replica_state(&self, state: ReplicaState) {
        self.sender.unbounded_send(StateUpdate::Replica(state)).unwrap_or_default();
    }

    #[inline]
    pub fn broadcast_group_descriptor(&self, engine: &GroupEngine) {
        // Read the latest committed topology when assembling the RPC.
        self.sender.unbounded_send(StateUpdate::Group(engine.clone())).unwrap_or_default();
    }

    #[inline]
    pub fn broadcast_schedule_state(&self, group_id: u64, state: ScheduleState) {
        self.sender.unbounded_send(StateUpdate::Schedule { group_id, state }).unwrap_or_default();
    }
}

#[cfg(test)]
mod tests {
    use sekas_api::server::v1::ShardDesc;
    use sekas_rock::fn_name;

    use super::*;
    use crate::engine::{WriteBatch, create_group_engine};
    use crate::testutil::TempDir;

    #[sekas_macro::test]
    async fn queued_report_reads_current_committed_topology() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let (sender, mut receiver) = mpsc::unbounded();
        let channel = StateChannel::without_handle(sender);
        channel.broadcast_group_descriptor(&engine);

        let mut topology = engine.topology();
        topology.epoch += 1 << 32;
        topology.shards.push(ShardDesc { group_id: topology.id, ..ShardDesc::whole(2, 2) });
        let states = engine.replace_topology(topology.clone());
        engine.commit(WriteBatch::default(), states, false).unwrap();

        let report = receiver.try_recv().unwrap().into_report();
        assert_eq!(report.group_desc, Some(topology));
    }
}
