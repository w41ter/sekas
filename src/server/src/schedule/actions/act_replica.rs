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

use log::{debug, info, warn};
use sekas_api::server::v1::*;

use super::{Action, ActionState};
use crate::Result;
use crate::root::RemoteStore;
use crate::schedule::scheduler::ScheduleContext;
use crate::transport::TransportManager;

pub(crate) struct CreateReplicas {
    pub replicas: Vec<ReplicaDesc>,
    interval_ms: u64,
    retry_count: usize,
}

pub(crate) struct RemoveReplica {
    pub group: GroupDesc,
    pub replica: ReplicaDesc,
    retry_count: usize,
}

pub(crate) struct ClearReplicaState {
    pub target_id: u64,
}

impl CreateReplicas {
    pub fn new(replicas: Vec<ReplicaDesc>) -> Self {
        CreateReplicas { replicas, interval_ms: 50, retry_count: 0 }
    }

    fn next_retry_delay(&mut self, error: &sekas_client::Error) -> Option<Duration> {
        if !matches!(error, sekas_client::Error::Connect(_)) || self.retry_count >= 30 {
            return None;
        }
        self.retry_count += 1;
        self.interval_ms = (self.interval_ms * 2).min(1000);
        Some(Duration::from_millis(self.interval_ms))
    }

    async fn create_replica(
        &self,
        group_id: u64,
        r: &ReplicaDesc,
        transport_manager: &TransportManager,
    ) -> Result<(), sekas_client::Error> {
        let client = transport_manager.find_node_client(r.node_id)?;
        let desc = GroupTopology { id: group_id, ..Default::default() };
        client.create_replica(r.id, desc).await?;
        Ok(())
    }
}

#[crate::async_trait]
impl Action for CreateReplicas {
    async fn setup(&mut self, task_id: u64, ctx: &mut ScheduleContext<'_>) -> ActionState {
        let group_id = ctx.group_id;
        let replica_id = ctx.replica_id;
        let term = ctx.current_term;

        while let Some(r) = self.replicas.last() {
            match self.create_replica(group_id, r, ctx.transport_manager).await {
                Ok(()) => {
                    self.retry_count = 0;
                    self.interval_ms = 50;
                    self.replicas.pop();
                }
                Err(error) => {
                    let target_replica = r.id;
                    let target_node = r.node_id;
                    if let Some(delay) = self.next_retry_delay(&error) {
                        debug!(
                            "retrying replica creation. group={group_id}, replica={replica_id}, term={term}, task={task_id}, target_replica={target_replica}, target_node={target_node}, retries={}, next_retry={delay:?}, error={error}",
                            self.retry_count,
                        );
                        return ActionState::Pending(Some(delay));
                    }
                    warn!(
                        "replica creation aborted. group={group_id}, replica={replica_id}, term={term}, task={task_id}, target_replica={target_replica}, target_node={target_node}, retries={}, error={error}",
                        self.retry_count,
                    );
                    return ActionState::Aborted;
                }
            }
        }

        info!("group {group_id} replica {replica_id} task {task_id} create replicas success");
        ActionState::Done
    }
}

impl RemoveReplica {
    pub fn new(group: GroupDesc, replica: ReplicaDesc) -> Self {
        RemoveReplica { group, replica, retry_count: 0 }
    }

    async fn remove_replica(
        &self,
        r: &ReplicaDesc,
        group: GroupDesc,
        transport_manager: &TransportManager,
    ) -> Result<(), sekas_client::Error> {
        let client = transport_manager.find_node_client(r.node_id)?;
        client.remove_replica(r.id, GroupTopology::new(group, Vec::new())).await?;
        Ok(())
    }
}

#[crate::async_trait]
impl Action for RemoveReplica {
    async fn setup(&mut self, task_id: u64, ctx: &mut ScheduleContext<'_>) -> ActionState {
        let group_id = ctx.group_id;
        let replica_id = ctx.replica_id;
        let replica = &self.replica;
        match self.remove_replica(replica, self.group.clone(), ctx.transport_manager).await {
            Ok(()) => {
                info!(
                    "group {group_id} replica {replica_id} task {task_id} remove replica {replica:?} success"
                );
                return ActionState::Done;
            }
            Err(sekas_client::Error::Rpc(status))
                if sekas_client::error::retryable_rpc_err(&status) && self.retry_count < 3 =>
            {
                debug!(
                    "group {group_id} replica {replica_id} task {task_id} remove replica {replica:?}: {status}"
                );
                self.retry_count += 1;
                ActionState::Pending(Some(Duration::from_secs(30)))
            }
            Err(e) => {
                warn!(
                    "group {group_id} replica {replica_id} task {task_id} abort removing replica {replica:?}: {e}"
                );
                ActionState::Aborted
            }
        }
    }
}

impl ClearReplicaState {
    pub fn new(target_id: u64) -> Self {
        ClearReplicaState { target_id }
    }
}

#[crate::async_trait]
impl Action for ClearReplicaState {
    async fn setup(&mut self, task_id: u64, ctx: &mut ScheduleContext<'_>) -> ActionState {
        let group_id = ctx.group_id;
        let replica_id = ctx.replica_id;
        let target_id = self.target_id;

        let root_store = RemoteStore::new(ctx.transport_manager.clone());
        if let Err(e) = root_store.clear_replica_state(group_id, target_id).await {
            warn!(
                "group {group_id} replica {replica_id} task {task_id} abort clearing replica {target_id} state: {e}"
            );
            ActionState::Aborted
        } else {
            info!(
                "group {group_id} replica {replica_id} task {task_id} clear replica {target_id} state success"
            );
            ActionState::Done
        }
    }
}
