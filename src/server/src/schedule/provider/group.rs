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

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sekas_api::server::v1::*;

use crate::node::Replica;
use crate::raftgroup::RaftGroupState;
use crate::schedule::event_source::{CommonEventSource, EventSource};
use crate::schedule::scheduler::EventWaker;
use crate::transport::AddressResolver;
use crate::{Error, Result};

macro_rules! inherit_event_source {
    ($name:ident) => {
        impl EventSource for $name {
            fn bind(&self, waker: EventWaker) {
                let mut inner = self.inner.lock().unwrap();
                inner.core.bind(waker);
            }

            fn active_tasks(&self) -> HashSet<u64> {
                let mut inner = self.inner.lock().unwrap();
                inner.core.active_tasks()
            }

            fn watch(&self, task_id: u64) {
                let mut inner = self.inner.lock().unwrap();
                inner.core.watch(task_id)
            }
        }
    };
}

pub struct GroupProviders {
    pub node: Arc<NodeProvider>,
    pub descriptor: Arc<GroupDescProvider>,
    pub replica_states: Arc<ReplicaStatesProvider>,
    pub raft_state: Arc<RaftStateProvider>,
    pub move_replicas: Arc<MoveReplicasProvider>,
}

pub struct GroupDescProvider {
    inner: Mutex<GroupDescProviderInner>,
}

pub struct GroupDescProviderInner {
    core: CommonEventSource,
    desc: GroupDesc,
}

/// NodeEventSource provides the node updated events.
pub struct NodeProvider {
    addresses: Arc<AddressResolver>,
}

pub struct ReplicaStatesProvider {
    inner: Mutex<ReplicaStatesProviderInner>,
}

#[derive(Default)]
struct ReplicaStatesProviderInner {
    core: CommonEventSource,
    replica_states: Vec<ReplicaState>,
}

pub struct RaftStateProvider {
    inner: Mutex<RaftStateProviderInner>,
}

struct RaftStateProviderInner {
    core: CommonEventSource,
    raft_state: RaftGroupState,
    lost_peers: HashMap<u64, Instant>,
}

#[derive(Default)]
pub struct MoveReplicasProvider {
    inner: Mutex<MoveReplicasProviderInner>,
}

#[derive(Default)]
struct MoveReplicasProviderInner {
    core: CommonEventSource,
    duty: Option<MoveReplicas>,
}

pub struct MoveReplicas {
    pub epoch: u64,
    pub term: u64,
    pub request: MoveReplicasRequest,
}

impl GroupDescProvider {
    pub fn new(desc: GroupDesc) -> GroupDescProvider {
        GroupDescProvider {
            inner: Mutex::new(GroupDescProviderInner { core: CommonEventSource::new(), desc }),
        }
    }

    pub fn replicas(&self) -> Vec<ReplicaDesc> {
        let inner = self.inner.lock().unwrap();
        inner.desc.replicas.clone()
    }

    pub fn descriptor(&self) -> GroupDesc {
        let inner = self.inner.lock().unwrap();
        inner.desc.clone()
    }

    pub fn update(&self, desc: GroupDesc) {
        let mut inner = self.inner.lock().unwrap();
        if inner.desc.epoch < desc.epoch {
            inner.desc = desc;
            inner.core.fire();
        }
    }
}

impl NodeProvider {
    pub fn new(addresses: Arc<AddressResolver>) -> Self {
        NodeProvider { addresses }
    }

    pub fn num_online_nodes(&self) -> usize {
        self.addresses.total_nodes()
    }
}

impl ReplicaStatesProvider {
    fn new() -> Self {
        ReplicaStatesProvider { inner: Mutex::default() }
    }

    pub fn replica_states(&self) -> Vec<ReplicaState> {
        self.inner.lock().unwrap().replica_states.clone()
    }

    pub fn update(&self, mut states: Vec<ReplicaState>) {
        states.sort_by_key(|r| r.replica_id);
        let mut inner = self.inner.lock().unwrap();
        if inner.replica_states != states {
            inner.replica_states = states;
            inner.core.fire();
        }
    }
}

impl RaftStateProvider {
    pub fn new() -> Self {
        RaftStateProvider {
            inner: Mutex::new(RaftStateProviderInner {
                core: CommonEventSource::new(),
                raft_state: RaftGroupState::default(),
                lost_peers: HashMap::default(),
            }),
        }
    }

    pub fn update(&self, state: RaftGroupState) {
        let mut inner = self.inner.lock().unwrap();
        if inner.raft_state.hs.term != state.hs.term {
            inner.lost_peers.clear();
        }
        let lost_peers = state
            .peers
            .iter()
            .filter(|(_, s)| s.might_lost)
            .map(|(id, _)| *id)
            .collect::<HashSet<_>>();
        inner.lost_peers.retain(|k, _| lost_peers.contains(k));
        let now = Instant::now();
        for id in lost_peers {
            inner.lost_peers.entry(id).or_insert(now);
        }
        inner.raft_state = state;
        inner.core.fire();
    }

    pub fn lost_peers(&self) -> HashSet<u64> {
        let inner = self.inner.lock().unwrap();
        inner.lost_peers.keys().cloned().collect()
    }

    /// Returns peers that have stayed lost for the given duration in this term.
    /// Returns `None` until the provider has observed the term.
    pub fn lost_peers_for(&self, term: u64, duration: Duration) -> Option<HashSet<u64>> {
        let inner = self.inner.lock().unwrap();
        if inner.raft_state.hs.term != term {
            return None;
        }
        let now = Instant::now();
        Some(
            inner
                .lost_peers
                .iter()
                .filter_map(|(&id, &since)| (now.duration_since(since) >= duration).then_some(id))
                .collect(),
        )
    }

    pub fn matched_indexes(&self) -> HashMap<u64, u64> {
        let inner = self.inner.lock().unwrap();
        inner.raft_state.peers.iter().map(|(&id, state)| (id, state.matched)).collect()
    }
}

impl MoveReplicasProvider {
    pub fn new() -> Self {
        MoveReplicasProvider::default()
    }

    /// Queue one request for the local scheduler. This acknowledges submission.
    pub fn assign(&self, epoch: u64, term: u64, request: &MoveReplicasRequest) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        if inner.duty.is_some() {
            return Err(Error::AlreadyExists("MoveReplicas task".to_owned()));
        }
        inner.duty = Some(MoveReplicas { epoch, term, request: request.clone() });
        inner.core.fire();
        Ok(())
    }

    pub fn take_and_watch(&self, task_id: u64) -> Option<MoveReplicas> {
        let mut inner = self.inner.lock().unwrap();
        // Arm the next notification before the current request starts work.
        inner.core.watch(task_id);
        inner.duty.take()
    }
}

impl GroupProviders {
    pub fn new(
        replica: Arc<Replica>,
        addresses: Arc<AddressResolver>,
        move_replicas: Arc<MoveReplicasProvider>,
    ) -> Self {
        let desc = replica.descriptor();
        GroupProviders {
            node: Arc::new(NodeProvider::new(addresses)),
            descriptor: Arc::new(GroupDescProvider::new(desc)),
            replica_states: Arc::new(ReplicaStatesProvider::new()),
            raft_state: Arc::new(RaftStateProvider::new()),
            move_replicas,
        }
    }
}

inherit_event_source!(GroupDescProvider);
inherit_event_source!(ReplicaStatesProvider);
inherit_event_source!(RaftStateProvider);
inherit_event_source!(MoveReplicasProvider);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raftgroup::PeerState;

    fn raft_state(term: u64, might_lost: bool) -> RaftGroupState {
        let mut state = RaftGroupState::default();
        state.hs.term = term;
        state.peers.insert(
            1,
            PeerState {
                matched: 0,
                next_idx: 1,
                committed_index: 0,
                might_lost,
                recent_active: !might_lost,
                receiving_snapshot: false,
            },
        );
        state
    }

    #[test]
    fn replica_loss_must_persist_in_the_current_term() {
        let provider = RaftStateProvider::new();
        let grace = Duration::from_secs(10);
        assert_eq!(provider.lost_peers_for(1, grace), None);

        provider.update(raft_state(1, true));
        assert_eq!(provider.lost_peers(), HashSet::from([1]));
        assert_eq!(provider.lost_peers_for(1, grace), Some(HashSet::new()));

        provider.inner.lock().unwrap().lost_peers.insert(1, Instant::now() - grace);
        provider.update(raft_state(1, true));
        assert_eq!(provider.lost_peers_for(1, grace), Some(HashSet::from([1])));

        provider.update(raft_state(1, false));
        assert!(provider.lost_peers().is_empty());
        provider.update(raft_state(1, true));
        assert_eq!(provider.lost_peers_for(1, grace), Some(HashSet::new()));

        provider.inner.lock().unwrap().lost_peers.insert(1, Instant::now() - grace);
        assert_eq!(provider.lost_peers_for(2, grace), None);
        provider.update(raft_state(2, true));
        assert_eq!(provider.lost_peers_for(2, grace), Some(HashSet::new()));
    }
}
