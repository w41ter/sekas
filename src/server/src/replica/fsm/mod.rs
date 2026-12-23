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

mod checkpoint;

#[cfg(test)]
mod cleanup_tests;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, mpsc};

use log::{debug, info, trace, warn};
use sekas_api::server::v1::*;
use sekas_api::{Epoch, apply_config_delta, apply_shard_delta};

pub(crate) use self::checkpoint::prepare_snapshot;
use super::ReplicaInfo;
use crate::engine::{GroupEngine, MvccEntry, PreparedGroupSnapshot, WriteBatch, WriteStates};
use crate::raftgroup::{ApplyEntry, SnapshotBuilder, StateMachine};
use crate::read_io::{ReadIo, ReadKind};
use crate::serverpb::v1::*;
use crate::{Error, ReplicaConfig, Result};

/// An abstracted structure used to subscribe to state machine changes.
pub trait StateMachineObserver: Send + Sync {
    /// Publish committed group metadata after a change.
    fn on_descriptor_updated(&mut self, descriptor: GroupDesc);

    /// This function will be called once the encountered term changes.
    fn on_term_updated(&mut self, term: u64);

    /// This function will be called once the move shard state changes.
    fn on_move_shard_state_updated(&mut self, state: Option<MoveShardState>);
}

#[derive(Debug)]
pub struct WatchEvent {
    /// The version of this watch updation.
    pub version: u64,
    /// The values of this updation.
    pub value: Option<Box<[u8]>>,
    /// The key of this updation.
    pub key: Box<[u8]>,
}

type WatchTrigger = futures::channel::mpsc::UnboundedSender<WatchEvent>;
type WatchTarget = (u64, Box<[u8]>);

pub struct WatchHub {
    receivers: mpsc::Receiver<(WatchTarget, WatchTrigger)>,
    watchers: HashMap<Box<[u8]>, Vec<WatchTrigger>>,
}

impl WatchHub {
    pub fn new(receivers: mpsc::Receiver<(WatchTarget, WatchTrigger)>) -> Self {
        WatchHub { receivers, watchers: HashMap::default() }
    }

    fn handle_register_events(&mut self, engine: &GroupEngine) {
        while let Ok((target, trigger)) = self.receivers.try_recv() {
            let (shard_id, user_key) = target;
            if !engine.owns_key(shard_id, &user_key) {
                continue;
            }
            if let Some(triggers) = self.watchers.get_mut(&user_key) {
                triggers.push(trigger);
            } else {
                self.watchers.insert(user_key, vec![trigger]);
            }
        }
    }
}

impl rocksdb::WriteBatchIterator for GroupStateMachine {
    fn put(&mut self, key: Box<[u8]>, value: Box<[u8]>) {
        if !crate::engine::is_mvcc_key(&key) {
            return;
        }
        let entry = MvccEntry::new(key, value);
        let user_key = entry.user_key();
        let version = entry.version();
        if let Some(senders) = self.watch_hub.watchers.get_mut(user_key) {
            trace!(
                "group {} replica {} watch hub fires key {} version {}",
                self.info.group_id,
                self.info.replica_id,
                sekas_rock::ascii::escape_bytes(user_key),
                version
            );
            senders.retain_mut(|sender| {
                let event = WatchEvent {
                    version,
                    key: user_key.into(),
                    value: entry.value().map(Into::into),
                };
                sender.start_send(event).is_ok()
            });
            if senders.is_empty() {
                // All watchers are closed.
                self.watch_hub.watchers.remove(user_key);
            }
        }
    }

    // We don't care the delete entry.
    fn delete(&mut self, _: Box<[u8]>) {}
}

pub(crate) struct GroupStateMachine
where
    Self: Send,
{
    cfg: ReplicaConfig,
    info: Arc<ReplicaInfo>,

    group_engine: GroupEngine,
    read_io: Arc<ReadIo>,
    observer: Box<dyn StateMachineObserver>,
    watch_hub: WatchHub,

    plugged_write_batches: Vec<WriteBatch>,
    plugged_write_states: WriteStates,
    move_out_shards: HashMap<u64, ShardDesc>,

    move_shard_state_updated: bool,
    last_applied_term: u64,
}

impl GroupStateMachine {
    pub(crate) fn snapshot_engine(&self) -> GroupEngine {
        self.group_engine.clone()
    }

    pub(crate) fn new(
        cfg: ReplicaConfig,
        info: Arc<ReplicaInfo>,
        group_engine: GroupEngine,
        read_io: Arc<ReadIo>,
        observer: Box<dyn StateMachineObserver>,
        watch_hub: WatchHub,
        apply_state: ApplyState,
    ) -> Self {
        GroupStateMachine {
            cfg,
            info,
            group_engine,
            read_io,
            observer,
            watch_hub,
            plugged_write_batches: Vec::default(),
            plugged_write_states: WriteStates::default(),
            move_out_shards: HashMap::new(),
            move_shard_state_updated: false,
            last_applied_term: apply_state.term,
        }
    }
}

impl GroupStateMachine {
    fn apply_change_replicas(
        &mut self,
        change_replicas: ChangeReplicas,
        auto_leave: Option<bool>,
    ) -> Result<()> {
        let local_id = self.info.replica_id;
        let mut desc = self.descriptor();
        match (auto_leave, change_replicas.changes.as_slice()) {
            (Some(auto_leave), changes) => {
                apply_enter_joint(local_id, &mut desc, changes, auto_leave)
            }
            (None, []) => apply_leave_joint(local_id, &mut desc),
            (None, [change]) => apply_simple_change(local_id, &mut desc, change),
            (None, _) => {
                return Err(Error::InvalidData(
                    "multiple replica changes require joint consensus".into(),
                ));
            }
        }
        desc.epoch = apply_config_delta(desc.epoch);
        self.plugged_write_states.group = Some(desc);

        Ok(())
    }

    async fn apply_proposal(&mut self, eval_result: EvalResult) -> Result<()> {
        if let Some(wb) = eval_result.batch {
            self.plugged_write_batches.push(WriteBatch::new(&wb.data));
        }

        if let Some(op) = eval_result.op {
            let mut group = self.descriptor();
            let previous_version = (group.epoch, group.gc_version);
            if let Some(AddShard { shard: Some(shard) }) = op.add_shard {
                if self.shard(shard.id).is_some() {
                    return Err(Error::InvalidData(format!("duplicate shard {}", shard.id)));
                }
                info!("group {} add shard {} at epoch {}", group.id, shard.id, Epoch(group.epoch));
                self.put_shard(shard);
                group.epoch = apply_shard_delta(group.epoch);
            }
            if let Some(DeleteShard { shard_id }) = op.delete_shard {
                let shard = self.shard(shard_id).ok_or(Error::ShardNotFound(shard_id))?;
                info!(
                    "group {} delete shard {} at epoch {}",
                    group.id,
                    shard_id,
                    Epoch(group.epoch)
                );
                self.clear_shard_data(&shard).await?;
                self.plugged_write_states.shards.insert(shard_id, None);
                group.epoch = apply_shard_delta(group.epoch);
            }
            if let Some(m) = op.move_shard {
                self.apply_move_shard_event(m, &mut group).await?;
            }
            if let Some(split) = op.split_shard {
                self.apply_split_shard(split, &mut group)?;
            }
            if let Some(merge) = op.merge_shard {
                self.apply_merge_shard(merge, &mut group)?;
            }
            if let Some(advance) = op.advance_gc_version {
                group.gc_version = group.gc_version.max(advance.version);
            }
            if previous_version != (group.epoch, group.gc_version) {
                self.plugged_write_states.group = Some(group);
            }
        }

        Ok(())
    }

    fn shard(&self, id: u64) -> Option<ShardDesc> {
        match self.plugged_write_states.shards.get(&id) {
            Some(shard) => shard.clone(),
            None => self.group_engine.owned_shard(id),
        }
    }

    fn put_shard(&mut self, mut shard: ShardDesc) {
        shard.group_id = self.info.group_id;
        self.plugged_write_states.shards.insert(shard.id, Some(shard));
    }

    async fn clear_shard_data(&mut self, shard: &ShardDesc) -> Result<()> {
        let (start, end) = GroupEngine::shard_raw_range(shard)?;
        let engine = self.group_engine.clone();
        let shard = shard.clone();
        let threshold = self.cfg.delete_shard_range_threshold;
        let delete = self
            .read_io
            .run(ReadKind::ShardCleanup, move || engine.delete_shard_data(&shard, threshold))
            .await?;

        // Only remove writes preceding this cleanup. Later entries can write to
        // the same range again, and existing deletions must keep their ordering.
        for batch in &mut self.plugged_write_batches {
            batch.remove_puts_in_range(&start, &end);
        }
        self.plugged_write_batches.retain(|batch| !batch.is_empty());
        if let Some(delete) = delete {
            self.plugged_write_batches.push(delete);
        }
        Ok(())
    }

    async fn apply_move_shard_event(
        &mut self,
        move_shard: MoveShard,
        group_desc: &mut GroupDesc,
    ) -> Result<()> {
        let event = MoveShardEvent::try_from(move_shard.event).expect("unknown moving shard event");
        if let Some(desc) = move_shard.desc.as_ref() {
            info!(
                "applying shard migration event. group={}, replica={}, event={event:?}, migration={desc}",
                self.info.group_id, self.info.replica_id,
            );
        }

        match event {
            MoveShardEvent::Setup => {
                if move_shard.desc.is_none() {
                    warn!(
                        "MovingShard::desc is None. replica={}, group={}",
                        self.info.replica_id, self.info.group_id
                    );
                    return Ok(());
                }

                let state = MoveShardState {
                    move_shard: move_shard.desc,
                    last_moved_key: None,
                    step: MoveShardStep::Prepare as i32,
                };
                debug_assert!(state.move_shard.is_some());
                self.plugged_write_states.move_shard_state = Some(state);
                self.move_shard_state_updated = true;
            }
            MoveShardEvent::Ingest => {
                let mut state = self.must_move_shard_state();

                // If only the ingested key changes, there is no need to notify the move shard
                // controller to perform corresponding operations.
                if state.step == MoveShardStep::Prepare as i32 {
                    state.step = MoveShardStep::Moving as i32;
                    self.move_shard_state_updated = true;
                } else if state.step != MoveShardStep::Moving as i32 {
                    debug!(
                        "ignore stale moving shard ingest event. replica={}, group={}, state={:?}",
                        self.info.replica_id, self.info.group_id, state,
                    );
                    return Ok(());
                }

                debug_assert!(state.step == MoveShardStep::Moving as i32);
                if state
                    .last_moved_key
                    .as_ref()
                    .is_none_or(|last| *last < move_shard.last_ingested_key)
                {
                    state.last_moved_key = Some(move_shard.last_ingested_key);
                }

                self.plugged_write_states.move_shard_state = Some(state);
            }
            MoveShardEvent::Commit => {
                let mut state = self.must_move_shard_state();
                debug_assert!(
                    state.step == MoveShardStep::Moving as i32
                        || state.step == MoveShardStep::Prepare as i32
                );
                let desc = state.get_move_shard_desc();
                if desc.dest_group_id == group_desc.id {
                    self.clear_migrated_keys(desc);
                }

                state.step = MoveShardStep::Moved as i32;
                self.plugged_write_states.move_shard_state = Some(state);
                self.move_shard_state_updated = true;
            }
            MoveShardEvent::Apply => {
                let mut state = self.must_move_shard_state();
                debug_assert!(state.step == MoveShardStep::Moved as i32);

                let desc = state.get_move_shard_desc();
                self.apply_moving_shard(group_desc, desc).await?;

                state.step = MoveShardStep::Finished as i32;
                self.plugged_write_states.move_shard_state = Some(state);
                self.move_shard_state_updated = true;
            }
            MoveShardEvent::Abort => {
                let mut state = self.must_move_shard_state();
                debug_assert!(
                    state.step == MoveShardStep::Prepare as i32
                        || state.step == MoveShardStep::Moving as i32
                );

                let desc = state.get_move_shard_desc();
                if desc.dest_group_id == group_desc.id {
                    self.clear_shard_data(desc.get_shard_desc()).await?;
                    self.clear_migrated_keys(desc);
                    group_desc.epoch = apply_shard_delta(group_desc.epoch);
                }

                state.step = MoveShardStep::Aborted as i32;
                self.plugged_write_states.move_shard_state = Some(state);
                self.move_shard_state_updated = true;
            }
        }
        Ok(())
    }

    fn clear_migrated_keys(&mut self, desc: &MoveShardDesc) {
        let mut batch = WriteBatch::default();
        batch.clear_migrated_keys(desc.dest_group_epoch);
        self.plugged_write_batches.push(batch);
    }

    async fn apply_moving_shard(
        &mut self,
        group_desc: &mut GroupDesc,
        desc: &MoveShardDesc,
    ) -> Result<()> {
        let shard_desc = desc.get_shard_desc();

        let inherited_epoch = std::cmp::max(desc.src_group_epoch, desc.dest_group_epoch);
        let inherited_epoch = std::cmp::max(group_desc.epoch, inherited_epoch);
        group_desc.epoch = apply_shard_delta(inherited_epoch);
        let msg = if desc.src_group_id == group_desc.id {
            let shard = self.shard(shard_desc.id).ok_or(Error::ShardNotFound(shard_desc.id))?;
            self.clear_shard_data(&shard).await?;
            self.move_out_shards.insert(shard.id, shard);
            self.plugged_write_states.shards.insert(shard_desc.id, None);
            "shard migrated out"
        } else {
            debug_assert_eq!(desc.dest_group_id, group_desc.id);
            self.put_shard(shard_desc.clone());
            "shard migrated in"
        };
        info!(
            "apply moving shard: {msg}. replica={}, group={}, epoch={}, shard={}",
            self.info.replica_id,
            self.info.group_id,
            Epoch(group_desc.epoch),
            shard_desc.id
        );
        Ok(())
    }

    fn apply_split_shard(
        &mut self,
        split_shard: SplitShard,
        group_desc: &mut GroupDesc,
    ) -> Result<()> {
        let old_shard_id = split_shard.old_shard_id;
        let new_shard_id = split_shard.new_shard_id;
        let old = self.shard(old_shard_id).ok_or(Error::ShardNotFound(old_shard_id))?;
        let [left, right] = split_shard_range(old, split_shard)?;
        self.put_shard(left);
        self.put_shard(right);
        group_desc.epoch = apply_shard_delta(group_desc.epoch);

        info!(
            "apply split shard, old {}, new {}, group={}, replica={}, epoch={}",
            old_shard_id,
            new_shard_id,
            self.info.group_id,
            self.info.replica_id,
            Epoch(group_desc.epoch)
        );
        Ok(())
    }

    fn apply_merge_shard(
        &mut self,
        merge_shard: MergeShard,
        group_desc: &mut GroupDesc,
    ) -> Result<()> {
        let left_shard_id = merge_shard.left_shard_id;
        let right_shard_id = merge_shard.right_shard_id;
        let left = self.shard(left_shard_id).ok_or(Error::ShardNotFound(left_shard_id))?;
        let right = self.shard(right_shard_id).ok_or(Error::ShardNotFound(right_shard_id))?;
        self.put_shard(merge_shard_ranges(left, right)?);
        self.plugged_write_states.shards.insert(right_shard_id, None);
        group_desc.epoch = apply_shard_delta(group_desc.epoch);

        info!(
            "apply merge shard, left {}, right {}, group={}, replica={}, epoch={}",
            left_shard_id,
            right_shard_id,
            self.info.group_id,
            self.info.replica_id,
            Epoch(group_desc.epoch)
        );
        Ok(())
    }

    fn flush_updated_events(&mut self, term: u64, group_changed: bool) {
        if group_changed {
            self.observer.on_descriptor_updated(self.group_engine.group_desc());
        }

        if term > self.last_applied_term {
            self.last_applied_term = term;
            self.observer.on_term_updated(term);
        }

        if self.move_shard_state_updated {
            self.move_shard_state_updated = false;
            self.observer.on_move_shard_state_updated(self.group_engine.move_shard_state());
        }
    }

    #[inline]
    fn must_move_shard_state(&self) -> MoveShardState {
        self.plugged_write_states.move_shard_state.clone().unwrap_or_else(|| {
            self.group_engine.move_shard_state().expect("The MoveShardState should exist")
        })
    }

    /// Apply updation to watcher hub.
    ///
    /// ATTN: We assume that the moving target is not visible for clients
    /// until the move shard operation is finished. So that we don't care
    /// the ingest events for moving shard and don't worry the losing of
    /// any updation.
    fn trigger_updation_watchers(&mut self) {
        self.watch_hub.handle_register_events(&self.group_engine);
        for batch in std::mem::take(&mut self.plugged_write_batches) {
            batch.iterate(self);
        }
        for (shard_id, shard_desc) in std::mem::take(&mut self.move_out_shards) {
            trace!(
                "shard {} is moved out from group {}, release all related watchers",
                self.info.group_id, shard_id
            );
            // This shard has been moved out, remove the related watchers.
            self.watch_hub
                .watchers
                .retain(|user_key, _| !sekas_schema::shard::belong_to(&shard_desc, user_key));
        }
    }
}

impl StateMachine for GroupStateMachine {
    type Snapshot = PreparedGroupSnapshot;

    #[inline]
    fn start_plug(&mut self) -> Result<()> {
        assert!(self.plugged_write_batches.is_empty());
        assert!(self.plugged_write_states.apply_state.is_none());
        Ok(())
    }

    async fn apply(&mut self, index: u64, term: u64, entry: ApplyEntry) -> Result<()> {
        let group_id = self.info.group_id;
        trace!("group {group_id} apply entry index {index} term {term}",);
        match entry {
            ApplyEntry::Empty => {}
            ApplyEntry::ConfigChange { change_replicas, auto_leave } => {
                self.apply_change_replicas(change_replicas, auto_leave)?;
            }
            ApplyEntry::Proposal { eval_result } => {
                self.apply_proposal(eval_result).await?;
            }
        }
        self.plugged_write_states.apply_state = Some(ApplyState { index, term });

        Ok(())
    }

    fn finish_plug(&mut self) -> Result<()> {
        let Some(ApplyState { term, .. }) = self.plugged_write_states.apply_state else {
            panic!("invoke GroupStateMachine::finish_plug but WriteStates::apply_states is None");
        };
        let group_changed = self.plugged_write_states.group.is_some();
        self.group_engine.group_commit(
            self.plugged_write_batches.as_slice(),
            std::mem::take(&mut self.plugged_write_states),
            false,
        )?;
        self.trigger_updation_watchers();
        self.flush_updated_events(term, group_changed);
        Ok(())
    }

    fn apply_snapshot(&mut self, snapshot: PreparedGroupSnapshot) -> Result<ApplyState> {
        let apply_state = snapshot.apply_state();
        self.group_engine.activate_snapshot(snapshot)?;
        self.observer.on_descriptor_updated(self.group_engine.group_desc());
        self.last_applied_term = apply_state.term;
        self.observer.on_move_shard_state_updated(self.group_engine.move_shard_state());
        self.observer.on_term_updated(apply_state.term);
        Ok(apply_state)
    }

    fn snapshot_builder(&self) -> Box<dyn SnapshotBuilder> {
        Box::new(checkpoint::GroupSnapshotBuilder(self.group_engine.clone()))
    }

    #[inline]
    fn descriptor(&self) -> GroupDesc {
        self.plugged_write_states.group.clone().unwrap_or_else(|| self.group_engine.group_desc())
    }
}

fn apply_simple_change(local_id: u64, desc: &mut GroupDesc, change: &ChangeReplica) {
    let group_id = desc.id;
    let replica_id = change.replica_id;
    let node_id = change.node_id;
    let exist = find_replica_mut(desc, replica_id);
    check_not_in_joint_state(&exist);
    match ChangeReplicaType::try_from(change.change_type).ok() {
        Some(ChangeReplicaType::Add) => {
            info!("group {group_id} replica {local_id} add voter {replica_id}");
            if let Some(replica) = exist {
                replica.role = ReplicaRole::Voter.into();
            } else {
                desc.replicas.push(ReplicaDesc {
                    id: replica_id,
                    node_id,
                    role: ReplicaRole::Voter.into(),
                });
            }
        }
        Some(ChangeReplicaType::AddLearner) => {
            info!("group {group_id} replica {local_id} add learner {replica_id}");
            if let Some(replica) = exist {
                replica.role = ReplicaRole::Learner.into();
            } else {
                desc.replicas.push(ReplicaDesc {
                    id: replica_id,
                    node_id,
                    role: ReplicaRole::Learner.into(),
                });
            }
        }
        Some(ChangeReplicaType::Remove) => {
            info!("group {group_id} replica {local_id} remove voter {replica_id}");
            desc.replicas.retain(|rep| rep.id != replica_id);
        }
        None => {
            panic!("such change replica operation isn't supported")
        }
    }
}

fn apply_enter_joint(
    local_id: u64,
    desc: &mut GroupDesc,
    changes: &[ChangeReplica],
    auto_leave: bool,
) {
    let group_id = desc.id;
    let roles = group_role_digest(desc);
    let mut outgoing_learners = HashSet::new();
    let mut joint = JointConfig { learners_next: vec![], auto_leave };
    for change in changes {
        let replica_id = change.replica_id;
        let node_id = change.node_id;
        let exist = find_replica_mut(desc, replica_id);
        check_not_in_joint_state(&exist);
        let exist_role = exist.as_ref().and_then(|r| ReplicaRole::try_from(r.role).ok());
        let change = ChangeReplicaType::try_from(change.change_type)
            .expect("such change replica operation isn't supported");

        match (exist_role, change) {
            (Some(ReplicaRole::Learner), ChangeReplicaType::Add) => {
                exist.unwrap().role = ReplicaRole::IncomingVoter as i32;
            }
            (Some(ReplicaRole::Voter), ChangeReplicaType::AddLearner) => {
                exist.unwrap().role = ReplicaRole::DemotingVoter as i32;
                joint.learners_next.push(replica_id);
            }
            (Some(ReplicaRole::Voter), ChangeReplicaType::Remove) => {
                exist.unwrap().role = ReplicaRole::DemotingVoter as i32;
            }
            (None, ChangeReplicaType::Add) => {
                desc.replicas.push(ReplicaDesc {
                    id: replica_id,
                    node_id,
                    role: ReplicaRole::IncomingVoter as i32,
                });
            }
            (None, ChangeReplicaType::AddLearner) => {
                desc.replicas.push(ReplicaDesc {
                    id: replica_id,
                    node_id,
                    role: ReplicaRole::Learner as i32,
                });
            }
            (Some(ReplicaRole::Learner), ChangeReplicaType::Remove) => {
                outgoing_learners.insert(replica_id);
            }
            (Some(ReplicaRole::Voter), ChangeReplicaType::Add)
            | (Some(ReplicaRole::Learner), ChangeReplicaType::AddLearner)
            | (None, ChangeReplicaType::Remove) => {}
            _ => unreachable!(),
        }
    }

    desc.replicas.retain(|r| !outgoing_learners.contains(&r.id));
    desc.joint_config = Some(joint);

    let changes = change_replicas_digest(changes);
    info!("group {group_id} replica {local_id} enter join and {changes}, former {roles}");
}

fn apply_leave_joint(local_id: u64, desc: &mut GroupDesc) {
    let group_id = desc.id;
    let joint = desc.joint_config.take().expect("leave joint replica configuration");
    desc.replicas.retain_mut(|replica| {
        match replica.role() {
            ReplicaRole::IncomingVoter => replica.role = ReplicaRole::Voter.into(),
            ReplicaRole::DemotingVoter => {
                if !joint.learners_next.contains(&replica.id) {
                    return false;
                }
                replica.role = ReplicaRole::Learner.into();
            }
            _ => {}
        }
        true
    });

    info!("group {group_id} replica {local_id} leave joint with {}", group_role_digest(desc));
}

fn group_role_digest(desc: &GroupDesc) -> String {
    let mut voters = vec![];
    let mut learners = vec![];
    for r in &desc.replicas {
        match ReplicaRole::try_from(r.role).ok() {
            Some(ReplicaRole::Voter | ReplicaRole::IncomingVoter | ReplicaRole::DemotingVoter) => {
                voters.push(r.id)
            }
            Some(ReplicaRole::Learner) => learners.push(r.id),
            _ => continue,
        }
    }
    format!("voters {voters:?} learners {learners:?}")
}

fn change_replicas_digest(changes: &[ChangeReplica]) -> String {
    let mut add_voters = vec![];
    let mut remove_replicas = vec![];
    let mut add_learners = vec![];
    for cc in changes {
        match ChangeReplicaType::try_from(cc.change_type).ok() {
            Some(ChangeReplicaType::Add) => add_voters.push(cc.replica_id),
            Some(ChangeReplicaType::AddLearner) => add_learners.push(cc.replica_id),
            Some(ChangeReplicaType::Remove) => remove_replicas.push(cc.replica_id),
            _ => continue,
        }
    }
    format!("add voters {add_voters:?} learners {add_learners:?} remove {remove_replicas:?}")
}

fn find_replica_mut(desc: &mut GroupDesc, replica_id: u64) -> Option<&mut ReplicaDesc> {
    desc.replicas.iter_mut().find(|rep| rep.id == replica_id)
}

fn check_not_in_joint_state(exist: &Option<&mut ReplicaDesc>) {
    if matches!(
        exist
            .as_ref()
            .and_then(|rep| ReplicaRole::try_from(rep.role).ok())
            .unwrap_or(ReplicaRole::Voter),
        ReplicaRole::IncomingVoter | ReplicaRole::DemotingVoter
    ) {
        panic!("execute conf change but still in joint state");
    }
}

fn split_shard_range(mut left: ShardDesc, split: SplitShard) -> Result<[ShardDesc; 2]> {
    if !sekas_schema::shard::belong_to(&left, &split.split_key) {
        return Err(Error::InvalidData(format!("split key outside shard {}", left.id)));
    }
    let range = left
        .range
        .as_mut()
        .ok_or_else(|| Error::InvalidData(format!("shard {} has no range", left.id)))?;
    let end = std::mem::replace(&mut range.end, split.split_key.clone());
    let right = ShardDesc::with_range(split.new_shard_id, left.table_id, split.split_key, end);
    Ok([left, right])
}

fn merge_shard_ranges(mut left: ShardDesc, right: ShardDesc) -> Result<ShardDesc> {
    let left_id = left.id;
    let right_id = right.id;
    if left.table_id != right.table_id {
        return Err(Error::InvalidData(format!(
            "shards {left_id} and {right_id} have different tables"
        )));
    }
    let left_range = left
        .range
        .as_mut()
        .ok_or_else(|| Error::InvalidData(format!("shard {left_id} has no range")))?;
    let right_range =
        right.range.ok_or_else(|| Error::InvalidData(format!("shard {right_id} has no range")))?;
    if left_range.end != right_range.start {
        return Err(Error::InvalidData(format!(
            "shards {left_id} and {right_id} are not adjacent"
        )));
    }
    left_range.end = right_range.end;
    Ok(left)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group_replicas(desc: &GroupDesc) -> Vec<(u64, ReplicaRole)> {
        let mut result: Vec<(u64, ReplicaRole)> =
            desc.replicas.iter().map(|r| (r.id, ReplicaRole::try_from(r.role).unwrap())).collect();

        result.sort_unstable();
        result
    }

    #[test]
    fn simple_config_change() {
        struct Test {
            tips: &'static str,
            change_type: ChangeReplicaType,
            replica_id: u64,
            expects: Vec<(u64, ReplicaRole)>,
        }
        let tests = vec![
            Test {
                tips: "1. add not exists voter",
                change_type: ChangeReplicaType::Add,
                replica_id: 3,
                expects: vec![
                    (1, ReplicaRole::Learner),
                    (2, ReplicaRole::Voter),
                    (3, ReplicaRole::Voter),
                ],
            },
            Test {
                tips: "2. add exists voter",
                change_type: ChangeReplicaType::Add,
                replica_id: 2,
                expects: vec![(1, ReplicaRole::Learner), (2, ReplicaRole::Voter)],
            },
            Test {
                tips: "3. promote learner",
                change_type: ChangeReplicaType::Add,
                replica_id: 1,
                expects: vec![(1, ReplicaRole::Voter), (2, ReplicaRole::Voter)],
            },
            Test {
                tips: "4. add not exists learner",
                change_type: ChangeReplicaType::AddLearner,
                replica_id: 3,
                expects: vec![
                    (1, ReplicaRole::Learner),
                    (2, ReplicaRole::Voter),
                    (3, ReplicaRole::Learner),
                ],
            },
            Test {
                tips: "5. add exists learner",
                change_type: ChangeReplicaType::AddLearner,
                replica_id: 1,
                expects: vec![(1, ReplicaRole::Learner), (2, ReplicaRole::Voter)],
            },
            Test {
                tips: "6. demote voter",
                change_type: ChangeReplicaType::AddLearner,
                replica_id: 2,
                expects: vec![(1, ReplicaRole::Learner), (2, ReplicaRole::Learner)],
            },
            Test {
                tips: "6. remove not exists",
                change_type: ChangeReplicaType::Remove,
                replica_id: 3,
                expects: vec![(1, ReplicaRole::Learner), (2, ReplicaRole::Voter)],
            },
            Test {
                tips: "7. remove learner",
                change_type: ChangeReplicaType::Remove,
                replica_id: 1,
                expects: vec![(2, ReplicaRole::Voter)],
            },
            Test {
                tips: "8. remove voter",
                change_type: ChangeReplicaType::Remove,
                replica_id: 2,
                expects: vec![(1, ReplicaRole::Learner)],
            },
        ];

        let base_group_desc = GroupDesc {
            id: 1,
            epoch: 1,
            replicas: vec![
                ReplicaDesc { id: 1, node_id: 1, role: ReplicaRole::Learner as i32 },
                ReplicaDesc { id: 2, node_id: 2, role: ReplicaRole::Voter as i32 },
            ],
            ..Default::default()
        };

        for Test { tips, change_type, replica_id, expects } in tests {
            let mut descriptor = base_group_desc.clone();
            let change =
                ChangeReplica { change_type: change_type as i32, replica_id, node_id: 123 };
            apply_simple_change(0, &mut descriptor, &change);
            let replicas = group_replicas(&descriptor);
            assert_eq!(replicas, expects, "{tips}");
        }
    }

    #[test]
    fn joint_config_change() {
        use raft::eraftpb::{ConfChangeTransition, ConfChangeType, ConfChangeV2};
        use raft::storage::MemStorage;
        use raft::{RawNode, new_conf_change_single};

        struct Test {
            tips: &'static str,
            change_type: ChangeReplicaType,
            replica_id: u64,
            expects: Vec<(u64, ReplicaRole)>,
        }

        let base_group_desc = GroupDesc {
            id: 1,
            epoch: 1,
            replicas: vec![
                ReplicaDesc { id: 1, node_id: 1, role: ReplicaRole::Learner as i32 },
                ReplicaDesc { id: 2, node_id: 2, role: ReplicaRole::Voter as i32 },
                ReplicaDesc { id: 4, node_id: 4, role: ReplicaRole::Voter as i32 },
            ],
            ..Default::default()
        };

        let tests = vec![
            Test {
                tips: "1. add new voter",
                change_type: ChangeReplicaType::Add,
                replica_id: 3,
                expects: vec![
                    (1, ReplicaRole::Learner),
                    (2, ReplicaRole::Voter),
                    (3, ReplicaRole::Voter),
                ],
            },
            Test {
                tips: "2. promote learner",
                change_type: ChangeReplicaType::Add,
                replica_id: 1,
                expects: vec![(1, ReplicaRole::Voter), (2, ReplicaRole::Voter)],
            },
            Test {
                tips: "3. add exists voter",
                change_type: ChangeReplicaType::Add,
                replica_id: 2,
                expects: vec![(1, ReplicaRole::Learner), (2, ReplicaRole::Voter)],
            },
            Test {
                tips: "4. add new learner",
                change_type: ChangeReplicaType::AddLearner,
                replica_id: 3,
                expects: vec![
                    (1, ReplicaRole::Learner),
                    (2, ReplicaRole::Voter),
                    (3, ReplicaRole::Learner),
                ],
            },
            Test {
                tips: "5. add exists learner",
                change_type: ChangeReplicaType::AddLearner,
                replica_id: 1,
                expects: vec![(1, ReplicaRole::Learner), (2, ReplicaRole::Voter)],
            },
            Test {
                tips: "6. demote voter",
                change_type: ChangeReplicaType::AddLearner,
                replica_id: 2,
                expects: vec![(1, ReplicaRole::Learner), (2, ReplicaRole::Learner)],
            },
            Test {
                tips: "7. remove voter",
                change_type: ChangeReplicaType::Remove,
                replica_id: 2,
                expects: vec![(1, ReplicaRole::Learner)],
            },
            Test {
                tips: "8. remove learner",
                change_type: ChangeReplicaType::Remove,
                replica_id: 1,
                expects: vec![(2, ReplicaRole::Voter)],
            },
            Test {
                tips: "8. remove not exists voter",
                change_type: ChangeReplicaType::Remove,
                replica_id: 3,
                expects: vec![(1, ReplicaRole::Learner), (2, ReplicaRole::Voter)],
            },
        ];

        for Test { tips, change_type, replica_id, mut expects } in tests {
            let mut descriptor = base_group_desc.clone();
            let change =
                ChangeReplica { change_type: change_type as i32, replica_id, node_id: 123 };
            let raft_change_type = match change_type {
                ChangeReplicaType::Add => ConfChangeType::AddNode,
                ChangeReplicaType::AddLearner => ConfChangeType::AddLearnerNode,
                ChangeReplicaType::Remove => ConfChangeType::RemoveNode,
            };
            let conf_change = ConfChangeV2 {
                transition: ConfChangeTransition::Implicit.into(),
                changes: vec![new_conf_change_single(replica_id, raft_change_type)],
                ..Default::default()
            };
            let store = MemStorage::new_with_conf_state((vec![2, 4], vec![1]));
            let mut node = RawNode::new(&raft::Config::new(4), store).unwrap();
            let joint = node.apply_conf_change(&conf_change).unwrap();
            apply_enter_joint(0, &mut descriptor, &[change], conf_change.enter_joint().unwrap());
            let from_desc = crate::raftgroup::conf_state_from_group_descriptor;
            assert!(raft::conf_state_eq(&from_desc(&descriptor).unwrap(), &joint), "{tips}");

            let stable = node.apply_conf_change(&ConfChangeV2::default()).unwrap();
            apply_leave_joint(0, &mut descriptor);
            assert!(raft::conf_state_eq(&from_desc(&descriptor).unwrap(), &stable), "{tips}");
            let mut replicas = group_replicas(&descriptor);
            replicas.sort_unstable_by_key(|&(id, _)| id);
            expects.push((4, ReplicaRole::Voter));
            assert_eq!(replicas, expects, "{tips}");
        }
    }

    #[test]
    fn test_apply_split_shard() {
        struct Test {
            origin_shards: Vec<ShardDesc>,
            split_shard: SplitShard,
            expect_shards: Option<Vec<ShardDesc>>,
        }

        let table_id = 1;
        let tests = vec![
            // No such left shard exists.
            Test {
                origin_shards: vec![],
                split_shard: SplitShard { old_shard_id: 0, new_shard_id: 1, split_key: vec![] },
                expect_shards: None,
            },
            // split key out of range.
            Test {
                origin_shards: vec![ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b'])],
                split_shard: SplitShard { old_shard_id: 0, new_shard_id: 1, split_key: vec![b'c'] },
                expect_shards: None,
            },
            Test {
                origin_shards: vec![ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b'])],
                split_shard: SplitShard { old_shard_id: 0, new_shard_id: 1, split_key: vec![b'b'] },
                expect_shards: None,
            },
            // Split into two shards
            Test {
                origin_shards: vec![ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'c'])],
                split_shard: SplitShard { old_shard_id: 0, new_shard_id: 1, split_key: vec![b'b'] },
                expect_shards: Some(vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b']),
                    ShardDesc::with_range(1, table_id, vec![b'b'], vec![b'c']),
                ]),
            },
            Test {
                origin_shards: vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'c']),
                    ShardDesc::with_range(2, table_id, vec![b'c'], vec![b'd']),
                ],
                split_shard: SplitShard { old_shard_id: 0, new_shard_id: 1, split_key: vec![b'b'] },
                expect_shards: Some(vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b']),
                    ShardDesc::with_range(1, table_id, vec![b'b'], vec![b'c']),
                    ShardDesc::with_range(2, table_id, vec![b'c'], vec![b'd']),
                ]),
            },
        ];
        for test in tests {
            let mut shards = test.origin_shards;
            let old =
                shards.iter().find(|shard| shard.id == test.split_shard.old_shard_id).cloned();
            let split = old.and_then(|old| split_shard_range(old, test.split_shard).ok());
            let result = split.map(|[left, right]| {
                shards.retain(|shard| shard.id != left.id);
                shards.extend([left, right]);
                shards.sort_unstable_by_key(|shard| shard.id);
                shards
            });
            assert_eq!(result, test.expect_shards);
        }
    }

    #[test]
    fn test_apply_merge_shard() {
        struct Test {
            origin_shards: Vec<ShardDesc>,
            merge_shard: MergeShard,
            expect_shards: Option<Vec<ShardDesc>>,
        }

        let table_id = 1;
        let tests = vec![
            // Shard not found.
            Test {
                origin_shards: vec![ShardDesc::with_range(0, table_id, vec![], vec![])],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: None,
            },
            Test {
                origin_shards: vec![ShardDesc::with_range(1, table_id, vec![], vec![])],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: None,
            },
            // Table is not equals.
            Test {
                origin_shards: vec![
                    ShardDesc::with_range(0, table_id, vec![], vec![]),
                    ShardDesc::with_range(1, table_id + 1, vec![], vec![]),
                ],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: None,
            },
            // Range is not close to.
            Test {
                origin_shards: vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b']),
                    ShardDesc::with_range(1, table_id, vec![b'c'], vec![b'd']),
                ],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: None,
            },
            // Merge two shards.
            Test {
                origin_shards: vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b']),
                    ShardDesc::with_range(1, table_id, vec![b'b'], vec![b'c']),
                ],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: Some(vec![ShardDesc::with_range(
                    0,
                    table_id,
                    vec![b'a'],
                    vec![b'c'],
                )]),
            },
            Test {
                origin_shards: vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b']),
                    ShardDesc::with_range(1, table_id, vec![b'b'], vec![b'c']),
                    ShardDesc::with_range(2, table_id, vec![b'c'], vec![b'd']),
                ],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: Some(vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'c']),
                    ShardDesc::with_range(2, table_id, vec![b'c'], vec![b'd']),
                ]),
            },
        ];
        for test in tests {
            let mut shards = test.origin_shards;
            let MergeShard { left_shard_id, right_shard_id } = test.merge_shard;
            let get = |id| shards.iter().find(|shard| shard.id == id).cloned();
            let merge = get(left_shard_id)
                .zip(get(right_shard_id))
                .and_then(|(left, right)| merge_shard_ranges(left, right).ok());
            let result = merge.map(|merged| {
                shards.retain(|shard| shard.id != left_shard_id && shard.id != right_shard_id);
                shards.push(merged);
                shards.sort_unstable_by_key(|shard| shard.id);
                shards
            });
            assert_eq!(result, test.expect_shards);
        }
    }
}
