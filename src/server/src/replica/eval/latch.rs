// Copyright 2023-present The Sekas Authors.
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

use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::{
    LocalTxnWriteRequest, ShardKey, ShardWriteRequest, TxnIntent, TxnState, Value,
    WriteIntentRequest,
};
use sekas_client::trace::{TraceFutureExt, span_name};

use crate::{Error, Result};

pub trait LatchGuard {
    /// Resolve the state of the specified txn record and release the lock
    /// guard. Return the value if the txn is committed, otherwise [`None`] is
    /// returned.
    async fn resolve_txn(&mut self, term: u64, txn_intent: TxnIntent) -> Result<Option<Value>>;

    /// Signal all intent waiters.
    fn signal_all(&self, intent_version: u64, txn_state: TxnState, commit_version: Option<u64>);
}

pub trait LatchManager {
    type Guard: LatchGuard;

    /// Resolve the state of the specified txn record. Return the value if the
    /// txn is committed, otherwise [`None`] is returned.
    ///
    /// - `start_version` the version of the executing txn.
    /// - `intent_version` the version of txn to resolved.
    async fn resolve_txn(
        &self,
        term: u64,
        shard_id: u64,
        user_key: &[u8],
        start_version: u64,
        intent_version: u64,
    ) -> Result<Option<Value>>;

    /// Acquire row latch for the specified user key.
    async fn acquire(&self, shard_id: u64, user_key: &[u8]) -> Result<Self::Guard>;
}

pub struct DeferSignalLatchGuard<L: LatchGuard> {
    state: Option<(u64, TxnState, Option<u64>)>,
    latches: HashMap<ShardKey, L>,
}

impl<L: LatchGuard> DeferSignalLatchGuard<L> {
    pub fn empty() -> Self {
        DeferSignalLatchGuard { state: None, latches: HashMap::default() }
    }

    #[cfg(test)]
    pub fn with_single(shard_key: &ShardKey, latch: L) -> Self {
        let mut latches = HashMap::new();
        latches.insert(shard_key.clone(), latch);
        DeferSignalLatchGuard { state: None, latches }
    }

    pub async fn resolve_txn(
        &mut self,
        term: u64,
        shard_id: u64,
        user_key: &[u8],
        txn_intent: TxnIntent,
    ) -> Result<Option<Value>> {
        let shard_key = ShardKey { shard_id, user_key: user_key.to_vec() };
        let latch = self.latches.get_mut(&shard_key).ok_or_else(|| {
            Error::InvalidData(format!(
                "resolve txn but not hold the latch, start version {}",
                txn_intent.start_version
            ))
        })?;
        latch.resolve_txn(term, txn_intent).await
        // TODO(walter) release the other latches!
    }

    #[inline]
    pub fn signal_all(
        &mut self,
        intent_version: u64,
        txn_state: TxnState,
        commit_version: Option<u64>,
    ) {
        self.state = Some((intent_version, txn_state, commit_version));
    }

    pub fn publish_signals(&mut self) {
        if let Some((intent_version, txn_state, commit_version)) = self.state.take() {
            for latch in self.latches.values() {
                latch.signal_all(intent_version, txn_state, commit_version);
            }
        }
    }
}

pub async fn acquire_row_latches<T>(
    latch_mgr: &T,
    request: &Request,
) -> Result<Option<DeferSignalLatchGuard<T::Guard>>>
where
    T: LatchManager,
{
    let mut shard_keys = match request {
        Request::Write(req) => collect_shard_write_keys(req)?
            .into_iter()
            .map(|user_key| ShardKey { shard_id: req.shard_id, user_key })
            .collect::<Vec<_>>(),
        Request::WriteIntent(req) => collect_write_intent_keys(req)?,
        Request::CommitIntent(req) => req.shard_keys.clone(),
        Request::ClearIntent(req) => req.shard_keys.clone(),
        Request::LocalTxnWrite(req) => collect_local_txn_write_keys(req)?,
        Request::Scan(_)
        | Request::Get(_)
        | Request::QueryIntent(_)
        | Request::CreateShard(_)
        | Request::DeleteShard(_)
        | Request::ChangeReplicas(_)
        | Request::AcceptShard(_)
        | Request::Transfer(_)
        | Request::MoveReplicas(_)
        | Request::WatchKey(_)
        | Request::GetSplitKey(_)
        | Request::InspectGroup(_)
        | Request::SplitShard(_)
        | Request::MergeShard(_) => return Ok(None),
    };

    if shard_keys.is_empty() {
        return Ok(None);
    }

    // ATTN: Sort shard keys before acquiring any latch, to avoid deadlock.
    shard_keys.sort_unstable_by(|a, b| {
        a.shard_id.cmp(&b.shard_id).then_with(|| a.user_key.cmp(&b.user_key))
    });
    shard_keys.dedup_by(|a, b| a.shard_id == b.shard_id && a.user_key == b.user_key);

    async {
        let mut latches = HashMap::with_capacity(shard_keys.len());
        for shard_key in shard_keys {
            let latch = latch_mgr.acquire(shard_key.shard_id, &shard_key.user_key).await?;
            latches.insert(shard_key, latch);
        }
        Ok(Some(DeferSignalLatchGuard { state: None, latches }))
    }
    .in_trace(span_name::REPLICA_TAKE_ROW_LATCHES)
    .await
}

fn collect_shard_write_keys(req: &ShardWriteRequest) -> Result<Vec<Vec<u8>>> {
    let mut keys = Vec::with_capacity(req.puts.len() + req.deletes.len());
    for put in &req.puts {
        keys.push(put.key.clone());
    }
    for delete in &req.deletes {
        keys.push(delete.key.clone());
    }
    Ok(keys)
}

fn collect_write_intent_keys(req: &WriteIntentRequest) -> Result<Vec<ShardKey>> {
    let mut keys = Vec::with_capacity(req.writes.len());
    for write in &req.writes {
        keys.extend(
            collect_shard_write_keys(write)?
                .into_iter()
                .map(|user_key| ShardKey { shard_id: write.shard_id, user_key }),
        );
    }
    Ok(keys)
}

fn collect_local_txn_write_keys(req: &LocalTxnWriteRequest) -> Result<Vec<ShardKey>> {
    let mut keys = Vec::with_capacity(req.writes.len());
    for write in &req.writes {
        keys.extend(
            collect_shard_write_keys(write)?
                .into_iter()
                .map(|user_key| ShardKey { shard_id: write.shard_id, user_key }),
        );
    }
    Ok(keys)
}

pub mod remote {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use dashmap::DashMap;
    use futures::channel::oneshot;
    use log::{debug, trace};
    use prost::Message;
    use sekas_api::server::v1::{ShardKey, TxnIntent, TxnState, Value};
    use sekas_client::TxnStateTable;
    use sekas_rock::time::timestamp_millis;
    use sekas_schema::system::txn::TXN_INTENT_VERSION;

    use super::LatchGuard;
    use crate::constants::TXN_HEARTBEAT_GRACE_MS;
    use crate::engine::{GroupEngine, SnapshotMode, WriteBatch};
    use crate::raftgroup::RaftGroup;
    use crate::replica::eval::LatchManager;
    use crate::replica::metrics::{ROW_LATCH, WriteMetrics};
    use crate::replica::write_view::PendingWriteView;
    use crate::serverpb::v1::EvalResult;
    use crate::{Error, Result};

    struct IntentWaiter {
        id: u64,
        intent_version: u64,
        sender: oneshot::Sender<(TxnState, u64)>,
    }

    #[derive(Default)]
    struct LatchBlock {
        hold: bool,
        shard_key: ShardKey,
        latch_waiters: VecDeque<oneshot::Sender<RemoteLatchGuard>>,
        next_intent_waiter_id: u64,
        intent_waiters: VecDeque<IntentWaiter>,
    }

    pub struct RemoteLatchGuard {
        acquired_at: Option<Instant>,
        shard_key: ShardKey,
        latch_mgr: RemoteLatchManager,
    }

    #[derive(Clone)]
    pub struct RemoteLatchManager {
        core: Arc<LatchManagerCore>,
    }

    pub struct LatchManagerCore {
        txn_table: TxnStateTable,
        group_engine: GroupEngine,
        raft_group: RaftGroup,
        write_view: PendingWriteView,
        latches: DashMap<ShardKey, LatchBlock>,
    }

    impl RemoteLatchManager {
        pub(in crate::replica) fn new(
            client: sekas_client::SekasClient,
            group_engine: GroupEngine,
            raft_group: RaftGroup,
            write_view: PendingWriteView,
        ) -> Self {
            RemoteLatchManager {
                core: Arc::new(LatchManagerCore {
                    txn_table: TxnStateTable::new(client, Some(Duration::from_secs(5))),
                    group_engine,
                    raft_group,
                    write_view,
                    latches: DashMap::with_shard_amount(16),
                }),
            }
        }

        pub fn release(&self, shard_id: u64, user_key: &[u8]) {
            let shard_key = ShardKey { shard_id, user_key: user_key.to_owned() };
            log::debug!(
                "release shard {} user key {}",
                shard_id,
                sekas_rock::ascii::escape_bytes(user_key)
            );

            self.core.latches.remove_if_mut(&shard_key, |shard_key, latch_block| {
                log::debug!(
                    "transfer latch guard, shard {} user key {}",
                    shard_key.shard_id,
                    sekas_rock::ascii::escape_bytes(&shard_key.user_key)
                );
                self.transfer_latch_guard(latch_block)
            });
        }

        fn acquire_internal(
            &self,
            shard_id: u64,
            key: &[u8],
        ) -> Result<RemoteLatchGuard, (oneshot::Receiver<RemoteLatchGuard>, Instant)> {
            let mut entry = self.core.get_latch_mut(shard_id, key);
            let latch = entry.value_mut();
            if !latch.hold {
                log::debug!(
                    "acquire row latch, shard: {} user key: {}",
                    shard_id,
                    sekas_rock::ascii::escape_bytes(key)
                );
                latch.hold = true;
                Ok(RemoteLatchGuard {
                    acquired_at: Some(Instant::now()),
                    shard_key: ShardKey { shard_id, user_key: key.to_owned() },
                    latch_mgr: self.clone(),
                })
            } else {
                log::debug!(
                    "acquire row latch, shard: {} user key: {}, latch is hold, wait it release",
                    shard_id,
                    sekas_rock::ascii::escape_bytes(key)
                );
                let (tx, rx) = oneshot::channel();
                let queued_at = Instant::now();
                latch.latch_waiters.push_back(tx);
                Err((rx, queued_at))
            }
        }

        fn transfer_latch_guard(&self, latch_block: &mut LatchBlock) -> bool {
            let mut guard = RemoteLatchGuard {
                acquired_at: None,
                shard_key: latch_block.shard_key.clone(),
                latch_mgr: self.clone(),
            };
            while let Some(sender) = latch_block.latch_waiters.pop_front() {
                log::debug!(
                    "find a waiter, try wake up it, shard {} user key {}",
                    latch_block.shard_key.shard_id,
                    sekas_rock::ascii::escape_bytes(&latch_block.shard_key.user_key)
                );
                guard.acquired_at = Some(Instant::now());
                guard = match sender.send(guard) {
                    Ok(()) => {
                        // The guard will wakes up the remaining waiters even the receiver is
                        // canceled.
                        log::debug!(
                            "acquire shard {} user key {}",
                            latch_block.shard_key.shard_id,
                            sekas_rock::ascii::escape_bytes(&latch_block.shard_key.user_key)
                        );
                        latch_block.hold = true;
                        return false;
                    }
                    Err(guard) => guard,
                };
            }
            log::debug!(
                "no waiters, shard {} user key {}",
                latch_block.shard_key.shard_id,
                sekas_rock::ascii::escape_bytes(&latch_block.shard_key.user_key)
            );

            guard.acquired_at = None;
            latch_block.hold = false;

            // No more waiters, remove entry from map.
            latch_block.intent_waiters.is_empty()
        }

        fn register_intent_waiter(
            &self,
            shard_key: &ShardKey,
            intent_version: u64,
            sender: oneshot::Sender<(TxnState, u64)>,
        ) -> u64 {
            let mut entry = self.core.get_latch_mut(shard_key.shard_id, &shard_key.user_key);
            let latch = entry.value_mut();
            let waiter_id = latch.next_intent_waiter_id;
            latch.next_intent_waiter_id = latch.next_intent_waiter_id.wrapping_add(1);
            latch.intent_waiters.push_back(IntentWaiter { id: waiter_id, intent_version, sender });
            #[allow(clippy::explicit_auto_deref)]
            self.transfer_latch_guard(&mut *entry);
            waiter_id
        }

        fn remove_intent_waiter(&self, shard_key: &ShardKey, waiter_id: u64) {
            if let Some(mut latch_block) = self.core.latches.get_mut(shard_key) {
                latch_block.intent_waiters.retain(|waiter| waiter.id != waiter_id);
            }
        }
    }

    impl super::LatchManager for RemoteLatchManager {
        type Guard = RemoteLatchGuard;

        /// Resolve the state of the specified txn record. Return the value if
        /// the txn is committed, otherwise [`None`] is returned.
        async fn resolve_txn(
            &self,
            term: u64,
            shard_id: u64,
            user_key: &[u8],
            start_version: u64,
            intent_version: u64,
        ) -> Result<Option<Value>> {
            trace!(
                "txn {start_version} try resolve txn {intent_version}, shard {shard_id} user key {user_key:?}"
            );
            let mut latch_guard = self.acquire(shard_id, user_key).await?;
            // read the txn intent again with latch guard.
            let snapshot_mode = SnapshotMode::Key { key: user_key };
            let mut snapshot = self.core.group_engine.snapshot(shard_id, snapshot_mode)?;
            let Some(mvcc_iter) = snapshot.next() else { return Ok(None) };
            for entry in mvcc_iter? {
                let entry = entry?;
                if entry.version() == TXN_INTENT_VERSION {
                    let content = entry.value().ok_or_else(|| {
                        Error::InvalidData(format!(
                            "txn intent value is not exists, shard_id {shard_id} key {user_key:?}"
                        ))
                    })?;
                    let txn_intent = TxnIntent::decode(content)?;
                    if txn_intent.start_version == intent_version {
                        return latch_guard.resolve_txn(term, txn_intent).await;
                    }
                    // no such intent exists, just read the recent value.
                } else if entry.version() <= start_version {
                    return Ok(Some(entry.into()));
                }
            }
            Ok(None)
        }

        async fn acquire(&self, shard_id: u64, key: &[u8]) -> Result<RemoteLatchGuard> {
            match self.acquire_internal(shard_id, key) {
                Ok(latch) => Ok(latch),
                Err((rx, queued_at)) => {
                    let latch = rx.await.expect("Will not be dropped without send()");
                    ROW_LATCH.wait.observe(queued_at.elapsed().as_secs_f64());
                    Ok(latch)
                }
            }
        }
    }

    impl RemoteLatchGuard {
        async fn finish_intent(
            &self,
            term: u64,
            txn_intent: &TxnIntent,
            commit_version: Option<u64>,
        ) -> Result<()> {
            let core = &self.latch_mgr.core;
            let ShardKey { shard_id, user_key } = &self.shard_key;
            let mut view =
                core.write_view.context(&core.group_engine, WriteMetrics::default(), term);
            let current = view.intent_and_next_value(*shard_id, user_key)?.intent;
            // The resolver may have released its latch while waiting for the transaction.
            // Check the pending overlay too, since a later intent may already be in flight.
            if !current.is_some_and(|current| current.start_version == txn_intent.start_version) {
                return view.take_dependencies().wait().await;
            }

            let mut wb = WriteBatch::default();
            core.group_engine.delete(&mut wb, *shard_id, user_key, TXN_INTENT_VERSION)?;
            if let Some(commit_version) = commit_version {
                if txn_intent.is_delete {
                    core.group_engine.tombstone(&mut wb, *shard_id, user_key, commit_version)?;
                } else if let Some(value) = txn_intent.value.as_ref() {
                    core.group_engine.put(&mut wb, *shard_id, user_key, value, commit_version)?;
                }
            }
            core.raft_group
                .propose(EvalResult::with_batch(wb.data().to_owned()), term)?
                .wait_result()
                .await
        }
    }

    impl super::LatchGuard for RemoteLatchGuard {
        async fn resolve_txn(&mut self, term: u64, txn_intent: TxnIntent) -> Result<Option<Value>> {
            let start_version = txn_intent.start_version;
            trace!("try resolve txn {start_version}, shard key {:?}", self.shard_key);
            let mut timed_out_heartbeat = None;
            loop {
                let Some(txn_record) =
                    self.latch_mgr.core.txn_table.get_txn_record(start_version).await?
                else {
                    if txn_intent.async_commit {
                        if txn_intent.deadline_ms <= sekas_rock::time::timestamp_millis() {
                            let _ = self
                                .latch_mgr
                                .core
                                .txn_table
                                .abort_txn_if_absent(start_version)
                                .await?;
                            continue;
                        }
                        sekas_runtime::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    return Err(Error::InvalidData(format!(
                        "resolve txn {}, but txn record is not exists",
                        start_version
                    )));
                };

                trace!(
                    "txn record state is {}, start version: {}, commit version: {:?}",
                    txn_record.state.as_str_name(),
                    start_version,
                    txn_record.commit_version
                );

                let mut delete_intent = false;
                let (actual_txn_state, commit_version) = if txn_record.state == TxnState::Running {
                    let heartbeat = txn_record.heartbeat;
                    let lease_deadline_ms = heartbeat.saturating_add(TXN_HEARTBEAT_GRACE_MS);
                    // A legacy begin record can decode to a far-future heartbeat.
                    // Recheck after at most one lease interval, even in that case.
                    let wait_timeout = Duration::from_millis(
                        lease_deadline_ms
                            .saturating_sub(timestamp_millis())
                            .min(TXN_HEARTBEAT_GRACE_MS),
                    );
                    if wait_timeout.is_zero() || timed_out_heartbeat == Some(heartbeat) {
                        debug!("abort txn {} because it was expired", start_version);
                        match self
                            .latch_mgr
                            .core
                            .txn_table
                            .abort_txn_if_heartbeat_unchanged(start_version, heartbeat)
                            .await
                        {
                            Ok(true) => {
                                delete_intent = true;
                                (TxnState::Aborted, 0)
                            }
                            Ok(false) | Err(sekas_client::Error::InvalidArgument(_)) => continue,
                            Err(err) => return Err(err.into()),
                        }
                    } else {
                        debug!("wait txn {} intent to commit or abort", start_version);
                        let (sender, mut receiver) = oneshot::channel();
                        let waiter_id = self.latch_mgr.register_intent_waiter(
                            &self.shard_key,
                            start_version,
                            sender,
                        );
                        debug_assert!(
                            self.acquired_at.is_some(),
                            "resolve txn should hold the lock"
                        );
                        if let Some(acquired_at) = self.acquired_at.take() {
                            ROW_LATCH.hold.observe(acquired_at.elapsed().as_secs_f64());
                        }
                        let sleep = sekas_runtime::time::sleep(wait_timeout);
                        tokio::pin!(sleep);
                        let signal = tokio::select! {
                            signal = &mut receiver => Some(signal.expect("Do not cancel")),
                            _ = &mut sleep => None,
                        };
                        let Some((txn_state, commit_version)) = signal else {
                            timed_out_heartbeat = Some(heartbeat);
                            self.latch_mgr.remove_intent_waiter(&self.shard_key, waiter_id);
                            *self = self
                                .latch_mgr
                                .acquire(self.shard_key.shard_id, &self.shard_key.user_key)
                                .await?;
                            continue;
                        };
                        *self = self
                            .latch_mgr
                            .acquire(self.shard_key.shard_id, &self.shard_key.user_key)
                            .await?;
                        (txn_state, commit_version)
                    }
                } else {
                    delete_intent = true;
                    (txn_record.state, txn_record.commit_version.unwrap_or_default())
                };

                debug!(
                    "txn {} intent state {}, commit version {commit_version} delete intent {delete_intent}",
                    start_version,
                    actual_txn_state.as_str_name()
                );
                match actual_txn_state {
                    TxnState::Committed => {
                        if delete_intent {
                            self.finish_intent(term, &txn_intent, Some(commit_version)).await?;
                        }
                        if txn_intent.is_delete {
                            return Ok(Some(Value::tombstone(commit_version)));
                        } else {
                            return Ok(Some(Value {
                                content: txn_intent.value,
                                version: commit_version,
                            }));
                        }
                    }
                    TxnState::Aborted => {
                        if delete_intent {
                            self.finish_intent(term, &txn_intent, None).await?;
                        }
                        return Ok(None);
                    }
                    TxnState::Running => {
                        unreachable!("the txn state should be resolved")
                    }
                    TxnState::AsyncCommitting => {
                        let record =
                            self.latch_mgr.core.txn_table.resolve_async_txn(start_version).await?;
                        if record.state == TxnState::AsyncCommitting {
                            sekas_runtime::time::sleep(Duration::from_millis(10)).await;
                        }
                        continue;
                    }
                }
            }
        }

        fn signal_all(
            &self,
            intent_version: u64,
            txn_state: TxnState,
            commit_version: Option<u64>,
        ) {
            let commit_version = commit_version.unwrap_or_default();
            if let Some(mut latch_block) =
                self.latch_mgr.core.latches.get_mut(&self.shard_key.clone())
            {
                let mut remaining = VecDeque::new();
                while let Some(waiter) = latch_block.intent_waiters.pop_front() {
                    if waiter.intent_version == intent_version {
                        let _ = waiter.sender.send((txn_state, commit_version));
                    } else {
                        remaining.push_back(waiter);
                    }
                }
                latch_block.intent_waiters = remaining;
            }
        }
    }

    impl Drop for RemoteLatchGuard {
        fn drop(&mut self) {
            if let Some(acquired_at) = self.acquired_at.take() {
                let held = acquired_at.elapsed();
                self.latch_mgr.release(self.shard_key.shard_id, &self.shard_key.user_key);
                ROW_LATCH.hold.observe(held.as_secs_f64());
            }
        }
    }

    impl LatchManagerCore {
        fn get_latch_mut(
            &self,
            shard_id: u64,
            user_key: &[u8],
        ) -> dashmap::mapref::one::RefMut<'_, ShardKey, LatchBlock> {
            let default_latch_block = || LatchBlock {
                shard_key: ShardKey { shard_id, user_key: user_key.to_owned() },
                ..Default::default()
            };

            let shard_key = ShardKey { shard_id, user_key: user_key.to_owned() };
            self.latches.entry(shard_key).or_insert_with(default_latch_block)
        }
    }

    #[cfg(test)]
    mod tests {
        use futures::channel::mpsc;
        use sekas_client::{ClientOptions, SekasClient};
        use sekas_rock::fn_name;

        use super::*;
        use crate::engine::{WriteStates, create_group_engine};
        use crate::replica::pending::{
            PendingMutation, PendingMutationOverlay, ProposalOutcome, ProposalWatcher,
        };
        use crate::serverpb::v1::EntryId;
        use crate::testutil::TempDir;

        #[sekas_macro::test]
        async fn resolving_old_intent_preserves_pending_replacement() {
            let dir = TempDir::new(fn_name!()).unwrap();
            let client =
                SekasClient::new(ClientOptions::default(), vec!["127.0.0.1:5000".to_string()])
                    .await
                    .unwrap();
            let engine = create_group_engine(dir.path(), 1, 1, 1).await;
            let (sender, mut requests) = mpsc::channel(16);
            let raft_group = RaftGroup::open(sender, futures::channel::oneshot::channel().1);
            let overlay = PendingMutationOverlay::default();
            let key = b"key";
            let old = TxnIntent::with_put(100, Some(b"old".to_vec()));
            let replacement = TxnIntent::with_put(200, Some(b"new".to_vec()));
            let mut batch = WriteBatch::default();
            engine.put(&mut batch, 1, key, &old.encode_to_vec(), TXN_INTENT_VERSION).unwrap();
            engine.commit(batch, WriteStates::default(), false).unwrap();
            let watcher = ProposalWatcher::new(EntryId { term: 4, index: 1 });
            let mutation = PendingMutation::put(
                1,
                key.to_vec(),
                replacement.encode_to_vec(),
                TXN_INTENT_VERSION,
            );
            overlay.insert_batch(std::slice::from_ref(&mutation), &watcher);
            let mgr = RemoteLatchManager::new(
                client,
                engine,
                raft_group,
                PendingWriteView::new(overlay.clone()),
            );
            let latch = mgr.acquire(1, key).await.unwrap();

            let mut finish_old = std::pin::pin!(latch.finish_intent(4, &old, None));
            assert!(futures::poll!(&mut finish_old).is_pending());
            assert!(requests.try_recv().is_err());
            watcher.complete(ProposalOutcome::Applied);
            finish_old.await.unwrap();
            latch.finish_intent(4, &old, Some(101)).await.unwrap();
            assert!(requests.try_recv().is_err());

            let next = ProposalWatcher::new(EntryId { term: 4, index: 2 });
            overlay.insert_batch(&[mutation], &next);
            let mut finish_replacement = std::pin::pin!(latch.finish_intent(4, &replacement, None));
            assert!(futures::poll!(&mut finish_replacement).is_pending());
            assert!(requests.try_recv().is_ok());
        }

        #[sekas_macro::test]
        async fn acquire_and_release_latches() {
            let dir = TempDir::new(fn_name!()).unwrap();
            let client =
                SekasClient::new(ClientOptions::default(), vec!["127.0.0.1:5000".to_string()])
                    .await
                    .unwrap();
            let engine = create_group_engine(dir.path(), 1, 1, 1).await;
            let (sender, _receiver) = mpsc::channel(1024);
            let raft_group = RaftGroup::open(sender, futures::channel::oneshot::channel().1);
            let latch_mgr = RemoteLatchManager::new(
                client,
                engine,
                raft_group,
                PendingWriteView::new(Default::default()),
            );

            let shard_id = 1;
            let user_key = vec![1u8, 2u8];

            // case 1: acquire and release normally.
            {
                let _latch_guard = latch_mgr.acquire(shard_id, &user_key).await.unwrap();
            }
            {
                let _latch_guard = latch_mgr.acquire(shard_id, &user_key).await.unwrap();
            }

            // case 2: transfer latch guard.
            let waits = ROW_LATCH.wait.get_sample_count();
            let acquire_1 = latch_mgr.acquire(shard_id, &user_key).await.unwrap();
            let acquire_2 = latch_mgr.acquire(shard_id, &user_key);
            tokio::pin!(acquire_2);
            assert!(futures::poll!(&mut acquire_2).is_pending());
            drop(acquire_1);
            drop(acquire_2.await.unwrap());
            assert!(ROW_LATCH.wait.get_sample_count() > waits);

            // case 3: transfer latch should release latches.
            let _acquire_3 = latch_mgr.acquire(shard_id, &user_key).await.unwrap();
        }
    }
}

#[cfg(test)]
pub mod local {
    use std::collections::{HashMap, VecDeque};
    use std::sync::{Arc, Mutex};

    use futures::channel::oneshot;
    use sekas_api::server::v1::{ShardKey, TxnIntent, TxnState, Value};

    use crate::replica::eval::LatchManager;

    #[derive(Default)]
    struct LatchBlock {
        hold: bool,
        shard_key: ShardKey,
        latch_waiters: VecDeque<oneshot::Sender<LocalLatchGuard>>,
        intent_waiters: VecDeque<oneshot::Sender<(TxnState, u64)>>,
    }

    /// A local latch manager.
    #[derive(Default, Clone)]
    pub struct LocalLatchManager {
        #[allow(clippy::type_complexity)]
        latches: Arc<Mutex<HashMap<ShardKey, LatchBlock>>>,
    }

    /// A guard of local latch.
    pub struct LocalLatchGuard {
        hold: bool,
        shard_key: ShardKey,
        latch_mgr: LocalLatchManager,
    }

    impl LocalLatchManager {
        fn release(&self, shard_key: &ShardKey) {
            let mut latches = self.latches.lock().unwrap();
            if let Some(latch_block) = latches.get_mut(shard_key)
                && self.transfer_latch_guard(latch_block)
            {
                latches.remove(shard_key);
            }
        }

        fn transfer_latch_guard(&self, latch_block: &mut LatchBlock) -> bool {
            let mut guard = LocalLatchGuard {
                hold: true,
                shard_key: latch_block.shard_key.clone(),
                latch_mgr: self.clone(),
            };
            while let Some(sender) = latch_block.latch_waiters.pop_front() {
                guard = match sender.send(guard) {
                    Ok(()) => {
                        // The guard will wakes up the remaining waiters even the receiver is
                        // canceled.
                        latch_block.hold = true;
                        return false;
                    }
                    Err(guard) => guard,
                };
            }

            guard.hold = false;
            latch_block.hold = false;

            // No more waiters, remove entry from map.
            latch_block.intent_waiters.is_empty()
        }
    }

    impl super::LatchManager for LocalLatchManager {
        type Guard = LocalLatchGuard;

        async fn resolve_txn(
            &self,
            _term: u64,
            _shard_id: u64,
            _user_key: &[u8],
            _start_version: u64,
            _intent_version: u64,
        ) -> crate::Result<Option<Value>> {
            todo!()
        }

        async fn acquire(&self, shard_id: u64, user_key: &[u8]) -> crate::Result<Self::Guard> {
            let shard_key = ShardKey { shard_id, user_key: user_key.to_owned() };
            let receiver = {
                let mut latches = self.latches.lock().unwrap();
                let latch_block = latches.entry(shard_key.clone()).or_insert_with(|| LatchBlock {
                    shard_key: shard_key.clone(),
                    ..Default::default()
                });
                if !latch_block.hold {
                    latch_block.hold = true;
                    return Ok(LocalLatchGuard { hold: true, shard_key, latch_mgr: self.clone() });
                }
                let (sender, receiver) = oneshot::channel();
                latch_block.latch_waiters.push_back(sender);
                receiver
            };
            Ok(receiver.await.unwrap())
        }
    }

    impl super::LatchGuard for LocalLatchGuard {
        async fn resolve_txn(
            &mut self,
            _term: u64,
            txn_intent: TxnIntent,
        ) -> crate::Result<Option<Value>> {
            let (sender, receiver) = oneshot::channel();
            {
                let mut latches = self.latch_mgr.latches.lock().unwrap();
                let latch_block = latches.entry(self.shard_key.clone()).or_insert_with(|| {
                    LatchBlock { shard_key: self.shard_key.clone(), ..Default::default() }
                });
                latch_block.intent_waiters.push_back(sender);
                self.latch_mgr.transfer_latch_guard(latch_block);
            }

            let (txn_state, commit_version) = receiver.await.unwrap();
            *self =
                self.latch_mgr.acquire(self.shard_key.shard_id, &self.shard_key.user_key).await?;
            match txn_state {
                TxnState::Aborted => Ok(None),
                TxnState::Committed => {
                    if txn_intent.is_delete {
                        Ok(Some(Value::tombstone(commit_version)))
                    } else {
                        Ok(Some(Value { content: txn_intent.value, version: commit_version }))
                    }
                }
                _ => unreachable!(),
            }
        }

        fn signal_all(
            &self,
            _intent_version: u64,
            txn_state: TxnState,
            commit_version: Option<u64>,
        ) {
            let mut latches = self.latch_mgr.latches.lock().unwrap();
            if let Some(latch_block) = latches.get_mut(&self.shard_key) {
                while let Some(sender) = latch_block.intent_waiters.pop_front() {
                    let _ = sender.send((txn_state, commit_version.unwrap_or_default()));
                }
            }
        }
    }

    impl Drop for LocalLatchGuard {
        fn drop(&mut self) {
            if self.hold {
                self.latch_mgr.release(&self.shard_key);
            }
        }
    }
}
