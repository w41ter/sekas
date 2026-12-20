// Copyright 2026-present The Sekas Authors.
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

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use sekas_api::server::v1::{ReplicaDesc, ShardKey};
use sekas_client::trace::{TraceFutureExt, span_name};
use sekas_runtime::sync::Notify;

use crate::error::BusyReason;
use crate::replica::metrics::{WriteMetrics, WriteStage};
use crate::serverpb::v1::EntryId;
use crate::{Error, Result};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PendingMutation {
    pub shard_key: ShardKey,
    pub version: u64,
    pub kind: PendingMutationKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum PendingMutationKind {
    Put(Vec<u8>),
    Tombstone,
    Delete,
}

#[derive(Clone, Debug)]
pub(super) struct PendingMutationEntry {
    pub mutation: PendingMutation,
    pub watcher: ProposalWatcher,
}

#[derive(Clone, Debug, Default)]
pub(super) struct CommitFence {
    latest: Option<ProposalWatcher>,
}

#[derive(Clone, Debug)]
pub(super) enum ProposalOutcome {
    Applied,
    NotLeader(u64, u64, Option<ReplicaDesc>),
    GroupNotReady(u64),
    ServiceIsBusy(BusyReason),
    Canceled,
    Failed(Arc<Error>),
}

#[derive(Clone, Debug)]
pub(super) struct ProposalWatcher {
    pub entry: EntryId,
    core: Arc<ProposalWatcherCore>,
}

#[derive(Debug)]
struct ProposalWatcherCore {
    outcome: Mutex<Option<ProposalOutcome>>,
    notify: Notify,
}

#[derive(Clone, Default)]
pub(super) struct PendingMutationOverlay {
    inner: Arc<Mutex<PendingMutationOverlayInner>>,
}

#[derive(Default)]
struct PendingMutationOverlayInner {
    // The outer map is keyed by shard/user key. The inner map is keyed by MVCC
    // version, which keeps intent (u64::MAX) and newer versions last. The
    // value stack preserves proposal order for multiple pending mutations at
    // the same MVCC version.
    entries: HashMap<ShardKey, BTreeMap<u64, Vec<PendingMutationEntry>>>,
}

impl PendingMutation {
    pub fn put(shard_id: u64, user_key: Vec<u8>, value: Vec<u8>, version: u64) -> Self {
        PendingMutation {
            shard_key: ShardKey { shard_id, user_key },
            version,
            kind: PendingMutationKind::Put(value),
        }
    }

    pub fn tombstone(shard_id: u64, user_key: Vec<u8>, version: u64) -> Self {
        PendingMutation {
            shard_key: ShardKey { shard_id, user_key },
            version,
            kind: PendingMutationKind::Tombstone,
        }
    }

    pub fn delete(shard_id: u64, user_key: Vec<u8>, version: u64) -> Self {
        PendingMutation {
            shard_key: ShardKey { shard_id, user_key },
            version,
            kind: PendingMutationKind::Delete,
        }
    }
}

impl CommitFence {
    pub fn include(&mut self, watcher: &ProposalWatcher) {
        // The write view reads one term of one group. The highest position
        // covers all earlier dependencies when it applies.
        debug_assert!(
            self.latest.as_ref().is_none_or(|latest| latest.entry.term == watcher.entry.term)
        );
        if self.latest.as_ref().is_none_or(|latest| latest.entry.index < watcher.entry.index) {
            self.latest = Some(watcher.clone());
        }
    }

    pub fn is_empty(&self) -> bool {
        self.latest.is_none()
    }

    pub async fn wait(&self) -> Result<()> {
        match &self.latest {
            Some(watcher) => watcher.wait().await,
            None => Ok(()),
        }
    }

    pub async fn wait_for_write(&self, metrics: WriteMetrics) -> Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        let _wait = metrics.timer(WriteStage::CommitFence);
        self.wait().in_trace(span_name::REPLICA_WAIT_COMMIT_FENCE).await
    }
}

impl ProposalWatcher {
    pub fn new(entry: EntryId) -> Self {
        ProposalWatcher {
            entry,
            core: Arc::new(ProposalWatcherCore {
                outcome: Mutex::new(None),
                notify: Notify::new(),
            }),
        }
    }

    pub async fn wait(&self) -> Result<()> {
        loop {
            let notified = self.core.notify.notified();
            if let Some(outcome) = self.core.outcome.lock().unwrap().clone() {
                return outcome.into_result();
            }
            notified.await;
        }
    }

    pub fn complete(&self, outcome: ProposalOutcome) {
        *self.core.outcome.lock().unwrap() = Some(outcome);
        self.core.notify.notify_waiters();
    }

    pub fn complete_result(&self, result: Result<()>) -> Result<()> {
        let outcome = ProposalOutcome::from_result(result);
        self.complete(outcome.clone());
        outcome.into_result()
    }
}

impl ProposalOutcome {
    fn from_result(result: Result<()>) -> Self {
        match result {
            Ok(()) => ProposalOutcome::Applied,
            Err(err) => ProposalOutcome::from_error(err),
        }
    }

    fn from_error(err: Error) -> Self {
        match err {
            Error::NotLeader(group_id, term, leader) => {
                ProposalOutcome::NotLeader(group_id, term, leader)
            }
            Error::GroupNotReady(group_id) => ProposalOutcome::GroupNotReady(group_id),
            Error::ServiceIsBusy(reason) => ProposalOutcome::ServiceIsBusy(reason),
            Error::Canceled => ProposalOutcome::Canceled,
            err => ProposalOutcome::Failed(Arc::new(err)),
        }
    }

    fn into_result(self) -> Result<()> {
        match self {
            ProposalOutcome::Applied => Ok(()),
            ProposalOutcome::NotLeader(group_id, term, leader) => {
                Err(Error::NotLeader(group_id, term, leader))
            }
            ProposalOutcome::GroupNotReady(group_id) => Err(Error::GroupNotReady(group_id)),
            ProposalOutcome::ServiceIsBusy(reason) => Err(Error::ServiceIsBusy(reason)),
            ProposalOutcome::Canceled => Err(Error::Canceled),
            ProposalOutcome::Failed(err) => Err(Error::Shared(err)),
        }
    }
}

impl PendingMutationOverlay {
    pub fn entries(&self, shard_id: u64, user_key: &[u8], term: u64) -> Vec<PendingMutationEntry> {
        let shard_key = ShardKey { shard_id, user_key: user_key.to_vec() };
        let inner = self.inner.lock().unwrap();
        inner
            .entries
            .get(&shard_key)
            .map(|versions| {
                versions
                    .values()
                    .flatten()
                    .filter(|entry| entry.watcher.entry.term == term)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn insert_batch(&self, mutations: &[PendingMutation], watcher: &ProposalWatcher) {
        if mutations.is_empty() {
            return;
        }

        let mut inner = self.inner.lock().unwrap();
        for mutation in mutations {
            inner
                .entries
                .entry(mutation.shard_key.clone())
                .or_default()
                .entry(mutation.version)
                .or_default()
                .push(PendingMutationEntry {
                    mutation: mutation.clone(),
                    watcher: watcher.clone(),
                });
        }
    }

    pub fn remove_batch(&self, mutations: &[PendingMutation], position: EntryId, applied: bool) {
        if mutations.is_empty() {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        for mutation in mutations {
            let Some(versions) = inner.entries.get_mut(&mutation.shard_key) else { continue };
            // Success at this position proves the whole prefix was applied. An older
            // receipt may still be waiting for its caller to run. Drop those entries
            // too, so removing a newer mutation cannot expose an older intent again.
            if applied {
                versions.retain(|_, entries| {
                    entries.retain(|entry| {
                        let entry = entry.watcher.entry;
                        (entry.term, entry.index) > (position.term, position.index)
                    });
                    !entries.is_empty()
                });
            } else if let Some(entries) = versions.get_mut(&mutation.version) {
                entries.retain(|entry| entry.watcher.entry != position);
                if entries.is_empty() {
                    versions.remove(&mutation.version);
                }
            }
            if versions.is_empty() {
                inner.entries.remove(&mutation.shard_key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn watcher(index: u64) -> ProposalWatcher {
        ProposalWatcher::new(EntryId { term: 0, index })
    }

    #[sekas_macro::test]
    async fn commit_fence_waits_for_watcher() {
        let watcher = watcher(1);
        let mut fence = CommitFence::default();
        fence.include(&watcher);
        watcher.complete(ProposalOutcome::Applied);
        fence.wait().await.unwrap();
    }

    #[sekas_macro::test]
    async fn commit_fence_uses_the_last_log_position() {
        let first = watcher(1);
        let last = watcher(2);
        let mut fence = CommitFence::default();
        fence.include(&last);
        fence.include(&first);

        last.complete(ProposalOutcome::Applied);
        assert!(matches!(
            futures::poll!(std::pin::pin!(fence.wait())),
            std::task::Poll::Ready(Ok(()))
        ));
    }

    #[test]
    fn overlay_returns_entries_in_version_order() {
        let overlay = PendingMutationOverlay::default();
        let first = PendingMutation::put(1, b"k".to_vec(), b"v1".to_vec(), 10);
        let second = PendingMutation::put(1, b"k".to_vec(), b"v2".to_vec(), 20);
        overlay.insert_batch(&[first], &watcher(1));
        overlay.insert_batch(&[second.clone()], &watcher(2));

        let entries = overlay.entries(1, b"k", 0);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].mutation.version, 10);
        assert_eq!(entries[1].mutation.version, 20);

        overlay.remove_batch(&[second], watcher(2).entry, false);
        let entries = overlay.entries(1, b"k", 0);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].mutation.version, 10);
    }

    #[test]
    fn overlay_removes_empty_key() {
        let overlay = PendingMutationOverlay::default();
        let mutation = PendingMutation::put(1, b"k".to_vec(), b"v".to_vec(), 10);
        overlay.insert_batch(std::slice::from_ref(&mutation), &watcher(1));
        overlay.remove_batch(&[mutation], EntryId { term: 0, index: 1 }, true);
        assert!(overlay.entries(1, b"k", 0).is_empty());
    }

    #[test]
    fn proposal_watcher_is_multi_waiter() {
        let watcher = watcher(1);
        let _left = watcher.clone();
        let _right = watcher.clone();
        watcher.complete(ProposalOutcome::Applied);
    }

    #[sekas_macro::test]
    async fn commit_fence_preserves_typed_failure() {
        let watcher = watcher(1);
        let mut fence = CommitFence::default();
        fence.include(&watcher);
        watcher.complete_result(Err(Error::GroupNotReady(7))).unwrap_err();

        assert!(matches!(fence.wait().await, Err(Error::GroupNotReady(7))));
    }

    #[sekas_macro::test]
    async fn commit_fence_preserves_shared_failure_detail() {
        let watcher = watcher(1);
        let mut fence = CommitFence::default();
        fence.include(&watcher);
        watcher.complete_result(Err(Error::InvalidData("proposal failed".into()))).unwrap_err();

        let err = fence.wait().await.unwrap_err();
        assert_eq!(err.to_string(), "invalid proposal failed data");
    }

    #[test]
    fn overlay_remove_batch_clears_writes() {
        let overlay = PendingMutationOverlay::default();
        let mutation = PendingMutation::put(1, b"k".to_vec(), b"v".to_vec(), 10);
        let watcher = watcher(1);
        overlay.insert_batch(std::slice::from_ref(&mutation), &watcher);

        overlay.remove_batch(&[mutation], EntryId { term: 0, index: 1 }, true);
        assert!(overlay.entries(1, b"k", 0).is_empty());
    }

    #[test]
    fn overlay_preserves_same_version_order() {
        let overlay = PendingMutationOverlay::default();
        let put = PendingMutation::put(1, b"k".to_vec(), b"v".to_vec(), 10);
        let delete = PendingMutation::delete(1, b"k".to_vec(), 10);
        overlay.insert_batch(&[put.clone(), delete.clone()], &watcher(1));

        let entries = overlay.entries(1, b"k", 0);
        assert_eq!(entries[0].mutation, put);
        assert_eq!(entries[1].mutation, delete);
    }

    #[test]
    fn newer_apply_receipt_removes_older_entries_for_the_same_key() {
        let overlay = PendingMutationOverlay::default();
        let earlier = PendingMutation::put(1, b"k".to_vec(), b"intent".to_vec(), 100);
        let later = PendingMutation::delete(1, b"k".to_vec(), 100);
        let first = watcher(1);
        let last = watcher(2);
        overlay.insert_batch(&[earlier], &first);
        overlay.insert_batch(std::slice::from_ref(&later), &last);

        assert!(overlay.entries(1, b"k", 1).is_empty());
        overlay.remove_batch(&[later], last.entry, true);
        assert!(overlay.entries(1, b"k", 0).is_empty());
    }
}
