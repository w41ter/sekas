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

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::ops::RangeBounds;
#[cfg(test)]
use std::sync::Arc;

use log::{debug, error, info};
use prost::Message;
use raft::GetEntriesContext;
use raft::prelude::*;
use raft_engine::{Command, Engine, LogBatch, MessageExt};
use sekas_api::server::v1::*;

use super::RaftConfig;
use super::io::LogWriter;
use super::metrics::ENTRY_CACHE_BYTES;
use super::snap::{RecycleSnapMode, SnapManager};
use crate::serverpb::v1::{ApplyState, EntryId, EvalResult, RaftLocalState};
use crate::{Error, Result};

const FORCED_SNAPSHOT_BOOTSTRAP_INDEX: u64 = 5;

#[derive(Clone)]
pub struct MessageExtTyped;

impl MessageExt for MessageExtTyped {
    type Entry = Entry;

    fn index(e: &Entry) -> u64 {
        e.index
    }
}

/// `EntryCache` is used to make up for the design of raft-rs. All logs that
/// have not been applied are stored in `EntryCache`. Therefore, it can be
/// guaranteed that in addition to replicate entries, other operations in
/// raft-rs that need to read entries and their attributes directly should hit
/// the EntryCache directly, and do not need to be read from disk.
struct EntryCache {
    entries: VecDeque<Entry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SnapshotCreation {
    Idle,
    Requested(u64),
    Creating,
}

// Raft needs term lookups even in synchronous paths. Applied entries can
// leave the entry cache, so retain one index per term for the on-disk prefix.
#[derive(Default)]
struct LogTerms(VecDeque<EntryId>);

impl LogTerms {
    fn recover(engine: &Engine, replica_id: u64, first: u64, mut end: u64) -> Result<Self> {
        let mut terms = VecDeque::new();
        if first > end {
            return Ok(Self(terms));
        }
        let first_term = Self::read_term(engine, replica_id, first)?;
        while end > first {
            let term = Self::read_term(engine, replica_id, end)?;
            if term == first_term {
                break;
            }
            // Terms are nondecreasing. Locate the start of this term without
            // reading every entry of a long retained log on startup.
            let (mut low, mut high) = (first + 1, end);
            while low < high {
                let mid = low + (high - low) / 2;
                if Self::read_term(engine, replica_id, mid)? < term {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            terms.push_front(EntryId { index: low, term });
            end = low - 1;
        }
        terms.push_front(EntryId { index: first, term: first_term });
        Ok(Self(terms))
    }

    fn read_term(engine: &Engine, replica_id: u64, index: u64) -> Result<u64> {
        engine.get_entry::<MessageExtTyped>(replica_id, index)?.map(|entry| entry.term).ok_or_else(
            || Error::InvalidData(format!("missing replica {replica_id} log entry {index}")),
        )
    }

    fn record(&mut self, entry: &Entry) {
        if self.0.back().is_none_or(|start| start.term != entry.term) {
            self.0.push_back(EntryId::from(entry));
        }
    }

    fn term(&self, index: u64) -> Option<u64> {
        let end = self.0.partition_point(|start| start.index <= index);
        end.checked_sub(1).map(|i| self.0[i].term)
    }

    fn compact(&mut self, first: u64, first_cached: Option<u64>) {
        if first_cached.is_some_and(|cached| first >= cached) {
            self.0.clear();
        } else {
            let end = self.0.partition_point(|start| start.index <= first);
            self.0.drain(..end.saturating_sub(1));
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct LogFetch {
    pub context: GetEntriesContext,
    replica_id: u64,
    log_generation: u64,
    low: u64,
    high: u64,
    max_bytes: usize,
}

impl LogFetch {
    pub fn read(self, engine: &Engine) -> Result<Vec<Entry>> {
        let mut entries = Vec::new();
        engine.fetch_entries_to::<MessageExtTyped>(
            self.replica_id,
            self.low,
            self.high,
            Some(self.max_bytes),
            &mut entries,
        )?;
        if entries.first().is_none_or(|entry| entry.index != self.low) {
            return Err(Error::InvalidData(format!(
                "missing replica {} log entries from {}",
                self.replica_id, self.low,
            )));
        }
        Ok(entries)
    }
}

#[derive(Clone, Copy)]
enum LogFetchState {
    Idle,
    Requested(LogFetch),
    Fetching,
}

const LOG_PAGE_MAX_ENTRIES: u64 = 4096;
const LOG_PAGE_MAX_BYTES: usize = 4 * 1024 * 1024;

/// The implementation of [`raft::Storage`].
pub struct Storage {
    replica_id: u64,

    first_index: u64,
    last_index: u64,
    applied_index: u64,
    cache: EntryCache,
    disk_terms: LogTerms,
    disk_page: EntryCache,
    log_generation: u64,
    fetch: Cell<LogFetchState>,
    local_state: RaftLocalState,
    hard_state: HardState,
    initial_conf_state: RefCell<Option<ConfState>>,

    snapshot_creation: Cell<SnapshotCreation>,
    snap_mgr: SnapManager,
}

impl Storage {
    pub(super) fn snapshot_manager(&self) -> &SnapManager {
        &self.snap_mgr
    }

    pub(super) fn request_manual_snapshot(&mut self) -> Result<()> {
        if !matches!(self.snapshot_creation.get(), SnapshotCreation::Idle) {
            return Err(Error::InvalidArgument("snapshot creation is already in progress".into()));
        }
        if self.applied_index == 0 {
            return Err(Error::InvalidArgument("replica has no applied state to snapshot".into()));
        }
        self.snapshot_creation.set(SnapshotCreation::Requested(self.applied_index));
        Ok(())
    }

    pub(super) fn take_snapshot_create_request(&mut self) -> Option<u64> {
        let SnapshotCreation::Requested(min_index) = self.snapshot_creation.get() else {
            return None;
        };
        self.snapshot_creation.set(SnapshotCreation::Creating);
        Some(min_index.max(self.truncated_index()))
    }

    pub(super) fn snapshot_creation_finished(&mut self) {
        debug_assert_eq!(self.snapshot_creation.get(), SnapshotCreation::Creating);
        self.snapshot_creation.set(SnapshotCreation::Idle);
    }

    pub(super) fn recover(
        cfg: &RaftConfig,
        replica_id: u64,
        flushed: ApplyState,
        conf_state: ConfState,
        engine: &Engine,
        snap_mgr: SnapManager,
    ) -> Result<(Self, Option<LogBatch>)> {
        let mut hard_state = engine
            .get_message::<HardState>(replica_id, keys::HARD_STATE_KEY)?
            .expect("hard state must be initialized");
        let mut local_state = engine
            .get_message::<RaftLocalState>(replica_id, keys::LOCAL_STATE_KEY)?
            .expect("raft local state must be initialized");

        let mut first_index = engine.first_index(replica_id).unwrap_or(1);
        let mut last_index = engine.last_index(replica_id).unwrap_or(0);
        if let Some(truncated) = local_state.last_truncated {
            if first_index <= last_index {
                if truncated.index + 1 != first_index {
                    panic!(
                        "some log entries are missing, truncated state {truncated:?}, engine range [{}, {})",
                        first_index,
                        last_index + 1
                    );
                }
            } else {
                // update empty range.
                first_index = truncated.index + 1;
                last_index = truncated.index;
            }
        }

        let truncated = local_state.last_truncated.unwrap_or_default();
        let applied_index = flushed.index;
        // Tests can reserve a skipped log prefix when bootstrapping a new group.
        let flushed = if cfg.testing_knobs.force_new_peer_receiving_snapshot
            && applied_index == 0
            && truncated == (EntryId { index: FORCED_SNAPSHOT_BOOTSTRAP_INDEX, term: 0 })
        {
            truncated
        } else {
            flushed
        };
        if flushed.index < truncated.index {
            return Err(Error::InvalidData(format!(
                "replica {replica_id} flushed index {} precedes log boundary {}",
                flushed.index, truncated.index
            )));
        }
        let log_term = if flushed.index == truncated.index {
            Some(truncated.term)
        } else if flushed.index <= last_index {
            engine.get_entry::<MessageExtTyped>(replica_id, flushed.index)?.map(|entry| entry.term)
        } else {
            None
        };
        let mut repair = None;
        if log_term != Some(flushed.term) {
            if hard_state.commit > flushed.index
                || (hard_state.commit == flushed.index && log_term.is_some())
            {
                return Err(Error::InvalidData(format!(
                    "replica {replica_id} flushed state {flushed:?} conflicts with committed log"
                )));
            }
            // The state machine published its snapshot before Raft persisted the restore.
            hard_state.commit = flushed.index;
            let mut batch = LogBatch::default();
            local_state =
                Self::write_snapshot_boundary(replica_id, &mut batch, flushed, &hard_state)?;
            repair = Some(batch);
            first_index = flushed.index + 1;
            last_index = flushed.index;
        } else if hard_state.commit < flushed.index {
            // A matching suffix can be retained. Never replay the flushed prefix.
            hard_state.commit = flushed.index;
            let mut batch = LogBatch::default();
            batch.put_message(replica_id, keys::HARD_STATE_KEY.to_owned(), &hard_state)?;
            repair = Some(batch);
        }

        let cache = if flushed.index < last_index {
            // There exists some entries haven't been applied.
            let applied_index = flushed.index;

            assert!(
                first_index <= applied_index + 1,
                "there are some missing entries, applied index {applied_index}, entries [{first_index}, {})",
                last_index + 1
            );

            debug!(
                "replica {replica_id} fetch uncommitted entries in range [{}, {})",
                applied_index + 1,
                last_index + 1
            );
            let mut entries = vec![];
            engine.fetch_entries_to::<MessageExtTyped>(
                replica_id,
                applied_index + 1,
                last_index + 1,
                None,
                &mut entries,
            )?;
            EntryCache::with_entries(entries)
        } else {
            EntryCache::new()
        };

        debug!(
            "replica {replica_id} open storage with applied index {applied_index}, log range [{}, {}), local state {local_state:?}",
            first_index,
            last_index + 1,
        );

        let disk_terms =
            LogTerms::recover(engine, replica_id, first_index, flushed.index.min(last_index))?;
        Ok((
            Storage {
                replica_id,
                first_index,
                last_index,
                applied_index,
                cache,
                disk_terms,
                disk_page: EntryCache::new(),
                log_generation: 0,
                fetch: Cell::new(LogFetchState::Idle),
                hard_state,
                initial_conf_state: RefCell::new(Some(conf_state)),
                local_state,
                snap_mgr,
                snapshot_creation: Cell::new(SnapshotCreation::Idle),
            },
            repair,
        ))
    }

    #[cfg(test)]
    pub(super) async fn open(
        cfg: &RaftConfig,
        replica_id: u64,
        flushed: ApplyState,
        conf_state: ConfState,
        engine: Arc<Engine>,
        snap_mgr: SnapManager,
    ) -> Result<Self> {
        let (storage, repair) =
            Self::recover(cfg, replica_id, flushed, conf_state, &engine, snap_mgr)?;
        if let Some(mut repair) = repair {
            engine.write(&mut repair, true)?;
        }
        Ok(storage)
    }

    pub(super) fn take_log_fetch(&self) -> Option<LogFetch> {
        let LogFetchState::Requested(fetch) = self.fetch.get() else { return None };
        self.fetch.set(LogFetchState::Fetching);
        Some(fetch)
    }

    pub(super) fn complete_log_fetch(
        &mut self,
        fetch: LogFetch,
        result: Result<Vec<Entry>>,
    ) -> Result<bool> {
        debug_assert!(matches!(self.fetch.get(), LogFetchState::Fetching));
        self.fetch.set(LogFetchState::Idle);
        if fetch.log_generation != self.log_generation {
            return Ok(false);
        }
        if fetch.low >= self.first_index {
            self.disk_page = EntryCache::with_entries(result?);
        }
        // If compaction overtook this fetch, let Raft retry or send a snapshot.
        Ok(true)
    }

    /// Update the in-memory log and return the batch and its sync flag.
    pub(super) fn append(
        &mut self,
        entries: &[Entry],
        hard_state: Option<&HardState>,
    ) -> (LogBatch, bool) {
        let mut batch = LogBatch::default();
        if let Some(last) = entries.last() {
            batch.add_entries::<MessageExtTyped>(self.replica_id, entries).unwrap();
            self.cache.append(entries);
            self.last_index = last.index;
        }

        let mut sync = false;
        if let Some(hs) = hard_state {
            sync = self.hard_state.term != hs.term || self.hard_state.vote != hs.vote;
            batch.put_message(self.replica_id, keys::HARD_STATE_KEY.to_owned(), hs).unwrap();
            self.hard_state = hs.clone();
        }

        (batch, sync)
    }

    pub(super) fn restore_snapshot(
        &mut self,
        boundary: EntryId,
        hard_state: HardState,
    ) -> Result<LogBatch> {
        let mut batch = LogBatch::default();
        self.local_state =
            Self::write_snapshot_boundary(self.replica_id, &mut batch, boundary, &hard_state)?;
        self.hard_state = hard_state;
        self.cache = EntryCache::new();
        self.disk_terms = LogTerms::default();
        self.disk_page = EntryCache::new();
        self.log_generation += 1;
        if matches!(self.fetch.get(), LogFetchState::Requested(_)) {
            self.fetch.set(LogFetchState::Idle);
        }
        self.first_index = boundary.index + 1;
        self.last_index = boundary.index;
        Ok(batch)
    }

    fn write_snapshot_boundary(
        replica_id: u64,
        batch: &mut LogBatch,
        boundary: EntryId,
        hard_state: &HardState,
    ) -> Result<RaftLocalState> {
        assert_eq!(hard_state.commit, boundary.index);
        let local_state = RaftLocalState { replica_id, last_truncated: Some(boundary) };
        batch.add_command(replica_id, Command::Clean);
        batch.put_message(replica_id, keys::LOCAL_STATE_KEY.to_owned(), &local_state)?;
        batch.put_message(replica_id, keys::HARD_STATE_KEY.to_owned(), hard_state)?;
        Ok(local_state)
    }

    #[inline]
    pub fn post_apply(&mut self, applied_index: u64) {
        self.applied_index = applied_index;
        if let Some(cache_low) = self.cache.first_index() {
            let drain = (applied_index.saturating_sub(cache_low) / 2) as usize;
            for entry in self.cache.entries.iter().take(drain) {
                if entry.index >= self.first_index {
                    self.disk_terms.record(entry);
                }
            }
            self.cache.drain(..drain);
        }
    }

    pub(super) async fn compact_log(
        &mut self,
        retain_from: u64,
        flushed: ApplyState,
        writer: &mut LogWriter,
    ) -> Result<()> {
        let boundary = self.truncated_index();
        // Retain the flushed entry and every newer entry. On restart the
        // state machine can only recover through the durable apply index.
        let retain_from = retain_from.min(flushed.index);
        if retain_from > self.first_index {
            let batch = self.compact_to(retain_from);
            writer.write(batch, false).await?;
        }
        self.snap_mgr.recycle_snapshots(
            self.replica_id,
            RecycleSnapMode::RequiredIndex(retain_from.saturating_sub(1).max(boundary)),
        );
        Ok(())
    }

    #[inline]
    fn compact_to(&mut self, to: u64) -> LogBatch {
        use raft::Storage;

        debug_assert!(to > self.first_index);
        self.first_index = to;

        // `term()` allowed range is `[first_index-1, last_index]`.
        let truncated_index = to.checked_sub(1).unwrap();
        let term = self.term(truncated_index).unwrap();
        let local_state = RaftLocalState {
            replica_id: self.replica_id,
            last_truncated: Some(EntryId { index: truncated_index, term }),
        };

        let mut lb = LogBatch::default();
        // The semantics of `Command::Compact` is removing all entries with index
        // smaller than `index`.
        lb.add_command(self.replica_id, Command::Compact { index: to });
        lb.put_message(self.replica_id, keys::LOCAL_STATE_KEY.to_owned(), &local_state).unwrap();

        // Since the commit field of HardState is lazily updated, it must also be
        // consistent with the log range.
        if truncated_index > self.hard_state.commit {
            self.hard_state.commit = truncated_index;
            lb.put_message(self.replica_id, keys::HARD_STATE_KEY.to_owned(), &self.hard_state)
                .unwrap();
        }

        self.local_state = local_state;
        self.disk_terms.compact(to, self.cache.first_index());
        lb
    }

    #[inline]
    fn last_truncated_entry_id(&self) -> EntryId {
        self.local_state.last_truncated.unwrap_or_default()
    }

    #[inline]
    pub fn truncated_index(&self) -> u64 {
        self.last_truncated_entry_id().index
    }

    #[inline]
    pub fn truncated_term(&self) -> u64 {
        self.last_truncated_entry_id().term
    }

    #[cfg(test)]
    pub fn range(&self) -> std::ops::Range<u64> {
        self.first_index..(self.last_index + 1)
    }

    fn check_range(&self, low: u64, high: u64) -> raft::Result<()> {
        if low > high {
            panic!("low {} is greater than high {}", low, high);
        } else if high > self.last_index + 1 {
            panic!("entries high {} is out of bound, last index {}", high, self.last_index);
        } else if low <= self.truncated_index() {
            Err(raft::Error::Store(raft::StorageError::Compacted))
        } else {
            Ok(())
        }
    }
}

impl raft::Storage for Storage {
    fn initial_state(&self) -> raft::Result<RaftState> {
        let conf_state = match self.initial_conf_state.borrow_mut().take() {
            Some(cs) => cs,
            None => panic!("invoke initial state multiple times"),
        };
        Ok(RaftState { hard_state: self.hard_state.clone(), conf_state })
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        self.check_range(low, high)?;
        if low == high {
            return Ok(Vec::new());
        }

        let max_size = max_size.into().unwrap_or(u64::MAX) as usize;
        let cache_low = self.cache.first_index().unwrap_or(self.last_index + 1);
        let mut entries = Vec::new();
        let mut remaining = max_size;
        if low < cache_low {
            let disk_end = cache_low.min(high);
            if let Some(page_low) = self.disk_page.first_index()
                && (page_low..page_low + self.disk_page.entries.len() as u64).contains(&low)
            {
                let page_end = page_low + self.disk_page.entries.len() as u64;
                let fetched = self.disk_page.fetch_entries_to(
                    low,
                    disk_end.min(page_end),
                    max_size,
                    &mut entries,
                );
                remaining = remaining.saturating_sub(fetched);
                if entries.len() < (disk_end - low) as usize {
                    return Ok(entries);
                }
            } else {
                // Ready generation and election checks only need unapplied entries,
                // which are always available in the live cache.
                if !context.can_async() {
                    error!(
                        "replica {} requested uncached entries [{low}, {high}) synchronously",
                        self.replica_id
                    );
                    return Err(raft::Error::Store(raft::StorageError::Unavailable));
                }
                if matches!(self.fetch.get(), LogFetchState::Idle) {
                    self.fetch.set(LogFetchState::Requested(LogFetch {
                        context,
                        replica_id: self.replica_id,
                        log_generation: self.log_generation,
                        low,
                        high: disk_end.min(low.saturating_add(LOG_PAGE_MAX_ENTRIES)),
                        max_bytes: max_size.min(LOG_PAGE_MAX_BYTES),
                    }));
                }
                return Err(raft::Error::Store(raft::StorageError::LogTemporarilyUnavailable));
            }
        }

        if cache_low < high {
            self.cache.fetch_entries_to(low.max(cache_low), high, remaining, &mut entries);
        }
        Ok(entries)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        if idx == self.truncated_index() {
            return Ok(self.truncated_term());
        }
        self.check_range(idx, idx + 1)?;
        self.cache
            .entry(idx)
            .map(|entry| entry.term)
            .or_else(|| self.disk_terms.term(idx))
            .ok_or(raft::Error::Store(raft::StorageError::Unavailable))
    }

    #[inline]
    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.first_index)
    }

    #[inline]
    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.last_index)
    }

    fn snapshot(&self, request_index: u64, _to: u64) -> raft::Result<Snapshot> {
        // The first entry after the snapshot must still be available in the log.
        let min_snapshot_index = request_index.max(self.truncated_index());
        match self.snapshot_creation.get() {
            SnapshotCreation::Idle if min_snapshot_index <= self.applied_index => {
                if let Some(snap_info) = self.snap_mgr.latest_snap(self.replica_id) {
                    let snap_meta = &snap_info.meta;
                    let apply_state = snap_meta.apply_state.unwrap();
                    if (min_snapshot_index..=self.applied_index).contains(&apply_state.index) {
                        return snap_info.to_raft_snapshot().map_err(|err| {
                            raft::Error::Store(raft::StorageError::Other(Box::new(err)))
                        });
                    }
                }
                self.snapshot_creation.set(SnapshotCreation::Requested(min_snapshot_index));
            }
            SnapshotCreation::Requested(min_index) if min_snapshot_index <= self.applied_index => {
                self.snapshot_creation
                    .set(SnapshotCreation::Requested(min_index.max(min_snapshot_index)));
            }
            _ => {}
        }

        Err(raft::Error::Store(raft::StorageError::SnapshotTemporarilyUnavailable))
    }
}

impl EntryCache {
    fn new() -> Self {
        EntryCache { entries: VecDeque::default() }
    }

    fn with_entries(entries: Vec<Entry>) -> Self {
        ENTRY_CACHE_BYTES.add(entries.iter().map(Self::entry_bytes).sum());
        EntryCache { entries: entries.into() }
    }

    fn entry_bytes(entry: &Entry) -> i64 {
        (std::mem::size_of::<Entry>() + entry.data.len() + entry.context.len()) as i64
    }

    fn drain(&mut self, range: impl RangeBounds<usize>) {
        ENTRY_CACHE_BYTES
            .sub(self.entries.drain(range).map(|entry| Self::entry_bytes(&entry)).sum());
    }

    fn first_index(&self) -> Option<u64> {
        self.entries.front().map(|e| e.index)
    }

    fn entry(&self, index: u64) -> Option<&Entry> {
        let first_index = self.entries.front()?.index;
        if index >= first_index { self.entries.get((index - first_index) as usize) } else { None }
    }

    fn fetch_entries_to(
        &self,
        begin: u64,
        end: u64,
        max_size: usize,
        entries: &mut Vec<Entry>,
    ) -> usize {
        if begin >= end {
            return 0;
        }
        let first = self.first_index().expect("read from nonempty log cache");
        let start = (begin - first) as usize;
        let limit = (end - begin) as usize;
        let mut fetched = 0;
        for entry in self.entries.iter().skip(start).take(limit) {
            let size = entry.encoded_len();
            if !entries.is_empty() && size > max_size.saturating_sub(fetched) {
                break;
            }
            entries.push(entry.clone());
            fetched = fetched.saturating_add(size);
        }
        fetched
    }

    pub fn append(&mut self, entries: &[Entry]) {
        if entries.is_empty() {
            return;
        }

        if let Some(cache_last_index) = self.entries.back().map(|e| e.get_index()) {
            let first_index = entries[0].get_index();
            if cache_last_index >= first_index {
                let cache_len = self.entries.len();
                let truncate_to = cache_len
                    .checked_sub((cache_last_index - first_index + 1) as usize)
                    .unwrap_or_default();
                self.drain(truncate_to..);
            } else if cache_last_index + 1 < first_index {
                panic!(
                    "EntryCache::append unexpected hole: {} < {}",
                    cache_last_index, first_index
                );
            }
        }

        self.entries.extend(entries.iter().cloned());
        ENTRY_CACHE_BYTES.add(entries.iter().map(Self::entry_bytes).sum());
    }
}

impl Drop for EntryCache {
    fn drop(&mut self) {
        ENTRY_CACHE_BYTES.sub(self.entries.iter().map(Self::entry_bytes).sum());
    }
}

/// Write raft initial states into log engine.  All previous data of this raft
/// will be clean first.
///
/// `voters` and `initial_eval_results` will be committed to raft as committed
/// data. These logs are applied when raft is restarted.
#[allow(clippy::field_reassign_with_default)]
pub fn write_initial_state(
    cfg: &RaftConfig,
    engine: &Engine,
    replica_id: u64,
    mut replicas: Vec<ReplicaDesc>,
    initial_eval_results: Vec<EvalResult>,
) -> Result<()> {
    let mut initial_entries = vec![];
    let mut initial_index = 0;
    if cfg.testing_knobs.force_new_peer_receiving_snapshot
        && !(replicas.is_empty() && initial_eval_results.is_empty())
    {
        initial_index = FORCED_SNAPSHOT_BOOTSTRAP_INDEX;
    }

    let mut last_index: u64 = initial_index;
    if !replicas.is_empty() {
        let is_learner = |r: &ReplicaDesc| r.role == ReplicaRole::Learner as i32;
        replicas.sort_unstable_by_key(|r| (is_learner(r), r.id));
        if is_learner(&replicas[0]) {
            return Err(crate::Error::InvalidArgument(
                "initial Raft membership requires a voter".into(),
            ));
        }

        // Bootstrap with a voter before adding any learners.
        for replica in replicas {
            let replica_id = replica.id;
            let node_id = replica.node_id;
            last_index += 1;
            let change_replicas = ChangeReplicas {
                changes: vec![ChangeReplica {
                    change_type: if is_learner(&replica) {
                        ChangeReplicaType::AddLearner.into()
                    } else {
                        ChangeReplicaType::Add.into()
                    },
                    replica_id,
                    node_id,
                }],
            };
            let conf_change = super::encode_to_conf_change(change_replicas);
            let mut e = Entry::default();
            e.index = last_index;
            e.term = 1;
            e.set_entry_type(EntryType::EntryConfChangeV2);
            e.data = conf_change.encode_to_vec();
            e.context = vec![];
            initial_entries.push(e);
        }
    }

    if !initial_eval_results.is_empty() {
        for eval_result in initial_eval_results {
            last_index += 1;
            let mut ent = Entry::default();
            ent.index = last_index;
            ent.term = 1;
            ent.data = eval_result.encode_to_vec();
            ent.context = vec![];
            initial_entries.push(ent);
        }
    }

    let mut hard_state = HardState::default();
    let local_state = RaftLocalState {
        replica_id,
        last_truncated: Some(EntryId { index: initial_index, term: 0 }),
    };
    if !initial_entries.is_empty() {
        // Due to the limitations of the raft-rs implementation, 0 cannot be used here
        // as the term of initial entries. Therefore, it is necessary to set the
        // `vote` and `term` in the HardState to a value that ensures that the
        // current term will not elect a new leader.
        hard_state.commit = last_index;
        hard_state.vote = replica_id;
        hard_state.term = 1;
    }

    let mut batch = LogBatch::default();
    batch.add_command(replica_id, Command::Clean);
    batch.add_entries::<MessageExtTyped>(replica_id, &initial_entries).unwrap();
    batch.put_message(replica_id, keys::HARD_STATE_KEY.to_owned(), &hard_state).unwrap();
    batch.put_message(replica_id, keys::LOCAL_STATE_KEY.to_owned(), &local_state).unwrap();

    debug!("write initial state of {replica_id}, total {} initial entries", initial_entries.len());

    engine.write(&mut batch, true)?;
    Ok(())
}

pub fn destory(engine: &Engine, replica_id: u64) -> Result<()> {
    let mut batch = LogBatch::default();
    batch.add_command(replica_id, Command::Clean);
    engine.write(&mut batch, true)?;

    info!("destory storage state of {replica_id} success");

    Ok(())
}

pub mod keys {
    pub const HARD_STATE_KEY: &[u8] = b"hard_state";
    pub const LOCAL_STATE_KEY: &[u8] = b"local_state";
}

#[cfg(test)]
mod tests {

    use log::info;
    use raft_engine::Config;
    use sekas_rock::fn_name;

    use super::*;
    use crate::serverpb::v1::{AddShard, SyncOp};
    use crate::testutil::TempDir;

    #[sekas_macro::test]
    async fn startup_restores_raft_after_active_cf_was_published() {
        use crate::engine::{Engines, GroupEngine, WriteBatch, WriteStates};
        use crate::{DbConfig, EngineConfig};

        let dir = TempDir::new(fn_name!()).unwrap();
        let cfg = EngineConfig::default();
        let data = dir.path().join("snapshot/DATA");
        let position = EntryId { index: 42, term: 3 };
        let (old_name, prepared_name, desc) = {
            let engines = Engines::open(dir.path(), &DbConfig::default()).unwrap();
            write_initial_state(&RaftConfig::default(), &engines.log(), 2, vec![], vec![]).unwrap();
            let engine = GroupEngine::create(&cfg, engines.db(), 1, 2).unwrap();
            let old_name = engine.column_family();
            engines.db().set_active_cf(2, &old_name).unwrap();

            let source = GroupEngine::create(&cfg, engines.db(), 1, 3).unwrap();
            let mut desc = source.topology();
            desc.shards.push(ShardDesc { group_id: desc.id, ..ShardDesc::whole(4, 5) });
            source
                .commit(WriteBatch::default(), source.replace_topology(desc.clone()), true)
                .unwrap();
            let mut writes = WriteBatch::default();
            source.put(&mut writes, 4, b"key", b"snapshot data", 0).unwrap();
            source
                .commit(
                    writes,
                    WriteStates { apply_state: Some(position), ..Default::default() },
                    true,
                )
                .unwrap();
            let meta = source.export_snapshot(&data, position.index).unwrap();
            let mut invalid = meta.clone();
            invalid.apply_state = Some(EntryId { index: 41, ..position });
            assert!(matches!(
                crate::replica::fsm::prepare_snapshot(&engine, &data, &invalid),
                Err(Error::SnapshotRejected(_))
            ));
            assert_eq!(engine.column_family(), old_name);
            let prepared = crate::replica::fsm::prepare_snapshot(&engine, &data, &meta).unwrap();
            (old_name, prepared.column_family().to_owned(), desc)
        };

        {
            let engines = Engines::open(dir.path(), &DbConfig::default()).unwrap();
            assert_eq!(engines.db().active_cf(2).unwrap().as_deref(), Some(old_name.as_str()));
            let old = GroupEngine::open(&cfg, engines.db(), 1, 2, old_name).unwrap();
            assert_eq!(old.flushed_apply_state().unwrap().index, 0);

            // A newer-term vote made it to disk while the old leader's snapshot was
            // downloading.
            let mut batch = LogBatch::default();
            let hs = HardState { term: position.term + 1, vote: 3, commit: 0 };
            batch.put_message(2, keys::HARD_STATE_KEY.to_owned(), &hs).unwrap();
            engines.log().write(&mut batch, true).unwrap();

            // Crash after the state machine publishes CF 0 and before Raft restores.
            engines.db().set_active_cf(2, &prepared_name).unwrap();
        }

        let engines = Engines::open(dir.path(), &DbConfig::default()).unwrap();
        let active = engines.db().active_cf(2).unwrap().unwrap();
        assert_eq!(active, prepared_name);
        let restored = GroupEngine::open(&cfg, engines.db(), 1, 2, active).unwrap();
        assert_eq!(restored.topology(), desc);
        assert_eq!(restored.flushed_apply_state().unwrap(), position);
        assert_eq!(
            restored.get(4, b"key").await.unwrap().unwrap().content,
            Some(b"snapshot data".to_vec())
        );
        let storage = Storage::open(
            &RaftConfig::default(),
            2,
            restored.flushed_apply_state().unwrap(),
            ConfState::default(),
            engines.log(),
            SnapManager::new(engines.snap_dir()),
        )
        .await
        .unwrap();
        assert_eq!(
            (storage.truncated_index(), storage.truncated_term()),
            (position.index, position.term)
        );
        assert_eq!(
            storage.hard_state,
            HardState { term: position.term + 1, vote: 3, commit: position.index }
        );
    }

    #[sekas_macro::test]
    async fn startup_checks_flushed_term_even_when_log_has_a_longer_tail() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let cfg = RaftConfig::default();
        let engine = Arc::new(
            Engine::open(Config {
                dir: dir.path().to_str().unwrap().to_owned(),
                ..Default::default()
            })
            .unwrap(),
        );
        let snaps = SnapManager::new(dir.path().join("snap"));
        let flushed = ApplyState { index: 2, term: 2 };
        let cases = [
            (1, 2, 1, Some((0, 3))), // Matching prefix keeps the log suffix.
            (2, 1, 1, Some((2, 2))), // Incompatible uncommitted suffix is discarded.
            (3, 1, 2, None),         // A committed conflict cannot be repaired.
        ];
        for (id, log_term, commit, expected) in cases {
            write_initial_state(&cfg, &engine, id, vec![], vec![]).unwrap();
            let mut batch = LogBatch::default();
            let hard_state = HardState { term: 4, vote: 3, commit };
            batch.put_message(id, keys::HARD_STATE_KEY.to_owned(), &hard_state).unwrap();
            let entries = make_entries(vec![(1, 1), (2, log_term), (3, log_term)]);
            batch.add_entries::<MessageExtTyped>(id, &entries).unwrap();
            engine.write(&mut batch, true).unwrap();

            let result = Storage::open(
                &cfg,
                id,
                flushed,
                ConfState::default(),
                engine.clone(),
                snaps.clone(),
            )
            .await;
            if let Some((truncated, last)) = expected {
                let storage = result.unwrap();
                assert_eq!(storage.truncated_index(), truncated);
                assert_eq!(storage.last_index, last);
                assert_eq!(storage.hard_state, HardState { commit: 2, ..hard_state });
            } else {
                assert!(matches!(result, Err(Error::InvalidData(_))));
            }
        }
    }

    fn mocked_entries(select_term: Option<u64>) -> Vec<(u64, u64)> {
        let entries = vec![
            // term 1
            (1, 1),
            (2, 1),
            (3, 1),
            (4, 1),
            // term 2
            (5, 2),
            (6, 2),
            (7, 2),
            (8, 2),
            // term 3
            (9, 3),
            (10, 3),
            (11, 3),
            (12, 3),
        ];
        if let Some(expect) = select_term {
            entries.into_iter().filter(|(_, term)| *term == expect).collect()
        } else {
            entries
        }
    }

    async fn insert_entries(engine: Arc<Engine>, storage: &mut Storage, entries: Vec<(u64, u64)>) {
        let entries: Vec<Entry> = entries
            .into_iter()
            .map(|(idx, term)| {
                let mut e = Entry::default();
                e.set_index(idx);
                e.set_term(term);
                e.set_data(vec![0; 1024]);
                e
            })
            .collect();

        let (mut batch, sync) = storage.append(&entries, None);
        engine.write(&mut batch, sync).unwrap();
    }

    fn validate_term(storage: &impl raft::Storage, entries: Vec<(u64, u64)>) {
        for (idx, term) in entries {
            assert_eq!(storage.term(idx).unwrap(), term);
        }
    }

    fn fetch_entries(
        storage: &mut Storage,
        engine: &Engine,
        low: u64,
        high: u64,
        max: Option<u64>,
    ) -> Vec<Entry> {
        use raft::Storage as _;

        let context = GetEntriesContext::empty(true);
        match storage.entries(low, high, max, context) {
            Ok(entries) => entries,
            Err(raft::Error::Store(raft::StorageError::LogTemporarilyUnavailable)) => {
                let fetch = storage.take_log_fetch().unwrap();
                assert!(storage.complete_log_fetch(fetch, fetch.read(engine)).unwrap());
                storage.entries(low, high, max, context).unwrap()
            }
            Err(err) => panic!("read log [{low}, {high}): {err}"),
        }
    }

    fn validate_entries(storage: &mut Storage, engine: &Engine, entries: Vec<(u64, u64)>) {
        for (idx, term) in entries {
            let read_entries = fetch_entries(storage, engine, idx, idx + 1, None);
            assert_eq!(read_entries.len(), 1);
            assert_eq!(read_entries[0].term, term);
        }
    }

    fn validate_range(storage: &impl raft::Storage, first_index: u64, last_index: u64) {
        assert_eq!(storage.first_index(), Ok(first_index));
        assert_eq!(storage.last_index(), Ok(last_index));
    }

    fn validate_compacted(
        storage: &impl raft::Storage,
        index: u64,
        truncated_index: u64,
        truncated_term: u64,
    ) {
        if index == truncated_index {
            assert!(matches!(storage.term(index), Ok(v) if v == truncated_term));
        } else {
            assert!(matches!(
                storage.term(index),
                Err(raft::Error::Store(raft::StorageError::Compacted))
            ));
        }
        assert!(matches!(
            storage.entries(index, index + 1, None, GetEntriesContext::empty(false)),
            Err(raft::Error::Store(raft::StorageError::Compacted))
        ));
    }

    async fn raft_storage_apply_snapshot() {
        let dir = TempDir::new("raft-storage-apply-snapshot").unwrap();

        let cfg = Config {
            dir: dir.path().join("db").to_str().unwrap().to_owned(),
            ..Default::default()
        };
        let engine = Arc::new(Engine::open(cfg).unwrap());

        write_initial_state(&RaftConfig::default(), engine.as_ref(), 1, vec![], vec![]).unwrap();

        let snap_mgr = SnapManager::new(dir.path().join("snap"));
        let mut storage = Storage::open(
            &RaftConfig::default(),
            1,
            ApplyState::default(),
            ConfState::default(),
            engine.clone(),
            snap_mgr,
        )
        .await
        .unwrap();
        insert_entries(engine.clone(), &mut storage, mocked_entries(None)).await;
        validate_term(&storage, mocked_entries(None));
        validate_entries(&mut storage, &engine, mocked_entries(None));
        let first_index = mocked_entries(None).first().unwrap().0;
        let last_index = mocked_entries(None).last().unwrap().0;
        validate_range(&storage, first_index, last_index);

        let snap_index = 123;
        let snap_term = 123;
        let _batch = storage
            .restore_snapshot(
                EntryId { index: snap_index, term: snap_term },
                HardState { term: snap_term, vote: 0, commit: snap_index },
            )
            .unwrap();
        assert_eq!(storage.hard_state.commit, snap_index);
        assert_eq!(storage.truncated_index(), snap_index);
        assert_eq!(storage.truncated_term(), snap_term);
        assert_eq!(storage.first_index, snap_index + 1);
        assert_eq!(storage.last_index, snap_index);
    }

    async fn open_empty_raft_storage_after_applying_snapshot() {
        let dir = TempDir::new("open-empty-raft-storage-after-applying-snapshot").unwrap();

        let cfg = Config {
            dir: dir.path().join("db").to_str().unwrap().to_owned(),
            ..Default::default()
        };
        let engine = Arc::new(Engine::open(cfg).unwrap());

        write_initial_state(&RaftConfig::default(), engine.as_ref(), 1, vec![], vec![]).unwrap();

        let snap_mgr = SnapManager::new(dir.path().join("snap"));
        let mut storage = Storage::open(
            &RaftConfig::default(),
            1,
            ApplyState::default(),
            ConfState::default(),
            engine.clone(),
            snap_mgr.clone(),
        )
        .await
        .unwrap();

        let snap_index = 123;
        let snap_term = 123;
        let mut lb = storage
            .restore_snapshot(
                EntryId { index: snap_index, term: snap_term },
                HardState { term: snap_term, vote: 0, commit: snap_index },
            )
            .unwrap();
        assert_eq!(storage.hard_state.commit, snap_index);
        assert_eq!(storage.truncated_index(), snap_index);
        assert_eq!(storage.truncated_term(), snap_term);
        assert_eq!(storage.first_index, snap_index + 1);
        assert_eq!(storage.last_index, snap_index);
        engine.write(&mut lb, false).unwrap();

        info!("open storage again after applying snapshot");

        // Open storage again.
        drop(storage);
        let storage = Storage::open(
            &RaftConfig::default(),
            1,
            ApplyState { index: snap_index, term: snap_term },
            ConfState::default(),
            engine.clone(),
            snap_mgr,
        )
        .await
        .unwrap();
        assert_eq!(storage.hard_state.commit, snap_index);
        assert_eq!(storage.truncated_index(), snap_index);
        assert_eq!(storage.truncated_term(), snap_term);
        assert_eq!(storage.first_index, snap_index + 1);
        assert_eq!(storage.last_index, snap_index);
    }

    async fn raft_storage_inner() {
        let dir = TempDir::new("raft-storage").unwrap();

        let cfg = Config {
            dir: dir.path().join("db").to_str().unwrap().to_owned(),
            ..Default::default()
        };
        let engine = Arc::new(Engine::open(cfg).unwrap());

        write_initial_state(&RaftConfig::default(), engine.as_ref(), 1, vec![], vec![]).unwrap();

        let snap_mgr = SnapManager::new(dir.path().join("snap"));
        let mut storage = Storage::open(
            &RaftConfig::default(),
            1,
            ApplyState::default(),
            ConfState::default(),
            engine.clone(),
            snap_mgr,
        )
        .await
        .unwrap();
        insert_entries(engine.clone(), &mut storage, mocked_entries(None)).await;
        validate_term(&storage, mocked_entries(None));
        validate_entries(&mut storage, &engine, mocked_entries(None));
        let first_index = mocked_entries(None).first().unwrap().0;
        let last_index = mocked_entries(None).last().unwrap().0;
        validate_range(&storage, first_index, last_index);

        // 1. apply all entries in term 1.
        storage.post_apply(mocked_entries(Some(1)).last().unwrap().0);
        validate_term(&storage, mocked_entries(None));
        validate_entries(&mut storage, &engine, mocked_entries(None));
        validate_range(&storage, first_index, last_index);

        // 2. apply all entries in term 2.
        storage.post_apply(mocked_entries(Some(2)).last().unwrap().0);
        validate_term(&storage, mocked_entries(None));
        validate_entries(&mut storage, &engine, mocked_entries(None));
        validate_range(&storage, first_index, last_index);

        // 3. compact entries to term 2.
        let compact_to = mocked_entries(Some(2)).first().unwrap().0;
        println!("compact to {}", compact_to);
        let mut lb = storage.compact_to(compact_to);
        engine.write(&mut lb, false).unwrap();
        validate_term(&storage, mocked_entries(Some(2)));
        validate_term(&storage, mocked_entries(Some(3)));
        validate_entries(&mut storage, &engine, mocked_entries(Some(2)));
        validate_entries(&mut storage, &engine, mocked_entries(Some(3)));
        let first_index = compact_to;
        validate_range(&storage, first_index, last_index);
        assert_eq!(storage.hard_state.commit, first_index - 1);
        assert_eq!(
            engine.get_message::<HardState>(1, keys::HARD_STATE_KEY).unwrap(),
            Some(storage.hard_state.clone())
        );
        assert_eq!(
            engine.get_message::<RaftLocalState>(1, keys::LOCAL_STATE_KEY).unwrap(),
            Some(storage.local_state)
        );

        // Accesssing compacted entries should returns Error.
        let compacted_entry_index = mocked_entries(Some(1)).last().unwrap().0;
        assert_eq!(storage.truncated_index(), compacted_entry_index);
        validate_compacted(
            &storage,
            compacted_entry_index - 1,
            storage.truncated_index(),
            storage.truncated_term(),
        );
        validate_compacted(
            &storage,
            compacted_entry_index - 2,
            storage.truncated_index(),
            storage.truncated_term(),
        );
    }

    #[sekas_macro::test]
    async fn raft_storage_basic() {
        raft_storage_inner().await;
    }

    #[sekas_macro::test]
    async fn raft_storage_snapshot() {
        raft_storage_apply_snapshot().await;
        open_empty_raft_storage_after_applying_snapshot().await;
    }

    #[sekas_macro::test]
    async fn snapshot_must_cover_compacted_entries() {
        use raft::Storage as _;

        use crate::serverpb::v1::SnapshotMeta;

        let dir = TempDir::new(fn_name!()).unwrap();
        let cfg = Config {
            dir: dir.path().join("db").to_str().unwrap().to_owned(),
            ..Default::default()
        };
        let engine = Arc::new(Engine::open(cfg.clone()).unwrap());
        let raft_cfg = RaftConfig::default();
        write_initial_state(&raft_cfg, &engine, 1, vec![], vec![]).unwrap();
        let snap_mgr = SnapManager::new(dir.path().join("snap"));
        let mut storage = Storage::open(
            &raft_cfg,
            1,
            ApplyState::default(),
            ConfState::default(),
            engine.clone(),
            snap_mgr.clone(),
        )
        .await
        .unwrap();
        insert_entries(engine.clone(), &mut storage, mocked_entries(None)).await;
        snap_mgr.install(
            1,
            &snap_mgr.create(1),
            &SnapshotMeta {
                apply_state: Some(EntryId { index: 4, term: 1 }),
                group_desc: Some(GroupDesc::default()),
                ..Default::default()
            },
        );

        storage.post_apply(4);
        engine.write(&mut storage.compact_to(5), false).unwrap();
        assert_eq!(storage.snapshot(0, 2).unwrap().get_metadata().index, 4);
        assert_eq!(storage.take_snapshot_create_request(), None);

        let unavailable =
            Err(raft::Error::Store(raft::StorageError::SnapshotTemporarilyUnavailable));
        storage.post_apply(6);
        let mut writer = LogWriter::new(1024 * 1024, engine.clone(), None);
        storage.compact_log(6, EntryId { index: 4, term: 1 }, &mut writer).await.unwrap();
        assert_eq!(storage.first_index().unwrap(), 5);
        assert_eq!(storage.snapshot(0, 2).unwrap().get_metadata().index, 4);

        engine.sync().unwrap();
        drop(storage);
        drop(writer);
        drop(engine);
        let engine = Arc::new(Engine::open(cfg).unwrap());
        let mut writer = LogWriter::new(1024 * 1024, engine.clone(), None);
        let mut storage = Storage::open(
            &raft_cfg,
            1,
            EntryId { index: 4, term: 1 },
            ConfState::default(),
            engine.clone(),
            snap_mgr,
        )
        .await
        .unwrap();
        validate_entries(&mut storage, &engine, vec![(5, 2), (6, 2)]);

        storage.post_apply(6);
        storage.compact_log(6, EntryId { index: 6, term: 2 }, &mut writer).await.unwrap();
        assert_eq!(storage.first_index().unwrap(), 6);
        assert_eq!(storage.snapshot(0, 2), unavailable);
        assert_eq!(storage.snapshot(6, 2), unavailable);
        assert_eq!(storage.take_snapshot_create_request(), Some(6));
        assert_eq!(storage.snapshot(0, 2), unavailable);
        assert_eq!(storage.take_snapshot_create_request(), None);

        storage.snapshot_creation_finished();
        assert_eq!(storage.snapshot(0, 2), unavailable);
        assert_eq!(storage.take_snapshot_create_request(), Some(5));
    }

    #[sekas_macro::test]
    async fn fetch_entries_from_both_engine_and_cache_should_be_continuously() {
        let dir = TempDir::new(fn_name!()).unwrap();

        let cfg = Config {
            dir: dir.path().join("db").to_str().unwrap().to_owned(),
            ..Default::default()
        };
        let engine = Arc::new(Engine::open(cfg).unwrap());

        write_initial_state(&RaftConfig::default(), engine.as_ref(), 1, vec![], vec![]).unwrap();

        let snap_mgr = SnapManager::new(dir.path().join("snap"));
        let mut storage = Storage::open(
            &RaftConfig::default(),
            1,
            ApplyState::default(),
            ConfState::default(),
            engine.clone(),
            snap_mgr,
        )
        .await
        .unwrap();
        insert_entries(engine.clone(), &mut storage, mocked_entries(None)).await;
        validate_term(&storage, mocked_entries(None));
        validate_entries(&mut storage, &engine, mocked_entries(None));
        let first_index = mocked_entries(None).first().unwrap().0;
        let last_index = mocked_entries(None).last().unwrap().0;
        validate_range(&storage, first_index, last_index);

        // 1. apply all entries in term 2.
        storage.post_apply(mocked_entries(Some(2)).last().unwrap().0);
        validate_term(&storage, mocked_entries(None));
        validate_entries(&mut storage, &engine, mocked_entries(None));
        validate_range(&storage, first_index, last_index);

        pub fn assert_no_missing_entries(entries: &[Entry]) {
            let first_index = entries.first().map(|v| v.index);
            let last_index = entries.last().map(|v| v.index);
            if let (Some(first_index), Some(last_index)) = (first_index, last_index) {
                let size = (last_index - first_index) as usize;
                if entries.len() <= size {
                    panic!("some entries are missing");
                }
            }
        }

        let entries = fetch_entries(&mut storage, &engine, first_index, last_index, Some(1024 * 2));
        assert_no_missing_entries(&entries);

        let entries = fetch_entries(&mut storage, &engine, first_index, last_index, Some(1024 * 6));
        assert_no_missing_entries(&entries);
    }

    #[sekas_macro::test]
    async fn log_read_completion_cannot_cross_snapshot_restore() {
        use raft::Storage as _;

        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = Arc::new(
            Engine::open(Config {
                dir: dir.path().join("db").to_str().unwrap().to_owned(),
                ..Default::default()
            })
            .unwrap(),
        );
        let cfg = RaftConfig::default();
        write_initial_state(&cfg, &engine, 1, vec![], vec![]).unwrap();
        let mut storage = Storage::open(
            &cfg,
            1,
            ApplyState::default(),
            ConfState::default(),
            engine.clone(),
            SnapManager::new(dir.path().join("snap")),
        )
        .await
        .unwrap();
        insert_entries(engine.clone(), &mut storage, mocked_entries(None)).await;
        storage.post_apply(8);

        let context = GetEntriesContext::empty(true);
        assert_eq!(
            storage.entries(1, 6, None, context),
            Err(raft::Error::Store(raft::StorageError::LogTemporarilyUnavailable))
        );
        let fetch = storage.take_log_fetch().unwrap();
        let mut reader = crate::raftgroup::io::LogReader::new(engine).unwrap();
        let result = reader.submit(move |engine| fetch.read(engine)).await.unwrap().await.unwrap();
        assert_eq!(storage.term(1).unwrap(), 1);

        let snapshot = EntryId { index: 12, term: 3 };
        storage.restore_snapshot(snapshot, HardState { term: 3, commit: 12, vote: 0 }).unwrap();
        assert!(!storage.complete_log_fetch(fetch, result).unwrap());
        assert!(storage.disk_page.entries.is_empty());
        assert_eq!(storage.term(12).unwrap(), 3);
        assert_eq!(storage.first_index().unwrap(), 13);
    }

    fn make_entries(entries: Vec<(u64, u64)>) -> Vec<Entry> {
        entries
            .into_iter()
            .map(|(idx, term)| {
                let mut e = Entry::default();
                e.set_index(idx);
                e.set_term(term);
                e
            })
            .collect()
    }

    #[test]
    fn entry_cache_truncated_append() {
        struct TestCase {
            base: Vec<(u64, u64)>,
            append: Vec<(u64, u64)>,
            expect: Vec<(u64, u64)>,
        }

        let tests = vec![
            TestCase {
                base: vec![(1, 1), (2, 1), (3, 1)],
                append: vec![(2, 2), (3, 2), (4, 2)],
                expect: vec![(1, 1), (2, 2), (3, 2), (4, 2)],
            },
            TestCase {
                base: vec![(1, 1), (2, 1), (3, 1)],
                append: vec![(1, 2), (2, 2), (3, 2), (4, 2)],
                expect: vec![(1, 2), (2, 2), (3, 2), (4, 2)],
            },
            TestCase {
                base: vec![(1, 1), (2, 1), (3, 1)],
                append: vec![(4, 2)],
                expect: vec![(1, 1), (2, 1), (3, 1), (4, 2)],
            },
            TestCase {
                base: vec![(1, 1), (2, 1), (3, 1)],
                append: vec![(3, 2)],
                expect: vec![(1, 1), (2, 1), (3, 2)],
            },
        ];

        for t in tests {
            let mut cache = EntryCache::new();
            cache.append(&make_entries(t.base));
            cache.append(&make_entries(t.append));

            assert_eq!(cache.entries, make_entries(t.expect));
        }
    }

    #[test]
    fn fetch_over_max_size_entry_from_cache() {
        let mut cache = EntryCache::new();
        let e = {
            let mut e = Entry::default();
            e.set_index(1);
            e.set_term(1);
            e.set_data(vec![0; 1024]);
            e
        };
        cache.append(std::slice::from_ref(&e));

        let mut entries = Vec::new();
        cache.fetch_entries_to(2, 3, 10, &mut entries);
        assert!(entries.is_empty());

        let mut entries = Vec::new();
        cache.fetch_entries_to(1, 2, 10, &mut entries);
        assert_eq!(entries, vec![e]);
    }

    #[sekas_macro::test]
    async fn raft_storage_must_be_unique_instance() {
        {
            let dir = TempDir::new(fn_name!()).unwrap();

            let cfg = Config {
                dir: dir.path().join("db").to_str().unwrap().to_owned(),
                ..Default::default()
            };
            let engine = Arc::new(Engine::open(cfg).unwrap());

            let eval_results = vec![EvalResult {
                op: Some(Box::new(SyncOp {
                    add_shard: Some(AddShard {
                        shard: Some(ShardDesc::with_range(1, 1, vec![b'a'], vec![b'b'])),
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }];

            write_initial_state(&RaftConfig::default(), engine.as_ref(), 1, vec![], eval_results)
                .unwrap();

            let snap_mgr = SnapManager::new(dir.path().join("snap"));
            let _storage = Storage::open(
                &RaftConfig::default(),
                1,
                ApplyState::default(),
                ConfState::default(),
                engine.clone(),
                snap_mgr,
            )
            .await
            .unwrap();
        }

        {
            let dir = TempDir::new(fn_name!()).unwrap();

            let cfg = Config {
                dir: dir.path().join("db").to_str().unwrap().to_owned(),
                ..Default::default()
            };
            let engine = Arc::new(Engine::open(cfg).unwrap());

            let eval_results = vec![EvalResult {
                op: Some(Box::new(SyncOp {
                    add_shard: Some(AddShard {
                        shard: Some(ShardDesc::with_range(1, 1, vec![b'a'], vec![b'c'])),
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }];

            write_initial_state(
                &RaftConfig::default(),
                engine.as_ref(),
                1,
                vec![],
                eval_results.clone(),
            )
            .unwrap();

            let snap_mgr = SnapManager::new(dir.path().join("snap"));
            let storage = Storage::open(
                &RaftConfig::default(),
                1,
                ApplyState::default(),
                ConfState::default(),
                engine.clone(),
                snap_mgr,
            )
            .await
            .unwrap();
            let std::ops::Range { start, end } = storage.range();
            let entries = <Storage as raft::Storage>::entries(
                &storage,
                start,
                end,
                Some(1024 * 2),
                GetEntriesContext::empty(false),
            )
            .unwrap();
            let entry = &entries[0];
            let expect_bytes = eval_results[0].encode_to_vec();
            assert_eq!(
                expect_bytes, entry.data,
                "expect bytes: {expect_bytes:?}, entry data: {:?}",
                entry.data
            );
        }
    }
}
