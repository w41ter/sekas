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

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use log::{info, warn};
use prost::Message;
use rocksdb::column_family_snapshot::SstFile;
use sekas_api::GroupMetadata;
use sekas_api::server::v1::*;
use sekas_rock::lexical;
use sekas_schema::shard;

use super::RawDb;
use super::metrics::SnapshotRead;
use crate::constants::{INITIAL_EPOCH, LOCAL_TABLE_ID};
use crate::raftgroup::snap::SNAP_DATA;
use crate::serverpb::v1::*;
use crate::{EngineConfig, Error, Result};

const SPLIT_SAMPLE_MAX_ENTRIES: usize = 8192;
const SPLIT_SAMPLE_INTERVAL: usize = 64;
const SPLIT_SAMPLE_MAX_TIME: Duration = Duration::from_millis(10);

#[derive(Default)]
pub struct WriteStates {
    pub apply_state: Option<ApplyState>,
    pub group: Option<GroupDesc>,
    pub shards: HashMap<u64, Option<ShardDesc>>,
    pub move_shard_state: Option<MoveShardState>,
}

#[derive(Default)]
pub struct WriteBatch {
    inner: rocksdb::WriteBatch,
    delete_ranges: Vec<(Vec<u8>, Vec<u8>)>,
}

/// A structure supports grouped data, metadata saving and retriving.
///
/// NOTE: Shard are managed by `GroupEngine` instead of a shard engine, because
/// shards from different tables in the same group needs to persist on disk
/// at the same time, to guarantee the accuracy of applied index.
#[derive(Clone)]
pub(crate) struct GroupEngine
where
    Self: Send,
{
    cfg: EngineConfig,
    replica_id: u64,
    raw_db: Arc<RawDb>,
    core: Arc<RwLock<GroupEngineCore>>,
}

struct GroupEngineCore {
    cf: Arc<GroupColumnFamily>,
    metadata: GroupMetadata,
    move_shard_state: Option<MoveShardState>,
}

pub(super) struct GroupColumnFamily {
    pub(super) name: String,
    gc_version: Arc<AtomicU64>,
}

pub(crate) struct PreparedGroupSnapshot(GroupEngineCore, ApplyState);

impl PreparedGroupSnapshot {
    pub fn column_family(&self) -> &str {
        &self.0.cf.name
    }

    pub fn apply_state(&self) -> ApplyState {
        self.1
    }
}

/// Traverse the data of the group engine, but don't care about the data format.
#[cfg(test)]
pub(crate) struct RawIterator<'a> {
    descriptor: GroupDesc,
    db_iter: rocksdb::DBIterator<'a>,
    _cf: Arc<GroupColumnFamily>,
}

#[derive(Debug)]
enum SnapshotRange {
    Target { target_key: Vec<u8> },
    Prefix { prefix: Vec<u8> },
    Range { start: Vec<u8>, end: Vec<u8> },
}

/// A snapshot of data, to traverse the data of a shard in the group engine,
/// analyze and return the data (including tombstone).
#[derive(Debug)]
pub(crate) struct Snapshot<'a> {
    table_id: u64,
    range: Option<SnapshotRange>,

    core: SnapshotCore<'a>,
}

pub(crate) struct SnapshotCore<'a> {
    db_iter: rocksdb::DBIterator<'a>,
    io: Option<SnapshotRead>,
    scanned_bytes: u64,
    current_key: Option<Vec<u8>>,
    cached_entry: Option<MvccEntry>,
    _cf: Arc<GroupColumnFamily>,
}

impl std::fmt::Debug for SnapshotCore<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotCore")
            .field("current_key", &self.current_key)
            .field("cached_entry", &self.cached_entry)
            .finish_non_exhaustive()
    }
}

/// Traverse multi-version of a single key.
#[derive(Debug)]
pub(crate) struct MvccIterator<'a, 'b> {
    snapshot: &'b mut Snapshot<'a>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct MvccEntry {
    key: Box<[u8]>,
    user_key: Vec<u8>,
    value: Box<[u8]>,
}

#[derive(Debug)]
pub(crate) enum SnapshotMode<'a> {
    Start { start_key: Option<&'a [u8]> },
    Key { key: &'a [u8] },
    Prefix { key: &'a [u8] },
}

struct ColumnFamilyDecorator<'a, 'b> {
    cf_handle: Arc<rocksdb::BoundColumnFamily<'b>>,
    wb: &'a mut rocksdb::WriteBatch,
}

struct SlowIoGuard {
    threshold: u64,
    start: Instant,
}

impl GroupEngine {
    /// Create a new instance of group engine.
    pub(crate) async fn create(
        cfg: &EngineConfig,
        raw_db: Arc<RawDb>,
        group_id: u64,
        replica_id: u64,
    ) -> Result<Self> {
        let name = Self::new_cf_name(group_id, replica_id);
        info!("group {group_id} replica {replica_id} create group engine, cf name is {name}");
        debug_assert!(raw_db.cf_handle(&name).is_none());
        raw_db.create_cf(&name)?;

        let desc = GroupDesc {
            id: group_id,
            epoch: INITIAL_EPOCH,
            gc_version: 0,
            joint_config: None,
            replicas: vec![],
        };

        let cf_handle = raw_db.cf_handle(&name).expect("cf must exists because it just created");
        let gc_version = raw_db.cf_gc_version(&name)?;
        let engine = GroupEngine {
            cfg: cfg.clone(),
            replica_id,
            raw_db: raw_db.clone(),
            core: Arc::new(RwLock::new(GroupEngineCore {
                cf: Arc::new(GroupColumnFamily { name, gc_version }),
                metadata: GroupMetadata { desc: desc.clone(), shards: Default::default() },
                move_shard_state: None,
            })),
        };

        // The group descriptor should be persisted into disk.
        let states = WriteStates {
            apply_state: Some(ApplyState { index: 0, term: 0 }),
            group: Some(desc),
            ..Default::default()
        };
        engine.commit(WriteBatch::default(), states, true)?;

        // Flush mem tables so that subsequent `ReadTier::Persisted` can be executed.
        raw_db.flush_cf(&cf_handle)?;

        Ok(engine)
    }

    /// Open the exists instance of group engine.
    pub(crate) async fn open(
        cfg: &EngineConfig,
        raw_db: Arc<RawDb>,
        group_id: u64,
        replica_id: u64,
        name: String,
    ) -> Result<Self> {
        let core = Self::load_core(raw_db.clone(), name, group_id)?;
        core.publish_gc_version();
        Ok(Self { cfg: cfg.clone(), replica_id, raw_db, core: Arc::new(RwLock::new(core)) })
    }

    fn load_core(raw_db: Arc<RawDb>, name: String, group_id: u64) -> Result<GroupEngineCore> {
        let cf_handle = raw_db.cf_handle(&name).ok_or_else(|| {
            Error::InvalidData(format!("missing column family {name} for group {group_id}"))
        })?;
        let group_desc = internal::descriptor(&raw_db, &cf_handle)?;
        if group_desc.id != group_id {
            return Err(Error::InvalidData(format!(
                "column family {name} belongs to group {}, expected {group_id}",
                group_desc.id
            )));
        }
        let move_shard_state = internal::move_shard_state(&raw_db, &cf_handle)?;
        let owned_shards = internal::owned_shards(&raw_db, &cf_handle, group_id)?;
        let gc_version = raw_db.cf_gc_version(&name)?;
        Ok(GroupEngineCore {
            cf: Arc::new(GroupColumnFamily { name, gc_version }),
            move_shard_state,
            metadata: GroupMetadata { desc: group_desc, shards: owned_shards },
        })
    }

    pub fn column_family(&self) -> String {
        self.core.read().unwrap().cf.name.clone()
    }

    pub fn is_group_cf(name: &str) -> bool {
        let mut fields = name.splitn(3, '-');
        matches!((fields.next(), fields.next(), fields.next()), (Some(group), Some(replica), Some(id))
            if group.parse::<u64>().is_ok()
                && replica.parse::<u64>().is_ok()
                && id.len() == 32
                && u128::from_str_radix(id, 16).is_ok())
    }

    /// Return the move shard state.
    #[inline]
    pub fn move_shard_state(&self) -> Option<MoveShardState> {
        self.core.read().unwrap().move_shard_state.clone()
    }

    /// Build the full topology from one committed metadata snapshot.
    pub fn topology(&self) -> GroupTopology {
        let (desc, shards) = self
            .with_metadata(|group| (group.desc.clone(), group.shards.values().cloned().collect()));
        GroupTopology::new(desc, shards)
    }

    pub fn with_metadata<T>(&self, f: impl FnOnce(&GroupMetadata) -> T) -> T {
        f(&self.core.read().unwrap().metadata)
    }

    pub fn group_desc(&self) -> GroupDesc {
        self.core.read().unwrap().metadata.desc.clone()
    }

    pub fn owned_shard(&self, shard_id: u64) -> Option<ShardDesc> {
        self.core.read().unwrap().metadata.shards.get(&shard_id).cloned()
    }

    pub fn owns_key(&self, shard_id: u64, key: &[u8]) -> bool {
        self.core
            .read()
            .unwrap()
            .metadata
            .shards
            .get(&shard_id)
            .is_some_and(|desc| shard::belong_to(desc, key))
    }

    #[cfg(test)]
    pub fn replace_topology(&self, topology: GroupTopology) -> WriteStates {
        let mut states = WriteStates {
            group: Some(topology.group()),
            shards: self
                .core
                .read()
                .unwrap()
                .metadata
                .shards
                .keys()
                .map(|&id| (id, None))
                .collect(),
            ..Default::default()
        };
        for mut shard in topology.shards {
            shard.group_id = topology.id;
            states.shards.insert(shard.id, Some(shard));
        }
        states
    }

    /// Return the persisted apply state of raft.
    #[inline]
    pub fn flushed_apply_state(&self) -> Result<ApplyState> {
        let core = self.core.read().unwrap();
        internal::flushed_apply_state(&self.raw_db, &self.cf_for(&core.cf))
    }

    /// Get the latest key value from the corresponding shard.
    pub async fn get(&self, shard_id: u64, key: &[u8]) -> Result<Option<Value>> {
        let snapshot_mode = SnapshotMode::Key { key };
        let mut snapshot = self.snapshot(shard_id, snapshot_mode)?;
        if let Some(iter) = snapshot.next() {
            let mut iter = iter?;
            if let Some(entry) = iter.next() {
                let entry = entry?;
                return Ok(Some(entry.into()));
            }
        }
        Ok(None)
    }

    /// Get all versions.
    pub fn get_all_versions(&self, shard_id: u64, key: &[u8]) -> Result<ValueSet> {
        let snapshot_mode = SnapshotMode::Key { key };
        let mut snapshot = self.snapshot(shard_id, snapshot_mode)?;
        let mut value_set = ValueSet { user_key: key.to_owned(), values: vec![] };
        if let Some(iter) = snapshot.next() {
            for entry in iter? {
                let entry = entry?;
                value_set.values.push(entry.into());
            }
        }
        Ok(value_set)
    }

    /// Look up a key that was imported ahead of the background pull.
    pub fn is_migrated_key(&self, epoch: u64, key: &[u8]) -> Result<bool> {
        let core = self.core.read().unwrap();
        let cf = self.cf_for(&core.cf);
        Ok(self.raw_db.get_pinned_cf(&cf, keys::migrated_key(epoch, key))?.is_some())
    }

    pub fn pull_covers_key(&self, key: &[u8]) -> bool {
        self.core
            .read()
            .unwrap()
            .move_shard_state
            .as_ref()
            .and_then(|state| state.last_moved_key.as_deref())
            .is_some_and(|cursor| key <= cursor)
    }

    /// Put key value into the corresponding shard.
    pub fn put(
        &self,
        wb: &mut WriteBatch,
        shard_id: u64,
        key: &[u8],
        value: &[u8],
        version: u64,
    ) -> Result<()> {
        let desc = self.shard_desc(shard_id)?;
        let table_id = desc.table_id;
        debug_assert_ne!(table_id, LOCAL_TABLE_ID);
        debug_assert!(shard::belong_to(&desc, key));

        wb.put(keys::mvcc_key(table_id, key, version), values::data(value));

        Ok(())
    }

    /// Logically delete key from the corresponding shard.
    pub fn tombstone(
        &self,
        wb: &mut WriteBatch,
        shard_id: u64,
        key: &[u8],
        version: u64,
    ) -> Result<()> {
        let desc = self.shard_desc(shard_id)?;
        let table_id = desc.table_id;
        debug_assert_ne!(table_id, LOCAL_TABLE_ID);
        debug_assert!(shard::belong_to(&desc, key));

        wb.put(keys::mvcc_key(table_id, key, version), values::tombstone());

        Ok(())
    }

    pub fn delete(
        &self,
        wb: &mut WriteBatch,
        shard_id: u64,
        key: &[u8],
        version: u64,
    ) -> Result<()> {
        let desc = self.shard_desc(shard_id)?;
        wb.delete_version(&desc, key, version);
        Ok(())
    }

    pub fn delete_shard_data(
        &self,
        shard: &ShardDesc,
        delete_range_threshold: usize,
    ) -> Result<Option<WriteBatch>> {
        let mut entries = Vec::with_capacity(delete_range_threshold + 1);
        let mut snapshot = self.snapshot_with_desc(shard, SnapshotMode::default())?;
        while let Some(mvcc_iter) = snapshot.next() {
            for entry in mvcc_iter? {
                let entry = entry?;
                entries.push(entry.key);
                if entries.len() > delete_range_threshold {
                    break;
                }
            }
            if entries.len() > delete_range_threshold {
                break;
            }
        }

        if entries.is_empty() {
            return Ok(None);
        }

        let mut wb = WriteBatch::default();
        if entries.len() <= delete_range_threshold {
            for key in entries {
                wb.delete(key);
            }
        } else {
            let (start, end) = Self::shard_raw_range(shard)?;
            wb.delete_range(start, end);
        }
        Ok(Some(wb))
    }

    #[inline]
    pub fn commit(&self, wb: WriteBatch, states: WriteStates, persisted: bool) -> Result<()> {
        self.group_commit(&[wb], states, persisted)
    }

    pub fn group_commit(
        &self,
        wbs: &[WriteBatch],
        states: WriteStates,
        persisted: bool,
    ) -> Result<()> {
        use rocksdb::WriteOptions;

        let (cf, changes_readable_shards) = {
            let core = self.core.read().unwrap();
            let changes_readable_shards = !states.shards.is_empty()
                || states.move_shard_state.as_ref().is_some_and(|state| {
                    core.incoming_shard(core.move_shard_state.as_ref())
                        != core.incoming_shard(Some(state))
                });
            (core.cf.clone(), changes_readable_shards)
        };
        let cf_handle = self.cf_for(&cf);
        let mut inner_wb = rocksdb::WriteBatch::default();
        for wb in wbs {
            {
                let mut decorator =
                    ColumnFamilyDecorator { cf_handle: cf_handle.clone(), wb: &mut inner_wb };
                wb.inner.iterate(&mut decorator);
            }
            for (start, end) in &wb.delete_ranges {
                inner_wb.delete_range_cf(&cf_handle, start, end);
            }
        }
        states.write(&mut inner_wb, &cf_handle);

        let mut opts = WriteOptions::default();
        if persisted {
            opts.set_sync(true);
        } else {
            opts.disable_wal(true);
        }

        // Readers pin their iterator under the same lock when ownership or
        // migration changes can affect the range they are allowed to read.
        let mut core = changes_readable_shards.then(|| self.core.write().unwrap());
        {
            let _slow_io_guard = self.cfg.engine_slow_io_threshold_ms.map(SlowIoGuard::new);
            self.raw_db.write_opt(inner_wb, &opts)?;
        }

        if let Some(core) = core.as_deref_mut() {
            core.apply(states);
        } else if states.group.is_some() || states.move_shard_state.is_some() {
            self.core.write().unwrap().apply(states);
        }

        Ok(())
    }

    pub fn snapshot(&self, shard_id: u64, mode: SnapshotMode) -> Result<Snapshot<'_>> {
        let core = self.core.read().unwrap();
        let desc = core.readable_shard(shard_id).ok_or(Error::ShardNotFound(shard_id))?;
        self.snapshot_for(desc, mode, core.cf.clone())
    }

    fn snapshot_with_desc(&self, desc: &ShardDesc, mode: SnapshotMode) -> Result<Snapshot<'_>> {
        let cf = self.core.read().unwrap().cf.clone();
        self.snapshot_for(desc, mode, cf)
    }

    fn snapshot_for(
        &self,
        desc: &ShardDesc,
        mode: SnapshotMode,
        cf: Arc<GroupColumnFamily>,
    ) -> Result<Snapshot<'_>> {
        use rocksdb::{Direction, IteratorMode, ReadOptions};

        let table_id = desc.table_id;
        debug_assert_ne!(table_id, LOCAL_TABLE_ID);

        let (from_key, end_key_opt) = match &mode {
            SnapshotMode::Start { start_key: Some(start_key) } => {
                debug_assert!(
                    shard::belong_to(desc, start_key),
                    "shard desc {desc:?} start key {start_key:?}"
                );
                (keys::raw(table_id, start_key), None)
            }
            SnapshotMode::Start { start_key: None } => {
                // An empty key is equivalent to range start key.
                let (start, end) = Self::shard_raw_range(desc)?;
                (start, Some(end))
            }
            SnapshotMode::Key { key } => {
                debug_assert!(shard::belong_to(desc, key), "shard desc {desc:?} key {key:?}");
                let from_key = keys::raw(table_id, key);
                let end_key = if key.is_empty() {
                    lexical::lexical_next(&from_key)
                } else {
                    lexical::lexical_next(&keys::mvcc_min_key(table_id, key))
                };
                (from_key, Some(end_key))
            }
            SnapshotMode::Prefix { key } => {
                debug_assert!(shard::belong_to(desc, key), "shard desc {desc:?} key {key:?}");
                (keys::raw(table_id, key), None)
            }
        };
        let mut opts = ReadOptions::default();
        if let Some(end_key) = end_key_opt {
            opts.set_iterate_upper_bound(end_key);
        }
        let inner_mode = IteratorMode::From(&from_key, Direction::Forward);
        let mut io = SnapshotRead::sample(matches!(mode, SnapshotMode::Key { .. }));
        let iter = SnapshotRead::measure(&mut io, || {
            self.raw_db.iterator_cf_opt(&self.cf_for(&cf), opts, inner_mode)
        });
        Ok(Snapshot::new(table_id, iter, mode, desc, cf, io))
    }

    #[cfg(test)]
    pub fn raw_iter(&self) -> Result<RawIterator<'_>> {
        use rocksdb::{IteratorMode, ReadOptions};

        let opts = ReadOptions::default();
        let cf = self.core.read().unwrap().cf.clone();
        let iter = self.raw_db.iterator_cf_opt(&self.cf_for(&cf), opts, IteratorMode::Start);
        RawIterator::new(iter, cf)
    }

    pub fn export_snapshot(&self, directory: &Path, min_index: u64) -> Result<SnapshotMeta> {
        let cf = self.core.read().unwrap().cf.clone();
        let handle = self.cf_for(&cf);
        let mut version = self.raw_db.db.pin_sst_version(&handle)?;
        let mut state = ApplyState::decode(version.get(&keys::apply_state())?.as_slice())?;
        if state.index < min_index {
            // A new version will describe whatever has reached disk after the
            // flush, including any concurrent apply already flushed by RocksDB.
            drop(version);
            self.raw_db.flush_cf(&handle)?;
            version = self.raw_db.db.pin_sst_version(&handle)?;
            state = ApplyState::decode(version.get(&keys::apply_state())?.as_slice())?;
            if state.index < min_index {
                return Err(Error::InvalidData(format!(
                    "replica {} flushed index {} is below requested snapshot index {min_index}",
                    self.replica_id, state.index
                )));
            }
        }
        let desc = GroupDesc::decode(version.get(&keys::descriptor())?.as_slice())?;
        let mut files = Vec::new();
        std::fs::create_dir_all(directory)?;
        for file in version.files()? {
            let source = file.directory.join(&file.name);
            let dest = directory.join(&file.name);
            match std::fs::hard_link(&source, &dest) {
                Ok(()) => {}
                Err(err) if hard_links_unavailable(&err) => {
                    std::fs::copy(&source, &dest)?;
                    std::fs::File::open(&dest)?.sync_all()?;
                }
                Err(err) => return Err(err.into()),
            }
            files.push(SnapshotFile {
                name: format!("{SNAP_DATA}/{}", file.name),
                size: file.size,
                crc32: 0,
                sst: Some(SnapshotSst {
                    level: file.level,
                    smallest_seqno: file.smallest_seqno,
                    largest_seqno: file.largest_seqno,
                    epoch_number: file.epoch_number,
                    smallest: file.smallest,
                    largest: file.largest,
                }),
            });
        }
        Ok(SnapshotMeta {
            apply_state: Some(state),
            group_desc: Some(desc),
            sst_comparator: version.comparator(),
            files,
        })
    }

    pub fn prepare_snapshot(
        &self,
        directory: &Path,
        comparator: &str,
        files: &[SstFile],
        expected_state: ApplyState,
        expected_desc: &GroupDesc,
    ) -> Result<PreparedGroupSnapshot> {
        let group_id = self.core.read().unwrap().metadata.desc.id;
        let name = Self::new_cf_name(group_id, self.replica_id);
        // RocksDB consumes the import paths. Keep the original cache entries
        // for subsequent sends and give the import a private set of links.
        let staging = tempfile::tempdir_in(directory)?;
        let staged = files.iter().try_for_each(|file| {
            std::fs::hard_link(directory.join(&file.name), staging.path().join(&file.name))
        });
        match staged {
            Ok(()) => {
                self.raw_db.create_cf_with_import(
                    &name,
                    staging.path(),
                    comparator,
                    files,
                    true,
                )?;
            }
            Err(err) if hard_links_unavailable(&err) => {
                self.raw_db.create_cf_with_import(&name, directory, comparator, files, false)?;
            }
            Err(err) => return Err(err.into()),
        }
        let prepared = (|| {
            // Make the imported SST directory entries durable before the
            // caller can publish this CF and discard its previous Raft log.
            std::fs::File::open(self.raw_db.db.path())?.sync_all()?;
            let handle = self.raw_db.cf_handle(&name).expect("new column family");
            let core = Self::load_core(self.raw_db.clone(), name.clone(), group_id)?;
            let state = internal::flushed_apply_state(&self.raw_db, &handle)?;
            if state != expected_state || &core.metadata.desc != expected_desc {
                return Err(Error::InvalidData(format!(
                    "group {group_id} replica {} snapshot metadata differs from SST contents",
                    self.replica_id
                )));
            }
            Ok(PreparedGroupSnapshot(core, state))
        })()
        .map_err(|err| match err {
            Error::InvalidData(reason) => Error::SnapshotRejected(reason),
            err => err,
        });
        if prepared.is_err()
            && let Err(err) = self.raw_db.drop_cf(&name)
        {
            warn!("drop failed snapshot column family {name}: {err}");
        }
        prepared
    }

    pub fn activate_snapshot(&self, snapshot: PreparedGroupSnapshot) -> Result<()> {
        self.raw_db.set_active_cf(self.replica_id, snapshot.column_family())?;
        let previous = {
            let mut core = self.core.write().unwrap();
            let previous = std::mem::replace(&mut *core, snapshot.0);
            core.publish_gc_version();
            previous
        };
        self.raw_db.retire_group_cf(&previous.cf);
        Ok(())
    }

    /// Estimate the size of the given shard range while it still matches the
    /// engine.
    pub fn get_approximate_size(&self, shard: &ShardDesc) -> Result<u64> {
        let core = self.core.read().unwrap();
        if !core.readable_shard(shard.id).is_some_and(|current| current.same_partition(shard)) {
            return Err(Error::ShardNotFound(shard.id));
        }
        let (start, end) = Self::shard_raw_range(shard)?;
        let cf = self
            .raw_db
            .cf_handle(&core.cf.name)
            .ok_or(Error::GroupNotFound(core.metadata.desc.id))?;
        self.raw_db.get_approximate_size(&cf, &start, &end)
    }

    pub(crate) fn valid_split_key(
        &self,
        shard_id: u64,
        key: &[u8],
        min_bytes: u64,
        max_movable_bytes: u64,
    ) -> Result<bool> {
        let core = self.core.read().unwrap();
        let shard = core.readable_shard(shard_id).ok_or(Error::ShardNotFound(shard_id))?;
        if key <= shard::start_key(shard).as_slice() || !shard::belong_to(shard, key) {
            return Ok(false);
        }
        if min_bytes == 0 && max_movable_bytes == 0 {
            return Ok(true);
        }
        let (start, end) = Self::shard_raw_range(shard)?;
        let key = keys::raw(shard.table_id, key);
        let cf = self.cf_for(&core.cf);
        let left = self.raw_db.get_approximate_size(&cf, &start, &key)?;
        let right = self.raw_db.get_approximate_size(&cf, &key, &end)?;
        let left = self.confirm_split_side_size(&cf, &start, &key, left, min_bytes)?;
        let right = self.confirm_split_side_size(&cf, &key, &end, right, min_bytes)?;
        let smaller = left.min(right);
        Ok(smaller >= min_bytes && (max_movable_bytes == 0 || smaller <= max_movable_bytes))
    }

    fn confirm_split_side_size(
        &self,
        cf: &impl rocksdb::AsColumnFamilyRef,
        start: &[u8],
        end: &[u8],
        estimate: u64,
        min_bytes: u64,
    ) -> Result<u64> {
        use rocksdb::{Direction, IteratorMode, ReadOptions, ReadTier};

        if estimate >= min_bytes {
            return Ok(estimate);
        }

        // Memtable range estimates can report zero for a populated range. Read
        // enough resident entries to establish a lower bound for this side.
        let mut opts = ReadOptions::default();
        opts.set_read_tier(ReadTier::Memtable);
        opts.fill_cache(false);
        opts.set_iterate_upper_bound(end.to_vec());
        let iter =
            self.raw_db.iterator_cf_opt(cf, opts, IteratorMode::From(start, Direction::Forward));
        let started = Instant::now();
        let mut bytes = 0_u64;
        for (index, entry) in iter.take(SPLIT_SAMPLE_MAX_ENTRIES).enumerate() {
            if index % SPLIT_SAMPLE_INTERVAL == 0 && started.elapsed() >= SPLIT_SAMPLE_MAX_TIME {
                break;
            }
            let (key, value) = entry?;
            bytes = bytes.saturating_add((key.len() + value.len()) as u64);
            if bytes >= min_bytes {
                break;
            }
        }
        Ok(estimate.max(bytes))
    }

    /// Estimate the split keys (in user key) of the target shard.
    pub fn estimate_split_key(&self, shard_id: u64) -> Result<Option<Vec<u8>>> {
        let core = self.core.read().unwrap();
        let shard = core.readable_shard(shard_id).ok_or(Error::ShardNotFound(shard_id))?;
        let (start, end) = Self::shard_raw_range(shard)?;
        let cf = self.cf_for(&core.cf);
        let estimated_split_keys = self.raw_db.estimate_split_keys_in_range(&cf, &start, &end)?;
        if let Some(key) = estimate_user_split_key(&estimated_split_keys)
            && shard::belong_to(shard, &key)
            && key > shard::start_key(shard)
        {
            return Ok(Some(key));
        }
        self.estimate_memtable_split_key(shard, &shard::start_key(shard), &cf)
    }

    /// Estimate a split key after `split_start_key` whose approximate bytes
    /// from the start key reaches `split_target_size`. If SST samples cannot
    /// reach the target, a memtable fallback may split a smaller portion.
    pub fn estimate_split_key_after(
        &self,
        shard_id: u64,
        split_start_key: &[u8],
        split_target_size: u64,
    ) -> Result<Option<Vec<u8>>> {
        let core = self.core.read().unwrap();
        let shard_desc = core.readable_shard(shard_id).ok_or(Error::ShardNotFound(shard_id))?;
        let cf = self.cf_for(&core.cf);
        if !shard::belong_to(shard_desc, split_start_key) {
            return Err(Error::InvalidArgument(format!(
                "split start key is not belong to shard {shard_id}"
            )));
        }

        let (_, shard_end) = Self::shard_raw_range(shard_desc)?;
        let split_start = keys::raw(shard_desc.table_id, split_start_key);
        let estimated_split_keys =
            self.raw_db.estimate_split_keys_in_range(&cf, &split_start, &shard_end)?;
        let Some(split_key) = estimate_user_split_key_by_size(
            &self.raw_db,
            &cf,
            &split_start,
            &estimated_split_keys,
            split_target_size,
        )?
        else {
            // The size estimate includes memtables, while SST properties do
            // not. A bounded memtable sample can provide a smaller split when
            // the requested size has no corresponding SST sample.
            if self.raw_db.get_approximate_size(&cf, &split_start, &shard_end)? < split_target_size
            {
                return Ok(None);
            }
            return self.estimate_memtable_split_key(shard_desc, split_start_key, &cf);
        };

        if !shard::belong_to(shard_desc, &split_key) || split_key.as_slice() <= split_start_key {
            return Ok(None);
        }
        Ok(Some(split_key))
    }

    /// Sample only memtables, without flushing or reading SST data. The
    /// fallback key is a hint and may split fewer bytes than a size request.
    fn estimate_memtable_split_key(
        &self,
        shard_desc: &ShardDesc,
        start_key: &[u8],
        cf: &impl rocksdb::AsColumnFamilyRef,
    ) -> Result<Option<Vec<u8>>> {
        use rocksdb::{Direction, IteratorMode, ReadOptions, ReadTier};

        let start = keys::raw(shard_desc.table_id, start_key);
        let (_, end) = Self::shard_raw_range(shard_desc)?;
        let mut opts = ReadOptions::default();
        opts.set_read_tier(ReadTier::Memtable);
        opts.fill_cache(false);
        opts.set_iterate_upper_bound(end);
        let iter =
            self.raw_db.iterator_cf_opt(cf, opts, IteratorMode::From(&start, Direction::Forward));
        let started = Instant::now();
        let mut samples = Vec::new();
        let mut first_user_key = None;
        let mut last_key = None;
        for (index, entry) in iter.take(SPLIT_SAMPLE_MAX_ENTRIES).enumerate() {
            let (key, _) = entry?;
            if first_user_key.is_none() {
                first_user_key = keys::may_revert_mvcc_key(&key);
            }
            if index % SPLIT_SAMPLE_INTERVAL == 0 {
                samples.push(key.to_vec());
                if started.elapsed() >= SPLIT_SAMPLE_MAX_TIME {
                    last_key = Some(key.to_vec());
                    break;
                }
            }
            last_key = Some(key.to_vec());
        }
        let Some(last_key) = last_key else {
            return Ok(None);
        };
        let (Some(first_user_key), Some(last_user_key)) =
            (first_user_key, keys::may_revert_mvcc_key(&last_key))
        else {
            return Ok(None);
        };
        if first_user_key == last_user_key {
            return Ok(None);
        }
        if samples.last() != Some(&last_key) {
            samples.push(last_key);
        }
        let key = estimate_user_split_key(&samples)
            .filter(|key| *key > first_user_key)
            .or_else(|| Some(shortest_separator_prefix(&first_user_key, &last_user_key)))
            .filter(|key| key.as_slice() > start_key && shard::belong_to(shard_desc, key));
        Ok(key)
    }

    /// return the desc of the specified shard.
    #[inline]
    pub fn shard_desc(&self, shard_id: u64) -> Result<ShardDesc> {
        self.core
            .read()
            .expect("read lock")
            .readable_shard(shard_id)
            .cloned()
            .ok_or(Error::ShardNotFound(shard_id))
    }

    fn cf_for(&self, cf: &GroupColumnFamily) -> Arc<rocksdb::BoundColumnFamily<'_>> {
        self.raw_db.cf_handle(&cf.name).expect("active column family handle")
    }

    #[cfg(test)]
    fn cf_handle(&self) -> Arc<rocksdb::BoundColumnFamily<'_>> {
        self.cf_for(&self.core.read().unwrap().cf)
    }

    fn new_cf_name(group_id: u64, replica_id: u64) -> String {
        format!("{group_id}-{replica_id}-{:032x}", rand::random::<u128>())
    }

    /// Build a range from the caller's current shard metadata, including all
    /// versions.
    pub(crate) fn shard_raw_range(shard: &ShardDesc) -> Result<(Vec<u8>, Vec<u8>)> {
        let RangePartition { start, end } = shard.range.as_ref().ok_or_else(|| {
            Error::InvalidData(format!("the range field of shard {} is not set", shard.id))
        })?;
        let start = keys::raw(shard.table_id, start);
        let end = if end.is_empty() {
            lexical::lexical_next_boundary(&keys::raw(shard.table_id, end))
        } else {
            keys::raw(shard.table_id, end)
        };
        Ok((start, end))
    }
}

fn hard_links_unavailable(err: &std::io::Error) -> bool {
    use std::io::ErrorKind;

    matches!(err.kind(), ErrorKind::CrossesDevices | ErrorKind::Unsupported)
}

#[cfg(test)]
impl<'a> RawIterator<'a> {
    fn new(mut db_iter: rocksdb::DBIterator<'a>, cf: Arc<GroupColumnFamily>) -> Result<Self> {
        use rocksdb::IteratorMode;

        let descriptor = next_message(&mut db_iter, &keys::descriptor())?;
        db_iter.set_mode(IteratorMode::Start);

        Ok(RawIterator { descriptor, db_iter, _cf: cf })
    }

    #[inline]
    pub fn descriptor(&self) -> &GroupDesc {
        &self.descriptor
    }
}

#[cfg(test)]
impl<'a> Iterator for RawIterator<'a> {
    /// Key value pairs.
    type Item = <rocksdb::DBIterator<'a> as Iterator>::Item;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.db_iter.next()
    }
}

impl<'a> Snapshot<'a> {
    fn new<'b>(
        table_id: u64,
        db_iter: rocksdb::DBIterator<'a>,
        snapshot_mode: SnapshotMode<'b>,
        desc: &ShardDesc,
        cf: Arc<GroupColumnFamily>,
        io: Option<SnapshotRead>,
    ) -> Self {
        let range = match snapshot_mode {
            SnapshotMode::Key { key } => Some(SnapshotRange::Target { target_key: key.to_owned() }),
            SnapshotMode::Prefix { key } => Some(SnapshotRange::Prefix { prefix: key.to_owned() }),
            SnapshotMode::Start { start_key } => Some(SnapshotRange::Range {
                start: start_key.map(ToOwned::to_owned).unwrap_or_else(|| shard::start_key(desc)),
                end: shard::end_key(desc),
            }),
        };

        Snapshot {
            table_id,
            range,
            core: SnapshotCore {
                db_iter,
                io,
                scanned_bytes: 0,
                current_key: None,
                cached_entry: None,
                _cf: cf,
            },
        }
    }

    /// Encoded key and value bytes returned by the RocksDB iterator, including
    /// entries filtered or skipped by the snapshot.
    pub fn scanned_bytes(&self) -> u64 {
        self.core.scanned_bytes
    }

    pub fn next(&mut self) -> Option<Result<MvccIterator<'a, '_>>> {
        self.next_mvcc_iterator()
    }

    fn next_mvcc_iterator(&mut self) -> Option<Result<MvccIterator<'a, '_>>> {
        let core = &mut self.core;
        loop {
            if let Some(entry) = core.cached_entry.as_ref() {
                if let Some(range) = self.range.as_ref() {
                    if !range.is_valid_key(entry.user_key()) {
                        // The iterate target has been consumed.
                        return None;
                    }
                }

                // Skip iterated keys.
                // TODO(walter) support seek to next user key to skip old versions.
                if !core.is_current_key(entry.user_key()) {
                    core.current_key = Some(entry.user_key().to_owned());
                    return Some(Ok(MvccIterator { snapshot: self }));
                }
            }

            if let Err(err) = core.next_entry(self.table_id)? {
                return Some(Err(err));
            }
        }
    }

    fn next_mvcc_entry(&mut self) -> Option<Result<MvccEntry>> {
        let core = &mut self.core;
        loop {
            if let Some(entry) = core.cached_entry.take() {
                if core.is_current_key(entry.user_key()) {
                    return Some(Ok(entry));
                } else {
                    core.cached_entry = Some(entry);
                    return None;
                }
            }

            if let Err(err) = core.next_entry(self.table_id)? {
                return Some(Err(err));
            }
        }
    }
}

impl<'a> SnapshotCore<'a> {
    fn next_entry(&mut self, table_id: u64) -> Option<Result<()>> {
        let (key, value) = match SnapshotRead::measure(&mut self.io, || self.db_iter.next())? {
            Ok(v) => v,
            Err(err) => return Some(Err(err.into())),
        };
        self.scanned_bytes += (key.len() + value.len()) as u64;

        let prefix = &key[..core::mem::size_of::<u64>()];
        if prefix != table_id.to_le_bytes().as_slice() {
            return None;
        }

        self.cached_entry = Some(MvccEntry::new(key, value));
        Some(Ok(()))
    }

    #[inline]
    fn is_current_key(&self, target_key: &[u8]) -> bool {
        self.current_key.as_ref().map(|k| k == target_key).unwrap_or_default()
    }
}

impl<'a, 'b> MvccIterator<'a, 'b> {
    /// Return the user key of this mvcc iterator.
    pub fn user_key(&self) -> &[u8] {
        self.snapshot
            .core
            .current_key
            .as_ref()
            .expect("the current key always exists if MvccIterator is constructed")
    }
}

impl<'a, 'b> Iterator for MvccIterator<'a, 'b> {
    type Item = Result<MvccEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        self.snapshot.next_mvcc_entry()
    }
}

impl MvccEntry {
    pub fn new(key: Box<[u8]>, value: Box<[u8]>) -> Self {
        let user_key = keys::revert_mvcc_key(&key);
        MvccEntry { key, user_key, value }
    }

    #[inline]
    pub fn user_key(&self) -> &[u8] {
        &self.user_key
    }

    pub fn version(&self) -> u64 {
        const L: usize = core::mem::size_of::<u64>();
        let len = self.key.len();
        let bytes = &self.key[(len - L)..];
        let mut buf = [0u8; L];
        buf[..].copy_from_slice(bytes);
        !u64::from_be_bytes(buf)
    }

    /// Return value of this `MvccEntry`. `None` is returned if this entry is a
    /// tombstone.
    pub fn value(&self) -> Option<&[u8]> {
        if self.value[0] == values::TOMBSTONE {
            None
        } else {
            debug_assert_eq!(self.value[0], values::DATA);
            Some(&self.value[1..])
        }
    }

    #[allow(dead_code)]
    pub fn is_tombstone(&self) -> bool {
        self.value[0] == values::TOMBSTONE
    }

    #[allow(dead_code)]
    pub fn is_data(&self) -> bool {
        self.value[0] == values::DATA
    }
}

impl From<MvccEntry> for Value {
    fn from(entry: MvccEntry) -> Self {
        Value { content: entry.value().map(ToOwned::to_owned), version: entry.version() }
    }
}

impl SnapshotRange {
    #[inline]
    fn is_valid_key(&self, key: &[u8]) -> bool {
        match self {
            SnapshotRange::Target { target_key } if target_key == key => true,
            SnapshotRange::Prefix { prefix } if key.starts_with(prefix) => true,
            SnapshotRange::Range { start, end } if shard::in_range(start, end, key) => true,
            _ => false,
        }
    }
}

impl<'a> Default for SnapshotMode<'a> {
    fn default() -> Self {
        SnapshotMode::Start { start_key: None }
    }
}

pub(super) mod keys {
    use sekas_rock::memcomparable;

    const APPLY_STATE: &[u8] = b"APPLY_STATE";
    const DESCRIPTOR: &[u8] = b"DESCRIPTOR";
    const MIGRATE_STATE: &[u8] = b"MIGRATE_STATE";

    pub(crate) struct ParsedMvccKey<'a> {
        pub table_id: u64,
        pub encoded_user_key: &'a [u8],
        pub version: u64,
    }

    #[inline]
    pub fn raw(table_id: u64, key: &[u8]) -> Vec<u8> {
        if key.is_empty() {
            table_id.to_le_bytes().as_slice().to_owned()
        } else {
            mvcc_key(table_id, key, u64::MAX)
        }
    }

    #[inline]
    pub fn mvcc_min_key(table_id: u64, key: &[u8]) -> Vec<u8> {
        mvcc_key(table_id, key, u64::MIN)
    }

    /// Generate mvcc key with the memcomparable format.
    pub fn mvcc_key(table_id: u64, key: &[u8], version: u64) -> Vec<u8> {
        debug_assert!(!key.is_empty());
        let buf_len = 2 * core::mem::size_of::<u64>() + memcomparable::encoded_len(key.len());
        let mut buf = Vec::with_capacity(buf_len);
        buf.extend_from_slice(table_id.to_le_bytes().as_slice());
        memcomparable::append(&mut buf, key);
        buf.extend_from_slice((!version).to_be_bytes().as_slice());
        buf
    }

    /// Extracts user key from the mvcc key.
    pub fn may_revert_mvcc_key(key: &[u8]) -> Option<Vec<u8>> {
        parse_mvcc_key(key).map(|parsed| revert_encoded_user_key(parsed.encoded_user_key))
    }

    pub fn is_mvcc_key(key: &[u8]) -> bool {
        table_id(key).map(|table_id| table_id != super::LOCAL_TABLE_ID).unwrap_or_default()
    }

    pub fn parse_mvcc_key(key: &[u8]) -> Option<ParsedMvccKey<'_>> {
        let table_id = table_id(key)?;
        if table_id == super::LOCAL_TABLE_ID {
            return None;
        }

        const L: usize = core::mem::size_of::<u64>();
        let (_, encoded_user_key, version_bytes) = split_mvcc_key(key)?;
        let mut version_buf = [0u8; L];
        version_buf.copy_from_slice(version_bytes);
        let version = !u64::from_be_bytes(version_buf);

        Some(ParsedMvccKey { table_id, encoded_user_key, version })
    }

    fn table_id(key: &[u8]) -> Option<u64> {
        const L: usize = core::mem::size_of::<u64>();
        if key.len() < L {
            return None;
        }
        let mut buf = [0u8; L];
        buf.copy_from_slice(&key[..L]);
        Some(u64::from_le_bytes(buf))
    }

    fn split_mvcc_key(key: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
        const L: usize = core::mem::size_of::<u64>();
        let len = key.len();
        if len <= 2 * L || !(len - 2 * L).is_multiple_of(9) {
            return None;
        }

        let encoded_user_key = &key[L..(len - L)];
        validate_encoded_user_key(encoded_user_key)?;

        Some((&key[..L], encoded_user_key, &key[(len - L)..]))
    }

    /// Extracts user key from the mvcc key.
    pub fn revert_mvcc_key(key: &[u8]) -> Vec<u8> {
        const L: usize = core::mem::size_of::<u64>();
        let len = key.len();
        debug_assert!(len > 2 * L);
        let encoded_user_key = &key[L..(len - L)];

        debug_assert_eq!(encoded_user_key.len() % 9, 0);
        revert_encoded_user_key(encoded_user_key)
    }

    pub fn revert_encoded_user_key(encoded_user_key: &[u8]) -> Vec<u8> {
        use std::io::{Cursor, Read};

        let num_groups = encoded_user_key.len() / 9;
        let mut buf = Vec::with_capacity(num_groups * 8);
        let mut cursor = Cursor::new(encoded_user_key);
        while !cursor_remaining_is_empty(&cursor) {
            let mut group = [0u8; 9];
            let _ = cursor.read(&mut group[..]).unwrap();
            let num_element = std::cmp::min((group[8] - b'0') as usize, 8);
            buf.extend_from_slice(&group[..num_element]);
        }
        buf
    }

    fn validate_encoded_user_key(encoded_user_key: &[u8]) -> Option<()> {
        if encoded_user_key.is_empty() || !encoded_user_key.len().is_multiple_of(9) {
            return None;
        }
        for group in encoded_user_key.as_chunks::<9>().0 {
            let num_element = group[8].checked_sub(b'0')? as usize;
            if num_element == 0 || num_element > 9 {
                return None;
            }
        }
        Some(())
    }

    fn cursor_remaining_is_empty(cursor: &std::io::Cursor<&[u8]>) -> bool {
        cursor.position() as usize >= cursor.get_ref().len()
    }

    #[inline]
    pub fn apply_state() -> Vec<u8> {
        let mut buf = Vec::with_capacity(core::mem::size_of::<u64>() + APPLY_STATE.len());
        buf.extend_from_slice(super::LOCAL_TABLE_ID.to_le_bytes().as_slice());
        buf.extend_from_slice(APPLY_STATE);
        buf
    }

    #[inline]
    pub fn descriptor() -> Vec<u8> {
        let mut buf = Vec::with_capacity(core::mem::size_of::<u64>() + DESCRIPTOR.len());
        buf.extend_from_slice(super::LOCAL_TABLE_ID.to_le_bytes().as_slice());
        buf.extend_from_slice(DESCRIPTOR);
        buf
    }

    pub fn shard_prefix() -> Vec<u8> {
        let mut key = super::LOCAL_TABLE_ID.to_le_bytes().to_vec();
        key.extend_from_slice(b"SHARD/");
        key
    }

    pub fn shard(shard_id: u64) -> Vec<u8> {
        let mut key = shard_prefix();
        key.extend_from_slice(&shard_id.to_be_bytes());
        key
    }

    #[inline]
    pub fn migrated_key(dest_group_epoch: u64, key: &[u8]) -> Vec<u8> {
        // Each group has its own CF. Finishing or aborting a migration advances its
        // epoch.
        const PREFIX: &[u8] = b"MIGRATED_KEY";
        let mut marker = Vec::with_capacity(16 + PREFIX.len() + key.len());
        marker.extend_from_slice(&super::LOCAL_TABLE_ID.to_le_bytes());
        marker.extend_from_slice(PREFIX);
        marker.extend_from_slice(&dest_group_epoch.to_be_bytes());
        marker.extend_from_slice(key);
        marker
    }

    pub fn move_shard_state() -> Vec<u8> {
        let mut buf = Vec::with_capacity(core::mem::size_of::<u64>() + MIGRATE_STATE.len());
        buf.extend_from_slice(super::LOCAL_TABLE_ID.to_le_bytes().as_slice());
        buf.extend_from_slice(MIGRATE_STATE);
        buf
    }
}

mod values {
    pub(super) const DATA: u8 = 0;
    pub(super) const TOMBSTONE: u8 = 1;

    #[inline]
    pub fn tombstone() -> &'static [u8] {
        &[TOMBSTONE]
    }

    pub fn data(v: &[u8]) -> Vec<u8> {
        let mut buf = Vec::with_capacity(v.len() + 1);
        buf.push(DATA);
        buf.extend_from_slice(v);
        buf
    }
}

impl<'a, 'b> rocksdb::WriteBatchIterator for ColumnFamilyDecorator<'a, 'b> {
    fn put(&mut self, key: Box<[u8]>, value: Box<[u8]>) {
        self.wb.put_cf(&self.cf_handle, key, value);
    }

    fn delete(&mut self, key: Box<[u8]>) {
        self.wb.delete_cf(&self.cf_handle, key);
    }
}

impl WriteBatch {
    pub(crate) fn delete_version(&mut self, shard: &ShardDesc, key: &[u8], version: u64) {
        debug_assert_ne!(shard.table_id, LOCAL_TABLE_ID);
        debug_assert!(shard::belong_to(shard, key));
        self.delete(keys::mvcc_key(shard.table_id, key, version));
    }

    #[inline]
    pub fn new(content: &[u8]) -> Self {
        WriteBatch { inner: rocksdb::WriteBatch::from_data(content), delete_ranges: Vec::new() }
    }

    #[inline]
    pub fn delete_range(&mut self, start: Vec<u8>, end: Vec<u8>) {
        self.delete_ranges.push((start, end));
    }

    pub fn mark_migrated_key(&mut self, epoch: u64, key: &[u8]) {
        self.put(keys::migrated_key(epoch, key), []);
    }

    pub fn clear_migrated_keys(&mut self, epoch: u64) {
        let start = keys::migrated_key(epoch, &[]);
        let end = lexical::lexical_next_boundary(&start);
        self.delete_range(start, end);
    }

    /// Remove pending writes in a shard while preserving all scheduled
    /// deletions.
    pub fn remove_puts_in_range(&mut self, start: &[u8], end: &[u8]) {
        if self.inner.is_empty() {
            return;
        }

        struct Filter<'a> {
            start: &'a [u8],
            end: &'a [u8],
            batch: rocksdb::WriteBatch,
        }

        impl rocksdb::WriteBatchIterator for Filter<'_> {
            fn put(&mut self, key: Box<[u8]>, value: Box<[u8]>) {
                if key.as_ref() < self.start || key.as_ref() >= self.end {
                    self.batch.put(key, value);
                }
            }

            fn delete(&mut self, key: Box<[u8]>) {
                self.batch.delete(key);
            }
        }

        let mut filter = Filter { start, end, batch: rocksdb::WriteBatch::default() };
        self.inner.iterate(&mut filter);
        self.inner = filter.batch;
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty() && self.delete_ranges.is_empty()
    }
}

impl Deref for WriteBatch {
    type Target = rocksdb::WriteBatch;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for WriteBatch {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl GroupEngineCore {
    fn publish_gc_version(&self) {
        // Compaction reads only this watermark and does not take the engine lock.
        self.cf.gc_version.store(self.metadata.desc.gc_version, Ordering::Relaxed);
    }

    fn readable_shard(&self, id: u64) -> Option<&ShardDesc> {
        self.metadata.shards.get(&id).or_else(|| {
            self.incoming_shard(self.move_shard_state.as_ref()).filter(|shard| shard.id == id)
        })
    }

    fn incoming_shard<'a>(&self, state: Option<&'a MoveShardState>) -> Option<&'a ShardDesc> {
        let movement = state.filter(|state| state.is_active())?.get_move_shard_desc();
        (movement.dest_group_id == self.metadata.desc.id).then(|| movement.get_shard_desc())
    }

    fn apply(&mut self, states: WriteStates) {
        if let Some(group) = states.group {
            self.metadata.desc = group;
            self.publish_gc_version();
        }
        for (id, shard) in states.shards {
            match shard {
                Some(shard) => {
                    self.metadata.shards.insert(id, shard);
                }
                None => {
                    self.metadata.shards.remove(&id);
                }
            }
        }
        if let Some(state) = states.move_shard_state {
            self.move_shard_state = state.is_active().then_some(state);
        }
    }
}

impl WriteStates {
    fn write(&self, wb: &mut rocksdb::WriteBatch, cf_handle: &impl rocksdb::AsColumnFamilyRef) {
        if let Some(apply_state) = &self.apply_state {
            wb.put_cf(cf_handle, keys::apply_state(), apply_state.encode_to_vec());
        }
        if let Some(group) = &self.group {
            wb.put_cf(cf_handle, keys::descriptor(), group.encode_to_vec());
        }
        for (&id, shard) in &self.shards {
            match shard {
                Some(shard) => wb.put_cf(cf_handle, keys::shard(id), shard.encode_to_vec()),
                None => wb.delete_cf(cf_handle, keys::shard(id)),
            }
        }
        if let Some(move_shard_state) = &self.move_shard_state {
            // Moving shard in abort or finish steps are not persisted.
            if move_shard_state.is_active() {
                wb.put_cf(cf_handle, keys::move_shard_state(), move_shard_state.encode_to_vec());
            } else {
                wb.delete_cf(cf_handle, keys::move_shard_state());
            }
        }
    }
}

impl SlowIoGuard {
    fn new(threshold: u64) -> Self {
        use rocksdb::perf::*;

        set_perf_stats(PerfStatsLevel::EnableTime);
        SlowIoGuard { threshold, start: Instant::now() }
    }
}

impl Drop for SlowIoGuard {
    fn drop(&mut self) {
        use rocksdb::perf::*;

        let mut perf_ctx = PerfContext::default();
        if self.start.elapsed() >= Duration::from_millis(self.threshold) {
            warn!("rocksdb slow io: {}", perf_ctx.report(true));
        }

        perf_ctx.reset();
        set_perf_stats(PerfStatsLevel::Disable);
    }
}

mod internal {
    use super::*;

    pub(super) fn descriptor(
        db: &RawDb,
        cf_handle: &impl rocksdb::AsColumnFamilyRef,
    ) -> Result<GroupDesc> {
        let value = db
            .get_pinned_cf(cf_handle, keys::descriptor())?
            .ok_or_else(|| Error::InvalidData("group engine has no descriptor".into()))?;
        Ok(GroupDesc::decode(value.as_ref())?)
    }

    pub(super) fn move_shard_state(
        db: &RawDb,
        cf_handle: &impl rocksdb::AsColumnFamilyRef,
    ) -> Result<Option<MoveShardState>> {
        if let Some(v) = db.get_pinned_cf(cf_handle, keys::move_shard_state())? {
            Ok(Some(MoveShardState::decode(v.as_ref())?))
        } else {
            Ok(None)
        }
    }

    pub(super) fn flushed_apply_state(
        db: &RawDb,
        cf_handle: &impl rocksdb::AsColumnFamilyRef,
    ) -> Result<ApplyState> {
        use rocksdb::{ReadOptions, ReadTier};
        let mut opt = ReadOptions::default();
        opt.set_read_tier(ReadTier::Persisted);
        let value =
            db.get_pinned_cf_opt(cf_handle, keys::apply_state(), &opt)?.ok_or_else(|| {
                Error::InvalidData("group engine has no persisted apply state".into())
            })?;
        Ok(ApplyState::decode(value.as_ref())?)
    }

    pub(super) fn owned_shards(
        db: &RawDb,
        cf: &impl rocksdb::AsColumnFamilyRef,
        group_id: u64,
    ) -> Result<HashMap<u64, ShardDesc>> {
        use rocksdb::{Direction, IteratorMode, ReadOptions};
        let prefix = keys::shard_prefix();
        let mut opts = ReadOptions::default();
        opts.set_iterate_upper_bound(lexical::lexical_next_boundary(&prefix));
        let iter = db.iterator_cf_opt(cf, opts, IteratorMode::From(&prefix, Direction::Forward));
        let mut shards = HashMap::new();
        for item in iter {
            let (key, value) = item?;
            let desc = ShardDesc::decode(value.as_ref())?;
            if desc.group_id != group_id || key.as_ref() != keys::shard(desc.id) {
                return Err(Error::InvalidData(format!(
                    "invalid shard {} in group {group_id}",
                    desc.id
                )));
            }
            shards.insert(desc.id, desc);
        }
        Ok(shards)
    }
}

#[cfg(test)]
fn next_message<T: prost::Message + Default>(
    db_iter: &mut rocksdb::DBIterator<'_>,
    key: &[u8],
) -> Result<T> {
    use rocksdb::{Direction, IteratorMode};

    db_iter.set_mode(IteratorMode::From(key, Direction::Forward));
    match db_iter.next() {
        Some(Ok((_, value))) => Ok(T::decode(&*value).expect("should encoded with T")),
        Some(Err(err)) => Err(err.into()),
        None => Err(Error::InvalidData("no such key exists".into())),
    }
}

fn estimate_user_split_key(estimated_split_keys: &[Vec<u8>]) -> Option<Vec<u8>> {
    if estimated_split_keys.is_empty() {
        return None;
    }

    let split_point = estimated_split_keys.len() / 2;
    let right = keys::may_revert_mvcc_key(&estimated_split_keys[split_point])?;
    for key in estimated_split_keys[..split_point].iter().rev() {
        let left = keys::may_revert_mvcc_key(key)?;
        if left < right {
            return Some(shortest_separator_prefix(&left, &right));
        }
    }

    Some(right)
}

fn estimate_user_split_key_by_size(
    raw_db: &RawDb,
    cf_handle: &impl rocksdb::AsColumnFamilyRef,
    start: &[u8],
    estimated_split_keys: &[Vec<u8>],
    target_size: u64,
) -> Result<Option<Vec<u8>>> {
    if estimated_split_keys.is_empty() {
        return Ok(None);
    }

    for (idx, key) in estimated_split_keys.iter().enumerate() {
        let approximate_size = raw_db.get_approximate_size(cf_handle, start, key)?;
        if approximate_size < target_size {
            continue;
        }

        let Some(right) = keys::may_revert_mvcc_key(key) else {
            return Ok(None);
        };
        for key in estimated_split_keys[..idx].iter().rev() {
            let Some(left) = keys::may_revert_mvcc_key(key) else {
                return Ok(None);
            };
            if left < right {
                return Ok(Some(shortest_separator_prefix(&left, &right)));
            }
        }

        return Ok(Some(right));
    }

    Ok(None)
}

fn shortest_separator_prefix(left: &[u8], right: &[u8]) -> Vec<u8> {
    debug_assert!(left < right);

    let mut pos = 0;
    while pos < left.len() && pos < right.len() && left[pos] == right[pos] {
        pos += 1;
    }

    right[..=pos].to_vec()
}

#[cfg(test)]
mod tests {
    use sekas_rock::fn_name;

    use super::*;
    use crate::testutil::TempDir;

    async fn create_engine(group_id: u64, shard_id: u64, path: &Path) -> GroupEngine {
        create_engine_with_range(group_id, shard_id, vec![], vec![], path).await
    }

    async fn create_engine_with_range(
        group_id: u64,
        shard_id: u64,
        start: Vec<u8>,
        end: Vec<u8>,
        path: &Path,
    ) -> GroupEngine {
        use crate::bootstrap::open_engine_with_default_config;

        let db_dir = path.join("db");
        let db = open_engine_with_default_config(db_dir).unwrap();
        let db = Arc::new(db);
        let group_engine =
            GroupEngine::create(&EngineConfig::default(), db.clone(), group_id, shard_id)
                .await
                .unwrap();

        let wb = WriteBatch::default();
        let states = group_engine.replace_topology(GroupTopology {
            id: group_id,
            shards: vec![ShardDesc::with_range(shard_id, 1, start, end)],
            ..Default::default()
        });

        group_engine.commit(wb, states, false).unwrap();

        group_engine
    }

    #[test]
    fn memory_comparable_format() {
        struct Less {
            left: &'static [u8],
            left_version: u64,
            right: &'static [u8],
            right_version: u64,
        }

        let tests = [
            // 1. compare version
            Less { left: b"1", left_version: 1, right: b"1", right_version: 0 },
            Less { left: b"1", left_version: 256, right: b"1", right_version: 255 },
            Less { left: b"12345678", left_version: 256, right: b"12345678", right_version: 255 },
            Less { left: b"123456789", left_version: 256, right: b"123456789", right_version: 255 },
            // 2. different length
            Less {
                left: b"12345678",
                left_version: u64::MAX,
                right: b"123456789",
                right_version: 0,
            },
            Less {
                left: b"12345678",
                left_version: u64::MAX,
                right: b"12345678\x00",
                right_version: 0,
            },
            Less {
                left: b"12345678",
                left_version: u64::MAX,
                right: b"12345678\x00\x00\x00\x00\x00\x00\x00\x00",
                right_version: 0,
            },
            Less {
                left: b"12345678\x00\x00\x00",
                left_version: 0,
                right: b"12345678\x00\x00\x00\x00",
                right_version: 0,
            },
        ];
        for (idx, t) in tests.iter().enumerate() {
            let left = keys::mvcc_key(0, t.left, t.left_version);
            let right = keys::mvcc_key(0, t.right, t.right_version);
            assert!(left < right, "index {}, left {:?}, right {:?}", idx, left, right);
        }
    }

    #[sekas_macro::test]
    async fn create_and_drop_engine() {
        let dir = TempDir::new(fn_name!()).unwrap();

        let group_id = 1;
        let replica_id = 1;

        let engine = create_engine(group_id, replica_id, dir.path()).await;
        let raw_db = engine.raw_db.clone();
        let name = engine.column_family();

        GroupEngine::open(
            &EngineConfig::default(),
            raw_db.clone(),
            group_id,
            replica_id,
            name.clone(),
        )
        .await
        .unwrap();
        raw_db.drop_cf(&name).unwrap();
        assert!(
            GroupEngine::open(&EngineConfig::default(), raw_db, group_id, replica_id, name)
                .await
                .is_err()
        );
    }

    #[sekas_macro::test]
    async fn compaction_uses_applied_gc_version_per_column_family() {
        fn compact_versions(engine: &GroupEngine, user_key: &[u8]) -> Vec<u64> {
            let versions = [80, 50, 20];
            let mut writes = WriteBatch::default();
            for version in versions {
                writes.put(keys::mvcc_key(1, user_key, version), b"value");
            }
            engine.commit(writes, WriteStates::default(), true).unwrap();

            let cf = engine.cf_handle();
            let db = &engine.raw_db;
            let mut options = rocksdb::CompactOptions::default();
            options.set_bottommost_level_compaction(rocksdb::BottommostLevelCompaction::Force);
            db.db.compact_range_cf_opt(&cf, None::<&[u8]>, None::<&[u8]>, &options);
            versions
                .into_iter()
                .filter(|&version| {
                    db.get_pinned_cf(&cf, keys::mvcc_key(1, user_key, version)).unwrap().is_some()
                })
                .collect()
        }

        let dir = TempDir::new(fn_name!()).unwrap();
        let cfg = EngineConfig::default();
        let cf_name = {
            let db =
                Arc::new(crate::bootstrap::open_engine_with_default_config(dir.path()).unwrap());
            let first = GroupEngine::create(&cfg, db.clone(), 1, 1).await.unwrap();
            let second = GroupEngine::create(&cfg, db.clone(), 2, 2).await.unwrap();
            assert_eq!(compact_versions(&first, b"before-watermark"), [80, 50, 20]);

            let mut group = first.group_desc();
            group.gc_version = 60;
            let states = WriteStates { group: Some(group), ..Default::default() };
            first.commit(WriteBatch::default(), states, true).unwrap();

            assert_eq!(compact_versions(&first, b"after-watermark"), [80, 50]);
            assert_eq!(compact_versions(&second, b"after-watermark"), [80, 50, 20]);

            let follower = GroupEngine::create(&cfg, db, 1, 3).await.unwrap();
            let directory = dir.path().join("snapshot");
            let meta = first.export_snapshot(&directory, 0).unwrap();
            let prepared =
                crate::replica::fsm::prepare_snapshot(&follower, &directory, &meta).unwrap();
            follower.activate_snapshot(prepared).unwrap();
            assert_eq!(compact_versions(&follower, b"after-snapshot"), [80, 50]);
            first.column_family()
        };

        let db = Arc::new(crate::bootstrap::open_engine_with_default_config(dir.path()).unwrap());
        let reopened = GroupEngine::open(&cfg, db, 1, 1, cf_name).await.unwrap();
        assert_eq!(compact_versions(&reopened, b"after-restart"), [80, 50]);
    }

    #[sekas_macro::test]
    async fn pinned_sst_version_keeps_state_across_flush() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_engine(1, 1, dir.path()).await;
        let cf = engine.cf_handle();
        engine.raw_db.flush_cf(&cf).unwrap();
        let mut older = engine.raw_db.db.pin_sst_version(&cf).unwrap();
        let old_files = older.files().unwrap();

        let state = ApplyState { index: 7, term: 1 };
        engine
            .commit(
                WriteBatch::default(),
                WriteStates { apply_state: Some(state), ..Default::default() },
                false,
            )
            .unwrap();
        engine.raw_db.flush_cf(&cf).unwrap();
        let mut newer = engine.raw_db.db.pin_sst_version(&cf).unwrap();

        assert_eq!(
            ApplyState::decode(older.get(&keys::apply_state()).unwrap().as_slice()).unwrap().index,
            0
        );
        assert_eq!(
            ApplyState::decode(newer.get(&keys::apply_state()).unwrap().as_slice()).unwrap(),
            state
        );
        assert!(
            newer
                .files()
                .unwrap()
                .iter()
                .any(|file| { old_files.iter().all(|old_file| old_file.name != file.name) })
        );
        assert!(old_files.iter().all(|file| file.directory.join(&file.name).is_file()));
    }

    #[sekas_macro::test]
    async fn retired_cf_waits_for_readers() {
        use sekas_runtime::time::{sleep, timeout};

        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_engine(1, 1, dir.path()).await;
        let db = &engine.raw_db;
        let old_cf = engine.column_family();
        db.set_active_cf(1, &old_cf).unwrap();
        let replacement =
            GroupEngine::create(&EngineConfig::default(), db.clone(), 1, 1).await.unwrap();
        let new_cf = replacement.column_family();
        drop(replacement);
        let core = GroupEngine::load_core(db.clone(), new_cf.clone(), 1).unwrap();
        let mut reader = engine.raw_iter().unwrap();

        engine.activate_snapshot(PreparedGroupSnapshot(core, ApplyState::default())).unwrap();
        db.recycle_retired_group_cfs();
        assert!(db.list_cfs().unwrap().contains(&old_cf));
        assert!(reader.next().unwrap().is_ok());
        drop(reader);

        let _recycler = db.start_cf_recycler();
        timeout(Duration::from_secs(5), async {
            while db.list_cfs().unwrap().contains(&old_cf) {
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(db.active_cf(1).unwrap().as_deref(), Some(new_cf.as_str()));
        assert!(db.cf_handle(&new_cf).is_some());
    }

    #[sekas_macro::test]
    async fn mvcc_iterator() {
        struct Payload {
            key: &'static [u8],
            version: u64,
        }

        let payloads = vec![
            Payload { key: b"123456", version: 1 },
            Payload { key: b"123456", version: 5 },
            Payload { key: b"123456", version: 256 },
            Payload { key: b"123456789", version: 0 },
        ];

        let dir = TempDir::new(fn_name!()).unwrap();
        let group_engine = create_engine(1, 1, dir.path()).await;
        let mut wb = WriteBatch::default();
        for payload in &payloads {
            group_engine.put(&mut wb, 1, payload.key, b"", payload.version).unwrap();
        }
        group_engine.commit(wb, WriteStates::default(), false).unwrap();

        let mut snapshot = group_engine.snapshot(1, SnapshotMode::default()).unwrap();
        {
            // key 123456
            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            let entry = mvcc_iter.next().unwrap().unwrap();
            assert_eq!(entry.user_key(), b"123456");
            assert_eq!(entry.version(), 256);

            let entry = mvcc_iter.next().unwrap().unwrap();
            assert_eq!(entry.user_key(), b"123456");
            assert_eq!(entry.version(), 5);

            let entry = mvcc_iter.next().unwrap().unwrap();
            assert_eq!(entry.user_key(), b"123456");
            assert_eq!(entry.version(), 1);

            assert!(mvcc_iter.next().is_none());
        }

        {
            // key 123456789
            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            let entry = mvcc_iter.next().unwrap().unwrap();
            assert_eq!(entry.user_key(), b"123456789");
            assert_eq!(entry.version(), 0);

            assert!(mvcc_iter.next().is_none());
        }
    }

    #[sekas_macro::test]
    async fn user_key_iterator() {
        struct Payload {
            key: &'static [u8],
            version: u64,
        }

        let payloads = vec![
            Payload { key: b"123456", version: 1 },
            Payload { key: b"123456", version: 5 },
            Payload { key: b"123456", version: 256 },
            Payload { key: b"123456789", version: 0 },
        ];

        let dir = TempDir::new(fn_name!()).unwrap();
        let group_engine = create_engine(1, 1, dir.path()).await;
        let mut wb = WriteBatch::default();
        for payload in &payloads {
            group_engine.put(&mut wb, 1, payload.key, b"", payload.version).unwrap();
        }
        group_engine.commit(wb, WriteStates::default(), false).unwrap();

        let mut snapshot = group_engine.snapshot(1, SnapshotMode::default()).unwrap();
        {
            // key 123456
            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            let entry = mvcc_iter.next().unwrap().unwrap();
            assert_eq!(entry.user_key(), b"123456");
            assert_eq!(entry.version(), 256);
        }

        {
            // key 123456789, user_data_iter should skip the iterated keys.
            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            let entry = mvcc_iter.next().unwrap().unwrap();
            assert_eq!(entry.user_key(), b"123456789");
            assert_eq!(entry.version(), 0);

            assert!(mvcc_iter.next().is_none());
        }
    }

    #[sekas_macro::test]
    async fn iterate_target_key() {
        struct Payload {
            key: &'static [u8],
            version: u64,
        }

        let payloads = vec![
            Payload { key: b"123456", version: 1 },
            Payload { key: b"123456", version: 5 },
            Payload { key: b"123456", version: 256 },
            Payload { key: b"123456789", version: 0 },
        ];

        let dir = TempDir::new(fn_name!()).unwrap();
        let group_engine = create_engine(1, 1, dir.path()).await;
        let mut wb = WriteBatch::default();
        for payload in &payloads {
            group_engine.put(&mut wb, 1, payload.key, b"", payload.version).unwrap();
        }
        group_engine.commit(wb, WriteStates::default(), false).unwrap();

        {
            // Target key `123456`
            let snapshot_mode = SnapshotMode::Key { key: b"123456" };
            let mut snapshot = group_engine.snapshot(1, snapshot_mode).unwrap();
            assert!(snapshot.next().is_some());
            assert!(snapshot.next().is_none());
        }

        {
            // Target key `123456789`
            let snapshot_mode = SnapshotMode::Key { key: b"123456789" };
            let mut snapshot = group_engine.snapshot(1, snapshot_mode).unwrap();
            assert!(snapshot.next().is_some());
            assert!(snapshot.next().is_none());
        }

        {
            // Target to an not existed key
            let snapshot_mode = SnapshotMode::Key { key: b"???" };
            let mut snapshot = group_engine.snapshot(1, snapshot_mode).unwrap();
            assert!(snapshot.next().is_none());
        }
    }

    #[sekas_macro::test]
    async fn iterate_with_prefix() {
        struct Payload {
            key: &'static [u8],
            version: u64,
        }

        let payloads = vec![
            Payload { key: b"123455", version: 1 },
            Payload { key: b"123456", version: 1 },
            Payload { key: b"123456", version: 5 },
            Payload { key: b"123456", version: 256 },
            Payload { key: b"123456789", version: 0 },
            Payload { key: b"123457789", version: 0 },
        ];

        let dir = TempDir::new(fn_name!()).unwrap();
        let group_engine = create_engine(1, 1, dir.path()).await;
        let mut wb = WriteBatch::default();
        for payload in &payloads {
            group_engine.put(&mut wb, 1, payload.key, b"", payload.version).unwrap();
        }
        group_engine.commit(wb, WriteStates::default(), false).unwrap();

        {
            // Scan with prefix.
            let prefix = b"123456";
            let snapshot_mode = SnapshotMode::Prefix { key: prefix };
            let mut snapshot = group_engine.snapshot(1, snapshot_mode).unwrap();

            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            let first_key = mvcc_iter.next();
            assert!(matches!(first_key, Some(Ok(entry)) if entry.user_key() == prefix));
            assert!(mvcc_iter.next().is_some());

            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            assert!(matches!(mvcc_iter.next(), Some(Ok(entry)) if entry.user_key == b"123456789"));
            assert!(mvcc_iter.next().is_none());
        }

        {
            // Scan with non-exists prefix
            let prefix = b"1234577890";
            let snapshot_mode = SnapshotMode::Prefix { key: prefix };
            let mut snapshot = group_engine.snapshot(1, snapshot_mode).unwrap();
            assert!(snapshot.next().is_none());
        }

        {
            // Scan with empty prefix should returns all.
            let prefix = b"";
            let snapshot_mode = SnapshotMode::Prefix { key: prefix };
            let mut snapshot = group_engine.snapshot(1, snapshot_mode).unwrap();

            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            let first_key = mvcc_iter.next();
            assert!(matches!(first_key, Some(Ok(entry)) if entry.user_key() == b"123455"));

            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            assert!(matches!(mvcc_iter.next(), Some(Ok(entry)) if entry.user_key == b"123456"));
            assert!(mvcc_iter.next().is_some());

            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            assert!(matches!(mvcc_iter.next(), Some(Ok(entry)) if entry.user_key == b"123456789"));

            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            assert!(matches!(mvcc_iter.next(), Some(Ok(entry)) if entry.user_key == b"123457789"));
        }
    }

    #[sekas_macro::test]
    async fn iterate_from_start_point() {
        struct Payload {
            key: &'static [u8],
            version: u64,
        }

        let payloads = vec![
            Payload { key: b"123455", version: 1 },
            Payload { key: b"123456", version: 1 },
            Payload { key: b"123456", version: 5 },
            Payload { key: b"123456", version: 256 },
            Payload { key: b"123456789", version: 0 },
            Payload { key: b"123457789", version: 0 },
        ];

        let dir = TempDir::new(fn_name!()).unwrap();
        let group_engine = create_engine(1, 1, dir.path()).await;
        let mut wb = WriteBatch::default();
        for payload in &payloads {
            group_engine.put(&mut wb, 1, payload.key, b"", payload.version).unwrap();
        }
        group_engine.commit(wb, WriteStates::default(), false).unwrap();

        {
            // Scan with prefix.
            let prefix = b"123456";
            let snapshot_mode = SnapshotMode::Start { start_key: Some(prefix) };
            let mut snapshot = group_engine.snapshot(1, snapshot_mode).unwrap();

            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            let first_key = mvcc_iter.next();
            assert!(matches!(first_key, Some(Ok(entry)) if entry.user_key() == prefix));
            assert!(mvcc_iter.next().is_some());

            let mut mvcc_iter = snapshot.next().unwrap().unwrap();
            assert!(matches!(mvcc_iter.next(), Some(Ok(entry)) if entry.user_key == b"123456789"));
            assert!(mvcc_iter.next().is_none());
        }

        {
            // Scan with non-exists key
            let prefix = b"1234577890";
            let snapshot_mode = SnapshotMode::Start { start_key: Some(prefix) };
            let mut snapshot = group_engine.snapshot(1, snapshot_mode).unwrap();
            assert!(snapshot.next().is_none());
        }
    }

    #[sekas_macro::test]
    async fn iterate_in_range() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let group_engine = create_engine(1, 1, dir.path()).await;
        let mut wb = WriteBatch::default();
        group_engine.put(&mut wb, 1, b"a", b"", 123).unwrap();
        group_engine.tombstone(&mut wb, 1, b"a", 124).unwrap();
        group_engine.put(&mut wb, 1, b"b", b"123", 123).unwrap();
        group_engine.put(&mut wb, 1, b"b", b"124", 124).unwrap();
        group_engine.commit(wb, WriteStates::default(), false).unwrap();

        // Add new shard
        let wb = WriteBatch::default();
        let states = group_engine.replace_topology(GroupTopology {
            id: 1,
            shards: vec![
                ShardDesc::with_range(1, 1, vec![], vec![b'b']),
                ShardDesc::with_range(2, 1, vec![b'b'], vec![]),
            ],
            ..Default::default()
        });

        group_engine.commit(wb, states, false).unwrap();

        // Iterate shard 1
        let snapshot_mode = SnapshotMode::default();
        let mut snapshot = group_engine.snapshot(1, snapshot_mode).unwrap();
        let mut mvcc_key_iter = snapshot.next().unwrap().unwrap();
        let entry = mvcc_key_iter.next().unwrap().unwrap();
        assert_eq!(entry.user_key(), b"a");
        assert!(snapshot.next().is_none());

        // Iterate shard 2
        let snapshot_mode = SnapshotMode::default();
        let mut snapshot = group_engine.snapshot(2, snapshot_mode).unwrap();
        let mut mvcc_key_iter = snapshot.next().unwrap().unwrap();
        let entry = mvcc_key_iter.next().unwrap().unwrap();
        assert_eq!(entry.user_key(), b"b");
        assert!(snapshot.next().is_none());
    }

    #[sekas_macro::test]
    async fn raw_iterate_all() {
        #[derive(Debug)]
        struct Payload {
            key: &'static [u8],
            version: u64,
        }

        let payloads = vec![
            Payload { key: b"123455", version: 1 },
            Payload { key: b"123456", version: 256 },
            Payload { key: b"123456", version: 5 },
            Payload { key: b"123456", version: 1 },
            Payload { key: b"123456789", version: 0 },
            Payload { key: b"123457789", version: 0 },
        ];

        let dir = TempDir::new(fn_name!()).unwrap();
        let group_engine = create_engine(1, 1, dir.path()).await;
        let mut wb = WriteBatch::default();
        for payload in &payloads {
            group_engine.put(&mut wb, 1, payload.key, b"", payload.version).unwrap();
        }
        group_engine.commit(wb, WriteStates::default(), false).unwrap();

        let mut iter = group_engine.raw_iter().unwrap();

        // First is the local table datum.
        let (k, _) = iter.next().unwrap().unwrap();
        assert!(k[..] == keys::apply_state());
        let (k, _) = iter.next().unwrap().unwrap();
        assert!(k[..] == keys::descriptor());
        let (key, value) = iter.next().unwrap().unwrap();
        assert_eq!(key.as_ref(), keys::shard(1));
        assert_eq!(ShardDesc::decode(value.as_ref()).unwrap().group_id, 1);

        // The user payloads.
        for payload in &payloads {
            let (k, _) = iter.next().unwrap().unwrap();
            let table_id = group_engine.shard_desc(1).unwrap().table_id;
            let expect_key = keys::mvcc_key(table_id, payload.key, payload.version);
            assert!(
                k[..] == expect_key,
                "expect {expect_key:?}, but got {k:?}, payload {payload:?}",
            );
        }
        assert!(iter.next().is_none());
    }

    #[sekas_macro::test]
    async fn get_latest_version() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let group_engine = create_engine(1, 1, dir.path()).await;

        {
            // Only return the last visible version.
            let mut wb = WriteBatch::default();
            group_engine.put(&mut wb, 1, b"a12345678", b"", 123).unwrap();
            group_engine.tombstone(&mut wb, 1, b"a12345678", 124).unwrap();
            group_engine.put(&mut wb, 1, b"b12345678", b"123", 123).unwrap();
            group_engine.put(&mut wb, 1, b"b12345678", b"124", 124).unwrap();
            group_engine.commit(wb, WriteStates::default(), false).unwrap();

            let v = group_engine.get(1, b"a12345678").await.unwrap();
            assert!(matches!(v, Some(value) if value.content.is_none()));

            let v = group_engine.get(1, b"b12345678").await.unwrap();
            assert!(matches!(v, Some(value) if value.content.is_some()));

            let v = group_engine.get(1, b"c").await.unwrap();
            assert!(v.is_none());
        }

        {
            // Put with old version is not visible.
            let mut wb = WriteBatch::default();
            group_engine.put(&mut wb, 1, b"a12345678", b"123", 122).unwrap();
            group_engine.delete(&mut wb, 1, b"b12345678", 122).unwrap();
            group_engine.commit(wb, WriteStates::default(), false).unwrap();

            let v = group_engine.get(1, b"a12345678").await.unwrap();
            assert!(matches!(v, Some(value) if value.content.is_none()));

            let v = group_engine.get(1, b"b12345678").await.unwrap();
            assert!(matches!(v, Some(value) if value.version == 124 && value.content.is_some()));
        }
    }

    #[sekas_macro::test]
    async fn cf_id_irrelevant_write_batch() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine_1 = create_engine(1, 1, dir.path().join("1").as_path()).await;
        let engine_2 = create_engine(1, 1, dir.path().join("2").as_path()).await;

        // Put in engine 1, commit in engine 2.
        let mut wb = WriteBatch::default();
        engine_1.put(&mut wb, 1, b"a", b"", 123).unwrap();
        engine_1.put(&mut wb, 1, b"b", b"123", 123).unwrap();

        engine_2.commit(wb, WriteStates::default(), false).unwrap();
    }

    #[sekas_macro::test]
    async fn commit_with_write_states() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_engine(1, 1, dir.path().join("1").as_path()).await;

        {
            // with apply state.
            let states = WriteStates {
                apply_state: Some(ApplyState { index: 10, term: 10 }),
                ..Default::default()
            };
            engine.commit(WriteBatch::default(), states, false).unwrap();
        }

        {
            // with move shard state
            let move_shard_state = MoveShardState {
                move_shard: Some(MoveShardDesc {
                    shard_desc: Some(ShardDesc::whole(1, 1)),
                    src_group_id: 1,
                    src_group_epoch: 1,
                    dest_group_id: 2,
                    dest_group_epoch: 2,
                }),
                last_moved_key: None,
                step: MoveShardStep::Prepare.into(),
            };
            let states = WriteStates {
                move_shard_state: Some(move_shard_state.clone()),
                ..Default::default()
            };
            engine.commit(WriteBatch::default(), states, false).unwrap();

            let read_state = engine.move_shard_state();
            assert!(matches!(read_state, Some(state) if state == move_shard_state));
        }
    }

    fn commit_values(engine: &GroupEngine, key: &[u8], values: &[Value]) {
        let mut wb = WriteBatch::default();
        for Value { version, content } in values {
            if let Some(value) = content {
                engine.put(&mut wb, 1, key, value, *version).unwrap();
            } else {
                engine.tombstone(&mut wb, 1, key, *version).unwrap();
            }
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();
    }

    #[sekas_macro::test]
    async fn test_read_shard_all_versions() {
        let cases = vec![
            // empty values.
            vec![],
            // a tombstone.
            vec![Value { version: 1, content: None }],
            // a write.
            vec![Value { version: 1, content: Some(vec![b'1']) }],
            // a write overwrite a tombstone.
            vec![
                Value { version: 2, content: Some(vec![b'1']) },
                Value { version: 1, content: None },
            ],
            // a tombstone overwrite a write.
            vec![
                Value { version: 2, content: None },
                Value { version: 1, content: Some(vec![b'1']) },
            ],
        ];

        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_engine(1, 1, dir.path().join("1").as_path()).await;
        for (idx, case) in cases.into_iter().enumerate() {
            let key = idx.to_string();
            commit_values(&engine, key.as_bytes(), &case);

            let value_set = engine.get_all_versions(1, key.as_bytes()).unwrap();
            assert_eq!(value_set.values, case, "idx = {idx}");
        }
    }

    #[test]
    fn parse_mvcc_key_rejects_local_metadata_key() {
        assert!(!keys::is_mvcc_key(&keys::descriptor()));
        assert!(keys::parse_mvcc_key(&keys::descriptor()).is_none());
    }

    #[test]
    fn is_mvcc_key_is_based_on_table_id() {
        let non_local_prefix_only = 1_u64.to_le_bytes();
        assert!(keys::is_mvcc_key(&non_local_prefix_only));
        assert!(keys::parse_mvcc_key(&non_local_prefix_only).is_none());
    }

    #[test]
    fn parse_mvcc_key_supports_long_user_key() {
        let key = b"123456789";
        let mvcc_key = keys::mvcc_key(1, key, 123);
        assert!(keys::is_mvcc_key(&mvcc_key));
        let parsed = keys::parse_mvcc_key(&mvcc_key).unwrap();
        assert_eq!(parsed.table_id, 1);
        assert_eq!(keys::revert_encoded_user_key(parsed.encoded_user_key), key);
        assert_eq!(parsed.version, 123);
    }

    #[test]
    fn estimate_user_split_key_returns_short_separator_prefix() {
        let estimated_split_keys = vec![
            keys::mvcc_key(1, b"user/00001234", 20),
            keys::mvcc_key(1, b"user/00001234", 10),
            keys::mvcc_key(1, b"user/00005678", 20),
            keys::mvcc_key(1, b"user/00009999", 20),
        ];

        let split_key = estimate_user_split_key(&estimated_split_keys).unwrap();
        assert_eq!(split_key, b"user/00005");
        assert!(b"user/00001234".as_slice() < split_key.as_slice());
        assert!(split_key.as_slice() <= b"user/00005678".as_slice());
    }

    #[test]
    fn estimate_user_split_key_keeps_raw_sample_midpoint() {
        let estimated_split_keys = vec![
            keys::mvcc_key(1, b"user/00001000", 20),
            keys::mvcc_key(1, b"user/00001000", 10),
            keys::mvcc_key(1, b"user/00001000", 5),
            keys::mvcc_key(1, b"user/00002000", 20),
            keys::mvcc_key(1, b"user/00009000", 20),
        ];

        let split_key = estimate_user_split_key(&estimated_split_keys).unwrap();
        assert_eq!(split_key, b"user/00001000");
    }

    #[test]
    fn estimate_user_split_key_falls_back_to_single_user_key() {
        let estimated_split_keys =
            vec![keys::mvcc_key(1, b"user/00001234", 20), keys::mvcc_key(1, b"user/00001234", 10)];

        let split_key = estimate_user_split_key(&estimated_split_keys).unwrap();
        assert_eq!(split_key, b"user/00001234");
    }

    #[test]
    fn shortest_separator_prefix_handles_prefix_relation() {
        let split_key = shortest_separator_prefix(b"abc", b"abcd");
        assert_eq!(split_key, b"abcd");
        assert!(b"abc".as_slice() < split_key.as_slice());
        assert!(split_key.as_slice() <= b"abcd".as_slice());
    }

    #[test]
    fn shortest_separator_prefix_handles_binary_keys() {
        let split_key = shortest_separator_prefix(b"a\xff\xff", b"b\x00");
        assert_eq!(split_key, b"b");
        assert!(b"a\xff\xff".as_slice() < split_key.as_slice());
        assert!(split_key.as_slice() <= b"b\x00".as_slice());
    }

    #[sekas_macro::test]
    async fn estimate_split_key_of_all_range() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let (group_id, shard_id) = (1, 1);
        let engine = create_engine(group_id, shard_id, dir.path().join("1").as_path()).await;

        let split_key = engine.estimate_split_key(shard_id).unwrap();
        assert!(split_key.is_none());

        let mut wb = WriteBatch::default();
        let n = 5000;
        for i in 0..n {
            engine
                .put(
                    &mut wb,
                    shard_id,
                    format!("key-{i:03}").as_bytes(),
                    format!("value-{i}").as_bytes(),
                    i,
                )
                .unwrap();
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();
        engine.raw_db.flush_cf(&engine.cf_handle()).unwrap();

        let split_key = engine.estimate_split_key(shard_id).unwrap();
        assert!(split_key.is_some());
    }

    #[sekas_macro::test]
    async fn estimate_split_key_uses_short_separator_prefix() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let (group_id, shard_id) = (1, 1);
        let engine = create_engine(group_id, shard_id, dir.path().join("1").as_path()).await;

        let mut wb = WriteBatch::default();
        let n = 5000;
        for i in 0..n {
            engine
                .put(
                    &mut wb,
                    shard_id,
                    format!("user/0000{i:04}").as_bytes(),
                    format!("value-{i}").as_bytes(),
                    i,
                )
                .unwrap();
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();
        engine.raw_db.flush_cf(&engine.cf_handle()).unwrap();

        let split_key = engine.estimate_split_key(shard_id).unwrap().unwrap();
        assert_eq!(split_key, b"user/00003");
        assert!(split_key.len() < b"user/00002048".len());
    }

    #[sekas_macro::test]
    async fn estimate_split_key_in_range() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let (group_id, shard_id) = (1, 1);
        let engine = create_engine_with_range(
            group_id,
            shard_id,
            b"a".to_vec(),
            b"b".to_vec(),
            dir.path().join("1").as_path(),
        )
        .await;

        let split_key = engine.estimate_split_key(shard_id).unwrap();
        assert!(split_key.is_none());

        let mut wb = WriteBatch::default();
        let n = 5000;
        for i in 0..n {
            engine
                .put(
                    &mut wb,
                    shard_id,
                    format!("a-key-{i:03}").as_bytes(),
                    format!("value-{i}").as_bytes(),
                    i,
                )
                .unwrap();
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();
        engine.raw_db.flush_cf(&engine.cf_handle()).unwrap();

        let split_key = engine.estimate_split_key(shard_id).unwrap();
        assert!(split_key.is_some());
    }

    #[sekas_macro::test]
    async fn estimate_split_key_after_start_key_and_target_size() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let (group_id, shard_id) = (1, 1);
        let engine = create_engine(group_id, shard_id, dir.path().join("1").as_path()).await;

        let mut wb = WriteBatch::default();
        let n = 5000;
        for i in 0..n {
            engine
                .put(
                    &mut wb,
                    shard_id,
                    format!("user/0000{i:04}").as_bytes(),
                    format!("value-{i}").as_bytes(),
                    i,
                )
                .unwrap();
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();
        engine.raw_db.flush_cf(&engine.cf_handle()).unwrap();

        let start_key = b"user/00002000";
        let split_key = engine
            .estimate_split_key_after(shard_id, start_key, 1)
            .unwrap()
            .expect("split key after start");
        assert!(start_key.as_slice() < split_key.as_slice());

        let split_key = engine.estimate_split_key_after(shard_id, start_key, u64::MAX).unwrap();
        assert!(split_key.is_none());
    }

    #[sekas_macro::test]
    async fn estimate_split_key_samples_unflushed_memtables_in_range() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_engine_with_range(1, 1, b"a".to_vec(), b"b".to_vec(), dir.path()).await;
        assert!(engine.estimate_split_key(1).unwrap().is_none());
        let mut wb = WriteBatch::default();
        for i in 0..3000 {
            engine.put(&mut wb, 1, format!("a/{i:04}").as_bytes(), &[b'v'; 128], i).unwrap();
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();
        // No flush: SST samples are empty but live memtable data is splitable.
        let (start, end) = GroupEngine::shard_raw_range(&engine.shard_desc(1).unwrap()).unwrap();
        assert!(
            engine
                .raw_db
                .estimate_split_keys_in_range(&engine.cf_handle(), &start, &end)
                .unwrap()
                .is_empty()
        );
        let key = engine.estimate_split_key(1).unwrap().unwrap();
        assert!(key.as_slice() > b"a".as_slice() && key.as_slice() < b"b".as_slice());
        let key = engine.estimate_split_key_after(1, b"a/1000", 1024).unwrap().unwrap();
        assert!(key.as_slice() > b"a/1000".as_slice() && key.as_slice() < b"b".as_slice());
        assert!(engine.estimate_split_key_after(1, b"a", u64::MAX).unwrap().is_none());
    }

    #[sekas_macro::test]
    async fn split_side_size_confirms_populated_ranges_when_estimate_is_zero() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_engine(1, 1, dir.path()).await;
        let mut wb = WriteBatch::default();
        for key in [b"left", b"next", b"stop"] {
            engine.put(&mut wb, 1, key, &[b'v'; 512], 1).unwrap();
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();

        let cf = engine.cf_handle();
        let next = keys::raw(1, b"next");
        let stop = keys::raw(1, b"stop");
        let empty = keys::raw(1, b"side");
        assert!(engine.confirm_split_side_size(&cf, &next, &stop, 0, 8).unwrap() >= 512);
        assert_eq!(engine.confirm_split_side_size(&cf, &empty, &stop, 0, 8).unwrap(), 0);
    }

    #[sekas_macro::test]
    async fn memtable_split_does_not_split_multiple_versions_of_one_key() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_engine(1, 1, dir.path()).await;
        let mut wb = WriteBatch::default();
        for version in 0..200 {
            engine.put(&mut wb, 1, b"key", b"value", version).unwrap();
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();
        assert!(engine.estimate_split_key(1).unwrap().is_none());
        let mut wb = WriteBatch::default();
        engine.put(&mut wb, 1, b"next", b"value", 1).unwrap();
        engine.commit(wb, WriteStates::default(), false).unwrap();
        let key = engine.estimate_split_key(1).unwrap().unwrap();
        assert!(key.as_slice() > b"key".as_slice());
        assert!(key.as_slice() <= b"next".as_slice());
    }
}
