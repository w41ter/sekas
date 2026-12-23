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

mod group;
mod group_filter;
mod metrics;
pub(crate) mod mvcc_gc;
mod options;
mod properties;
mod state;

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use log::{info, warn};
use sekas_rock::fs::create_dir_all_if_not_exists;
use sekas_runtime::JoinHandle;
use sekas_runtime::time::sleep;

use self::group::GroupColumnFamily;
pub(crate) use self::group::keys::is_mvcc_key;
pub(crate) use self::group::{
    GroupEngine, MvccEntry, MvccIterator, PreparedGroupSnapshot, Snapshot, SnapshotMode,
    WriteBatch, WriteStates,
};
use self::group_filter::GroupCompactionFactory;
pub(crate) use self::state::StateEngine;
use crate::constants::STATE_REPLICA_ID;
use crate::{DbConfig, Error, Result};

// The disk layouts.
const LAYOUT_DATA: &str = "db";
const LAYOUT_LOG: &str = "log";
const LAYOUT_SNAP: &str = "snap";
const ACTIVE_CF_PREFIX: u8 = 0x5;
const CF_RECYCLE_INTERVAL: Duration = Duration::from_secs(1);

type DbResult<T, E = rocksdb::Error> = Result<T, E>;

pub(crate) struct RawDb {
    pub db: rocksdb::DB,
    options: rocksdb::Options,
    cf_gc_versions: Mutex<HashMap<String, Arc<AtomicU64>>>,
    retired_group_cfs: Mutex<Vec<(String, Weak<GroupColumnFamily>)>>,
}

impl RawDb {
    pub(crate) fn active_cf(&self, replica_id: u64) -> Result<Option<String>> {
        self.db.get(active_cf_key(replica_id))?.map(String::from_utf8).transpose().map_err(|err| {
            Error::InvalidData(format!("invalid CF name for replica {replica_id}: {err}"))
        })
    }

    pub(crate) fn set_active_cf(&self, replica_id: u64, name: &str) -> Result<()> {
        let mut opts = rocksdb::WriteOptions::default();
        opts.set_sync(true);
        self.db.put_opt(active_cf_key(replica_id), name.as_bytes(), &opts)?;
        Ok(())
    }

    pub(crate) fn clear_active_cf(&self, replica_id: u64) -> Result<()> {
        let mut opts = rocksdb::WriteOptions::default();
        opts.set_sync(true);
        self.db.delete_opt(active_cf_key(replica_id), &opts)?;
        Ok(())
    }

    #[inline]
    pub fn cf_handle(&self, name: &str) -> Option<Arc<rocksdb::BoundColumnFamily<'_>>> {
        self.db.cf_handle(name)
    }

    #[inline]
    pub fn list_cfs(&self) -> DbResult<Vec<String>> {
        rocksdb::DB::list_cf(&self.options, self.db.path())
    }

    pub fn create_cf(&self, name: &str) -> DbResult<()> {
        self.create_cf_with_options(name, |options| self.db.create_cf(name, options))
    }

    pub fn drop_cf(&self, name: &str) -> DbResult<()> {
        let mut versions = self.cf_gc_versions.lock().unwrap();
        // The RocksDB wrapper removes its handle even if the physical drop fails.
        versions.remove(name);
        self.db.drop_cf(name)
    }

    fn cf_gc_version(&self, name: &str) -> Result<Arc<AtomicU64>> {
        self.cf_gc_versions.lock().unwrap().get(name).cloned().ok_or_else(|| {
            Error::InvalidData(format!("missing GC watermark for column family {name}"))
        })
    }

    fn create_cf_with_options(
        &self,
        name: &str,
        create: impl FnOnce(&rocksdb::Options) -> DbResult<()>,
    ) -> DbResult<()> {
        let (options, gc_version) = group_cf_options(&self.options);
        let mut versions = self.cf_gc_versions.lock().unwrap();
        create(&options)?;
        versions.insert(name.to_owned(), gc_version);
        Ok(())
    }

    fn retire_group_cf(&self, cf: &Arc<GroupColumnFamily>) {
        self.retired_group_cfs.lock().unwrap().push((cf.name.clone(), Arc::downgrade(cf)));
    }

    pub(crate) fn start_cf_recycler(self: &Arc<Self>) -> JoinHandle<()> {
        let db = Arc::downgrade(self);
        sekas_runtime::spawn(async move {
            loop {
                sleep(CF_RECYCLE_INTERVAL).await;
                let Some(db) = db.upgrade() else { return };
                if db.retired_group_cfs.lock().unwrap().is_empty() {
                    continue;
                }
                if let Err(err) =
                    sekas_runtime::spawn_blocking(move || db.recycle_retired_group_cfs()).await
                {
                    warn!("recycle retired group column families: {err}");
                }
            }
        })
    }

    fn recycle_retired_group_cfs(&self) {
        let ready: Vec<_> = self
            .retired_group_cfs
            .lock()
            .unwrap()
            .extract_if(.., |(_, readers)| readers.strong_count() == 0)
            .collect();
        for (name, readers) in ready {
            // A failed RocksDB drop can remove the open handle. Startup
            // cleanup will find any such CF that is still on disk.
            if self.cf_handle(&name).is_none() {
                continue;
            }
            if let Err(err) = self.drop_cf(&name) {
                warn!("drop retired group column family {name}: {err}");
                self.retired_group_cfs.lock().unwrap().push((name, readers));
            }
        }
    }

    #[inline]
    pub fn flush_cf(&self, cf: &impl rocksdb::AsColumnFamilyRef) -> DbResult<()> {
        self.db.flush_cf(cf)
    }

    #[inline]
    pub fn write_opt(
        &self,
        batch: rocksdb::WriteBatch,
        writeopts: &rocksdb::WriteOptions,
    ) -> DbResult<()> {
        let _timer = metrics::WRITE_DURATION.start_timer();
        self.db.write_opt(batch, writeopts)
    }

    #[inline]
    pub fn get_pinned_cf<K: AsRef<[u8]>>(
        &self,
        cf: &impl rocksdb::AsColumnFamilyRef,
        key: K,
    ) -> DbResult<Option<rocksdb::DBPinnableSlice<'_>>> {
        self.db.get_pinned_cf(cf, key)
    }

    #[inline]
    pub fn get_pinned_cf_opt<K: AsRef<[u8]>>(
        &self,
        cf: &impl rocksdb::AsColumnFamilyRef,
        key: K,
        readopts: &rocksdb::ReadOptions,
    ) -> DbResult<Option<rocksdb::DBPinnableSlice<'_>>> {
        self.db.get_pinned_cf_opt(cf, key, readopts)
    }

    #[inline]
    pub fn iterator_cf_opt<'a: 'b, 'b>(
        &'a self,
        cf_handle: &impl rocksdb::AsColumnFamilyRef,
        readopts: rocksdb::ReadOptions,
        mode: rocksdb::IteratorMode,
    ) -> rocksdb::DBIteratorWithThreadMode<'b, rocksdb::DB> {
        self.db.iterator_cf_opt(cf_handle, readopts, mode)
    }

    #[inline]
    pub fn create_cf_with_import(
        &self,
        name: &str,
        directory: &Path,
        comparator: &str,
        files: &[rocksdb::column_family_snapshot::SstFile],
        move_files: bool,
    ) -> DbResult<()> {
        self.create_cf_with_options(name, |options| {
            self.db.create_cf_with_import(name, options, directory, comparator, files, move_files)
        })
    }

    /// Estimate the split keys in the target range.
    #[inline]
    pub fn estimate_split_keys_in_range(
        &self,
        cf: &impl rocksdb::AsColumnFamilyRef,
        start: &[u8],
        end: &[u8],
    ) -> DbResult<Vec<Vec<u8>>, crate::Error> {
        use properties::{EstimatedSplitKeys, PROPERTY_SPLIT_KEYS};
        use prost::Message;

        let collection = if end.is_empty() {
            self.db.get_properties_of_all_range(cf)?
        } else {
            self.db.get_properties_of_tables_in_range(cf, &[(start, end)])?
        };
        let mut split_keys = BTreeSet::default();
        for table in collection.tables {
            let properties = table.user_collected_properties();
            if let Some(value) = properties.get(PROPERTY_SPLIT_KEYS) {
                let table_split_keys = EstimatedSplitKeys::decode(&**value).map_err(|err| {
                    crate::Error::InvalidData(format!("deserialize EstimatedSplitKeys: {err}"))
                })?;
                for key in table_split_keys.keys {
                    if start < key.as_slice() && (key.as_slice() < end || end.is_empty()) {
                        split_keys.insert(key);
                    }
                }
            }
        }
        Ok(split_keys.into_iter().collect::<Vec<_>>())
    }

    /// Get the approximate size of the target range.
    pub fn get_approximate_size(
        &self,
        cf: &impl rocksdb::AsColumnFamilyRef,
        start: &[u8],
        end: &[u8],
    ) -> Result<u64> {
        let sizes = self.db.get_approximate_sizes(cf, &[(start, end)])?;
        debug_assert_eq!(sizes.len(), 1);
        Ok(sizes[0])
    }
}

// The default RocksDB column family (CF 0) holds node-local engine metadata.
fn active_cf_key(replica_id: u64) -> [u8; 9] {
    let mut key = [0; 9];
    key[0] = ACTIVE_CF_PREFIX;
    key[1..].copy_from_slice(&replica_id.to_le_bytes());
    key
}

#[derive(Clone)]
pub(crate) struct Engines {
    log_path: PathBuf,
    db_path: PathBuf,
    log: Arc<raft_engine::Engine>,
    db: Arc<RawDb>,
    state: StateEngine,
}

impl Engines {
    pub(crate) fn open(root_dir: &Path, db_cfg: &DbConfig) -> Result<Self> {
        let db_path = root_dir.join(LAYOUT_DATA);
        let log_path = root_dir.join(LAYOUT_LOG);
        let db = Arc::new(open_raw_db(db_cfg, &db_path)?);
        let log = Arc::new(open_raft_engine(&log_path)?);
        migrate_active_cfs(&db, &log)?;
        let state = StateEngine::new(log.clone());
        Ok(Engines { log_path, db_path, log, db, state })
    }

    #[inline]
    pub(crate) fn log(&self) -> Arc<raft_engine::Engine> {
        self.log.clone()
    }

    #[inline]
    pub(crate) fn db(&self) -> Arc<RawDb> {
        self.db.clone()
    }

    pub(crate) fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub(crate) async fn collect_metrics(&self) -> Vec<prometheus::proto::MetricFamily> {
        let db = self.db();
        sekas_runtime::spawn_blocking(move || db.collect_metrics()).await.unwrap_or_default()
    }

    #[inline]
    pub(crate) fn state(&self) -> StateEngine {
        self.state.clone()
    }

    #[inline]
    pub(crate) fn snap_dir(&self) -> PathBuf {
        self.log_path.join(LAYOUT_SNAP)
    }
}

fn migrate_active_cfs(db: &RawDb, log: &raft_engine::Engine) -> Result<()> {
    let mut legacy = Vec::new();
    log.scan_raw_messages(
        STATE_REPLICA_ID,
        Some(&[ACTIVE_CF_PREFIX]),
        Some(&[ACTIVE_CF_PREFIX + 1]),
        false,
        |key, value| {
            legacy.push((key.to_vec(), value.to_vec()));
            true
        },
    )?;
    if legacy.is_empty() {
        return Ok(());
    }

    let mut mappings = rocksdb::WriteBatch::default();
    let mut obsolete = raft_engine::LogBatch::default();
    for (key, value) in legacy {
        if db.db.get(&key)?.is_none() {
            mappings.put(&key, value);
        }
        obsolete.delete(STATE_REPLICA_ID, key);
    }
    if !mappings.is_empty() {
        let mut opts = rocksdb::WriteOptions::default();
        opts.set_sync(true);
        db.write_opt(mappings, &opts)?;
    }
    // CF 0 is authoritative as soon as the copy is durable. A retry may see both
    // keys.
    log.write(&mut obsolete, true)?;
    Ok(())
}

pub(crate) fn open_raw_db<P: AsRef<Path>>(cfg: &DbConfig, path: P) -> Result<RawDb> {
    use rocksdb::DB;

    std::fs::create_dir_all(&path)?;
    let options = options::to_rocksdb_options(cfg);
    let mut cf_gc_versions = HashMap::new();

    // List column families and open database with column families.
    let db = match DB::list_cf(&options, &path) {
        Ok(cfs) => {
            info!("open local db {} with {} column families", path.as_ref().display(), cfs.len());
            let cf_options = cfs.into_iter().map(|name| {
                if name == rocksdb::DEFAULT_COLUMN_FAMILY_NAME {
                    return (name, options.clone());
                }
                let (options, gc_version) = group_cf_options(&options);
                cf_gc_versions.insert(name.clone(), gc_version);
                (name, options)
            });
            DB::open_cf_with_opts(&options, path, cf_options)?
        }
        Err(e) if e.as_ref().ends_with("CURRENT: No such file or directory") => {
            info!("create new local db: {}", path.as_ref().display());
            DB::open(&options, &path)?
        }
        Err(e) => return Err(e.into()),
    };
    Ok(RawDb {
        db,
        options,
        cf_gc_versions: Mutex::new(cf_gc_versions),
        retired_group_cfs: Mutex::default(),
    })
}

fn group_cf_options(base: &rocksdb::Options) -> (rocksdb::Options, Arc<AtomicU64>) {
    let gc_version = Arc::new(AtomicU64::new(0));
    let mut options = base.clone();
    options.set_compaction_filter_factory(GroupCompactionFactory::new(gc_version.clone()));
    (options, gc_version)
}

pub(crate) fn open_raft_engine(log_path: &Path) -> Result<raft_engine::Engine> {
    use raft_engine::{Config, Engine};
    let engine_dir = log_path.join("engine");
    let snap_dir = log_path.join("snap");
    info!("open raft engine {}", engine_dir.display());
    create_dir_all_if_not_exists(&engine_dir)?;
    create_dir_all_if_not_exists(&snap_dir)?;
    let engine_cfg = Config {
        dir: engine_dir.to_str().unwrap().to_owned(),
        enable_log_recycle: false,
        ..Default::default()
    };
    Ok(Engine::open(engine_cfg)?)
}

/// A helper function to create [`GroupEngine`].
#[cfg(test)]
pub async fn create_group_engine(
    dir: &Path,
    group_id: u64,
    shard_id: u64,
    replica_id: u64,
) -> GroupEngine {
    use sekas_api::server::v1::*;

    use crate::EngineConfig;

    const TABLE_ID: u64 = 1;
    let db = Arc::new(open_raw_db(&DbConfig::default(), dir).unwrap());

    let group_engine =
        GroupEngine::create(&EngineConfig::default(), db.clone(), group_id, replica_id)
            .await
            .unwrap();
    let wb = WriteBatch::default();
    let states = group_engine.replace_topology(GroupTopology {
        id: group_id,
        shards: vec![ShardDesc::whole(shard_id, TABLE_ID)],
        ..Default::default()
    });
    group_engine.commit(wb, states, false).unwrap();
    group_engine
}

#[cfg(test)]
mod tests {
    use raft_engine::LogBatch;
    use sekas_rock::fn_name;

    use super::*;
    use crate::testutil::TempDir;

    #[test]
    fn migrate_active_cfs_to_cf_zero() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let cfg = DbConfig::default();
        {
            let engines = Engines::open(dir.path(), &cfg).unwrap();
            let mut legacy = LogBatch::default();
            legacy.put(STATE_REPLICA_ID, active_cf_key(1).to_vec(), b"one".to_vec()).unwrap();
            legacy.put(STATE_REPLICA_ID, active_cf_key(2).to_vec(), b"old".to_vec()).unwrap();
            engines.log().write(&mut legacy, true).unwrap();
            // Simulate a crash after writing CF 0 and before deleting the old keys.
            engines.db().set_active_cf(2, "new").unwrap();
        }
        for _ in 0..2 {
            let engines = Engines::open(dir.path(), &cfg).unwrap();
            assert_eq!(engines.db().active_cf(1).unwrap().as_deref(), Some("one"));
            assert_eq!(engines.db().active_cf(2).unwrap().as_deref(), Some("new"));
            for id in [1, 2] {
                assert!(engines.log().get(STATE_REPLICA_ID, &active_cf_key(id)).is_none());
            }
        }
    }

    #[test]
    fn reopen_raw_db_with_families() {
        let dir = TempDir::new(fn_name!()).unwrap();

        {
            // Create a lots column families.
            let db = open_raw_db(&DbConfig::default(), dir.path()).unwrap();
            db.create_cf("cf1").unwrap();
            db.create_cf("cf2").unwrap();
            db.create_cf("cf3").unwrap();
            db.drop_cf("cf3").unwrap();
        }

        {
            // Reopen db with columns.
            let db = open_raw_db(&DbConfig::default(), dir.path()).unwrap();
            assert!(db.cf_handle("cf1").is_some());
            assert!(db.cf_handle("cf2").is_some());
            assert!(db.cf_handle("cf3").is_none());
        }
    }

    #[test]
    fn node_column_families_share_block_cache() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let cfg = DbConfig { block_cache_size: 1024 * 1024, ..Default::default() };
        {
            let db = Engines::open(dir.path(), &cfg).unwrap().db();
            db.create_cf("existing").unwrap();
            let cf = db.cf_handle("existing").unwrap();
            db.db.put_cf(&cf, b"key", b"value").unwrap();
            db.flush_cf(&cf).unwrap();
        }

        let db = Engines::open(dir.path(), &cfg).unwrap().db();
        db.create_cf("new").unwrap();
        let existing = db.cf_handle("existing").unwrap();
        let new = db.cf_handle("new").unwrap();
        assert_eq!(db.db.get_cf(&existing, b"key").unwrap().as_deref(), Some(b"value".as_slice()));

        let property = "rocksdb.block-cache-usage";
        let usage = db.db.property_int_value_cf(&existing, property).unwrap().unwrap();
        assert!(usage > 0);
        assert_eq!(db.db.property_int_value_cf(&new, property).unwrap(), Some(usage));
    }

    #[test]
    fn estimate_split_keys() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let db = open_raw_db(&DbConfig::default(), dir.path()).unwrap();
        db.create_cf("cf1").unwrap();
        let cf_handle = db.cf_handle("cf1").unwrap();
        let mut wb = rocksdb::WriteBatch::default();
        let n = 5000;
        for i in 0..n {
            wb.put_cf(
                &cf_handle,
                format!("key-{i:03}").as_bytes(),
                format!("value-{i}").as_bytes(),
            );
        }
        let mut opt = rocksdb::WriteOptions::default();
        opt.set_sync(false);
        db.write_opt(wb, &opt).unwrap();
        db.flush_cf(&cf_handle).unwrap();

        // A sub range.
        let split_keys = db
            .estimate_split_keys_in_range(
                &cf_handle,
                format!("key-{:03}", 0).as_bytes(),
                format!("key-{:03}", n - 100).as_bytes(),
            )
            .unwrap();
        assert!(!split_keys.is_empty());

        // A inf range
        let split_keys = db.estimate_split_keys_in_range(&cf_handle, &[], &[]).unwrap();
        assert!(!split_keys.is_empty());

        // An empty range
        let split_keys = db
            .estimate_split_keys_in_range(&cf_handle, "key".as_bytes(), "key-0000".as_bytes())
            .unwrap();
        assert!(split_keys.is_empty());
    }

    #[test]
    fn get_approximate_size() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let db = open_raw_db(&DbConfig::default(), dir.path()).unwrap();
        db.create_cf("cf1").unwrap();
        let cf_handle = db.cf_handle("cf1").unwrap();
        let mut wb = rocksdb::WriteBatch::default();
        let n = 5000;
        for i in 0..n {
            wb.put_cf(
                &cf_handle,
                format!("key-{i:03}").as_bytes(),
                format!("value-{i}").as_bytes(),
            );
        }
        let mut opt = rocksdb::WriteOptions::default();
        opt.set_sync(false);
        db.write_opt(wb, &opt).unwrap();
        db.flush_cf(&cf_handle).unwrap();

        let size = db
            .get_approximate_size(
                &cf_handle,
                format!("key-{:03}", 0).as_bytes(),
                format!("key-{:03}", n - 100).as_bytes(),
            )
            .unwrap();
        assert!(size > 0, "approximate_size: {}", size);
    }

    #[test]
    fn reopen_raft_engine() {
        let dir = TempDir::new(fn_name!()).unwrap();

        {
            let engine = open_raft_engine(dir.path()).unwrap();
            let mut batch = LogBatch::default();
            batch.put(1, vec![1, 2, 3], vec![4, 5, 6]).unwrap();
            engine.write(&mut batch, true).unwrap();
        }

        {
            let engine = open_raft_engine(dir.path()).unwrap();
            let result = engine.get(1, &[1, 2, 3]);
            assert!(matches!(result, Some(x) if x == vec![4, 5, 6]));
            let result = engine.get(1, &[4, 5, 6]);
            assert!(result.is_none());
        }
    }
}
