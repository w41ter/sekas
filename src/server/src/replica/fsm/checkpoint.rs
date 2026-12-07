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
use std::path::Path;

use log::debug;
use sekas_api::server::v1::GroupDesc;

use crate::engine::{GroupEngine, PreparedGroupSnapshot, RawIterator};
use crate::raftgroup::SnapshotBuilder;
use crate::serverpb::v1::{ApplyState, SnapshotMeta};
use crate::{Error, Result};

pub struct GroupSnapshotBuilder {
    target_file_size: u64,
    engine: GroupEngine,
}

impl GroupSnapshotBuilder {
    pub(crate) fn new(engine: GroupEngine, snap_file_size: Option<u64>) -> Self {
        let target_file_size = snap_file_size.unwrap_or_else(|| engine.target_sst_file_size());
        Self { target_file_size, engine }
    }

    /// Write one SST from the shared snapshot iterator. Returns false when the
    /// iterator is empty.
    async fn write_file(&self, iter: &mut RawIterator<'_>, file: &Path) -> Result<bool> {
        let Some(entry) = iter.next() else { return Ok(false) };
        let (key, value) = entry?;
        debug!("create sst file: {}", file.display());
        let mut writer = self.engine.snapshot_sst_writer();
        writer.open(file)?;
        writer.put(key, value)?;

        let mut entries = 1;
        while writer.file_size() < self.target_file_size {
            let Some(entry) = iter.next() else { break };
            let (key, value) = entry?;
            writer.put(key, value)?;
            entries += 1;
            if entries % 1024 == 0 {
                sekas_runtime::yield_now().await;
            }
        }
        writer.finish()?;
        Ok(true)
    }
}

#[crate::async_trait]
impl SnapshotBuilder for GroupSnapshotBuilder {
    async fn checkpoint(&self, base_dir: &Path) -> Result<(ApplyState, GroupDesc)> {
        std::fs::create_dir_all(base_dir)?;
        let mut iter = self.engine.raw_iter()?;
        for i in 0.. {
            let file = base_dir.join(format!("{i}.sst"));
            if !self.write_file(&mut iter, &file).await? {
                break;
            }
        }

        let apply_state = *iter.apply_state();
        let descriptor = iter.descriptor().clone();
        Ok((apply_state, descriptor))
    }
}

pub(crate) fn prepare_snapshot(
    engine: &GroupEngine,
    snap_dir: &Path,
    meta: &SnapshotMeta,
) -> Result<PreparedGroupSnapshot> {
    let (Some(state), Some(desc)) = (meta.apply_state, meta.group_desc.as_ref()) else {
        return Err(Error::InvalidData(format!(
            "incomplete snapshot metadata in {}",
            snap_dir.display()
        )));
    };
    if meta.files.is_empty() {
        return Err(Error::InvalidData(format!("no snapshot SST files in {}", snap_dir.display())));
    }

    let mut files = Vec::with_capacity(meta.files.len());
    for file in &meta.files {
        let relative = Path::new(&file.name);
        if relative.parent() != Some(Path::new("DATA"))
            || relative.extension().is_none_or(|ext| ext != "sst")
        {
            return Err(Error::InvalidData(format!("invalid snapshot SST file {}", file.name)));
        }
        let path = snap_dir.join(relative.file_name().unwrap());
        let metadata = path.metadata()?;
        if !metadata.is_file() || metadata.len() != file.size {
            return Err(Error::InvalidData(format!(
                "incomplete snapshot SST file {}",
                path.display()
            )));
        }
        files.push(path);
    }
    files.sort_unstable();
    engine.prepare_snapshot(files, state, desc)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rocksdb::{BlockBasedIndexType, DBCompressionType};
    use sekas_api::server::v1::ShardDesc;

    use super::*;
    use crate::engine::{RawDb, WriteBatch, WriteStates, open_raw_db};
    use crate::serverpb::v1::SnapshotFile;
    use crate::testutil::TempDir;
    use crate::{DbConfig, EngineConfig};

    async fn create_engine(db: Arc<RawDb>, group_id: u64, shard_id: u64) -> GroupEngine {
        let group_engine =
            GroupEngine::create(&EngineConfig::default(), db, group_id, 1).await.unwrap();
        let wb = WriteBatch::default();
        let states = WriteStates {
            descriptor: Some(GroupDesc {
                id: group_id,
                shards: vec![ShardDesc::whole(shard_id, 1)],
                ..Default::default()
            }),
            ..Default::default()
        };
        group_engine.commit(wb, states, false).unwrap();

        group_engine
    }

    fn put_data(engine: &GroupEngine, shard_id: u64, prefix: &str, num: usize) {
        let mut wb = WriteBatch::default();
        for i in 0..num {
            let key = format!("{prefix}-{i}");
            let value = vec![0; 1024];
            engine.put(&mut wb, shard_id, key.as_bytes(), &value, 0).unwrap();
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();
    }

    #[sekas_macro::test]
    async fn checkpoint_inherits_db_sst_options_and_size() {
        let tmp_dir = TempDir::new("checkpoint_sst_options").unwrap().into_path();
        let db_cfg = DbConfig {
            block_size: 4096,
            target_file_size_base: 32 * 1024,
            compression_per_level: [DBCompressionType::None; 7],
            ..Default::default()
        };
        let db = Arc::new(open_raw_db(&db_cfg, tmp_dir.join("db")).unwrap());
        let engine = create_engine(db.clone(), 1, 1).await;
        put_data(&engine, 1, "key", 512);

        let data = tmp_dir.join("snap/DATA");
        let builder = GroupSnapshotBuilder::new(engine.clone(), None);
        let (state, desc) = builder.checkpoint(&data).await.unwrap();
        let files: Vec<_> = std::fs::read_dir(&data)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                SnapshotFile {
                    name: format!("DATA/{}", entry.file_name().to_str().unwrap()),
                    size: entry.metadata().unwrap().len(),
                    ..Default::default()
                }
            })
            .collect();
        assert!(files.len() > 10, "expected SSTs sized using the DB target");
        let file_count = files.len();
        let meta = SnapshotMeta { apply_state: Some(state), group_desc: Some(desc), files };
        let prepared = prepare_snapshot(&engine, &data, &meta).unwrap();
        {
            let cf = db.cf_handle(prepared.column_family()).unwrap();
            let properties = db.db.get_properties_of_all_range(&cf).unwrap();
            let expected_index = (BlockBasedIndexType::TwoLevelIndexSearch as u32).to_le_bytes();
            assert_eq!(properties.tables.len(), file_count);
            for table in properties.tables {
                let props = table.user_collected_properties();
                assert_eq!(
                    props
                        .get(b"rocksdb.block.based.table.index.type".as_slice())
                        .map(AsRef::as_ref),
                    Some(expected_index.as_slice()),
                );
                assert!(props.contains_key(b"sekas-split-keys".as_slice()));
            }
        }
        engine.activate_snapshot(prepared).unwrap();
        for i in 0..512 {
            let key = format!("key-{i}");
            let value = engine.get(1, key.as_bytes()).await.unwrap().unwrap();
            assert_eq!(value.content.as_deref(), Some([0; 1024].as_slice()));
        }
    }

    // This tests aims to fix bugs:
    //
    // `RocksDb(Error { message: "Invalid argument: external_files[0] is empty" })`
    // `RocksDb(Error { message: "Corruption: file is too short (0 bytes) to be an
    // sstable: /tmp/xxx/snap/DATA/0.sst" })`
    #[sekas_macro::test]
    async fn apply_empty_snapshot() {
        let tmp_dir = TempDir::new("apply_empty_snapshot").unwrap().into_path();
        let db_dir = tmp_dir.join("db");
        let snap_dir = tmp_dir.join("snap");
        let db = Arc::new(open_raw_db(&DbConfig::default(), db_dir).unwrap());
        let engine = create_engine(db, 1, 1).await;

        std::fs::create_dir_all(&snap_dir).unwrap();
        let data = snap_dir.join("DATA");
        let builder = GroupSnapshotBuilder::new(engine.clone(), Some(64 * 1024));
        assert_eq!(builder.target_file_size, 64 * 1024);
        let (state, desc) = builder.checkpoint(&data).await.unwrap();
        let meta = SnapshotMeta {
            apply_state: Some(state),
            group_desc: Some(desc),
            files: vec![SnapshotFile {
                name: "DATA/0.sst".into(),
                size: data.join("0.sst").metadata().unwrap().len(),
                ..Default::default()
            }],
        };
        let prepared = prepare_snapshot(&engine, &data, &meta).unwrap();
        let old_name = engine.column_family();
        let mut reader = engine.raw_iter().unwrap();
        engine.activate_snapshot(prepared).unwrap();
        assert_ne!(engine.column_family(), old_name);
        assert_eq!(reader.descriptor().id, 1);
        assert!(reader.next().unwrap().is_ok());
        drop(reader);
    }
}
