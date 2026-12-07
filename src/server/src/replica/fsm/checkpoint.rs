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
use std::collections::HashSet;
use std::path::Path;

use rocksdb::column_family_snapshot::SstFile;

use crate::engine::{GroupEngine, PreparedGroupSnapshot};
use crate::raftgroup::SnapshotBuilder;
use crate::raftgroup::snap::SNAP_DATA;
use crate::serverpb::v1::SnapshotMeta;
use crate::{Error, Result};

pub struct GroupSnapshotBuilder(pub(crate) GroupEngine);

impl SnapshotBuilder for GroupSnapshotBuilder {
    fn checkpoint(&self, base_dir: &Path, min_index: u64) -> Result<SnapshotMeta> {
        self.0.export_snapshot(base_dir, min_index)
    }
}

pub(crate) fn prepare_snapshot(
    engine: &GroupEngine,
    snap_dir: &Path,
    meta: &SnapshotMeta,
) -> Result<PreparedGroupSnapshot> {
    let (Some(state), Some(desc)) = (meta.apply_state, meta.group_desc.as_ref()) else {
        return Err(Error::SnapshotRejected(format!(
            "incomplete snapshot metadata in {}",
            snap_dir.display()
        )));
    };
    if meta.files.is_empty() || meta.sst_comparator.is_empty() {
        return Err(Error::SnapshotRejected(format!(
            "invalid snapshot column family in {}",
            snap_dir.display()
        )));
    }

    let mut names = HashSet::with_capacity(meta.files.len());
    let mut files = Vec::with_capacity(meta.files.len());
    for file in &meta.files {
        let relative = Path::new(&file.name);
        let name = relative.file_name().and_then(|name| name.to_str());
        let (Some(name), Some(sst)) = (name, &file.sst) else {
            return Err(Error::SnapshotRejected(format!(
                "invalid snapshot SST file {}",
                file.name
            )));
        };
        if relative.parent() != Some(Path::new(SNAP_DATA))
            || relative.extension().is_none_or(|ext| ext != "sst")
            || !names.insert(name)
        {
            return Err(Error::SnapshotRejected(format!(
                "invalid snapshot SST file {}",
                file.name
            )));
        }
        let path = snap_dir.join(name);
        let metadata = path.metadata()?;
        if !metadata.is_file() || metadata.len() != file.size {
            return Err(Error::SnapshotRejected(format!(
                "incomplete snapshot SST file {}",
                path.display()
            )));
        }
        files.push(SstFile {
            name: name.to_owned(),
            directory: snap_dir.to_path_buf(),
            smallest: sst.smallest.clone(),
            largest: sst.largest.clone(),
            size: file.size,
            smallest_seqno: sst.smallest_seqno,
            largest_seqno: sst.largest_seqno,
            epoch_number: sst.epoch_number,
            level: sst.level,
        });
    }
    engine.prepare_snapshot(snap_dir, &meta.sst_comparator, &files, state, desc)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::MetadataExt;
    use std::sync::Arc;

    use sekas_api::server::v1::{GroupDesc, ShardDesc};

    use super::*;
    use crate::engine::{WriteBatch, WriteStates, open_raw_db};
    use crate::serverpb::v1::ApplyState;
    use crate::testutil::TempDir;
    use crate::{DbConfig, EngineConfig};

    #[sekas_macro::test]
    async fn checkpoint_flushes_only_when_required_and_import_shares_ssts() {
        let dir = TempDir::new("native_cf_snapshot").unwrap();
        let db = Arc::new(open_raw_db(&DbConfig::default(), dir.path().join("db")).unwrap());
        let engine = GroupEngine::create(&EngineConfig::default(), db.clone(), 1, 1).await.unwrap();
        let builder = GroupSnapshotBuilder(engine.clone());

        let mut desc = GroupDesc {
            id: 1,
            shards: vec![ShardDesc::whole(1, 1), ShardDesc::whole(2, 2)],
            ..Default::default()
        };
        engine
            .commit(
                WriteBatch::default(),
                WriteStates {
                    apply_state: Some(ApplyState { index: 1, term: 1 }),
                    descriptor: Some(desc.clone()),
                    ..Default::default()
                },
                false,
            )
            .unwrap();
        let before = ApplyState { index: 7, term: 1 };
        let mut writes = WriteBatch::default();
        engine.put(&mut writes, 1, b"key", b"before", 0).unwrap();
        engine.put(&mut writes, 2, b"removed", b"before", 0).unwrap();
        engine
            .commit(
                writes,
                WriteStates {
                    apply_state: Some(before),
                    descriptor: Some(desc.clone()),
                    ..Default::default()
                },
                false,
            )
            .unwrap();
        assert_eq!(engine.flushed_apply_state().unwrap().index, 0);
        let first = dir.path().join("first/DATA");
        assert_eq!(builder.checkpoint(&first, before.index).unwrap().apply_state, Some(before));

        let after = ApplyState { index: 8, term: 2 };
        desc.epoch += 1;
        let mut writes = engine.delete_shard_data(&desc.shards[1], 0).unwrap().unwrap();
        engine.put(&mut writes, 1, b"key", b"after", 0).unwrap();
        engine
            .commit(
                writes,
                WriteStates {
                    apply_state: Some(after),
                    descriptor: Some(desc.clone()),
                    ..Default::default()
                },
                false,
            )
            .unwrap();
        let cached = dir.path().join("cached/DATA");
        let old_meta = builder.checkpoint(&cached, before.index).unwrap();
        assert_eq!(old_meta.apply_state, Some(before));
        assert_eq!(old_meta.group_desc.as_ref().unwrap().epoch + 1, desc.epoch);
        assert_eq!(engine.flushed_apply_state().unwrap(), before);
        for file in &old_meta.files {
            let name = Path::new(&file.name).file_name().unwrap();
            let old = first.join(name).metadata().unwrap();
            let new = cached.join(name).metadata().unwrap();
            assert_eq!((old.dev(), old.ino()), (new.dev(), new.ino()));
        }

        let current = dir.path().join("current/DATA");
        let new_meta = builder.checkpoint(&current, after.index).unwrap();
        assert_eq!(new_meta.apply_state, Some(after));
        assert_eq!(new_meta.group_desc.as_ref(), Some(&desc));
        assert_eq!(engine.flushed_apply_state().unwrap(), after);

        let target_db =
            Arc::new(open_raw_db(&DbConfig::default(), dir.path().join("target")).unwrap());
        let target =
            GroupEngine::create(&EngineConfig::default(), target_db.clone(), 1, 2).await.unwrap();
        let prepared = prepare_snapshot(&target, &cached, &old_meta).unwrap();
        {
            let imported_cf = prepared.column_family().to_owned();
            let handle = target_db.cf_handle(&imported_cf).unwrap();
            let mut imported_version = target_db.db.pin_sst_version(&handle).unwrap();
            let imported_inodes: Vec<_> = imported_version
                .files()
                .unwrap()
                .iter()
                .map(|file| {
                    let stat = file.directory.join(&file.name).metadata().unwrap();
                    (stat.dev(), stat.ino())
                })
                .collect();
            for file in &old_meta.files {
                let name = Path::new(&file.name).file_name().unwrap();
                let stat = cached.join(name).metadata().unwrap();
                assert!(imported_inodes.contains(&(stat.dev(), stat.ino())));
            }
        }
        target.activate_snapshot(prepared).unwrap();
        assert_eq!(
            target.get(1, b"key").await.unwrap().unwrap().content.as_deref(),
            Some(b"before".as_slice())
        );
        assert!(target.get(2, b"removed").await.unwrap().is_some());
        let prepared = prepare_snapshot(&target, &current, &new_meta).unwrap();
        target.activate_snapshot(prepared).unwrap();
        assert_eq!(
            target.get(1, b"key").await.unwrap().unwrap().content.as_deref(),
            Some(b"after".as_slice())
        );
        assert!(target.get(2, b"removed").await.unwrap().is_none());
    }

    #[sekas_macro::test]
    async fn apply_empty_snapshot() {
        let dir = TempDir::new("apply_empty_snapshot").unwrap();
        let db = Arc::new(open_raw_db(&DbConfig::default(), dir.path().join("db")).unwrap());
        let engine = GroupEngine::create(&EngineConfig::default(), db, 1, 1).await.unwrap();
        let data = dir.path().join("snap/DATA");
        let meta = GroupSnapshotBuilder(engine.clone()).checkpoint(&data, 0).unwrap();
        let prepared = prepare_snapshot(&engine, &data, &meta).unwrap();
        let old_name = engine.column_family();
        let mut reader = engine.raw_iter().unwrap();
        engine.activate_snapshot(prepared).unwrap();
        assert_ne!(engine.column_family(), old_name);
        assert_eq!(reader.descriptor().id, 1);
        assert!(reader.next().unwrap().is_ok());
    }
}
