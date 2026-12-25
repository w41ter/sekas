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

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::StreamExt;
use log::{debug, info};
use sekas_api::server::v1::ReplicaDesc;

use super::SnapManager;
use super::io::CHUNKS_PER_BATCH;
use crate::raftgroup::metrics::*;
use crate::raftgroup::{ChannelManager, retrive_snapshot};
use crate::serverpb::v1::{SnapshotChunk, SnapshotFile, SnapshotMeta, snapshot_chunk};
use crate::{Error, Result, record_latency};

struct PartialFile {
    meta: SnapshotFile,
    file: File,
    size: usize,
    crc32: crc32fast::Hasher,
}

struct SnapshotBuilder {
    replica_id: u64,
    base_dir: PathBuf,
    meta: SnapshotMeta,
    file: Option<PartialFile>,
}

impl SnapshotBuilder {
    fn new(replica_id: u64, base_dir: &Path) -> Self {
        SnapshotBuilder {
            replica_id,
            base_dir: base_dir.to_owned(),
            meta: SnapshotMeta::default(),
            file: None,
        }
    }

    fn append(&mut self, chunk: SnapshotChunk) -> Result<()> {
        match chunk.value {
            Some(snapshot_chunk::Value::File(file)) => self.switch_file(file),
            Some(snapshot_chunk::Value::ChunkData(data)) => match self.file.as_mut() {
                Some(file) => {
                    RAFTGROUP_DOWNLOAD_SNAPSHOT_BYTES_TOTAL.inc_by(data.len() as u64);
                    file.write_all(&data)
                }
                None => Err(Error::SnapshotRejected("missing file meta".into())),
            },
            Some(snapshot_chunk::Value::Meta(meta)) => {
                self.meta.apply_state = meta.apply_state;
                self.meta.group_desc = meta.group_desc;
                self.meta.sst_comparator = meta.sst_comparator;
                Ok(())
            }
            Some(snapshot_chunk::Value::NotFound(_)) => {
                Err(Error::SnapshotRejected("no such snapshot".into()))
            }
            None => Ok(()),
        }
    }

    fn switch_file(&mut self, file_meta: SnapshotFile) -> Result<()> {
        self.finish_partial_file()?;

        let path = self.base_dir.join(&file_meta.name);
        if let Some(parent) = path.parent() {
            if !parent.try_exists()? {
                std::fs::create_dir_all(parent)?;
            }
        }

        self.file = Some(PartialFile::new(self.replica_id, &path, file_meta)?);

        Ok(())
    }

    fn finish_partial_file(&mut self) -> Result<()> {
        if let Some(file) = self.file.take() {
            self.meta.files.push(file.finish()?);
        }
        Ok(())
    }

    fn finish(mut self) -> Result<SnapshotMeta> {
        self.finish_partial_file()?;
        Ok(self.meta)
    }
}

impl PartialFile {
    fn new(replica_id: u64, path: &Path, file_meta: SnapshotFile) -> Result<Self> {
        use std::fs::OpenOptions;

        debug!(
            "replica {replica_id} receive snapshot file {}, size {}, crc32 {}",
            path.display(),
            file_meta.size,
            file_meta.crc32
        );

        let file = OpenOptions::new().write(true).create(true).truncate(true).open(path)?;

        Ok(PartialFile { meta: file_meta, file, size: 0, crc32: crc32fast::Hasher::new() })
    }

    fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        use std::io::Write;

        self.file.write_all(buf)?;
        self.crc32.update(buf);
        self.size += buf.len();
        Ok(())
    }

    fn finish(self) -> Result<SnapshotFile> {
        self.file.sync_all()?;

        if self.size as u64 != self.meta.size {
            return Err(Error::SnapshotRejected(format!(
                "invalid size of file, expect {}, but got {}",
                self.meta.size, self.size
            )));
        }

        let crc32 = self.crc32.finalize();
        if crc32 != self.meta.crc32 {
            return Err(Error::SnapshotRejected(format!(
                "checksum is not equals, expect {}, but got {}",
                self.meta.crc32, crc32
            )));
        }

        Ok(self.meta)
    }
}

/// Download a snapshot into a private directory until the applier validates it.
pub(super) async fn download_snap(
    replica_id: u64,
    tran_mgr: Arc<ChannelManager>,
    snap_mgr: SnapManager,
    from_replica: ReplicaDesc,
    snapshot_id: Vec<u8>,
) -> Result<(PathBuf, SnapshotMeta)> {
    record_latency!(take_download_snapshot_metrics());
    let chunk_stream = retrive_snapshot(&tran_mgr, from_replica, snapshot_id).await?;
    receive_snapshot(&snap_mgr, replica_id, chunk_stream).await
}

#[cfg(test)]
pub(super) async fn save_snapshot<S, E>(
    snap_mgr: &SnapManager,
    replica_id: u64,
    chunk_stream: S,
) -> Result<Vec<u8>>
where
    S: futures::Stream<Item = std::result::Result<SnapshotChunk, E>> + Unpin,
    E: Into<crate::Error>,
{
    let (base_dir, meta) = receive_snapshot(snap_mgr, replica_id, chunk_stream).await?;
    let path = base_dir.clone();
    let meta = snap_mgr
        .shared
        .io
        .run("publish", move || {
            super::create::stable_snapshot_meta(&path, &meta)?;
            Ok(meta)
        })
        .await?;
    Ok(snap_mgr.install(replica_id, &base_dir, &meta))
}

async fn receive_snapshot<S, E>(
    snap_mgr: &SnapManager,
    replica_id: u64,
    chunk_stream: S,
) -> Result<(PathBuf, SnapshotMeta)>
where
    S: futures::Stream<Item = std::result::Result<SnapshotChunk, E>> + Unpin,
    E: Into<crate::Error>,
{
    let base_dir = snap_mgr.create(replica_id);
    info!("replica {replica_id} save incoming snapshot chunk stream into {}", base_dir.display());

    let result = async {
        let io = &snap_mgr.shared.io;
        let path = base_dir.clone();
        io.run("receive_open", move || Ok(std::fs::create_dir_all(path)?)).await?;
        let mut snap_builder = SnapshotBuilder::new(replica_id, &base_dir);
        let mut batches =
            chunk_stream.map(|result| result.map_err(Into::into)).ready_chunks(CHUNKS_PER_BATCH);
        while let Some(batch) = batches.next().await {
            snap_builder = io
                .run("write", move || {
                    for chunk in batch {
                        snap_builder.append(chunk?)?;
                    }
                    Ok(snap_builder)
                })
                .await?;
        }
        io.run("finish", move || snap_builder.finish()).await
    }
    .await;
    match result {
        Ok(meta) => Ok((base_dir, meta)),
        Err(err) => {
            snap_mgr.recycle_directory(replica_id, base_dir);
            Err(err)
        }
    }
}
