// Copyright 2024-present The Sekas Authors.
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

use std::ffi::OsString;
use std::fs::File;
use std::io::Read;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::{Stream, TryStreamExt, stream};
use log::debug;

use super::io::{CHUNK_BYTES, CHUNKS_PER_BATCH};
use super::{SnapManager, SnapshotGuard};
use crate::Result;
use crate::raftgroup::metrics::*;
use crate::serverpb::v1::{SnapshotChunk, SnapshotNotFound, snapshot_chunk};

type SnapshotItem = Result<SnapshotChunk, vaelo::Status>;

pub struct SnapshotChunkStream(Pin<Box<dyn Stream<Item = SnapshotItem> + Send>>);

impl Stream for SnapshotChunkStream {
    type Item = SnapshotItem;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().0.as_mut().poll_next(cx)
    }
}

struct SnapshotReader {
    info: SnapshotGuard,
    file: Option<File>,
    file_index: usize,
}

pub async fn send_snapshot(
    snap_mgr: &SnapManager,
    replica_id: u64,
    snapshot_id: Vec<u8>,
) -> Result<SnapshotChunkStream, vaelo::Status> {
    let Some(snapshot_info) = snap_mgr.lock_snap(replica_id, &snapshot_id) else {
        let chunk =
            SnapshotChunk { value: Some(snapshot_chunk::Value::NotFound(SnapshotNotFound {})) };
        return Ok(SnapshotChunkStream(Box::pin(stream::iter([Ok(chunk)]))));
    };

    let io = snap_mgr.shared.io.clone();
    let reader = SnapshotReader { info: snapshot_info, file: None, file_index: 0 };
    RAFTGROUP_SEND_SNAPSHOT_TOTAL.inc();
    let batches = stream::try_unfold((reader, io), |(mut reader, io)| async move {
        if reader.file_index > reader.info.meta.files.len() {
            return Ok::<_, vaelo::Status>(None);
        }
        let (reader, batch) = io
            .run("read", move || {
                let mut batch = Vec::with_capacity(CHUNKS_PER_BATCH);
                for _ in 0..CHUNKS_PER_BATCH {
                    let Some(chunk) = reader.next_chunk() else { break };
                    let failed = chunk.is_err();
                    batch.push(chunk);
                    if failed {
                        break;
                    }
                }
                Ok((reader, batch))
            })
            .await
            .map_err(vaelo::Status::from)?;
        Ok(Some((stream::iter(batch), (reader, io))))
    });
    Ok(SnapshotChunkStream(Box::pin(batches.try_flatten())))
}

impl SnapshotReader {
    fn next_chunk(&mut self) -> Option<SnapshotItem> {
        use std::fs::OpenOptions;
        use std::io::ErrorKind;

        match self.file.as_mut() {
            // Send snapshot file chunk.
            Some(file) => {
                let mut num_read = 0;
                let mut chunk_data = vec![0; CHUNK_BYTES];
                while num_read < CHUNK_BYTES {
                    let n = match file.read(&mut chunk_data[num_read..]) {
                        Ok(n) => n,
                        Err(err) if err.kind() == ErrorKind::Interrupted => {
                            continue;
                        }
                        Err(err) => return Some(Err(vaelo::Status::internal(err.to_string()))),
                    };
                    num_read += n;
                    if n == 0 {
                        self.file = None;
                        self.file_index += 1;
                        break;
                    }
                }
                chunk_data.truncate(num_read);
                RAFTGROUP_SEND_SNAPSHOT_BYTES_TOTAL.inc_by(num_read as u64);
                let value = snapshot_chunk::Value::ChunkData(chunk_data);
                Some(Ok(SnapshotChunk { value: Some(value) }))
            }
            // Open new file and send file meta.
            None if self.file_index < self.info.meta.files.len() => {
                let file_meta = &self.info.meta.files[self.file_index];
                let path = self.info.base_dir.join(OsString::from(file_meta.name.clone())); // Eg: `DATA/1.sst`.
                debug!(
                    "send file {} to remote, crc32 {}, size {}",
                    path.display(),
                    file_meta.crc32,
                    file_meta.size
                );
                match OpenOptions::new().read(true).open(&path) {
                    Ok(file) => self.file = Some(file),
                    Err(err) => return Some(Err(vaelo::Status::internal(err.to_string()))),
                }
                let value = snapshot_chunk::Value::File(file_meta.to_owned());
                Some(Ok(SnapshotChunk { value: Some(value) }))
            }
            // Send snapshot meta.
            None if self.file_index == self.info.meta.files.len() => {
                self.file_index += 1;
                let value = snapshot_chunk::Value::Meta(self.info.meta.clone());
                Some(Ok(SnapshotChunk { value: Some(value) }))
            }
            // All files and meta are send.
            None => None,
        }
    }
}
