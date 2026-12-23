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

use std::ops::Range;
use std::sync::Arc;
use std::thread;

use futures::channel::{mpsc, oneshot};
use futures::{SinkExt, StreamExt};
use raft::prelude::Entry;
use raft_engine::Engine;

use super::super::storage::MessageExtTyped;
use crate::error::BusyReason;
use crate::{Error, Result};

const MAX_APPEND_READ_ENTRIES: u64 = 4096;
const MAX_APPEND_READ_BYTES: u64 = 4 * 1024 * 1024;

type ReadJob = Box<dyn FnOnce(&Engine) + Send>;

#[derive(Clone)]
pub(in crate::raftgroup) struct LogReader {
    queue: mpsc::Sender<ReadJob>,
}

impl LogReader {
    pub fn new(engine: Arc<Engine>) -> Result<Self> {
        let (queue, mut jobs) = mpsc::channel::<ReadJob>(1024);
        thread::Builder::new().name("log:reader".to_owned()).spawn(move || {
            // Closing the last sender shuts down the reader after queued work.
            futures::executor::block_on(async move {
                while let Some(job) = jobs.next().await {
                    job(&engine);
                }
            });
        })?;
        Ok(Self { queue })
    }

    /// Enqueue a replication read without waiting. The callback runs on the
    /// reader thread and must not block on transport or the Raft worker.
    pub fn try_submit_append(
        &mut self,
        replica_id: u64,
        range: Range<u64>,
        max_size: u64,
        complete: impl FnOnce(Result<Vec<Entry>>) + Send + 'static,
    ) -> Result<()> {
        let job = move |engine: &Engine| complete(read_append(engine, replica_id, range, max_size));
        self.queue.try_send(Box::new(job)).map_err(|err| {
            if err.is_full() {
                Error::ServiceIsBusy(BusyReason::RequestChannelFulled)
            } else {
                Error::Canceled
            }
        })
    }

    #[cfg(test)]
    pub async fn read_append(
        &mut self,
        replica_id: u64,
        range: Range<u64>,
        max_size: u64,
    ) -> Result<Vec<Entry>> {
        let (complete, result) = oneshot::channel();
        self.try_submit_append(replica_id, range, max_size, move |result| {
            let _ = complete.send(result);
        })?;
        result.await?
    }

    pub async fn submit<T: Send + 'static>(
        &mut self,
        read: impl FnOnce(&Engine) -> Result<T> + Send + 'static,
    ) -> Result<oneshot::Receiver<Result<T>>> {
        let (reply, result) = oneshot::channel();
        self.queue
            .send(Box::new(move |engine| {
                if !reply.is_canceled() {
                    let _ = reply.send(read(engine));
                }
            }))
            .await
            .map_err(|_| Error::Canceled)?;
        Ok(result)
    }
}

fn read_append(
    engine: &Engine,
    replica_id: u64,
    range: Range<u64>,
    max_size: u64,
) -> Result<Vec<Entry>> {
    let end = range.end.min(range.start.saturating_add(MAX_APPEND_READ_ENTRIES));
    let max_bytes = max_size.min(MAX_APPEND_READ_BYTES) as usize;
    let mut entries = Vec::new();
    engine.fetch_entries_to::<MessageExtTyped>(
        replica_id,
        range.start,
        end,
        Some(max_bytes),
        &mut entries,
    )?;
    if entries.first().is_none_or(|entry| entry.index != range.start) {
        return Err(raft_engine::Error::EntryNotFound.into());
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_submission_reports_a_full_queue() {
        let (queue, _jobs) = mpsc::channel(0);
        let mut reader = LogReader { queue };
        reader.try_submit_append(1, 1..2, 1024, |_| {}).unwrap();
        assert!(matches!(
            reader.try_submit_append(1, 1..2, 1024, |_| {}),
            Err(Error::ServiceIsBusy(BusyReason::RequestChannelFulled))
        ));
    }
}
