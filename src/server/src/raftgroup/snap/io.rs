// Copyright 2026 The Sekas Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};

use futures::channel::oneshot;
use sekas_runtime::sync::{AsyncMutex, mpsc};

use crate::raftgroup::metrics::{
    QueuedRequest, RAFTGROUP_SNAPSHOT_IO_DURATION_SECONDS,
    RAFTGROUP_SNAPSHOT_IO_QUEUE_DURATION_SECONDS, SNAPSHOT_IO_QUEUED,
};
use crate::{Error, Result};

pub(super) const IO_WORKERS: usize = 2;
const IO_QUEUE_CAPACITY: usize = 8;
pub(super) const CHUNK_BYTES: usize = 32 * 1024;
pub(super) const CHUNKS_PER_BATCH: usize = 32;
type Job = Box<dyn FnOnce() + Send>;

#[derive(Clone)]
pub(super) struct SnapshotIo {
    jobs: mpsc::Sender<Job>,
    exclusive: Arc<AsyncMutex<()>>,
}

impl SnapshotIo {
    pub(super) fn new() -> Result<Self> {
        let (jobs, receiver) = mpsc::channel::<Job>(IO_QUEUE_CAPACITY);
        let receiver = Arc::new(Mutex::new(receiver));
        for index in 0..IO_WORKERS {
            let receiver = receiver.clone();
            std::thread::Builder::new().name(format!("snapshot-io-{index}")).spawn(move || {
                loop {
                    let job = receiver.lock().unwrap().blocking_recv();
                    let Some(job) = job else { break };
                    job();
                }
            })?;
        }
        Ok(Self { jobs, exclusive: Arc::default() })
    }

    pub(super) async fn run_exclusive<T: Send + 'static>(
        &self,
        operation: &'static str,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        // Leave a second worker available for snapshot transfers.
        let permit = self.exclusive.clone().lock_owned().await;
        self.run(operation, move || {
            let _permit = permit;
            work()
        })
        .await
    }

    pub(super) async fn run<T: Send + 'static>(
        &self,
        operation: &'static str,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (done, result) = oneshot::channel();
        let queued = QueuedRequest::new(&SNAPSHOT_IO_QUEUED);
        self.jobs
            .send(Box::new(move || {
                if !done.is_canceled() {
                    queued.dequeue(
                        &RAFTGROUP_SNAPSHOT_IO_QUEUE_DURATION_SECONDS
                            .with_label_values(&[operation]),
                    );
                    let timer = RAFTGROUP_SNAPSHOT_IO_DURATION_SECONDS
                        .with_label_values(&[operation])
                        .start_timer();
                    let result = catch_unwind(AssertUnwindSafe(work)).unwrap_or_else(|_| {
                        Err(Error::InvalidData(format!("snapshot I/O {operation} panicked")))
                    });
                    timer.observe_duration();
                    let _ = done.send(result);
                }
            }))
            .await
            .map_err(|_| Error::Canceled)?;
        result.await?
    }
}
