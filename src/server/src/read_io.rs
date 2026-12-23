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

mod metrics;
mod scheduler;

use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use fastrace::prelude::{Span, SpanContext};
use futures::channel::oneshot;
use futures::{Stream, TryStreamExt, stream};

use self::scheduler::Scheduler;
use crate::{Error, Result};

#[derive(Clone, Copy, Debug)]
pub(crate) enum ReadKind {
    Get,
    WriteInput,
    Scan,
    RawScan,
    AllVersions,
    MvccGc,
    TxnRecovery,
    Migration,
    ShardCleanup,
}

impl ReadKind {
    const ALL: [Self; 9] = [
        Self::Get,
        Self::WriteInput,
        Self::Scan,
        Self::RawScan,
        Self::AllVersions,
        Self::MvccGc,
        Self::TxnRecovery,
        Self::Migration,
        Self::ShardCleanup,
    ];
    const COUNT: usize = Self::ALL.len();

    fn label(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::WriteInput => "write_input",
            Self::Scan => "scan",
            Self::RawScan => "raw_scan",
            Self::AllVersions => "all_versions",
            Self::MvccGc => "mvcc_gc",
            Self::TxnRecovery => "txn_recovery",
            Self::Migration => "migration",
            Self::ShardCleanup => "shard_cleanup",
        }
    }

    fn queue(self) -> Queue {
        match self {
            Self::Get | Self::WriteInput => Queue::Short,
            Self::Scan
            | Self::RawScan
            | Self::AllVersions
            | Self::MvccGc
            | Self::TxnRecovery
            | Self::Migration
            | Self::ShardCleanup => Queue::Long,
        }
    }
}

struct Job {
    kind: ReadKind,
    submitted_at: Instant,
    queued_at: Instant,
    execution_time: Duration,
    trace_parent: Option<SpanContext>,
    step: Box<dyn FnMut() -> Poll<Instant> + Send>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Queue {
    Short,
    Long,
}

impl Queue {
    const ALL: [Self; 2] = [Self::Short, Self::Long];

    fn label(self) -> &'static str {
        match self {
            Self::Short => "short",
            Self::Long => "long",
        }
    }

    fn other(self) -> Self {
        match self {
            Self::Short => Self::Long,
            Self::Long => Self::Short,
        }
    }
}

struct Shared {
    scheduler: Mutex<Scheduler>,
    ready: Condvar,
    read_times: [AtomicU64; ReadKind::COUNT],
}

pub(crate) struct ReadIo {
    shared: Arc<Shared>,
}

impl ReadIo {
    pub fn new(workers: usize) -> Result<Self> {
        if workers == 0 {
            return Err(Error::InvalidArgument("read I/O workers must be positive".into()));
        }
        let io = Self {
            shared: Arc::new(Shared {
                scheduler: Mutex::new(Scheduler::new(workers, Instant::now())),
                ready: Condvar::new(),
                read_times: Default::default(),
            }),
        };
        for worker in 0..workers {
            let shared = io.shared.clone();
            thread::Builder::new().name(format!("rocksdb-read-{worker}")).spawn(move || {
                shared.run_worker(worker);
            })?;
        }
        Ok(io)
    }

    #[cfg(test)]
    pub fn for_test() -> &'static Arc<Self> {
        use std::sync::LazyLock;
        static IO: LazyLock<Arc<ReadIo>> = LazyLock::new(|| Arc::new(ReadIo::new(2).unwrap()));
        &IO
    }

    /// Submits the read immediately. The returned future waits for the result.
    pub fn run<T, F>(&self, kind: ReadKind, read: F) -> impl Future<Output = Result<T>> + use<T, F>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        let mut read = Some(read);
        self.submit(kind, move || Poll::Ready(read.take().unwrap()()))
    }

    /// Polls a synchronous read coroutine. Its only suspension point is
    /// yield_slice, because the pool requeues it on every Pending.
    pub async fn run_sliced<T>(
        &self,
        kind: ReadKind,
        read: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
    {
        let mut read = Box::pin(read);
        self.submit(kind, move || read.as_mut().poll(&mut Context::from_waker(Waker::noop()))).await
    }

    /// Poll the scan only while its consumer requests an item. The scan can
    /// retain its read view across items and may suspend using yield_slice.
    pub fn scan<T>(
        &self,
        kind: ReadKind,
        scan: impl Stream<Item = Result<T>> + Send + 'static,
    ) -> impl Stream<Item = Result<T>> + '_
    where
        T: Send + 'static,
    {
        stream::try_unfold(Box::pin(scan), move |mut scan| {
            self.run_sliced(kind, async move {
                scan.try_next().await.map(|item| item.map(|item| (item, scan)))
            })
        })
    }

    pub async fn yield_slice() {
        let mut yielded = false;
        poll_fn(|_| {
            if std::mem::replace(&mut yielded, true) { Poll::Ready(()) } else { Poll::Pending }
        })
        .await;
    }

    fn submit<T, F>(
        &self,
        kind: ReadKind,
        mut step: F,
    ) -> impl Future<Output = Result<T>> + use<T, F>
    where
        T: Send + 'static,
        F: FnMut() -> Poll<Result<T>> + Send + 'static,
    {
        let metrics = metrics::for_kind(kind);
        let submitted_at = Instant::now();
        let (done, result) = oneshot::channel();
        let mut done = Some(done);
        let job = Job::new(kind, submitted_at, move || {
            let result = match catch_unwind(AssertUnwindSafe(&mut step)) {
                Ok(Poll::Pending) => return Poll::Pending,
                Ok(Poll::Ready(result)) => result,
                Err(_) => Err(Error::InvalidData("RocksDB read task panicked".into())),
            };
            let finished_at = Instant::now();
            let _ = done.take().unwrap().send((result, finished_at));
            Poll::Ready(finished_at)
        });
        self.shared.enqueue(job);
        async move {
            let (result, finished_at) = result.await?;
            let received_at = Instant::now();
            metrics.finish.observe(received_at.duration_since(finished_at).as_secs_f64());
            metrics.total.observe(received_at.duration_since(submitted_at).as_secs_f64());
            result
        }
    }
}

impl Drop for ReadIo {
    fn drop(&mut self) {
        self.shared.scheduler.lock().unwrap().closed = true;
        self.shared.ready.notify_all();
    }
}

impl Job {
    fn new(
        kind: ReadKind,
        submitted_at: Instant,
        step: impl FnMut() -> Poll<Instant> + Send + 'static,
    ) -> Self {
        Self {
            kind,
            submitted_at,
            queued_at: submitted_at,
            execution_time: Duration::ZERO,
            trace_parent: SpanContext::current_local_parent(),
            step: Box::new(step),
        }
    }

    fn run_slice(&mut self) -> Poll<()> {
        let metrics = metrics::for_kind(self.kind);
        metrics.busy.inc();
        let start = Instant::now();
        let result = {
            let span = self.trace_parent.map(|parent| Span::root("rocksdb.read", parent));
            let _guard = span.as_ref().map(Span::set_local_parent);
            (self.step)()
        };
        metrics.busy.dec();

        let end = match result {
            Poll::Pending => Instant::now(),
            Poll::Ready(finished_at) => finished_at,
        };
        self.execution_time += end.duration_since(start);
        result.map(|finished_at| {
            let wait =
                finished_at.duration_since(self.submitted_at).saturating_sub(self.execution_time);
            metrics.queue.observe(wait.as_secs_f64());
            metrics.read.observe(self.execution_time.as_secs_f64());
        })
    }
}

impl Shared {
    fn enqueue(&self, job: Job) {
        let mut scheduler = self.scheduler.lock().unwrap();
        scheduler.submit(job, Instant::now(), &self.read_times);
        let wake = scheduler.sleeping > 0;
        drop(scheduler);
        if wake {
            self.ready.notify_one();
        }
    }

    fn run_worker(&self, worker: usize) {
        let mut continuation = None;
        let mut samples = [(0u128, 0u8); ReadKind::COUNT];
        while let Some(mut job) = self.wait_for_job(worker, continuation.take()) {
            if job.run_slice().is_pending() {
                continuation = Some(job);
            } else if job.kind.queue() == Queue::Short {
                let index = job.kind as usize;
                record_read_time(&self.read_times[index], &mut samples[index], job.execution_time);
            }
        }
    }

    fn wait_for_job(&self, worker: usize, continuation: Option<Job>) -> Option<Job> {
        let mut scheduler = self.scheduler.lock().unwrap();
        let requeued = continuation.is_some();
        if let Some(job) = continuation {
            scheduler.requeue(job, Instant::now());
        }

        loop {
            if let Some(job) = scheduler.take(worker, Instant::now(), &self.read_times) {
                let wake = requeued && scheduler.sleeping > 0 && scheduler.has_jobs();
                drop(scheduler);
                if wake {
                    self.ready.notify_one();
                }
                return Some(job);
            }
            if scheduler.closed {
                return None;
            }
            scheduler.sleeping += 1;
            scheduler = self.ready.wait(scheduler).unwrap();
            scheduler.sleeping -= 1;
        }
    }
}

/// Publish a batch of samples so workers rarely contend on the shared estimate.
fn record_read_time(estimate: &AtomicU64, samples: &mut (u128, u8), elapsed: Duration) {
    let (nanos, count) = samples;
    *nanos += elapsed.as_nanos().clamp(1, u64::MAX.into());
    *count += 1;
    if *count == 8 || estimate.load(Ordering::Relaxed) == 0 {
        let average = *nanos / u128::from(*count);
        let _ = estimate.try_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
            let average = if old == 0 { average } else { (u128::from(old) * 7 + average) / 8 };
            Some(average as u64)
        });
        *samples = (0, 0);
    }
}

#[cfg(test)]
mod tests {
    use sekas_runtime::time::timeout;

    use super::*;

    #[sekas_macro::test]
    async fn run_submits_before_waiting_for_the_result() {
        let io = ReadIo::new(1).unwrap();
        let (started, observed) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let result = io.run(ReadKind::Get, move || {
            started.send(()).unwrap();
            blocked.recv().unwrap();
            Ok(())
        });

        timeout(Duration::from_secs(5), observed).await.unwrap().unwrap();
        let queued = io.run(ReadKind::Get, || Ok(()));
        let metrics = metrics::for_kind(ReadKind::Get);
        assert!(metrics.busy.get() >= 1);
        assert!(metrics.queued.iter().map(|gauge| gauge.get()).sum::<i64>() >= 1);
        release.send(()).unwrap();
        result.await.unwrap();
        queued.await.unwrap();
    }
}
