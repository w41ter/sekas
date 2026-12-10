// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::{FutureExt, Shared, WeakShared};
use sekas_runtime::BoxFuture;
use sekas_runtime::sync::Semaphore;

use crate::{Error, Result};

const ACTIVE_BATCHES: usize = 16;
const WAITING_CALLERS: usize = 256;
const CALLERS_PER_BATCH: usize = 64;

type Allocation = BoxFuture<'static, Result<u64, Arc<Error>>>;

pub(super) struct VersionBatches {
    slots: Arc<Semaphore>,
    waiting: Semaphore,
    pending: Mutex<Option<Pending>>,
}

struct Pending {
    size: Arc<Mutex<Option<BatchSize>>>,
    result: WeakShared<Allocation>,
}

#[derive(Clone, Copy)]
struct BatchSize {
    callers: usize,
    versions: u64,
}

impl Default for VersionBatches {
    fn default() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(ACTIVE_BATCHES)),
            waiting: Semaphore::new(WAITING_CALLERS),
            pending: Mutex::default(),
        }
    }
}

impl VersionBatches {
    pub(super) async fn allocate<F, Fut>(
        &self,
        count: u64,
        timeout: Option<Duration>,
        send: F,
    ) -> Result<u64>
    where
        F: FnOnce(u64, Option<Duration>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<u64>> + Send + 'static,
    {
        let allocate = async {
            if let Ok(_slot) = self.slots.try_acquire() {
                return send(count, timeout).await;
            }
            let _waiting = self.waiting.acquire().await.expect("version admission is never closed");
            let (offset, result) = self.join(count, send);
            result.await.map(|base| base + offset).map_err(|error| Error::duplicate(&error))
        };
        match timeout {
            Some(timeout) => sekas_runtime::time::timeout(timeout, allocate)
                .await
                .map_err(|_| Error::DeadlineExceeded("root RPC retry budget".into()))?,
            None => allocate.await,
        }
    }

    fn join<F, Fut>(&self, count: u64, send: F) -> (u64, Shared<Allocation>)
    where
        F: FnOnce(u64, Option<Duration>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<u64>> + Send + 'static,
    {
        let mut pending = self.pending.lock().unwrap();
        if let Some(batch) = pending.as_ref()
            && let Some(result) = batch.result.upgrade()
            && let Some(size) = batch.size.lock().unwrap().as_mut()
            && size.callers < CALLERS_PER_BATCH
            && let Some(total) = size.versions.checked_add(count)
        {
            let offset = size.versions;
            *size = BatchSize { callers: size.callers + 1, versions: total };
            return (offset, result);
        }

        let size = Arc::new(Mutex::new(Some(BatchSize { callers: 1, versions: count })));
        let open_size = size.clone();
        let slots = self.slots.clone();
        // Callers poll the same RPC. A permit seals the batch, and dropping its
        // last caller cancels the RPC (or its wait for a permit).
        let result = async move {
            let _slot = slots.acquire().await.expect("version RPC slots are never closed");
            let size = open_size.lock().unwrap().take().unwrap();
            send(size.versions, None).await.map_err(Arc::new)
        }
        .boxed()
        .shared();
        *pending = Some(Pending { size, result: result.downgrade().unwrap() });
        (0, result)
    }
}

#[cfg(test)]
mod tests {
    use std::task::Poll;

    use futures::channel::oneshot;
    use futures::poll;

    use super::*;

    #[test]
    fn idle_caller_sends_its_range_immediately() {
        let versions = VersionBatches::default();
        let timeout = Duration::from_secs(1);
        let runtime = sekas_runtime::ExecutorOwner::new(1);
        let result = runtime.executor().block_on(versions.allocate(
            3,
            Some(timeout),
            move |count, rpc_timeout| async move {
                assert_eq!(count, 3);
                assert_eq!(rpc_timeout, Some(timeout));
                Ok(100)
            },
        ));
        assert_eq!(result.unwrap(), 100);
        assert!(versions.pending.lock().unwrap().is_none());
    }

    #[test]
    fn queued_ranges_share_rpc_after_first_caller_cancels() {
        let runtime = sekas_runtime::ExecutorOwner::new(1);
        runtime.executor().block_on(async {
            let versions = VersionBatches::default();
            let occupied = versions.slots.acquire_many(ACTIVE_BATCHES as u32).await.unwrap();
            let (ready, response) = oneshot::channel();
            let mut first = Box::pin(versions.allocate(2, None, |count, timeout| async move {
                assert_eq!(count, 5);
                assert_eq!(timeout, None);
                Ok(response.await.unwrap())
            }));
            assert!(poll!(first.as_mut()).is_pending());
            let mut second = Box::pin(versions.allocate(3, None, |_, _| async {
                panic!("both callers should share one allocation")
            }));
            assert!(poll!(second.as_mut()).is_pending());
            drop(occupied);
            assert!(poll!(first.as_mut()).is_pending());
            drop(first);
            ready.send(100).unwrap();
            assert_eq!(poll!(second.as_mut()).map(Result::unwrap), Poll::Ready(102));
        });
    }
}
