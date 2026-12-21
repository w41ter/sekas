// Copyright 2023-present The Sekas Authors.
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

use std::sync::Arc;
use std::time::Instant;

use dashmap::DashMap;
use sekas_api::server::v1::ShardKey;
use sekas_api::server::v1::group_request_union::Request;
use sekas_runtime::sync::{AsyncMutex, AsyncMutexGuard};

use crate::replica::metrics::ROW_LATCH;

#[derive(Default)]
pub(crate) struct RowLatches {
    rows: DashMap<ShardKey, Arc<Row>>,
}

#[derive(Default)]
struct Row {
    write_queue: AsyncMutex<()>,
    mutation: AsyncMutex<()>,
}

pub(crate) struct RowRef<'a> {
    manager: &'a RowLatches,
    key: ShardKey,
    row: Option<Arc<Row>>,
}

pub(crate) struct MutationGuard<'a> {
    _guard: AsyncMutexGuard<'a, ()>,
    acquired_at: Instant,
}

impl RowLatches {
    pub(crate) fn row(&self, key: ShardKey) -> RowRef<'_> {
        let row = self.rows.entry(key.clone()).or_default().clone();
        RowRef { manager: self, key, row: Some(row) }
    }
}

impl RowRef<'_> {
    pub(crate) fn key(&self) -> &ShardKey {
        &self.key
    }

    /// The queue position survives releasing the mutation guard to intent
    /// cleanup.
    pub(crate) async fn reserve_write(&self) -> AsyncMutexGuard<'_, ()> {
        lock_row(&self.row.as_ref().unwrap().write_queue).await
    }

    pub(crate) async fn lock_mutation(&self) -> MutationGuard<'_> {
        let guard = lock_row(&self.row.as_ref().unwrap().mutation).await;
        MutationGuard { _guard: guard, acquired_at: Instant::now() }
    }
}

async fn lock_row(lock: &AsyncMutex<()>) -> AsyncMutexGuard<'_, ()> {
    if let Ok(guard) = lock.try_lock() {
        return guard;
    }
    let wait_started = Instant::now();
    let guard = lock.lock().await;
    ROW_LATCH.wait.observe(wait_started.elapsed().as_secs_f64());
    guard
}

impl Drop for RowRef<'_> {
    fn drop(&mut self) {
        self.manager.rows.remove_if(&self.key, |_, row| {
            // Release the caller's reference under the map lock so a concurrent
            // acquisition cannot create a second latch for the same row.
            drop(self.row.take());
            Arc::strong_count(row) == 1
        });
    }
}

impl Drop for MutationGuard<'_> {
    fn drop(&mut self) {
        ROW_LATCH.hold.observe(self.acquired_at.elapsed().as_secs_f64());
    }
}

pub(crate) fn write_keys(request: &Request) -> Vec<ShardKey> {
    let writes = match request {
        Request::Write(req) => std::slice::from_ref(req),
        Request::WriteIntent(req) => &req.writes,
        Request::LocalTxnWrite(req) => &req.writes,
        Request::CommitIntent(req) => return sorted_keys(req.shard_keys.clone()),
        Request::ClearIntent(req) => return sorted_keys(req.shard_keys.clone()),
        _ => unreachable!("only data writes have row latches"),
    };

    sorted_keys(
        writes
            .iter()
            .flat_map(|write| {
                write
                    .deletes
                    .iter()
                    .map(|delete| &delete.key)
                    .chain(write.puts.iter().map(|put| &put.key))
                    .map(|key| ShardKey { shard_id: write.shard_id, user_key: key.clone() })
            })
            .collect(),
    )
}

fn sorted_keys(mut keys: Vec<ShardKey>) -> Vec<ShardKey> {
    // All batches acquire reservations and mutation guards in the same order.
    keys.sort_unstable_by(|a, b| {
        a.shard_id.cmp(&b.shard_id).then_with(|| a.user_key.cmp(&b.user_key))
    });
    keys.dedup();
    keys
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sekas_macro::test]
    async fn a_queued_writer_does_not_delay_a_different_key() {
        let latches = RowLatches::default();
        let a = latches.row(ShardKey { shard_id: 1, user_key: b"a".to_vec() });
        let b = latches.row(ShardKey { shard_id: 1, user_key: b"b".to_vec() });
        let a_position = a.reserve_write().await;
        let a_lock = a.lock_mutation().await;
        let mut queued_on_a = std::pin::pin!(a.reserve_write());
        assert!(futures::poll!(&mut queued_on_a).is_pending());

        let b_position = futures::poll!(std::pin::pin!(b.reserve_write()));
        let b_lock = futures::poll!(std::pin::pin!(b.lock_mutation()));
        assert!(b_position.is_ready());
        assert!(b_lock.is_ready());
        assert!(futures::poll!(&mut queued_on_a).is_pending());

        drop(a_lock);
        drop(a_position);
        drop(queued_on_a.await);
    }

    #[sekas_macro::test]
    async fn cleanup_borrows_mutation_lock_without_advancing_the_write_queue() {
        let latches = RowLatches::default();
        let key = ShardKey { shard_id: 1, user_key: b"key".to_vec() };
        let first = latches.row(key.clone());
        let cleanup = latches.row(key.clone());
        let second = latches.row(key);
        let reservation = first.reserve_write().await;
        let held = first.lock_mutation().await;
        let mut second_wait = std::pin::pin!(second.reserve_write());
        let mut cleanup_wait = std::pin::pin!(cleanup.lock_mutation());
        assert!(futures::poll!(&mut second_wait).is_pending());
        assert!(futures::poll!(&mut cleanup_wait).is_pending());

        drop(held);
        let cleanup_guard = cleanup_wait.await;
        let mut resume = std::pin::pin!(first.lock_mutation());
        assert!(futures::poll!(&mut resume).is_pending());
        assert!(futures::poll!(&mut second_wait).is_pending());

        drop(cleanup_guard);
        drop(resume.await);
        assert!(futures::poll!(&mut second_wait).is_pending());
        drop(reservation);
        drop(second_wait.await);
    }
}
