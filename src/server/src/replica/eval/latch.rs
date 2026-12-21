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

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use futures::channel::oneshot;
use sekas_api::server::v1::ShardKey;
use sekas_api::server::v1::group_request_union::Request;

use crate::replica::metrics::ROW_LATCH;

type RequestId = u64;
type WakeList = Vec<(oneshot::Sender<Instant>, Instant)>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LatchMode {
    Write,
    Cleanup,
}

/// Replica-local scheduler for exclusive mutation of entire key sets.
///
/// Overlapping requests in the same mode run in registration order. Cleanup
/// takes precedence over ordinary writes on shared keys, including when a write
/// parks to let cleanup run. Neither mode can take keys from an active holder.
#[derive(Default)]
pub(crate) struct RowLatches {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    next_id: RequestId,
    rows: HashMap<ShardKey, Row>,
    requests: HashMap<RequestId, RequestState>,
}

#[derive(Default)]
struct Row {
    owner: Option<RequestId>,
    writers: VecDeque<RequestId>,
    cleanups: VecDeque<RequestId>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Waiting,
    Held,
    Parked,
}

struct RequestState {
    keys: Arc<[ShardKey]>,
    mode: LatchMode,
    phase: Phase,
    ready: Option<oneshot::Sender<Instant>>,
}

/// Owns the mutation rights for every requested key. Dropping the guard
/// releases the entire set and advances the queues.
pub(crate) struct RowLatchGuard<'a>(Ticket<'a>);

pub(crate) enum RowLatchAcquisition<'a> {
    Granted(RowLatchGuard<'a>),
    Queued(QueuedRowLatch<'a>),
}

/// Owns the registration, including a grant that has yet to be observed.
pub(crate) struct QueuedRowLatch<'a> {
    ticket: Ticket<'a>,
    ready: oneshot::Receiver<Instant>,
}

/// Keeps a writer's queue positions while allowing cleanup of its keys.
/// Dropping it abandons those positions. Resuming uses the original positions.
pub(crate) struct ParkedRowLatch<'a>(Ticket<'a>);

/// Owns the queue entries even while acquisition is pending or the task was
/// granted its keys but has yet to poll the notification.
struct Ticket<'a> {
    latches: &'a RowLatches,
    id: RequestId,
    keys: Arc<[ShardKey]>,
    acquired_at: Option<Instant>,
}

enum Acquisition {
    Granted(Instant),
    Waiting(oneshot::Receiver<Instant>),
}

impl RowLatches {
    /// Registers the complete key set in one critical section. The caller can
    /// release other locks before waiting on a queued registration.
    pub(crate) fn register(&self, keys: Vec<ShardKey>, mode: LatchMode) -> RowLatchAcquisition<'_> {
        let keys: Arc<[_]> = if keys.len() <= 1 {
            keys.into()
        } else {
            keys.into_iter().collect::<HashSet<_>>().into_iter().collect()
        };
        let (id, acquisition) = self.update(|state, wake| {
            let id = state.next_id;
            state.next_id += 1;
            for key in keys.iter() {
                let row = state.rows.entry(key.clone()).or_default();
                row.queue_mut(mode).push_back(id);
            }
            state.requests.insert(
                id,
                RequestState { keys: keys.clone(), mode, phase: Phase::Waiting, ready: None },
            );
            (id, state.acquire_or_wait(id, wake))
        });
        Ticket { latches: self, id, keys, acquired_at: None }.into_acquisition(acquisition)
    }

    #[cfg(test)]
    async fn acquire(&self, keys: Vec<ShardKey>, mode: LatchMode) -> RowLatchGuard<'_> {
        self.register(keys, mode).wait().await
    }

    /// Decide grants under the mutex so wake order cannot change queue order.
    /// Notify after unlocking so a waiter can safely drop its ticket at once.
    fn update<T>(&self, update: impl FnOnce(&mut State, &mut WakeList) -> T) -> T {
        let mut wake = Vec::new();
        let result = update(&mut self.state.lock().unwrap(), &mut wake);
        for (sender, acquired_at) in wake {
            let _ = sender.send(acquired_at);
        }
        result
    }
}

impl State {
    fn acquire_or_wait(&mut self, id: RequestId, wake: &mut WakeList) -> Acquisition {
        if let Some(acquired_at) = self.try_grant(id, wake) {
            return Acquisition::Granted(acquired_at);
        }
        let (sender, receiver) = oneshot::channel();
        self.requests.get_mut(&id).unwrap().ready = Some(sender);
        Acquisition::Waiting(receiver)
    }

    fn try_grant(&mut self, id: RequestId, wake: &mut WakeList) -> Option<Instant> {
        let request = self.requests.get_mut(&id).unwrap();
        if request.phase != Phase::Waiting
            || !request.keys.iter().all(|key| self.rows[key].can_grant(id))
        {
            return None;
        }

        for key in request.keys.iter() {
            self.rows.get_mut(key).unwrap().owner = Some(id);
        }
        request.phase = Phase::Held;
        let acquired_at = Instant::now();
        if let Some(sender) = request.ready.take() {
            wake.push((sender, acquired_at));
        }
        Some(acquired_at)
    }

    fn advance(&mut self, keys: &[ShardKey], wake: &mut WakeList) {
        // Releasing a key or removing a queue entry can only make the heads on
        // those keys eligible. Granting a request does not advance either queue.
        // A writer cannot be granted ahead of cleanup since the cleanup is the
        // only eligible head on each shared key.
        let candidates: HashSet<_> =
            keys.iter().filter_map(|key| self.rows.get(key)?.next_request()).collect();
        for id in candidates {
            self.try_grant(id, wake);
        }
    }

    fn park(&mut self, id: RequestId, wake: &mut WakeList) {
        let request = self.requests.get_mut(&id).unwrap();
        assert!(request.mode == LatchMode::Write && request.phase == Phase::Held);
        request.phase = Phase::Parked;
        let keys = request.keys.clone();
        for key in keys.iter() {
            let row = self.rows.get_mut(key).unwrap();
            debug_assert_eq!(row.owner, Some(id));
            row.owner = None;
        }
        self.advance(&keys, wake);
    }

    fn remove(&mut self, id: RequestId, wake: &mut WakeList) -> Option<oneshot::Sender<Instant>> {
        let request = self.requests.remove(&id).unwrap();
        for key in request.keys.iter() {
            let row = self.rows.get_mut(key).unwrap();
            if request.phase == Phase::Held {
                debug_assert_eq!(row.owner, Some(id));
                row.owner = None;
            }
            let queue = row.queue_mut(request.mode);
            if queue.front() == Some(&id) {
                queue.pop_front();
            } else {
                // A queued acquisition can be canceled before reaching the head.
                queue.retain(|&queued| queued != id);
            }
            if row.writers.is_empty() && row.cleanups.is_empty() {
                debug_assert!(row.owner.is_none());
                self.rows.remove(key);
            }
        }
        self.advance(&request.keys, wake);
        request.ready
    }
}

impl Row {
    fn queue_mut(&mut self, mode: LatchMode) -> &mut VecDeque<RequestId> {
        match mode {
            LatchMode::Write => &mut self.writers,
            LatchMode::Cleanup => &mut self.cleanups,
        }
    }

    fn next_request(&self) -> Option<RequestId> {
        self.cleanups.front().or_else(|| self.writers.front()).copied()
    }

    fn can_grant(&self, id: RequestId) -> bool {
        // IDs are unique across both modes. The first cleanup, if any, is
        // always the next candidate, even when blocked on a different key.
        self.owner.is_none() && self.next_request() == Some(id)
    }
}

impl<'a> RowLatchGuard<'a> {
    pub(crate) fn keys(&self) -> &[ShardKey] {
        &self.0.keys
    }

    /// Releases mutation rights for cleanup while keeping the write queue
    /// positions. Only ordinary writers may park.
    pub(crate) fn park(mut self) -> ParkedRowLatch<'a> {
        let ticket = &mut self.0;
        ticket.observe_hold();
        ticket.latches.update(|state, wake| state.park(ticket.id, wake));
        ParkedRowLatch(self.0)
    }
}

impl<'a> ParkedRowLatch<'a> {
    /// Takes mutation rights for the original key set, after any queued cleanup
    /// on those keys. It does not register the write again.
    pub(crate) async fn resume(self) -> RowLatchGuard<'a> {
        let ticket = self.0;
        let acquisition = ticket.latches.update(|state, wake| {
            let request = state.requests.get_mut(&ticket.id).unwrap();
            debug_assert!(request.phase == Phase::Parked);
            request.phase = Phase::Waiting;
            state.acquire_or_wait(ticket.id, wake)
        });
        ticket.into_acquisition(acquisition).wait().await
    }
}

impl<'a> RowLatchAcquisition<'a> {
    async fn wait(self) -> RowLatchGuard<'a> {
        match self {
            Self::Granted(guard) => guard,
            Self::Queued(waiter) => waiter.wait().await,
        }
    }
}

impl<'a> QueuedRowLatch<'a> {
    pub(crate) async fn wait(self) -> RowLatchGuard<'a> {
        let started = Instant::now();
        let acquired_at = self.ready.await.expect("queued latch lost its notification");
        ROW_LATCH.wait.observe(started.elapsed().as_secs_f64());
        self.ticket.grant(acquired_at)
    }
}

impl<'a> Ticket<'a> {
    fn into_acquisition(self, acquisition: Acquisition) -> RowLatchAcquisition<'a> {
        match acquisition {
            Acquisition::Granted(at) => RowLatchAcquisition::Granted(self.grant(at)),
            Acquisition::Waiting(ready) => {
                RowLatchAcquisition::Queued(QueuedRowLatch { ticket: self, ready })
            }
        }
    }

    fn grant(mut self, at: Instant) -> RowLatchGuard<'a> {
        self.acquired_at = Some(at);
        RowLatchGuard(self)
    }

    fn observe_hold(&mut self) {
        if let Some(acquired_at) = self.acquired_at.take() {
            ROW_LATCH.hold.observe(acquired_at.elapsed().as_secs_f64());
        }
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        self.observe_hold();
        // Dropping a pending sender can wake its receiver too.
        drop(self.latches.update(|state, wake| state.remove(self.id, wake)));
    }
}

pub(crate) fn write_keys(request: &Request) -> Vec<ShardKey> {
    let writes = match request {
        Request::Write(req) => std::slice::from_ref(req),
        Request::WriteIntent(req) => &req.writes,
        Request::LocalTxnWrite(req) => &req.writes,
        Request::CommitIntent(req) => return req.shard_keys.clone(),
        Request::ClearIntent(req) => return req.shard_keys.clone(),
        _ => unreachable!("only data writes have row latches"),
    };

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
        .collect()
}

#[cfg(test)]
mod tests {
    use futures::poll;

    use super::*;

    fn keys(user_keys: &[u8]) -> Vec<ShardKey> {
        user_keys.iter().map(|&key| ShardKey { shard_id: 1, user_key: vec![key] }).collect()
    }

    #[sekas_macro::test]
    async fn writers_register_all_keys_before_waiting() {
        let latches = RowLatches::default();
        let a = latches.acquire(keys(b"a"), LatchMode::Write).await;
        let mut batch = std::pin::pin!(latches.acquire(keys(b"bab"), LatchMode::Write));
        let mut b = std::pin::pin!(latches.acquire(keys(b"b"), LatchMode::Write));
        assert!(poll!(&mut batch).is_pending());
        assert!(poll!(&mut b).is_pending());
        assert!(poll!(std::pin::pin!(latches.acquire(keys(b"cd"), LatchMode::Write))).is_ready());

        drop(a);
        let std::task::Poll::Ready(batch) = poll!(&mut batch) else {
            panic!("batch should have been granted both keys");
        };
        assert_eq!(batch.keys().len(), 2);
        assert!(poll!(&mut b).is_pending());
        drop(batch);
        assert!(poll!(&mut b).is_ready());
    }

    #[sekas_macro::test]
    async fn cleanup_preserves_order_on_shared_keys_and_precedes_writers() {
        let latches = RowLatches::default();
        let b = latches.acquire(keys(b"b"), LatchMode::Write).await;
        let mut writer = std::pin::pin!(latches.acquire(keys(b"ab"), LatchMode::Write));
        let mut first = std::pin::pin!(latches.acquire(keys(b"ab"), LatchMode::Cleanup));
        let mut second = std::pin::pin!(latches.acquire(keys(b"a"), LatchMode::Cleanup));
        let mut a = std::pin::pin!(latches.acquire(keys(b"a"), LatchMode::Write));
        assert!(poll!(&mut writer).is_pending());
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        assert!(poll!(&mut a).is_pending());
        assert!(poll!(std::pin::pin!(latches.acquire(keys(b"c"), LatchMode::Cleanup))).is_ready());

        drop(b);
        let std::task::Poll::Ready(first) = poll!(&mut first) else {
            panic!("the earlier cleanup should have been granted both keys");
        };
        assert!(poll!(&mut second).is_pending());
        assert!(poll!(&mut writer).is_pending());
        drop(first);
        assert!(poll!(&mut writer).is_pending());
        assert!(poll!(&mut second).is_ready());
        assert!(poll!(&mut writer).is_ready());
        assert!(poll!(&mut a).is_ready());
    }

    #[sekas_macro::test]
    async fn parked_writer_yields_mutation_rights_but_keeps_all_queue_positions() {
        let latches = RowLatches::default();
        let writer = latches.acquire(keys(b"mk"), LatchMode::Write).await;
        let mut m = std::pin::pin!(latches.acquire(keys(b"m"), LatchMode::Write));
        let mut k = std::pin::pin!(latches.acquire(keys(b"k"), LatchMode::Write));
        assert!(poll!(&mut m).is_pending());
        assert!(poll!(&mut k).is_pending());

        let parked = writer.park();
        assert!(poll!(std::pin::pin!(latches.acquire(keys(b"nj"), LatchMode::Write))).is_ready());
        let mut cleanup = std::pin::pin!(latches.acquire(keys(b"m"), LatchMode::Cleanup));
        let std::task::Poll::Ready(cleanup) = poll!(&mut cleanup) else {
            panic!("cleanup should be able to mutate the parked writer's keys");
        };
        let mut resume = std::pin::pin!(parked.resume());
        assert!(poll!(&mut resume).is_pending());
        assert!(poll!(&mut m).is_pending());
        assert!(poll!(&mut k).is_pending());

        drop(cleanup);
        assert!(poll!(&mut m).is_pending());
        assert!(poll!(&mut k).is_pending());
        assert!(poll!(&mut resume).is_ready());
        assert!(poll!(&mut m).is_ready());
        assert!(poll!(&mut k).is_ready());
    }

    #[sekas_macro::test]
    async fn canceling_a_waiter_or_an_unobserved_grant_advances_the_queues() {
        let latches = RowLatches::default();
        let b = latches.acquire(keys(b"b"), LatchMode::Write).await;
        let mut cleanup = Box::pin(latches.acquire(keys(b"ab"), LatchMode::Cleanup));
        let mut first = Box::pin(latches.acquire(keys(b"a"), LatchMode::Write));
        let mut second = std::pin::pin!(latches.acquire(keys(b"a"), LatchMode::Write));
        assert!(poll!(&mut cleanup).is_pending());
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());

        // Cancellation grants the first writer even before it polls again.
        drop(cleanup);
        assert!(poll!(&mut second).is_pending());
        drop(first);
        assert!(poll!(&mut second).is_ready());
        drop(b);
        let state = latches.state.lock().unwrap();
        assert!(state.requests.is_empty());
        assert!(state.rows.is_empty());
    }

    #[sekas_macro::test]
    async fn dropping_a_parked_writer_leaves_active_cleanup_in_place() {
        let latches = RowLatches::default();
        let writer = latches.acquire(keys(b"ab"), LatchMode::Write).await;
        let parked = writer.park();
        let cleanup = latches.acquire(keys(b"a"), LatchMode::Cleanup).await;
        let mut a = std::pin::pin!(latches.acquire(keys(b"a"), LatchMode::Write));
        let mut b = std::pin::pin!(latches.acquire(keys(b"b"), LatchMode::Write));
        assert!(poll!(&mut a).is_pending());
        assert!(poll!(&mut b).is_pending());

        drop(parked);
        assert!(poll!(&mut b).is_ready());
        assert!(poll!(&mut a).is_pending());
        drop(cleanup);
        assert!(poll!(&mut a).is_ready());
    }
}
