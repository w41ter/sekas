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

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::vec;

use futures::Stream;
use sekas_api::server::v1::WatchResponse;
use sekas_api::server::v1::watch_response::{DeleteEvent, UpdateEvent, update_event};
use sekas_runtime::sync::{AsyncRwLock, RwLockWriteGuard};

use super::Schema;
use crate::{Error, Result};

#[derive(Default)]
pub struct WatchHub {
    inner: Arc<AsyncRwLock<WatchHubInner>>,
}

#[derive(Default)]
pub struct WatchHubInner {
    next_watcher_id: u64,
    watchers: HashMap<u64, Watcher>,
    pending_group_states: HashSet<u64>,
}

pub struct WatcherInitializer<'a> {
    _guard: RwLockWriteGuard<'a, WatchHubInner>,
    watcher_inner: Arc<Mutex<WatcherInner>>,
}

impl<'a> WatcherInitializer<'a> {
    pub fn set_init_resp(&mut self, updates: Vec<UpdateEvent>, deletes: Vec<DeleteEvent>) {
        let mut inner = self.watcher_inner.lock().unwrap();
        inner.updates.extend_from_slice(&updates);
        inner.deletes.extend_from_slice(&deletes);
    }
}

impl WatchHub {
    pub async fn create_watcher(&self) -> (Watcher, WatcherInitializer<'_>) {
        let mut inner = self.inner.write().await;
        inner.next_watcher_id += 1;
        let watcher_inner = Arc::new(Mutex::new(WatcherInner::default()));
        let watcher = Watcher { id: inner.next_watcher_id, inner: watcher_inner.to_owned() };
        inner.watchers.insert(watcher.id, watcher.to_owned());
        super::metrics::WATCH_TABLE_SIZE.set(inner.watchers.len() as i64);
        (watcher, WatcherInitializer { _guard: inner, watcher_inner })
    }

    pub async fn remove_watcher(&self, id: u64) {
        let mut inner = self.inner.write().await;
        inner.watchers.remove(&id);
        super::metrics::WATCH_TABLE_SIZE.set(inner.watchers.len() as i64);
    }

    pub async fn notify_updates(&self, updates: Vec<UpdateEvent>) {
        self.notify(updates, vec![], None).await;
    }

    pub(super) async fn notify_group_reports(
        &self,
        schema: &Schema,
        mut updates: Vec<UpdateEvent>,
        changed_group_states: HashSet<u64>,
    ) -> Result<()> {
        // Order the catalog read and the enqueue together, including against
        // initial snapshots. Peer reports can still write the catalog in parallel.
        let mut inner = self.inner.write().await;
        if inner.watchers.is_empty() {
            inner.pending_group_states.clear();
            return Ok(());
        }
        inner.pending_group_states.extend(changed_group_states);
        for update in &updates {
            // A group can report its leader before its descriptor is published.
            if let Some(update_event::Event::Group(desc)) = &update.event {
                inner.pending_group_states.insert(desc.id);
            }
        }
        let result = if inner.pending_group_states.is_empty() {
            Ok(())
        } else {
            schema.list_group_state().await.map(|states| {
                let pending = std::mem::take(&mut inner.pending_group_states);
                updates.extend(
                    states.into_iter().filter(|state| pending.contains(&state.group_id)).map(
                        |state| UpdateEvent { event: Some(update_event::Event::GroupState(state)) },
                    ),
                );
            })
        };
        if !updates.is_empty() {
            inner.notify(&updates, &[], None);
        }
        // The next report retries any group states left pending by a read error.
        result
    }

    pub async fn notify_deletes(&self, deletes: Vec<DeleteEvent>) {
        self.notify(vec![], deletes, None).await;
    }

    pub async fn notify_error(&self, err: Error) {
        self.notify(vec![], vec![], Some(err)).await;
    }

    async fn notify(
        &self,
        updates: Vec<UpdateEvent>,
        deletes: Vec<DeleteEvent>,
        err: Option<Error>,
    ) {
        let inner = self.inner.read().await;
        inner.notify(&updates, &deletes, err.map(vaelo::Status::from));
    }

    pub async fn cleanup(&self) {
        let mut inner = self.inner.write().await;
        inner.watchers.retain(|_, w| !w.inner.lock().unwrap().dropped);
        super::metrics::WATCH_TABLE_SIZE.set(inner.watchers.len() as i64);
    }
}

impl WatchHubInner {
    fn notify(
        &self,
        updates: &[UpdateEvent],
        deletes: &[DeleteEvent],
        status: Option<vaelo::Status>,
    ) {
        for watcher in self.watchers.values() {
            watcher.notify(updates, deletes, status.clone());
        }
    }
}

#[derive(Clone)]
pub struct Watcher {
    #[allow(dead_code)]
    id: u64,
    inner: Arc<std::sync::Mutex<WatcherInner>>,
}

#[derive(Default)]
struct WatcherInner {
    waker: Option<Waker>,
    updates: Vec<UpdateEvent>,
    deletes: Vec<DeleteEvent>,
    err: Option<vaelo::Status>,
    dropped: bool,
}

impl Watcher {
    fn notify(&self, updates: &[UpdateEvent], deletes: &[DeleteEvent], err: Option<vaelo::Status>) {
        let _timer = super::metrics::WATCH_NOTIFY_DURATION_SECONDS.start_timer();
        let mut inner = self.inner.lock().unwrap();
        if inner.dropped {
            return;
        }
        inner.updates.extend_from_slice(updates); // TODO: set capcity limit
        inner.deletes.extend_from_slice(deletes);
        if err.is_some() && inner.err.is_none() {
            inner.err = err
        }
        if let Some(w) = inner.waker.take() {
            w.wake();
        }
    }
}

impl Stream for Watcher {
    type Item = Result<WatchResponse, vaelo::Status>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let mut inner = self.inner.lock().unwrap();
        if inner.dropped {
            return Poll::Ready(None);
        }
        if let Some(err) = inner.err.take() {
            inner.dropped = true;
            return Poll::Ready(Some(Err(err)));
        }
        if !inner.updates.is_empty() || !inner.deletes.is_empty() {
            let resp = WatchResponse {
                updates: std::mem::take(&mut inner.updates),
                deletes: std::mem::take(&mut inner.deletes),
            };
            return Poll::Ready(Some(Ok(resp)));
        }
        inner.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        let mut inner = self.inner.lock().unwrap();
        inner.dropped = true;
    }
}
