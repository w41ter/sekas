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

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sekas_api::server::v1::TxnState;
use sekas_client::{SekasClient, TxnStateTable};
use sekas_rock::time::timestamp_millis;
use sekas_runtime::sync::{Notify, OnceCell};
use sekas_runtime::time::{Instant, sleep, timeout_at};
use sekas_schema::system::txn::TXN_MAX_VERSION;

use crate::constants::TXN_HEARTBEAT_GRACE_MS;
use crate::{Error, Result};

const DECISION_TTL: Duration = Duration::from_secs(600);
const DECISION_SWEEP_INTERVAL: Duration = Duration::from_secs(60);
const ASYNC_RETRY_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TxnDecision {
    Committed(u64),
    Aborted,
}

pub(crate) struct TxnResolver {
    table: TxnStateTable,
    decisions: DecisionWaits,
}

impl TxnResolver {
    pub(crate) fn new(client: SekasClient) -> Self {
        Self {
            table: TxnStateTable::new(client, Some(Duration::from_secs(5))),
            decisions: DecisionWaits::default(),
        }
    }

    pub(crate) async fn wait_for_decision(
        &self,
        start_version: u64,
        async_deadline_ms: Option<u64>,
    ) -> Result<TxnDecision> {
        self.decisions
            .wait(start_version, |changed| {
                self.query_decision(start_version, async_deadline_ms, changed)
            })
            .await
    }

    pub(crate) fn notify_txn_state(&self, start_version: u64) {
        self.decisions.notify(start_version);
    }

    pub(super) async fn evict_expired_decisions(&self) {
        loop {
            sleep(DECISION_SWEEP_INTERVAL).await;
            self.decisions.state.lock().unwrap().evict_expired(Instant::now());
        }
    }

    async fn query_decision(
        &self,
        start_version: u64,
        async_deadline_ms: Option<u64>,
        wait: Arc<TxnWait>,
    ) -> Result<TxnDecision> {
        let mut lease = None;
        loop {
            let notified = wait.changed.notified();
            let Some(record) = self.table.get_txn_record(start_version).await? else {
                let Some(deadline_ms) = async_deadline_ms else {
                    return Err(Error::InvalidData(format!(
                        "transaction {start_version} has an intent but no record"
                    )));
                };
                let remaining_ms = deadline_ms.saturating_sub(timestamp_millis());
                if remaining_ms == 0 {
                    self.table.abort_txn_if_absent(start_version).await?;
                } else {
                    let delay = ASYNC_RETRY_INTERVAL.min(Duration::from_millis(remaining_ms));
                    let _ = timeout_at(Instant::now() + delay, notified).await;
                }
                continue;
            };

            let record = if record.state == TxnState::AsyncCommitting {
                self.table.resolve_async_txn_record(record).await?
            } else {
                record
            };

            match record.state {
                TxnState::Committed => {
                    let commit_version = record
                        .commit_version
                        .filter(|&version| version > start_version && version <= TXN_MAX_VERSION)
                        .ok_or_else(|| {
                            Error::InvalidData(format!(
                                "transaction {start_version} has an invalid commit version: {:?}",
                                record.commit_version
                            ))
                        })?;
                    return Ok(TxnDecision::Committed(commit_version));
                }
                TxnState::Aborted => return Ok(TxnDecision::Aborted),
                TxnState::AsyncCommitting => {
                    let _ = timeout_at(Instant::now() + ASYNC_RETRY_INTERVAL, notified).await;
                }
                TxnState::Running => {
                    let deadline = match lease {
                        Some((heartbeat, deadline)) if heartbeat == record.heartbeat => deadline,
                        _ => {
                            // A legacy heartbeat can decode far into the future.
                            let now = timestamp_millis();
                            let wait_ms = record
                                .heartbeat
                                .saturating_add(TXN_HEARTBEAT_GRACE_MS)
                                .saturating_sub(now)
                                .min(TXN_HEARTBEAT_GRACE_MS);
                            let deadline = Instant::now() + Duration::from_millis(wait_ms);
                            lease = Some((record.heartbeat, deadline));
                            deadline
                        }
                    };
                    if Instant::now() < deadline {
                        let _ = timeout_at(deadline, notified).await;
                        continue;
                    }

                    match self
                        .table
                        .abort_txn_if_heartbeat_unchanged(start_version, record.heartbeat)
                        .await
                    {
                        Ok(true) => return Ok(TxnDecision::Aborted),
                        Ok(false) | Err(sekas_client::Error::InvalidArgument(_)) => continue,
                        Err(err) => return Err(err.into()),
                    }
                }
            }
        }
    }
}

#[derive(Default)]
struct DecisionWaits {
    state: Mutex<DecisionState>,
}

#[derive(Default)]
struct DecisionState {
    entries: HashMap<u64, Entry>,
    expires: VecDeque<(Instant, u64)>,
}

enum Entry {
    Waiting { wait: Arc<TxnWait>, callers: usize },
    Decided(TxnDecision),
}

#[derive(Default)]
struct TxnWait {
    decision: OnceCell<TxnDecision>,
    changed: Notify,
}

struct Registration<'a> {
    waits: &'a DecisionWaits,
    start_version: u64,
    wait: Arc<TxnWait>,
}

impl DecisionWaits {
    async fn wait<F, Fut>(&self, start_version: u64, query: F) -> Result<TxnDecision>
    where
        F: FnOnce(Arc<TxnWait>) -> Fut,
        Fut: Future<Output = Result<TxnDecision>>,
    {
        let registration = {
            let mut state = self.state.lock().unwrap();
            state.evict_expired(Instant::now());
            let entry = state.entries.entry(start_version).or_insert_with(|| Entry::Waiting {
                wait: Arc::new(TxnWait::default()),
                callers: 0,
            });
            match entry {
                Entry::Decided(decision) => return Ok(*decision),
                Entry::Waiting { wait, callers } => {
                    *callers += 1;
                    Registration { waits: self, start_version, wait: wait.clone() }
                }
            }
        };

        let wait = &registration.wait;
        let decision = wait
            .decision
            .get_or_try_init(|| async {
                let decision = query(wait.clone()).await?;
                let mut state = self.state.lock().unwrap();
                state.entries.insert(start_version, Entry::Decided(decision));
                state.expires.push_back((Instant::now() + DECISION_TTL, start_version));
                Ok::<_, Error>(decision)
            })
            .await?;
        Ok(*decision)
    }

    fn notify(&self, start_version: u64) {
        let wait = {
            let state = self.state.lock().unwrap();
            match state.entries.get(&start_version) {
                Some(Entry::Waiting { wait, .. }) => wait.clone(),
                _ => return,
            }
        };
        wait.changed.notify_waiters();
    }
}

impl DecisionState {
    fn evict_expired(&mut self, now: Instant) {
        while let Some(&(deadline, start_version)) = self.expires.front() {
            if deadline > now {
                break;
            }
            self.expires.pop_front();
            self.entries.remove(&start_version);
        }
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let mut state = self.waits.state.lock().unwrap();
        if let Some(Entry::Waiting { wait, callers }) = state.entries.get_mut(&self.start_version)
            && Arc::ptr_eq(wait, &self.wait)
        {
            *callers -= 1;
            if *callers == 0 {
                state.entries.remove(&self.start_version);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[sekas_macro::test]
    async fn waiting_callers_share_queries_and_one_takes_over_after_cancellation() {
        let waits = DecisionWaits::default();
        let queries = AtomicUsize::new(0);
        let mut first = Box::pin(waits.wait(7, |_| {
            queries.fetch_add(1, Ordering::Relaxed);
            pending()
        }));
        let mut second = Box::pin(waits.wait(7, |_| {
            queries.fetch_add(1, Ordering::Relaxed);
            ready(Ok(TxnDecision::Committed(9)))
        }));
        let mut third =
            Box::pin(waits.wait(7, |_| async { panic!("expected the shared decision") }));

        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert!(futures::poll!(&mut third).is_pending());
        assert_eq!(queries.load(Ordering::Relaxed), 1);

        drop(first);
        assert_eq!(second.await.unwrap(), TxnDecision::Committed(9));
        assert_eq!(third.await.unwrap(), TxnDecision::Committed(9));
        assert_eq!(queries.load(Ordering::Relaxed), 2);
    }

    #[sekas_macro::test]
    async fn hint_wakes_query_and_only_a_decision_is_cached_until_expiry() {
        let waits = DecisionWaits::default();
        let mut waiting = Box::pin(waits.wait(7, |wait| async move {
            wait.changed.notified().await;
            Err(Error::InvalidData("query failed".into()))
        }));
        assert!(futures::poll!(&mut waiting).is_pending());
        waits.notify(7);
        assert!(matches!(futures::poll!(&mut waiting), std::task::Poll::Ready(Err(_))));
        assert!(waits.state.lock().unwrap().entries.is_empty());

        assert_eq!(
            waits.wait(7, |_| ready(Ok(TxnDecision::Aborted))).await.unwrap(),
            TxnDecision::Aborted
        );
        let deadline = waits.state.lock().unwrap().expires.front().unwrap().0;
        waits.state.lock().unwrap().evict_expired(deadline - Duration::from_millis(1));
        assert_eq!(
            waits.wait(7, |_| async { panic!("expected a cached decision") }).await.unwrap(),
            TxnDecision::Aborted
        );
        waits.state.lock().unwrap().evict_expired(deadline);
        assert!(waits.state.lock().unwrap().entries.is_empty());
        assert_eq!(
            waits.wait(7, |_| ready(Ok(TxnDecision::Aborted))).await.unwrap(),
            TxnDecision::Aborted
        );
    }
}
