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
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use futures::channel::oneshot;
use futures::future::{join_all, try_join_all};
use log::debug;
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::{
    ClearIntentRequest, CommitIntentRequest, ShardKey, TxnIntent, TxnState,
};
use sekas_client::{GroupClient, Router, SekasClient, TxnStateTable};
use sekas_rock::time::timestamp_millis;
use sekas_runtime::sync::{AsyncMutex, Notify};
use sekas_runtime::time::{Instant, sleep};
use sekas_schema::system::txn::TXN_MAX_VERSION;

use crate::constants::TXN_HEARTBEAT_GRACE_MS;
use crate::error::BusyReason;
use crate::node::route_table::WeakReplicaRouteTable;
use crate::replica::{ExecCtx, IntentCleanupWait, Replica};
use crate::{Error, Result};

const DECISION_TTL: Duration = Duration::from_secs(600);
const DECISION_SWEEP_INTERVAL: Duration = Duration::from_secs(60);
const INITIAL_QUERY_DELAY: Duration = Duration::from_millis(100);
const ASYNC_RETRY_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TxnDecision {
    Committed(u64),
    Aborted,
}

pub(crate) struct TxnRef {
    pub key: ShardKey,
    pub start_version: u64,
    pub async_deadline_ms: Option<u64>,
    pub table_id: Option<u64>,
}

impl TxnRef {
    pub(crate) fn new(
        shard_id: u64,
        table_id: Option<u64>,
        key: &[u8],
        intent: &TxnIntent,
    ) -> Self {
        Self {
            key: ShardKey { shard_id, user_key: key.to_vec() },
            start_version: intent.start_version,
            async_deadline_ms: intent.async_commit.then_some(intent.deadline_ms),
            table_id,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolverWaitState {
    TxnDecided,
    IntentResolved,
}

#[derive(Default)]
struct TxnIntents {
    keys: HashMap<ShardKey, Option<u64>>,
    async_deadline_ms: Option<u64>,
}

pub(crate) struct TxnResolver {
    table: TxnStateTable,
    decisions: DecisionWaits,
    cleanup_routes: Option<CleanupRoutes>,
}

#[derive(Clone)]
pub(crate) struct CleanupRoutes {
    pub(crate) replicas: WeakReplicaRouteTable,
    pub(crate) router: Router,
    pub(crate) client: SekasClient,
}

impl TxnResolver {
    pub(crate) fn new(client: SekasClient, cleanup_routes: Option<CleanupRoutes>) -> Self {
        Self {
            table: TxnStateTable::new(client, Some(Duration::from_secs(5))),
            decisions: DecisionWaits::default(),
            cleanup_routes,
        }
    }

    /// Resolve a batch observed in one group. A write waiting for cleanup
    /// should retry its own admission on `BusyReason::Moving`.
    pub(crate) async fn resolve(
        &self,
        origin: &ExecCtx,
        intents: Vec<TxnRef>,
        wait: ResolverWaitState,
    ) -> Result<HashMap<u64, TxnDecision>> {
        let mut transactions = HashMap::<u64, TxnIntents>::new();
        for intent in intents {
            let txn = transactions.entry(intent.start_version).or_default();
            txn.keys.insert(intent.key, intent.table_id);
            txn.async_deadline_ms = txn.async_deadline_ms.or(intent.async_deadline_ms);
        }
        if transactions.is_empty() {
            return Ok(HashMap::new());
        }

        let resolved =
            try_join_all(transactions.into_iter().map(|(start_version, txn)| async move {
                let decision = self.wait_for_decision(start_version, txn.async_deadline_ms).await?;
                Ok::<_, Error>((start_version, decision, txn.keys))
            }))
            .await?;
        let decisions =
            resolved.iter().map(|(version, decision, _)| (*version, *decision)).collect();

        let routes = self.cleanup_routes.clone();
        let origin = origin.clone();
        let group_id = origin.group_id;
        let completion = match wait {
            ResolverWaitState::TxnDecided => IntentCleanupWait::Applied,
            ResolverWaitState::IntentResolved => IntentCleanupWait::Appended,
        };
        let cleanup = async move {
            let routes = routes.ok_or(Error::GroupNotFound(group_id))?;
            let results = join_all(resolved.into_iter().map(|(start_version, decision, keys)| {
                routes.submit_cleanup(&origin, start_version, decision, keys, completion)
            }))
            .await;
            for result in results {
                result?;
            }
            Ok::<_, Error>(())
        };
        if wait == ResolverWaitState::TxnDecided {
            sekas_runtime::spawn_detached(async move {
                if let Err(err) = cleanup.await {
                    debug!("group {group_id} intent cleanup after read: {err}");
                }
            });
        } else {
            let (sender, receiver) = oneshot::channel();
            // A canceled waiter must let queued proposals finish publishing their overlays.
            sekas_runtime::spawn_detached(async move {
                let _ = sender.send(cleanup.await);
            });
            receiver.await??;
        }
        Ok(decisions)
    }

    pub(super) async fn submit_local_cleanup(
        replica: &Replica,
        origin: &ExecCtx,
        start_version: u64,
        decision: TxnDecision,
        shard_keys: Vec<ShardKey>,
        wait: IntentCleanupWait,
    ) -> Result<()> {
        let request = cleanup_request(start_version, decision, shard_keys);
        replica.execute_intent_cleanup(origin, &request, wait).await.map(|_| ())
    }

    pub(crate) async fn wait_for_decision(
        &self,
        start_version: u64,
        async_deadline_ms: Option<u64>,
    ) -> Result<TxnDecision> {
        let delay = async_deadline_ms.map_or(INITIAL_QUERY_DELAY, |deadline_ms| {
            INITIAL_QUERY_DELAY
                .min(Duration::from_millis(deadline_ms.saturating_sub(timestamp_millis())))
        });
        self.decisions
            .wait(start_version, delay, |wait| {
                self.query_decision(start_version, async_deadline_ms, wait)
            })
            .await
    }

    pub(crate) fn observe_cleanup_request(&self, request: &Request) -> Result<()> {
        let (start_version, decision, shard_keys) = match request {
            Request::CommitIntent(req) => {
                if !valid_commit_version(req.start_version, req.commit_version) {
                    return Err(Error::InvalidArgument(format!(
                        "transaction {} has an invalid commit version: {}",
                        req.start_version, req.commit_version
                    )));
                }
                (req.start_version, TxnDecision::Committed(req.commit_version), &req.shard_keys)
            }
            Request::ClearIntent(req) => (req.start_version, TxnDecision::Aborted, &req.shard_keys),
            _ => return Ok(()),
        };
        if shard_keys.is_empty() {
            return Err(Error::InvalidArgument("intent cleanup requires shard keys".into()));
        }
        self.notify_txn_state(start_version, decision);
        Ok(())
    }

    fn notify_txn_state(&self, start_version: u64, decision: TxnDecision) {
        self.decisions.notify(start_version, decision);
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
        loop {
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
                    sleep(delay).await;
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
                        .filter(|&version| valid_commit_version(start_version, version))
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
                    sleep(ASYNC_RETRY_INTERVAL).await;
                }
                TxnState::Running => {
                    let remaining = wait
                        .lease_deadline(record.heartbeat)
                        .saturating_duration_since(Instant::now());
                    if !remaining.is_zero() {
                        sleep(remaining).await;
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

impl CleanupRoutes {
    async fn submit_cleanup(
        &self,
        origin: &ExecCtx,
        start_version: u64,
        decision: TxnDecision,
        keys: HashMap<ShardKey, Option<u64>>,
        wait: IntentCleanupWait,
    ) -> Result<()> {
        let result = if let Some(replica) = self.replicas.find(origin.group_id) {
            TxnResolver::submit_local_cleanup(
                &replica,
                origin,
                start_version,
                decision,
                keys.keys().cloned().collect(),
                wait,
            )
            .await
        } else {
            Err(Error::GroupNotFound(origin.group_id))
        };
        match result {
            Err(
                Error::Forward(_)
                | Error::PartialForward(_)
                | Error::EpochNotMatch(_)
                | Error::ShardNotFound(_),
            ) if wait == IntentCleanupWait::Appended => {
                // Only an append in the original group can unblock this write.
                Err(Error::ServiceIsBusy(BusyReason::Moving))
            }
            Err(
                Error::Forward(_)
                | Error::PartialForward(_)
                | Error::EpochNotMatch(_)
                | Error::ShardNotFound(_)
                | Error::GroupNotFound(_)
                | Error::GroupNotReady(_)
                | Error::NotLeader(..)
                | Error::ServiceIsBusy(_),
            ) if wait == IntentCleanupWait::Applied => {
                let retry = try_join_all(keys.into_iter().map(|(key, table_id)| {
                    self.submit_routed_cleanup(start_version, decision, key, table_id)
                }));
                sekas_runtime::time::timeout(Duration::from_secs(5), retry)
                    .await
                    .map_err(|_| Error::DeadlineExceeded("routing intent cleanup".into()))??;
                Ok(())
            }
            result => result,
        }
    }

    async fn submit_routed_cleanup(
        &self,
        start_version: u64,
        decision: TxnDecision,
        mut key: ShardKey,
        table_id: Option<u64>,
    ) -> Result<()> {
        loop {
            let route = match table_id {
                Some(table_id) => {
                    let (route, shard) = self.router.find_shard(table_id, &key.user_key).await?;
                    key.shard_id = shard.id;
                    route
                }
                None => self.router.find_group_by_shard(key.shard_id).await?,
            };
            let mut client = GroupClient::new(route, self.client.clone());
            client.set_timeout(Duration::from_secs(5));
            let request = cleanup_request(start_version, decision, vec![key.clone()]);
            let result = match client.request(&request).await {
                Ok(Response::CommitIntent(response)) => cleanup_result(response.shard_keys),
                Ok(Response::ClearIntent(response)) => cleanup_result(response.shard_keys),
                Ok(_) => Err(Error::InvalidData("expected an intent cleanup response".into())),
                Err(err) => Err(err.into()),
            };
            match result {
                Err(
                    Error::EpochNotMatch(_)
                    | Error::GroupNotReady(_)
                    | Error::GroupNotFound(_)
                    | Error::NotLeader(..),
                ) => sleep(ASYNC_RETRY_INTERVAL).await,
                result => return result,
            }
        }
    }
}

fn cleanup_result(results: Vec<sekas_api::server::v1::IntentResult>) -> Result<()> {
    let [result]: [_; 1] = results
        .try_into()
        .map_err(|_| Error::InvalidData("expected one intent cleanup result".into()))?;
    result.into_result().map_err(Into::into)
}

fn cleanup_request(
    start_version: u64,
    decision: TxnDecision,
    shard_keys: Vec<ShardKey>,
) -> Request {
    match decision {
        TxnDecision::Committed(commit_version) => {
            Request::CommitIntent(CommitIntentRequest { start_version, commit_version, shard_keys })
        }
        TxnDecision::Aborted => {
            Request::ClearIntent(ClearIntentRequest { start_version, shard_keys })
        }
    }
}

fn valid_commit_version(start_version: u64, commit_version: u64) -> bool {
    commit_version > start_version && commit_version <= TXN_MAX_VERSION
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

struct TxnWait {
    query_at: Instant,
    query: AsyncMutex<()>,
    lease: Mutex<Option<(u64, Instant)>>,
    decision: OnceLock<TxnDecision>,
    decided: Notify,
}

impl TxnWait {
    fn new(query_at: Instant) -> Self {
        Self {
            query_at,
            query: AsyncMutex::default(),
            lease: Mutex::default(),
            decision: OnceLock::new(),
            decided: Notify::new(),
        }
    }

    fn lease_deadline(&self, heartbeat: u64) -> Instant {
        let mut lease = self.lease.lock().unwrap();
        if let Some((observed, deadline)) = *lease
            && observed == heartbeat
        {
            return deadline;
        }

        // Cap the wait because a legacy heartbeat can decode far into the future.
        let wait_ms = heartbeat
            .saturating_add(TXN_HEARTBEAT_GRACE_MS)
            .saturating_sub(timestamp_millis())
            .min(TXN_HEARTBEAT_GRACE_MS);
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        *lease = Some((heartbeat, deadline));
        deadline
    }

    async fn published_decision(&self) -> TxnDecision {
        let notified = self.decided.notified();
        if let Some(&decision) = self.decision.get() {
            return decision;
        }
        notified.await;
        *self.decision.get().expect("wake after publishing the transaction decision")
    }
}

struct Registration<'a> {
    waits: &'a DecisionWaits,
    start_version: u64,
    wait: Arc<TxnWait>,
}

impl DecisionWaits {
    async fn wait<F, Fut>(
        &self,
        start_version: u64,
        delay: Duration,
        query: F,
    ) -> Result<TxnDecision>
    where
        F: FnOnce(Arc<TxnWait>) -> Fut,
        Fut: Future<Output = Result<TxnDecision>>,
    {
        let registration = {
            let mut state = self.state.lock().unwrap();
            let now = Instant::now();
            state.evict_expired(now);
            let entry = state.entries.entry(start_version).or_insert_with(|| Entry::Waiting {
                wait: Arc::new(TxnWait::new(now + delay)),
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
        let query = async {
            let _query = wait.query.lock().await;
            let delay = wait.query_at.saturating_duration_since(Instant::now());
            if !delay.is_zero() {
                sleep(delay).await;
            }
            if let Some(&decision) = wait.decision.get() {
                return Ok(decision);
            }

            let result = query(wait.clone()).await;
            let decision = {
                let mut state = self.state.lock().unwrap();
                if let Some(&decision) = wait.decision.get() {
                    return Ok(decision);
                }
                let decision = result?;
                state.publish(start_version, decision);
                decision
            };
            wait.decided.notify_waiters();
            Ok(decision)
        };
        sekas_runtime::select! {
            biased;
            decision = wait.published_decision() => Ok(decision),
            result = query => result,
        }
    }

    fn notify(&self, start_version: u64, decision: TxnDecision) {
        let wait = {
            let mut state = self.state.lock().unwrap();
            state.publish(start_version, decision)
        };
        if let Some(wait) = wait {
            wait.decided.notify_waiters();
        }
    }
}

impl DecisionState {
    fn publish(&mut self, start_version: u64, decision: TxnDecision) -> Option<Arc<TxnWait>> {
        let entry = self.entries.get_mut(&start_version)?;
        let Entry::Waiting { wait, .. } = entry else {
            return None;
        };
        let wait = wait.clone();
        wait.decision.set(decision).expect("publish a waiting transaction once");
        *entry = Entry::Decided(decision);
        self.expires.push_back((Instant::now() + DECISION_TTL, start_version));
        Some(wait)
    }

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
        let lease = Mutex::new(None);
        let mut first = Box::pin(waits.wait(7, Duration::ZERO, |wait| {
            queries.fetch_add(1, Ordering::Relaxed);
            *lease.lock().unwrap() = Some(wait.lease_deadline(u64::MAX));
            pending()
        }));
        let mut second = Box::pin(waits.wait(7, Duration::ZERO, |wait| {
            queries.fetch_add(1, Ordering::Relaxed);
            assert_eq!(Some(wait.lease_deadline(u64::MAX)), *lease.lock().unwrap());
            ready(Ok(TxnDecision::Committed(9)))
        }));
        let mut third = Box::pin(
            waits.wait(7, Duration::ZERO, |_| async { panic!("expected the shared decision") }),
        );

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
    async fn cleanup_publishes_before_the_first_query() {
        let waits = DecisionWaits::default();
        let mut waiting = Box::pin(waits.wait(7, INITIAL_QUERY_DELAY, |_| async {
            panic!("cleanup should prevent the initial query");
        }));
        assert!(futures::poll!(&mut waiting).is_pending());
        waits.notify(7, TxnDecision::Committed(9));
        assert_eq!(waiting.await.unwrap(), TxnDecision::Committed(9));
    }

    #[sekas_macro::test]
    async fn cleanup_wakes_an_active_query_and_publishes_only_one_decision() {
        let waits = DecisionWaits::default();
        let started = AtomicUsize::new(0);
        let mut waiting = Box::pin(waits.wait(7, Duration::ZERO, |_| {
            started.fetch_add(1, Ordering::Relaxed);
            pending()
        }));
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(started.load(Ordering::Relaxed), 1);
        waits.notify(7, TxnDecision::Aborted);
        waits.notify(7, TxnDecision::Committed(9));
        assert_eq!(waiting.await.unwrap(), TxnDecision::Aborted);
        assert_eq!(
            waits.wait(7, Duration::ZERO, |_| pending()).await.unwrap(),
            TxnDecision::Aborted
        );
    }

    #[sekas_macro::test]
    async fn only_a_decision_is_cached_until_expiry() {
        let waits = DecisionWaits::default();
        assert!(
            waits
                .wait(7, Duration::ZERO, |_| ready(Err(Error::InvalidData("query failed".into()))))
                .await
                .is_err()
        );
        assert!(waits.state.lock().unwrap().entries.is_empty());

        assert_eq!(
            waits.wait(7, Duration::ZERO, |_| ready(Ok(TxnDecision::Aborted))).await.unwrap(),
            TxnDecision::Aborted
        );
        let deadline = waits.state.lock().unwrap().expires.front().unwrap().0;
        waits.state.lock().unwrap().evict_expired(deadline - Duration::from_millis(1));
        assert_eq!(
            waits
                .wait(7, Duration::ZERO, |_| async { panic!("expected a cached decision") })
                .await
                .unwrap(),
            TxnDecision::Aborted
        );
        waits.state.lock().unwrap().evict_expired(deadline);
        assert!(waits.state.lock().unwrap().entries.is_empty());
        assert_eq!(
            waits.wait(7, Duration::ZERO, |_| ready(Ok(TxnDecision::Aborted))).await.unwrap(),
            TxnDecision::Aborted
        );
    }
}
