// Copyright 2023-present The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

mod cache;
mod refresh;

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::channel::oneshot;
use futures::stream::{FuturesOrdered, FuturesUnordered};
use futures::{FutureExt, StreamExt};
use prost::Message;
use sekas_api::MAX_RPC_MESSAGE_SIZE;
use sekas_api::server::v1::locate_query::Target;
use sekas_api::server::v1::locate_result::Result as Outcome;
use sekas_api::server::v1::*;
use sekas_runtime::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use sekas_runtime::{BoxFuture, JoinHandle};

use self::cache::RouteCache;
use super::{RootClient, RouterGroupState};
use crate::metrics::{
    CLIENT_LOCATE_ADMISSION_DURATION, CLIENT_LOCATE_BATCH_QUERIES,
    CLIENT_LOCATE_COALESCED_WAITERS_TOTAL, CLIENT_LOCATE_RPC_DURATION_SECONDS,
    CLIENT_ROUTE_KEY_CACHE_TOTAL,
};
use crate::{Error, Result, RetryState};

const IN_FLIGHT: usize = 4;
const BATCH_KEYS: usize = 32;
const BATCH_BYTES: usize = 256 * 1024;
const WAITERS: usize = 1024;
const WAITING_BYTES: usize = 2 * MAX_RPC_MESSAGE_SIZE;
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);
const PREFETCH_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Eq, Hash, PartialEq)]
enum Lookup {
    Key(u64, Vec<u8>),
    Shard(u64),
    Group(u64),
    RefreshGroup(u64, u64),
}

impl Lookup {
    fn bytes(&self) -> usize {
        match self {
            Self::Key(_, key) => key.len(),
            _ => 0,
        }
    }
}

#[derive(Clone)]
enum Resolved {
    Shard(Route),
    Group(Arc<RouterGroupState>),
}

#[derive(Clone)]
pub(crate) struct Route {
    pub group: Arc<RouterGroupState>,
    pub shard: Arc<ShardDesc>,
}

#[derive(Clone)]
enum LookupError {
    Retry,
    Deadline,
    MissingTable(u64),
    TooLarge,
    Root(Arc<Error>),
}

type LookupResult = std::result::Result<Resolved, LookupError>;

pub(super) struct Locator {
    root: RootClient,
    quota: Arc<Semaphore>,
    cache: Arc<RouteCache>,
    waiting_bytes: Arc<Semaphore>,
    group_prefetch: Arc<Semaphore>,
    inbox: mpsc::Sender<(Arc<Lookup>, Waiter)>,
    _dispatcher: JoinHandle<()>,
    _background: JoinHandle<()>,
}

impl std::fmt::Debug for Locator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Locator").finish_non_exhaustive()
    }
}

impl Locator {
    pub(super) fn new(root: RootClient) -> Self {
        let (inbox, incoming) = mpsc::channel(WAITERS);
        let (prefetch, jobs) = mpsc::channel(16);
        let cache = Arc::new(RouteCache::with_prefetch(prefetch.clone()));
        let quota = Arc::new(Semaphore::new(IN_FLIGHT));
        let background =
            sekas_runtime::spawn(refresh_ranges(root.clone(), cache.clone(), quota.clone(), jobs));
        let dispatcher = Dispatcher {
            cache: cache.clone(),
            quota: quota.clone(),
            root: root.clone(),
            prefetch,
            slots: HashMap::new(),
            ready: VecDeque::new(),
            active: FuturesUnordered::new(),
            waiting: 0,
        };
        Self {
            root,
            quota,
            cache,
            waiting_bytes: Arc::new(Semaphore::new(WAITING_BYTES)),
            group_prefetch: Arc::new(Semaphore::new(1)),
            inbox,
            _dispatcher: sekas_runtime::spawn(dispatcher.run(incoming)),
            _background: background,
        }
    }

    pub(super) async fn key(
        &self,
        table: u64,
        key: &[u8],
        deadline: Option<Instant>,
    ) -> Result<Route> {
        if let Some(route) = self.cache.key(table, key) {
            CLIENT_ROUTE_KEY_CACHE_TOTAL.hit.inc();
            return Ok(route);
        }
        CLIENT_ROUTE_KEY_CACHE_TOTAL.miss.inc();
        self.resolve_key(table, key, deadline).await
    }

    async fn resolve_key(
        &self,
        table: u64,
        key: &[u8],
        deadline: Option<Instant>,
    ) -> Result<Route> {
        let Resolved::Shard(route) =
            self.resolve(Lookup::Key(table, key.to_vec()), deadline).await?
        else {
            unreachable!()
        };
        Ok(route)
    }

    pub(super) async fn shard(&self, id: u64, deadline: Option<Instant>) -> Result<Route> {
        let Resolved::Shard(route) = self.resolve(Lookup::Shard(id), deadline).await? else {
            unreachable!()
        };
        Ok(route)
    }

    pub(super) async fn keys(
        &self,
        keys: Vec<(u64, &[u8])>,
        deadline: Option<Instant>,
    ) -> Result<Vec<Route>> {
        if let [(table, key)] = keys.as_slice() {
            return Ok(vec![self.key(*table, key, deadline).await?]);
        }
        let cached = self.cache.keys(&keys);
        let hits = cached.iter().filter(|entry| entry.is_some()).count();
        CLIENT_ROUTE_KEY_CACHE_TOTAL.hit.inc_by(hits as u64);
        CLIENT_ROUTE_KEY_CACHE_TOTAL.miss.inc_by((keys.len() - hits) as u64);
        let mut routes = Vec::with_capacity(keys.len());
        let mut pending = FuturesOrdered::new();
        for ((table, key), route) in keys.into_iter().zip(cached) {
            if pending.is_empty()
                && let Some(route) = route
            {
                routes.push(route);
                continue;
            }
            pending.push_back(async move {
                match route {
                    Some(route) => Ok(route),
                    None => self.resolve_key(table, key, deadline).await,
                }
            });
            if pending.len() == BATCH_KEYS * 2 {
                routes.push(pending.next().await.unwrap()?);
            }
        }
        while let Some(route) = pending.next().await {
            routes.push(route?);
        }
        Ok(routes)
    }

    pub(super) async fn group(
        &self,
        id: u64,
        deadline: Option<Instant>,
    ) -> Result<Arc<RouterGroupState>> {
        let Resolved::Group(group) = self.resolve(Lookup::Group(id), deadline).await? else {
            unreachable!()
        };
        Ok(group)
    }

    pub(super) async fn refresh_group(
        &self,
        id: u64,
        epoch: u64,
        deadline: Option<Instant>,
    ) -> Result<Arc<RouterGroupState>> {
        let latest = Instant::now() + PREFETCH_TIMEOUT;
        let deadline = deadline.map_or(latest, |deadline| deadline.min(latest));
        let Resolved::Group(group) =
            self.resolve(Lookup::RefreshGroup(id, epoch), Some(deadline)).await?
        else {
            unreachable!()
        };
        Ok(group)
    }

    /// Topology observers poll for convergence, so each call reads Root once.
    pub(super) async fn inspect(&self, query: LocateQuery) -> Result<LocateResponse> {
        let table_id = query.table_id;
        let request = LocateRequest { queries: vec![query] };
        let deadline = Instant::now() + Duration::from_secs(1);
        let response = fetch(&self.root, &self.quota, &request, deadline).await?;
        self.cache.install(&request, &response)?;
        match response.results.first().and_then(|result| result.result.as_ref()) {
            Some(Outcome::Miss(miss)) => match LocateMiss::try_from(*miss) {
                Ok(LocateMiss::TableNotFound) => Err(Error::TableNotFound(table_id)),
                Ok(LocateMiss::ResponseTooLarge | LocateMiss::Limit) => {
                    Err(Error::ResourceExhausted("Locate route size".into()))
                }
                Ok(LocateMiss::RouteNotReady) => Err(Error::NotFound("Locate route".into())),
                _ => Err(Error::Internal("invalid Locate miss".into())),
            },
            Some(_) => Ok(response),
            None => Err(Error::Internal("missing Locate result".into())),
        }
    }

    pub(super) fn cached_group(&self, id: u64) -> Option<Arc<RouterGroupState>> {
        self.cache.group(id)
    }

    pub(super) fn cached_key(&self, table: u64, key: &[u8]) -> Option<Route> {
        self.cache.key(table, key)
    }

    pub(super) fn node(&self, id: u64) -> Option<String> {
        self.cache.node(id)
    }

    pub(super) fn observe_group(&self, desc: &GroupTopology) {
        self.cache.observe_group(desc);
    }

    pub(super) fn leader(&self, group: u64, replica: u64, term: u64) {
        self.cache.leader(group, replica, term);
    }

    pub(super) fn schedule_group_refresh(&self, group: u64, epoch: u64) {
        if let Ok(permit) = self.group_prefetch.clone().try_acquire_owned() {
            let _ = self.inbox.try_send((
                Arc::new(Lookup::RefreshGroup(group, epoch)),
                Waiter {
                    deadline: Instant::now() + PREFETCH_TIMEOUT,
                    reply: None,
                    _permit: permit,
                },
            ));
        }
    }

    pub(super) fn reject(&self, shard: u64, group: u64, epoch: u64) {
        self.cache.reject(shard, group, epoch);
    }

    async fn resolve(&self, lookup: Lookup, deadline: Option<Instant>) -> Result<Resolved> {
        let lookup = Arc::new(lookup);
        if lookup.bytes() > MAX_RPC_MESSAGE_SIZE - 1024 {
            return Err(Error::ResourceExhausted("Locate key size".into()));
        }
        let deadline = deadline.unwrap_or_else(|| Instant::now() + LOOKUP_TIMEOUT);
        let mut retry = RetryState::with_deadline(deadline);
        loop {
            if let Some(value) = self.cache.get(&lookup) {
                return Ok(value);
            }
            if Instant::now() >= deadline {
                return Err(Error::DeadlineExceeded("Locate deadline".into()));
            }
            let permit =
                match self.waiting_bytes.clone().try_acquire_many_owned(lookup.bytes() as u32) {
                    Ok(permit) => permit,
                    Err(_) => {
                        retry.force_retry().await?;
                        continue;
                    }
                };
            let (reply, recv) = oneshot::channel();
            match self.inbox.try_send((
                lookup.clone(),
                Waiter { deadline, reply: Some(reply), _permit: permit },
            )) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    retry.force_retry().await?;
                    continue;
                }
                Err(_) => return Err(Error::Internal("Locate dispatcher closed".into())),
            }
            let result = sekas_runtime::time::timeout_at(deadline.into(), recv)
                .await
                .map_err(|_| Error::DeadlineExceeded("Locate deadline".into()))?
                .map_err(|_| Error::Internal("Locate dispatcher dropped a lookup".into()))?;
            match result {
                Ok(value) => return Ok(value),
                Err(LookupError::Retry) => retry.force_retry().await?,
                Err(LookupError::Deadline) => {
                    return Err(Error::DeadlineExceeded("Locate deadline".into()));
                }
                Err(LookupError::MissingTable(id)) => return Err(Error::TableNotFound(id)),
                Err(LookupError::TooLarge) => {
                    return Err(Error::ResourceExhausted("Locate route size".into()));
                }
                Err(LookupError::Root(error)) => return Err(unwrap_error(error)),
            }
        }
    }
}

fn unwrap_error(error: Arc<Error>) -> Error {
    match Arc::try_unwrap(error) {
        Ok(error) => error,
        Err(error) => match error.as_ref() {
            Error::InvalidArgument(s) => Error::InvalidArgument(s.clone()),
            Error::DeadlineExceeded(s) => Error::DeadlineExceeded(s.clone()),
            Error::ResourceExhausted(s) => Error::ResourceExhausted(s.clone()),
            Error::Transport(s) => Error::Transport(s.clone()),
            Error::Connect(s) => Error::Connect(s.clone()),
            Error::Rpc(s) => Error::Rpc(s.clone()),
            _ => Error::Internal(error.to_string().into()),
        },
    }
}

struct Waiter {
    deadline: Instant,
    reply: Option<oneshot::Sender<LookupResult>>,
    // Foreground requests reserve key bytes. Background group refreshes reserve one slot.
    _permit: OwnedSemaphorePermit,
}

impl Waiter {
    fn is_canceled(&self) -> bool {
        self.reply.as_ref().is_some_and(oneshot::Sender::is_canceled)
    }
}

struct Batch {
    keys: Vec<Arc<Lookup>>,
    request: LocateRequest,
    response: Result<LocateResponse>,
}

struct Dispatcher {
    cache: Arc<RouteCache>,
    quota: Arc<Semaphore>,
    root: RootClient,
    prefetch: mpsc::Sender<LocateQuery>,
    slots: HashMap<Arc<Lookup>, Vec<Waiter>>,
    ready: VecDeque<Arc<Lookup>>,
    active: FuturesUnordered<BoxFuture<'static, Batch>>,
    waiting: usize,
}

impl Dispatcher {
    async fn run(mut self, mut inbox: mpsc::Receiver<(Arc<Lookup>, Waiter)>) {
        loop {
            self.dispatch();
            futures::select_biased! {
                batch = self.active.select_next_some() => self.finish(batch),
                work = inbox.recv().fuse() => {
                    let Some((key, waiter)) = work else { return };
                    self.enqueue(key, waiter);
                    for _ in 1..BATCH_KEYS {
                        let Ok((key, waiter)) = inbox.try_recv() else { break };
                        self.enqueue(key, waiter);
                    }
                }
            }
        }
    }

    fn enqueue(&mut self, key: Arc<Lookup>, waiter: Waiter) {
        if waiter.is_canceled() {
            return;
        }
        if self.waiting >= WAITERS {
            if let Some(reply) = waiter.reply {
                let _ = reply.send(Err(LookupError::Retry));
            }
            return;
        }
        self.waiting += 1;
        self.slots
            .entry(key.clone())
            .or_insert_with(|| {
                self.ready.push_back(key);
                Vec::new()
            })
            .push(waiter);
    }

    fn dispatch(&mut self) {
        while self.active.len() < IN_FLIGHT && !self.ready.is_empty() {
            let mut keys = Vec::new();
            let mut request = LocateRequest::default();
            let mut bytes = 0;
            let mut deadline = Instant::now();
            while keys.len() < BATCH_KEYS {
                let Some(key) = self.ready.pop_front() else { break };
                let waiters = self.slots.get_mut(&key).unwrap();
                let now = Instant::now();
                let old = waiters.len();
                waiters.retain(|w| !w.is_canceled() && w.deadline > now);
                self.waiting -= old - waiters.len();
                if waiters.is_empty() {
                    self.slots.remove(&key);
                    continue;
                }
                if let Some(value) = self.cache.get(&key) {
                    self.complete(&key, Ok(value));
                    continue;
                }
                let mut query = self.cache.query(&key);
                let mut size = query.encoded_len() + 8;
                if size > MAX_RPC_MESSAGE_SIZE
                    && let Lookup::Key(_, key) = &*key
                {
                    query.target = Some(Target::UserKey(key.clone()));
                    size = query.encoded_len() + 8;
                }
                if !keys.is_empty() && bytes + size > BATCH_BYTES {
                    self.ready.push_front(key);
                    break;
                }
                deadline = deadline.max(waiters.iter().map(|w| w.deadline).max().unwrap());
                bytes += size;
                request.queries.push(query);
                keys.push(key);
            }
            if keys.is_empty() {
                continue;
            }
            let (root, quota) = (self.root.clone(), self.quota.clone());
            self.active.push(Box::pin(async move {
                let response = fetch(&root, &quota, &request, deadline).await;
                Batch { keys, request, response }
            }));
        }
    }

    fn finish(&mut self, batch: Batch) {
        let response = batch.response.and_then(|resp| {
            self.cache.install(&batch.request, &resp)?;
            Ok(resp)
        });
        match response {
            Ok(response) => {
                for ((key, query), item) in
                    batch.keys.into_iter().zip(batch.request.queries).zip(response.results)
                {
                    let table_id = query.table_id;
                    let value = match (&*key, &item.result) {
                        (Lookup::RefreshGroup(id, _), Some(Outcome::GroupId(found)))
                            if id == found =>
                        {
                            self.cache.group(*id).map(Resolved::Group)
                        }
                        _ => self.cache.get(&key),
                    };
                    if value.is_some()
                        && matches!(
                            item.result,
                            Some(Outcome::Range(LocateRangePage { next: Some(_), .. }))
                        )
                    {
                        let _ = self.prefetch.try_send(query);
                    }
                    let result = value.ok_or_else(|| match item.result {
                        Some(Outcome::Miss(miss)) if miss == LocateMiss::TableNotFound as i32 => {
                            LookupError::MissingTable(table_id)
                        }
                        Some(Outcome::Miss(miss))
                            if miss == LocateMiss::ResponseTooLarge as i32 =>
                        {
                            LookupError::TooLarge
                        }
                        Some(Outcome::Miss(_)) if matches!(&*key, Lookup::RefreshGroup(..)) => {
                            LookupError::Root(Arc::new(Error::NotFound(
                                "Locate group route".into(),
                            )))
                        }
                        _ => LookupError::Retry,
                    });
                    self.complete(&key, result);
                }
            }
            Err(error) => {
                let failure = match error {
                    Error::ResourceExhausted(_) | Error::DeadlineExceeded(_) => LookupError::Retry,
                    other => LookupError::Root(Arc::new(other)),
                };
                for key in batch.keys {
                    let result = self.cache.get(&key).ok_or_else(|| failure.clone());
                    self.complete(&key, result);
                }
            }
        }
    }

    fn complete(&mut self, key: &Lookup, value: LookupResult) {
        if let Some(waiters) = self.slots.remove(key) {
            self.waiting -= waiters.len();
            if waiters.len() > 1 {
                CLIENT_LOCATE_COALESCED_WAITERS_TOTAL.inc_by((waiters.len() - 1) as u64);
            }
            let now = Instant::now();
            for waiter in waiters {
                let Some(reply) = waiter.reply else { continue };
                let result =
                    if now < waiter.deadline { value.clone() } else { Err(LookupError::Deadline) };
                let _ = reply.send(result);
            }
        }
    }
}

async fn fetch(
    root: &RootClient,
    quota: &Semaphore,
    request: &LocateRequest,
    deadline: Instant,
) -> Result<LocateResponse> {
    let admission = CLIENT_LOCATE_ADMISSION_DURATION.start_timer();
    let _permit = sekas_runtime::time::timeout_at(deadline.into(), quota.acquire())
        .await
        .map_err(|_| Error::DeadlineExceeded("Locate admission deadline".into()))?
        .map_err(|_| Error::Internal("Locate quota closed".into()))?;
    drop(admission);
    CLIENT_LOCATE_BATCH_QUERIES.observe(request.queries.len() as f64);
    let _timer = CLIENT_LOCATE_RPC_DURATION_SECONDS.start_timer();
    root.locate(request, deadline).await
}

async fn refresh_ranges(
    root: RootClient,
    cache: Arc<RouteCache>,
    quota: Arc<Semaphore>,
    mut jobs: mpsc::Receiver<LocateQuery>,
) {
    while let Some(query) = jobs.recv().await {
        let result = refresh::refresh_range(
            query,
            Instant::now() + PREFETCH_TIMEOUT,
            |request, deadline| {
                let (root, quota) = (root.clone(), quota.clone());
                async move { fetch(&root, &quota, &request, deadline).await }
            },
            |request, response| cache.install(request, response),
            |query, limit| cache.missing(query, limit),
        )
        .await;
        if let Err(error) = result {
            log::debug!("Locate background refresh: {error}");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use vaelo::__private::{
        Idempotency, MethodDescriptor, MethodKind, RegisterService, ServiceRegistryBuilder,
        UnaryProstMethod,
    };

    use super::*;
    use crate::discovery::StaticServiceDiscovery;
    use crate::rpc::{ConnManager, Router};

    fn test_dispatcher() -> Dispatcher {
        let (prefetch, _jobs) = mpsc::channel(1);
        Dispatcher {
            cache: Arc::new(RouteCache::default()),
            root: RootClient::new(
                Arc::new(StaticServiceDiscovery::new(vec![])),
                ConnManager::new(),
            ),
            quota: Arc::new(Semaphore::new(IN_FLIGHT)),
            prefetch,
            slots: HashMap::new(),
            ready: VecDeque::new(),
            active: FuturesUnordered::new(),
            waiting: 0,
        }
    }

    #[test]
    fn pending_keys_share_a_batch_and_in_flight_keys_share_a_slot() {
        let mut dispatcher = test_dispatcher();
        let quota = dispatcher.quota.clone();
        let enqueue = |dispatcher: &mut Dispatcher, table, key: &[u8]| {
            let (reply, recv) = oneshot::channel();
            dispatcher.enqueue(
                Arc::new(Lookup::Key(table, key.to_vec())),
                Waiter {
                    deadline: Instant::now() + LOOKUP_TIMEOUT,
                    reply: Some(reply),
                    _permit: quota.clone().try_acquire_many_owned(0).unwrap(),
                },
            );
            recv
        };
        let first = enqueue(&mut dispatcher, 1, b"a");
        let next = enqueue(&mut dispatcher, 1, b"b");
        dispatcher.dispatch();
        assert_eq!(dispatcher.active.len(), 1);
        assert!(dispatcher.ready.is_empty());

        let duplicate = enqueue(&mut dispatcher, 1, b"a");
        dispatcher.dispatch();
        assert_eq!(dispatcher.active.len(), 1);
        assert_eq!(dispatcher.slots.len(), 2);
        dispatcher.complete(&Lookup::Key(1, b"a".to_vec()), Err(LookupError::Retry));
        for waiter in [first, duplicate] {
            assert!(matches!(waiter.now_or_never(), Some(Ok(Err(LookupError::Retry)))));
        }
        assert!(next.now_or_never().is_none());
    }

    fn group_response(group_id: u64, epoch: u64) -> LocateResponse {
        LocateResponse {
            results: vec![LocateResult { result: Some(Outcome::GroupId(group_id)) }],
            groups: vec![LocateGroup {
                group_id,
                epoch,
                replicas: vec![ReplicaDesc { id: epoch, node_id: epoch, role: 0 }],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn group_refresh_keeps_cached_membership_and_shares_in_flight_lookup() {
        let mut dispatcher = test_dispatcher();
        let lookup = Arc::new(Lookup::RefreshGroup(1, 2));
        let response = group_response(1, 2);
        let request = LocateRequest { queries: vec![dispatcher.cache.query(&lookup)] };
        dispatcher.cache.install(&request, &response).unwrap();
        let prefetch = Arc::new(Semaphore::new(1));
        dispatcher.enqueue(
            lookup.clone(),
            Waiter {
                deadline: Instant::now() + PREFETCH_TIMEOUT,
                reply: None,
                _permit: prefetch.clone().try_acquire_owned().unwrap(),
            },
        );
        dispatcher.dispatch();
        assert_eq!(dispatcher.active.len(), 1);
        assert_eq!(dispatcher.cache.group(1).unwrap().epoch, 2);

        let (reply, recv) = oneshot::channel();
        let bytes = Arc::new(Semaphore::new(1));
        dispatcher.enqueue(
            lookup.clone(),
            Waiter {
                deadline: Instant::now() + LOOKUP_TIMEOUT,
                reply: Some(reply),
                _permit: bytes.try_acquire_owned().unwrap(),
            },
        );
        dispatcher.dispatch();
        assert_eq!(dispatcher.active.len(), 1);
        assert_eq!(dispatcher.slots.get(&lookup).unwrap().len(), 2);
        dispatcher.finish(Batch { keys: vec![lookup], request, response: Ok(response) });
        assert_eq!(prefetch.available_permits(), 1);
        let Some(Ok(Ok(Resolved::Group(group)))) = recv.now_or_never() else {
            panic!("expected group metadata");
        };
        assert_eq!(group.epoch, 2);
    }

    #[derive(Default)]
    struct TestCatalog {
        node: OnceLock<NodeDesc>,
        epoch: AtomicU64,
        queries: AtomicUsize,
    }

    struct LocateService(Arc<TestCatalog>);

    impl RegisterService for LocateService {
        fn register(self, services: &mut ServiceRegistryBuilder) {
            static NODE_ADMIN: MethodDescriptor = MethodDescriptor::new(
                "sekas.server.v1.Node",
                "Admin",
                MethodKind::Unary,
                Idempotency::Unknown,
            );
            static ROOT_LOCATE: MethodDescriptor = MethodDescriptor::new(
                "sekas.server.v1.Root",
                "Locate",
                MethodKind::Unary,
                Idempotency::Unknown,
            );
            services.register(
                &NODE_ADMIN,
                UnaryProstMethod::new(
                    self.0.clone(),
                    |catalog: Arc<TestCatalog>, _: vaelo::Request<NodeAdminRequest>| async move {
                        Ok(vaelo::Response::new(NodeAdminResponse {
                            response: Some(node_admin_response::Response::GetRoot(
                                GetRootResponse {
                                    root: Some(RootDesc {
                                        epoch: 1,
                                        root_nodes: vec![catalog.node.get().unwrap().clone()],
                                    }),
                                },
                            )),
                        }))
                    },
                ),
            );
            services.register(
                &ROOT_LOCATE,
                UnaryProstMethod::new(
                    self.0,
                    |catalog: Arc<TestCatalog>, request: vaelo::Request<LocateRequest>| async move {
                        assert_eq!(request.get_ref().queries[0].target, Some(Target::GroupId(1)));
                        catalog.queries.fetch_add(1, Ordering::Relaxed);
                        Ok(vaelo::Response::new(group_response(
                            1,
                            catalog.epoch.load(Ordering::Relaxed),
                        )))
                    },
                ),
            );
        }
    }

    #[test]
    fn repeated_routed_failure_refreshes_membership_without_a_background_hint() {
        let runtime = sekas_runtime::ExecutorOwner::new(2);
        runtime.executor().block_on(async {
            let catalog = Arc::new(TestCatalog::default());
            catalog.epoch.store(2, Ordering::Relaxed);
            let server = vaelo::ServerBuilder::new()
                .add_service(LocateService(catalog.clone()))
                .bind("127.0.0.1:0")
                .await
                .unwrap();
            let addr = server.local_addr().to_string();
            catalog.node.set(NodeDesc { addr: addr.clone(), ..Default::default() }).unwrap();
            let _serve = sekas_runtime::spawn(async move { server.serve().await.unwrap() });
            let root = RootClient::new(
                Arc::new(StaticServiceDiscovery::new(vec![addr])),
                ConnManager::new(),
            );
            let router = Router::new(root);
            let deadline = Instant::now() + Duration::from_secs(2);
            assert_eq!(router.locate_group(1, Some(deadline)).await.unwrap().epoch, 2);
            catalog.epoch.store(3, Ordering::Relaxed);
            let mut retry = RetryState::with_deadline(deadline);
            retry.retry_routed(&router, Error::GroupNotAccessable(1)).await.unwrap();
            assert_eq!(catalog.queries.load(Ordering::Relaxed), 1);
            for _ in 0..4 {
                retry.retry_routed(&router, Error::GroupNotAccessable(1)).await.unwrap();
                if router.cached_group(1).unwrap().epoch == 3 {
                    break;
                }
            }
            assert!(router.cached_group(1).unwrap().replicas.contains_key(&3));
        });
    }
}
