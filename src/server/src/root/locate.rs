// Copyright 2026 The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use futures::channel::oneshot;
use prost::Message;
use sekas_api::server::v1::locate_continuation::Reason;
use sekas_api::server::v1::locate_query::Target;
use sekas_api::server::v1::locate_result::Result as Outcome;
use sekas_api::server::v1::*;
use sekas_runtime::sync::AsyncMutex;

use super::Schema;
use crate::{Error, Result};

const MAX_QUERIES: usize = 128;
const DEFAULT_PAGE_ROUTES: usize = 16;
const MAX_PAGE_ROUTES: usize = 64;
const MAX_SAMPLES: usize = 2;
const MAX_REQUEST_WORK: usize = 1024;
const MAX_IN_FLIGHT_WORK: usize = 4096;
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const RESULT_OVERHEAD: usize = 64;

#[derive(Default)]
pub(super) struct LocateCatalog {
    writes: Arc<AsyncMutex<()>>,
    state: RwLock<Published>,
    in_flight: AtomicUsize,
}

#[derive(Default)]
struct Published {
    term: u64,
    revision: u64,
    index: Option<Index>,
}

pub(super) enum Change {
    Group(GroupChange),
    DeleteGroup(u64),
    Table(u64),
    DeleteTable(u64),
    Node(NodeDesc),
    DeleteNode(u64),
    Replica(ReplicaState),
    DeleteReplica { group_id: u64, replica_id: u64 },
}

pub(super) struct GroupChange {
    pub group: GroupDesc,
    pub shards: Vec<(u64, Option<ShardDesc>)>,
}

#[derive(Default)]
struct Index {
    groups: HashMap<u64, GroupDesc>,
    shards: HashMap<u64, HashMap<u64, ShardDesc>>,
    leader_terms: HashMap<u64, HashMap<u64, u64>>,
    nodes: HashMap<u64, NodeDesc>,
    tables: HashMap<u64, TableIndex>,
    shard_tables: HashMap<u64, u64>,
}

#[derive(Default)]
struct TableIndex {
    exists: bool,
    groups: HashSet<u64>,
    // Ordered by start. Gaps represent missing or ambiguous routes.
    routes: Vec<LocatedShard>,
    by_id: HashMap<u64, usize>,
}

impl LocateCatalog {
    pub(super) fn admitted_work(&self) -> (usize, usize) {
        (self.in_flight.load(Ordering::Relaxed), MAX_IN_FLIGHT_WORK)
    }

    /// Keep a catalog mutation and its publication together across caller
    /// cancellation. This gate also orders rebuilds against mutations.
    pub(super) async fn write(
        self: &Arc<Self>,
        write: impl Future<Output = Result<Option<Change>>> + Send + 'static,
    ) -> Result<bool> {
        let guard = self.writes.clone().lock_owned().await;
        let (tx, rx) = oneshot::channel();
        let catalog = self.clone();
        sekas_runtime::spawn_detached(async move {
            let _guard = guard;
            let result = match write.await {
                Ok(Some(change)) => {
                    let mut state = catalog.state.write().unwrap();
                    if state.index.as_mut().is_some_and(|index| index.apply(change)) {
                        state.revision += 1;
                    }
                    Ok(true)
                }
                Ok(None) => Ok(false),
                Err(error) => {
                    // A write can fail after submission. Rebuild from the
                    // catalog before answering another lookup.
                    catalog.state.write().unwrap().index = None;
                    Err(error)
                }
            };
            let _ = tx.send(result);
        });
        rx.await.map_err(|_| Error::Canceled)?
    }

    pub(super) async fn locate(
        &self,
        schema: &Schema,
        term: u64,
        request: LocateRequest,
    ) -> Result<LocateResponse> {
        let work = validate_request(&request)?;
        let _permit = self.admit(work)?;
        require_term(schema, term).await?;
        let response = match self.query(term, &request) {
            Some(response) => response,
            None => {
                let _write = self.writes.lock().await;
                require_term(schema, term).await?;
                if let Some(response) = self.query(term, &request) {
                    response
                } else {
                    let index = {
                        let _timer = super::metrics::LOCATE_REBUILDS.start_timer();
                        Index::load(schema).await?
                    };
                    require_term(schema, term).await?;
                    let mut state = self.state.write().unwrap();
                    state.term = term;
                    state.revision += 1;
                    let response = index.query(term, state.revision, &request);
                    state.index = Some(index);
                    response
                }
            }
        };
        require_term(schema, term).await?;
        Ok(response)
    }

    fn query(&self, term: u64, request: &LocateRequest) -> Option<LocateResponse> {
        let state = self.state.read().unwrap();
        (state.term == term)
            .then_some(state.index.as_ref())
            .flatten()
            .map(|index| index.query(term, state.revision, request))
    }

    fn admit(&self, work: usize) -> Result<Permit<'_>> {
        self.in_flight
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                (used + work <= MAX_IN_FLIGHT_WORK).then_some(used + work)
            })
            .map_err(|_| {
                super::metrics::LOCATE_REJECTIONS.inc();
                Error::ResourceExhausted("Root Locate quota".into())
            })?;
        Ok(Permit { in_flight: &self.in_flight, work })
    }
}

struct Permit<'a> {
    in_flight: &'a AtomicUsize,
    work: usize,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(self.work, Ordering::Relaxed);
    }
}

async fn require_term(schema: &Schema, term: u64) -> Result<()> {
    if schema.term().await? != term {
        return Err(Error::NotRootLeader(RootDesc::default(), 0, None));
    }
    Ok(())
}

impl Index {
    async fn load(schema: &Schema) -> Result<Self> {
        let (groups, tables, nodes, replicas) = schema.locate_snapshot().await?;
        let mut index = Self::default();
        for state in replicas {
            index.apply(Change::Replica(state));
        }
        for node in nodes {
            index.nodes.insert(node.id, endpoint(node));
        }
        for table in tables {
            index.tables.entry(table.id).or_default().exists = true;
        }
        for group in groups {
            for shard in group.shards.values() {
                index.tables.entry(shard.table_id).or_default().groups.insert(group.desc.id);
            }
            index.shards.insert(group.desc.id, group.shards);
            index.groups.insert(group.desc.id, group.desc);
        }
        for (id, table) in &mut index.tables {
            table.rebuild(*id, &index.groups, &index.shards);
            index
                .shard_tables
                .extend(table.routes.iter().map(|route| (route.shard.as_ref().unwrap().id, *id)));
        }
        Ok(index)
    }

    fn apply(&mut self, change: Change) -> bool {
        match change {
            Change::Group(change) => self.update_group(change),
            Change::DeleteGroup(id) => {
                if self.groups.remove(&id).is_none() {
                    return false;
                }
                let tables = group_tables(self.shards.remove(&id).as_ref());
                self.rebuild_tables(id, &tables, &HashSet::new());
                true
            }
            Change::Table(id) => {
                let table = self.tables.entry(id).or_default();
                table.exists = true;
                true
            }
            Change::DeleteTable(id) => {
                let Some(table) = self.tables.get_mut(&id) else { return false };
                table.exists = false;
                if table.groups.is_empty() {
                    self.tables.remove(&id);
                }
                true
            }
            Change::Node(node) => {
                let node = endpoint(node);
                if self.nodes.get(&node.id) == Some(&node) {
                    return false;
                }
                self.nodes.insert(node.id, node);
                true
            }
            Change::DeleteNode(id) => self.nodes.remove(&id).is_some(),
            Change::Replica(state) if state.role == RaftRole::Leader as i32 => {
                self.leader_terms
                    .entry(state.group_id)
                    .or_default()
                    .insert(state.replica_id, state.term)
                    != Some(state.term)
            }
            Change::Replica(state) => self.remove_leader(state.group_id, state.replica_id),
            Change::DeleteReplica { group_id, replica_id } => {
                self.remove_leader(group_id, replica_id)
            }
        }
    }

    fn remove_leader(&mut self, group_id: u64, replica_id: u64) -> bool {
        let Some(terms) = self.leader_terms.get_mut(&group_id) else { return false };
        let removed = terms.remove(&replica_id).is_some();
        if terms.is_empty() {
            self.leader_terms.remove(&group_id);
        }
        removed
    }

    fn update_group(&mut self, change: GroupChange) -> bool {
        let id = change.group.id;
        let epoch = change.group.epoch;
        let old = self.groups.insert(id, change.group);
        if change.shards.is_empty() && old.is_some_and(|group| group.epoch == epoch) {
            return false;
        }
        let shards = self.shards.entry(id).or_default();
        let old_tables = group_tables(Some(shards));
        for (shard_id, shard) in change.shards {
            match shard {
                Some(shard) => {
                    shards.insert(shard_id, shard);
                }
                None => {
                    shards.remove(&shard_id);
                }
            }
        }
        let new_tables = group_tables(Some(shards));
        self.rebuild_tables(id, &old_tables, &new_tables);
        true
    }

    fn rebuild_tables(&mut self, id: u64, old_tables: &HashSet<u64>, new_tables: &HashSet<u64>) {
        for &table_id in old_tables.union(new_tables) {
            let table = self.tables.entry(table_id).or_default();
            for route in &table.routes {
                self.shard_tables.remove(&route.shard.as_ref().unwrap().id);
            }
            if new_tables.contains(&table_id) {
                table.groups.insert(id);
            } else {
                table.groups.remove(&id);
            }
            if !table.exists && table.groups.is_empty() {
                self.tables.remove(&table_id);
            } else {
                table.rebuild(table_id, &self.groups, &self.shards);
                self.shard_tables.extend(
                    table.routes.iter().map(|route| (route.shard.as_ref().unwrap().id, table_id)),
                );
            }
        }
    }

    fn query(&self, term: u64, revision: u64, request: &LocateRequest) -> LocateResponse {
        let mut reply = Reply::new(self, term, revision, request.queries.len());
        // Keep point lookups ahead of prefetch even in a mixed batch.
        for range_pass in [false, true] {
            for (i, query) in request.queries.iter().enumerate() {
                if matches!(query.target, Some(Target::Range(_))) == range_pass {
                    let result = self.locate_one(query, &mut reply);
                    reply.response.results[i].result = Some(result);
                }
            }
        }
        debug_assert!(reply.response.encoded_len() <= MAX_RESPONSE_BYTES);
        reply.response
    }

    fn locate_one(&self, query: &LocateQuery, reply: &mut Reply<'_>) -> Outcome {
        let target = query.target.as_ref().expect("validated Locate query");
        match target {
            Target::GroupId(id) => {
                let Some(group) = self.groups.get(id).filter(|group| self.has_endpoints(group))
                else {
                    return Outcome::Miss(LocateMiss::RouteNotReady as i32);
                };
                return match reply.add_group(group.id, 0) {
                    Ok(()) => Outcome::GroupId(*id),
                    Err(reason) => Outcome::Miss(reason as i32),
                };
            }
            Target::ShardId(id) => {
                // Shard-ID lookups also follow physical placement during table cleanup.
                let Some(table) =
                    self.shard_tables.get(id).and_then(|table| self.tables.get(table))
                else {
                    return Outcome::Miss(LocateMiss::RouteNotReady as i32);
                };
                return self.point(
                    table.by_id.get(id).map(|&index| &table.routes[index]),
                    query.refresh_after.as_ref(),
                    reply,
                );
            }
            _ => {}
        }
        let Some(table) = self.tables.get(&query.table_id).filter(|table| table.exists) else {
            return Outcome::Miss(LocateMiss::TableNotFound as i32);
        };
        let refresh = query.refresh_after.as_ref();
        match target {
            Target::UserKey(key) => self.point(table.find(key), refresh, reply),
            Target::Range(range) => match self.locate_range(table, range, refresh, reply) {
                Ok(page) => Outcome::Range(page),
                Err(reason) => Outcome::Miss(reason as i32),
            },
            Target::GroupId(_) | Target::ShardId(_) => unreachable!(),
        }
    }

    fn point(
        &self,
        route: Option<&LocatedShard>,
        refresh: Option<&LocateRefresh>,
        reply: &mut Reply<'_>,
    ) -> Outcome {
        let Some(route) = route.filter(|route| self.usable(route, refresh)) else {
            return Outcome::Miss(LocateMiss::RouteNotReady as i32);
        };
        match reply.add(route, false) {
            Ok(()) => Outcome::Route(route.clone()),
            Err(reason) => Outcome::Miss(reason as i32),
        }
    }

    fn leader(&self, group: &GroupDesc) -> Option<(u64, u64)> {
        let terms = self.leader_terms.get(&group.id)?;
        // A report from a removed replica cannot identify the current leader.
        group
            .replicas
            .iter()
            .filter_map(|replica| terms.get(&replica.id).map(|&term| (replica.id, term)))
            .max_by_key(|&(id, term)| (term, id))
    }

    fn has_endpoints(&self, group: &GroupDesc) -> bool {
        group.replicas.iter().any(|replica| self.endpoint(replica.node_id).is_some())
    }

    fn endpoint(&self, id: u64) -> Option<&NodeDesc> {
        self.nodes.get(&id).filter(|node| !node.addr.is_empty())
    }

    fn usable(&self, route: &LocatedShard, refresh: Option<&LocateRefresh>) -> bool {
        let group = &self.groups[&route.group_id];
        if !self.has_endpoints(group) {
            return false;
        }
        refresh.is_none_or(|refresh| {
            refresh.accepts(route.shard.as_ref().unwrap().id, group.id, group.epoch)
        })
    }

    fn locate_range(
        &self,
        table: &TableIndex,
        range: &LocateRange,
        refresh: Option<&LocateRefresh>,
        reply: &mut Reply<'_>,
    ) -> std::result::Result<LocateRangePage, LocateMiss> {
        let mut page = LocateRangePage::default();
        let start = range.start.as_slice();
        let end = range.end.as_deref();
        if end == Some(start) {
            return Ok(page);
        }
        let limit = page_limit(range);
        let focus = range.focus_key.as_deref().and_then(|key| table.find(key));
        if let Some(route) = focus.filter(|route| self.usable(route, refresh)) {
            reply.add(route, true)?;
            page.extra.push(route.clone());
        }

        let mut next = table.first_intersection(start);
        let stop = end.map_or(table.routes.len(), |end| {
            table.routes.partition_point(|entry| bounds(entry).start.as_slice() < end)
        });
        let samples =
            if stop.saturating_sub(next) > limit { MAX_SAMPLES.min(limit / 4) } else { 0 };
        let mut cursor = start;
        let reason = loop {
            let Some(route) = (next < stop).then(|| &table.routes[next]) else {
                break Reason::RouteNotReady;
            };
            let bounds = bounds(route);
            if !sekas_schema::shard::in_range(&bounds.start, &bounds.end, cursor)
                || !self.usable(route, refresh)
            {
                break Reason::RouteNotReady;
            }
            if page.extra.first() == Some(route) {
                page.extra.clear();
            } else {
                if page.prefix.len() + page.extra.len() >= limit - samples {
                    break Reason::Limit;
                }
                match reply.add(route, true) {
                    Ok(()) => {}
                    Err(LocateMiss::ResponseTooLarge)
                        if page.prefix.is_empty() && page.extra.is_empty() =>
                    {
                        return Err(LocateMiss::ResponseTooLarge);
                    }
                    Err(_) => break Reason::Limit,
                }
            }
            page.prefix.push(route.clone());
            next += 1;
            cursor = &bounds.end;
            if cursor.is_empty() || end.is_some_and(|end| cursor >= end) {
                return Ok(page);
            }
        };

        page.next = Some(LocateContinuation {
            reason: reason as i32,
            resume_at: (cursor != start).then(|| cursor.to_vec()),
        });
        // Select by shard rank with bounded work. Each sample may contribute
        // coverage beyond the continuation without advancing the cursor.
        let samples = if reason == Reason::Limit {
            MAX_SAMPLES.min(limit - page.prefix.len() - page.extra.len())
        } else {
            samples
        };
        let tail = stop.saturating_sub(next);
        for i in 1..=samples.min(tail) {
            let rank = next + (tail - 1) * i / (samples.min(tail) + 1);
            let route = &table.routes[rank];
            if page.prefix.len() + page.extra.len() == limit {
                break;
            }
            if !page.extra.contains(route)
                && self.usable(route, refresh)
                && reply.add(route, false).is_ok()
            {
                page.extra.push(route.clone());
            }
        }
        page.extra.sort_unstable_by(|a, b| bounds(a).start.cmp(&bounds(b).start));
        Ok(page)
    }
}

impl TableIndex {
    fn rebuild(
        &mut self,
        id: u64,
        groups: &HashMap<u64, GroupDesc>,
        shards: &HashMap<u64, HashMap<u64, ShardDesc>>,
    ) {
        let mut candidates = Vec::new();
        let mut best = HashMap::<u64, (u64, usize)>::new();
        for &group_id in &self.groups {
            let group = &groups[&group_id];
            for shard in shards[&group_id].values().filter(|shard| shard.table_id == id) {
                if shard.range.as_ref().is_none_or(|r| !r.end.is_empty() && r.start >= r.end) {
                    continue;
                }
                let owner = best.entry(shard.id).or_insert((group.epoch, 0));
                if group.epoch > owner.0 {
                    *owner = (group.epoch, 1);
                } else if group.epoch == owner.0 {
                    owner.1 += 1;
                }
                candidates.push(LocatedShard { shard: Some(shard.clone()), group_id });
            }
        }
        candidates.retain(|route| {
            groups[&route.group_id].epoch == best[&route.shard.as_ref().unwrap().id].0
        });
        candidates.sort_unstable_by(|a, b| bounds(a).start.cmp(&bounds(b).start));

        self.routes.clear();
        self.by_id.clear();
        let mut candidates = candidates.iter().peekable();
        while let Some(route) = candidates.next() {
            let mut end = bounds(&route).end.as_slice();
            let mut overlapping = false;
            while candidates
                .peek()
                .is_some_and(|next| end.is_empty() || bounds(next).start.as_slice() < end)
            {
                overlapping = true;
                let new_end = &bounds(candidates.next().unwrap()).end;
                if !end.is_empty() && (new_end.is_empty() || new_end.as_slice() > end) {
                    end = new_end;
                }
            }
            if !overlapping && best[&route.shard.as_ref().unwrap().id].1 == 1 {
                self.by_id.insert(route.shard.as_ref().unwrap().id, self.routes.len());
                self.routes.push(route.clone());
            }
        }
    }

    fn first_intersection(&self, key: &[u8]) -> usize {
        self.routes.partition_point(|route| {
            let end = &bounds(route).end;
            !end.is_empty() && end.as_slice() <= key
        })
    }

    fn find(&self, key: &[u8]) -> Option<&LocatedShard> {
        self.routes
            .get(self.first_intersection(key))
            .filter(|route| bounds(route).start.as_slice() <= key)
    }
}

struct Reply<'a> {
    index: &'a Index,
    response: LocateResponse,
    group_ids: HashSet<u64>,
    node_ids: HashSet<u64>,
    remaining: usize,
}

impl<'a> Reply<'a> {
    fn new(index: &'a Index, root_term: u64, catalog_revision: u64, queries: usize) -> Self {
        Self {
            index,
            response: LocateResponse {
                root_term,
                catalog_revision,
                results: vec![LocateResult::default(); queries],
                ..Default::default()
            },
            group_ids: HashSet::new(),
            node_ids: HashSet::new(),
            remaining: MAX_RESPONSE_BYTES - RESULT_OVERHEAD * (queries + 1),
        }
    }

    fn add(
        &mut self,
        route: &LocatedShard,
        may_advance_cursor: bool,
    ) -> std::result::Result<(), LocateMiss> {
        // Budget for protobuf envelopes and a possible continuation carrying
        // the end of this shard. The per-result reserve covers empty pages.
        let cursor_bytes = if may_advance_cursor { bounds(route).end.len() } else { 0 };
        self.add_group(route.group_id, route.encoded_len() + cursor_bytes + 24)
    }

    fn add_group(
        &mut self,
        group_id: u64,
        mut bytes: usize,
    ) -> std::result::Result<(), LocateMiss> {
        let group = (!self.group_ids.contains(&group_id)).then(|| {
            let group = &self.index.groups[&group_id];
            let leader = self.index.leader(group);
            LocateGroup {
                group_id: group.id,
                epoch: group.epoch,
                replicas: group.replicas.clone(),
                leader_replica_id: leader.map(|(id, _)| id),
                leader_term: leader.map_or(0, |(_, term)| term),
            }
        });
        let mut nodes = Vec::new();
        if let Some(group) = &group {
            bytes += group.encoded_len() + 8;
            for replica in &group.replicas {
                let id = replica.node_id;
                if !self.node_ids.contains(&id)
                    && !nodes.contains(&id)
                    && let Some(node) = self.index.endpoint(id)
                {
                    nodes.push(id);
                    bytes += node.encoded_len() + 8;
                }
            }
        }
        if bytes > MAX_RESPONSE_BYTES - RESULT_OVERHEAD * 2 {
            return Err(LocateMiss::ResponseTooLarge);
        }
        if bytes > self.remaining {
            return Err(LocateMiss::Limit);
        }
        self.remaining -= bytes;
        if let Some(group) = group {
            self.group_ids.insert(group.group_id);
            self.response.groups.push(group);
        }
        for id in nodes {
            self.node_ids.insert(id);
            self.response.nodes.push(self.index.nodes[&id].clone());
        }
        Ok(())
    }
}

fn validate_request(request: &LocateRequest) -> Result<usize> {
    if request.queries.len() > MAX_QUERIES {
        return Err(Error::ResourceExhausted("Root Locate batch size".into()));
    }
    let mut work = 0;
    for query in &request.queries {
        if query.refresh_after.as_ref().is_some_and(|refresh| refresh.rejected_group.is_none()) {
            return Err(Error::InvalidArgument("Locate requires a rejected group".into()));
        }
        match query.target.as_ref() {
            Some(Target::UserKey(_) | Target::GroupId(_) | Target::ShardId(_)) => work += 1,
            Some(Target::Range(range)) => {
                let start = range.start.as_slice();
                if range.end.as_deref().is_some_and(|end| end < start)
                    || range.focus_key.as_deref().is_some_and(|key| {
                        key < start || range.end.as_deref().is_some_and(|end| key >= end)
                    })
                {
                    return Err(Error::InvalidArgument("invalid Locate range".into()));
                }
                work += page_limit(range) + MAX_SAMPLES + 1;
            }
            None => return Err(Error::InvalidArgument("Locate query target is required".into())),
        }
    }
    if work > MAX_REQUEST_WORK {
        return Err(Error::ResourceExhausted("Root Locate batch work".into()));
    }
    Ok(work.max(1))
}

fn page_limit(range: &LocateRange) -> usize {
    match range.max_routes as usize {
        0 => DEFAULT_PAGE_ROUTES,
        limit => limit.min(MAX_PAGE_ROUTES),
    }
}

fn group_tables(shards: Option<&HashMap<u64, ShardDesc>>) -> HashSet<u64> {
    shards.into_iter().flat_map(HashMap::values).map(|shard| shard.table_id).collect()
}

fn endpoint(node: NodeDesc) -> NodeDesc {
    NodeDesc { id: node.id, addr: node.addr, ..Default::default() }
}

fn bounds(route: &LocatedShard) -> &RangePartition {
    route.shard.as_ref().unwrap().range.as_ref().unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard(id: u64, start: u8, end: u8) -> ShardDesc {
        ShardDesc::with_range(id, 1, vec![start], vec![end])
    }

    fn group(id: u64, epoch: u64, shards: Vec<ShardDesc>) -> GroupChange {
        GroupChange {
            group: GroupDesc {
                id,
                epoch,
                replicas: vec![ReplicaDesc { id, node_id: 1, ..Default::default() }],
                ..Default::default()
            },
            shards: shards
                .into_iter()
                .map(|mut shard| {
                    shard.group_id = id;
                    (shard.id, Some(shard))
                })
                .collect(),
        }
    }

    fn index() -> Index {
        let mut index = Index::default();
        index.apply(Change::Table(1));
        index.apply(Change::Node(NodeDesc { id: 1, addr: "node".into(), ..Default::default() }));
        index
    }

    fn page(index: &Index, range: LocateRange) -> LocateRangePage {
        let reply = index.query(
            1,
            1,
            &LocateRequest {
                queries: vec![LocateQuery {
                    table_id: 1,
                    target: Some(Target::Range(range)),
                    refresh_after: None,
                }],
            },
        );
        let Some(Outcome::Range(page)) = reply.results.into_iter().next().unwrap().result else {
            panic!("expected a Locate range page");
        };
        page
    }

    #[test]
    fn locate_page_keeps_samples_and_focus_out_of_the_continuation() {
        let mut index = index();
        index.apply(Change::Group(group(
            1,
            10,
            (0..20).map(|i| shard(i.into(), i, i + 1)).collect(),
        )));
        let first = page(
            &index,
            LocateRange {
                start: vec![0],
                end: Some(vec![20]),
                focus_key: Some(vec![19]),
                max_routes: 6,
            },
        );
        assert_eq!(first.prefix.len(), 4);
        assert_eq!(first.extra.len(), 2);
        assert!(first.extra.iter().any(|route| bounds(route).start == [19]));
        assert!(
            first
                .extra
                .iter()
                .any(|route| bounds(route).start > vec![4] && bounds(route).start < vec![19])
        );
        let next = first.next.unwrap();
        assert_eq!(next.reason, Reason::Limit as i32);
        assert_eq!(next.resume_at, Some(vec![4]));

        let second = page(
            &index,
            LocateRange {
                start: next.resume_at.unwrap(),
                end: Some(vec![20]),
                ..Default::default()
            },
        );
        assert_eq!(bounds(second.prefix.first().unwrap()).start, [4]);
        assert_eq!(bounds(second.prefix.last().unwrap()).end, [20]);
        assert!(second.next.is_none());
    }

    #[test]
    fn locate_rejects_stale_versions_and_reports_ambiguous_ranges() {
        let mut index = index();
        index.apply(Change::Group(group(1, 11, vec![shard(1, 0, 10)])));
        let request = LocateRequest {
            queries: vec![LocateQuery {
                table_id: 1,
                target: Some(Target::UserKey(vec![7])),
                refresh_after: Some(LocateRefresh {
                    rejected_shard_id: 1,
                    rejected_group: Some(LocateGroupVersion { group_id: 1, epoch: 10 }),
                    min_group_epoch: Some(12),
                }),
            }],
        };
        let locate = |index: &Index| index.query(1, 1, &request).results.pop().unwrap().result;
        assert_eq!(locate(&index), Some(Outcome::Miss(LocateMiss::RouteNotReady as i32)));
        index.apply(Change::Group(group(2, 20, vec![shard(2, 5, 10)])));
        let ambiguous =
            page(&index, LocateRange { start: vec![0], end: Some(vec![10]), ..Default::default() });
        assert!(ambiguous.prefix.is_empty());
        assert_eq!(ambiguous.next.unwrap().reason, Reason::RouteNotReady as i32);
        index.apply(Change::Group(group(1, 12, vec![shard(1, 0, 5)])));
        assert!(matches!(locate(&index), Some(Outcome::Route(route)) if route.group_id == 2));
        let resolved =
            page(&index, LocateRange { start: vec![0], end: Some(vec![10]), ..Default::default() });
        assert_eq!(resolved.prefix.len(), 2);
        assert!(resolved.next.is_none());
    }

    #[test]
    fn locate_samples_smaller_routes_when_the_prefix_hits_its_byte_budget() {
        let mut index = index();
        let large_boundary = vec![2; 128];
        let mut shards = vec![
            shard(1, 0, 1),
            ShardDesc::with_range(2, 1, vec![1], large_boundary.clone()),
            ShardDesc::with_range(3, 1, large_boundary, vec![3]),
        ];
        shards.extend((3..9).map(|i| shard(u64::from(i) + 1, i, i + 1)));
        index.apply(Change::Group(group(1, 10, shards)));

        let mut reply = Reply::new(&index, 1, 1, 1);
        reply.remaining = 160;
        let page = index
            .locate_range(
                &index.tables[&1],
                &LocateRange { start: vec![0], end: Some(vec![9]), ..Default::default() },
                None,
                &mut reply,
            )
            .unwrap();
        assert_eq!(page.prefix.len(), 1);
        let next = page.next.unwrap();
        assert_eq!(next.reason, Reason::Limit as i32);
        assert_eq!(next.resume_at, Some(vec![1]));
        assert!(page.extra.iter().any(|route| bounds(route).start.as_slice() >= [3].as_slice()));
    }
}
