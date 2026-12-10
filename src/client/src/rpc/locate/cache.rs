// Copyright 2026 The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

mod table;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use sekas_api::Epoch;
use sekas_api::server::v1::locate_query::Target;
use sekas_api::server::v1::locate_result::Result as Outcome;
use sekas_api::server::v1::*;
use sekas_rock::cow_hash_map::CowHashMap;
use sekas_runtime::sync::mpsc;
use sekas_schema::shard;
use table::Table;

use super::{Lookup, Resolved, Route, refresh};
use crate::Result;
use crate::rpc::RouterGroupState;

type Stamp = (u64, u64);

#[derive(Default)]
pub(super) struct RouteCache {
    // All writers validate and publish groups before ranges.
    writes: Mutex<()>,
    groups: CowHashMap<u64, Arc<RouterGroupState>>,
    tables: CowHashMap<u64, Arc<Table>>,
    shards: CowHashMap<u64, Arc<Placement>>,
    nodes: CowHashMap<u64, (Stamp, String)>,
    prefetch: Option<mpsc::Sender<LocateQuery>>,
}

struct Placement {
    shard: Arc<ShardDesc>,
    group_id: u64,
    epoch: AtomicU64,
    rejected: bool,
}

impl RouteCache {
    pub(super) fn with_prefetch(prefetch: mpsc::Sender<LocateQuery>) -> Self {
        Self { prefetch: Some(prefetch), ..Self::default() }
    }

    pub(super) fn get(&self, lookup: &Lookup) -> Option<Resolved> {
        match lookup {
            Lookup::Key(table, key) => self.key(*table, key).map(Resolved::Shard),
            Lookup::Shard(id) => {
                self.shards.get_with(id, |p| self.route(p)).flatten().map(Resolved::Shard)
            }
            Lookup::Group(id) => self.group(*id).map(Resolved::Group),
            Lookup::RefreshGroup(id, epoch) => {
                self.group(*id).filter(|group| group.epoch > *epoch).map(Resolved::Group)
            }
        }
    }

    pub(super) fn key(&self, table: u64, key: &[u8]) -> Option<Route> {
        self.tables.get_with(&table, |ranges| self.route(placement_for(ranges, key)?)).flatten()
    }

    pub(super) fn keys(&self, keys: &[(u64, &[u8])]) -> Vec<Option<Route>> {
        let mut tables = HashMap::new();
        let mut groups = HashMap::new();
        keys.iter()
            .map(|(id, key)| {
                let table = tables
                    .entry(*id)
                    .or_insert_with(|| self.tables.get_with(id, Arc::clone))
                    .as_ref()?;
                let placement = placement_for(table, key)?;
                let group = groups
                    .entry(placement.group_id)
                    .or_insert_with(|| self.group(placement.group_id))
                    .as_ref()?;
                placement.route(group)
            })
            .collect()
    }

    pub(super) fn group(&self, id: u64) -> Option<Arc<RouterGroupState>> {
        self.groups.get_with(&id, Arc::clone)
    }

    pub(super) fn node(&self, id: u64) -> Option<String> {
        self.nodes.get_with(&id, |(_, addr)| addr.clone())
    }

    fn route(&self, placement: &Placement) -> Option<Route> {
        let group = self.group(placement.group_id)?;
        placement.route(&group)
    }

    pub(super) fn query(&self, lookup: &Lookup) -> LocateQuery {
        match lookup {
            Lookup::Key(table_id, key) => self
                .tables
                .get_with(table_id, |ranges| {
                    let old = placement_for(ranges, key)?;
                    let epoch = old.epoch();
                    let observed = self.groups.get_with(&old.group_id, |g| g.epoch);
                    (old.rejected
                        || observed.is_some_and(|observed| {
                            Epoch(observed).shard_epoch() > Epoch(epoch).shard_epoch()
                        }))
                    .then(|| old.refresh_range(epoch, Some(key.clone()), observed))
                })
                .flatten()
                .unwrap_or_else(|| LocateQuery {
                    table_id: *table_id,
                    target: Some(Target::UserKey(key.clone())),
                    refresh_after: None,
                }),
            Lookup::Group(id) | Lookup::RefreshGroup(id, _) => {
                LocateQuery { target: Some(Target::GroupId(*id)), ..Default::default() }
            }
            Lookup::Shard(id) => {
                let refresh_after = self
                    .shards
                    .get_with(id, |p| {
                        let epoch = p.epoch();
                        let observed = self.groups.get_with(&p.group_id, |g| g.epoch);
                        (p.rejected || observed.is_some_and(|observed| observed > epoch)).then(
                            || LocateRefresh {
                                rejected_shard_id: *id,
                                rejected_group: Some(LocateGroupVersion {
                                    group_id: p.group_id,
                                    epoch,
                                }),
                                min_group_epoch: observed,
                            },
                        )
                    })
                    .flatten();
                LocateQuery {
                    target: Some(Target::ShardId(*id)),
                    refresh_after,
                    ..Default::default()
                }
            }
        }
    }

    pub(super) fn install(&self, request: &LocateRequest, response: &LocateResponse) -> Result<()> {
        if request.queries.len() != response.results.len() {
            return Err(crate::Error::Internal("Locate result count mismatch".into()));
        }
        let stamp = (response.root_term, response.catalog_revision);
        let writer = self.writes.lock().unwrap();
        for node in &response.nodes {
            if !node.addr.is_empty()
                && !self.nodes.get_with(&node.id, |(old, _)| *old >= stamp).unwrap_or(false)
            {
                self.nodes.insert(node.id, (stamp, node.addr.clone()));
            }
        }
        let mut versions = HashMap::with_capacity(response.groups.len());
        for group in &response.groups {
            versions.insert(group.group_id, group.epoch);
            self.publish_group(group.into());
        }
        let mut placements = HashMap::<_, Vec<_>>::new();
        let mut holes = Vec::new();
        for (query, result) in request.queries.iter().zip(&response.results) {
            if self.prefetch.is_some()
                && let Some(old) = self.queried_placement(query)
            {
                let old_epoch = old.epoch();
                if versions.get(&old.group_id).is_some_and(|epoch| {
                    Epoch(*epoch).shard_epoch() > Epoch(old_epoch).shard_epoch()
                }) {
                    holes.push(old.refresh_range(old_epoch, None, None));
                }
            }
            let routes = match &result.result {
                Some(Outcome::Route(route)) => std::slice::from_ref(route).iter().chain([].iter()),
                Some(Outcome::Range(page)) => page.prefix.iter().chain(&page.extra),
                _ => continue,
            };
            for route in routes {
                let (Some(shard), Some(&epoch)) = (&route.shard, versions.get(&route.group_id))
                else {
                    continue;
                };
                if !matches!(&query.target, Some(Target::ShardId(_)))
                    && shard.table_id != query.table_id
                {
                    continue;
                }
                if query
                    .refresh_after
                    .as_ref()
                    .is_some_and(|filter| !filter.accepts(shard.id, route.group_id, epoch))
                {
                    continue;
                }
                placements.entry(shard.table_id).or_default().push(Placement {
                    shard: Arc::new(shard.clone()),
                    group_id: route.group_id,
                    epoch: AtomicU64::new(epoch),
                    rejected: false,
                });
            }
        }
        self.publish_placements(placements, &mut holes);
        drop(writer);
        self.prefetch_holes(holes);
        Ok(())
    }

    pub(super) fn observe_group(&self, desc: &GroupTopology) {
        if desc.replicas.is_empty()
            || self.groups.get_with(&desc.id, |old| old.epoch >= desc.epoch).unwrap_or(false)
        {
            return;
        }
        let writer = self.writes.lock().unwrap();
        let current_epoch = self.groups.get_with(&desc.id, |old| old.epoch);
        if current_epoch.is_some_and(|current| current >= desc.epoch) {
            return;
        }
        self.publish_group(RouterGroupState {
            id: desc.id,
            epoch: desc.epoch,
            leader_state: None,
            replicas: desc.replicas.iter().map(|r| (r.id, *r)).collect(),
        });
        if current_epoch
            .is_some_and(|epoch| Epoch(epoch).shard_epoch() == Epoch(desc.epoch).shard_epoch())
        {
            return;
        }
        let mut placements = HashMap::<_, Vec<_>>::new();
        for shard in desc.shards.iter() {
            if self
                .shards
                .get_with(&shard.id, |old| {
                    if old.group_id != desc.id || old.rejected || old.shard.as_ref() != shard {
                        return false;
                    }
                    if old.epoch() < desc.epoch {
                        old.epoch.store(desc.epoch, Ordering::Relaxed);
                    }
                    true
                })
                .unwrap_or(false)
            {
                continue;
            }
            placements.entry(shard.table_id).or_default().push(Placement {
                shard: Arc::new(shard.clone()),
                group_id: desc.id,
                epoch: AtomicU64::new(desc.epoch),
                rejected: false,
            });
        }
        let mut holes = Vec::new();
        self.publish_placements(placements, &mut holes);
        drop(writer);
        self.prefetch_holes(holes);
    }

    fn publish_group(&self, mut next: RouterGroupState) {
        if next.replicas.is_empty() {
            return;
        }
        if let Some(old) = self.groups.get_with(&next.id, Clone::clone) {
            if old.epoch > next.epoch {
                return;
            }
            if let Some((id, term)) = old.leader_state
                && next.replicas.contains_key(&id)
                && next.leader_state.is_none_or(|(_, next_term)| next_term <= term)
            {
                next.leader_state = Some((id, term));
            }
            if old.epoch == next.epoch
                && old.replicas == next.replicas
                && old.leader_state == next.leader_state
            {
                return;
            }
        }
        self.groups.insert(next.id, Arc::new(next));
    }

    pub(super) fn leader(&self, id: u64, leader: u64, term: u64) {
        let apply = |group: &Arc<RouterGroupState>| {
            group.replicas.contains_key(&leader)
                && group.leader_state.is_none_or(|(old, old_term)| {
                    term > old_term || (term == 0 && old_term == 0 && old != leader)
                })
        };
        if !self.groups.get_with(&id, apply).unwrap_or(false) {
            return;
        }
        let _writer = self.writes.lock().unwrap();
        if let Some(group) = self.groups.get_with(&id, Clone::clone).filter(apply) {
            let mut state = (*group).clone();
            state.leader_state = Some((leader, term));
            self.groups.insert(id, Arc::new(state));
        }
    }

    pub(super) fn reject(&self, shard_id: u64, group: u64, epoch: u64) {
        let _writer = self.writes.lock().unwrap();
        let Some(old) = self.shards.get_with(&shard_id, Clone::clone) else { return };
        let old_epoch = old.epoch();
        if old.group_id != group
            || Epoch(old_epoch).shard_epoch() != Epoch(epoch).shard_epoch()
            || old.rejected
        {
            return;
        }
        let table_id = old.shard.table_id;
        let Some(table) = self.tables.get_with(&table_id, |table| (**table).clone()) else {
            return;
        };
        let mut table = table;
        let rejected = Arc::new(Placement {
            shard: old.shard.clone(),
            group_id: group,
            epoch: AtomicU64::new(old_epoch.max(epoch)),
            rejected: true,
        });
        table.insert(rejected.clone());
        self.tables.insert(table_id, Arc::new(table));
        self.shards.insert(shard_id, rejected);
    }

    fn queried_placement(&self, query: &LocateQuery) -> Option<Arc<Placement>> {
        let key = match query.target.as_ref()? {
            Target::UserKey(key) => key,
            Target::Range(range) => range.focus_key.as_ref()?,
            Target::ShardId(id) => return self.shards.get_with(id, Arc::clone),
            Target::GroupId(_) => return None,
        };
        self.tables
            .get_with(&query.table_id, |ranges| placement_for(ranges, key).cloned())
            .flatten()
    }

    fn publish_placements(
        &self,
        placements: HashMap<u64, Vec<Placement>>,
        displaced: &mut Vec<LocateQuery>,
    ) {
        for (table, routes) in placements {
            self.publish_ranges(table, routes, displaced);
        }
    }

    fn prefetch_holes(&self, displaced: Vec<LocateQuery>) {
        let Some(prefetch) = &self.prefetch else { return };
        for mut query in displaced {
            if let Some(refresh) = &mut query.refresh_after {
                refresh.min_group_epoch = refresh
                    .rejected_group
                    .as_ref()
                    .and_then(|old| self.groups.get_with(&old.group_id, |group| group.epoch));
            }
            if !self.missing(&query, 1).is_empty() && prefetch.try_send(query).is_err() {
                break;
            }
        }
    }

    fn publish_ranges(
        &self,
        table_id: u64,
        mut routes: Vec<Placement>,
        displaced: &mut Vec<LocateQuery>,
    ) {
        routes.sort_unstable_by_key(|placement| placement.shard.id);
        routes.dedup_by_key(|placement| placement.shard.id);
        let mut table =
            self.tables.get_with(&table_id, |table| (**table).clone()).unwrap_or_default();
        for next in routes {
            let next_epoch = next.epoch();
            let Some(bounds) = next.shard.range.as_ref() else { continue };
            if !bounds.end.is_empty() && bounds.start >= bounds.end {
                continue;
            }
            if !self
                .groups
                .get_with(&next.group_id, |group| {
                    Epoch(group.epoch).shard_epoch() == Epoch(next_epoch).shard_epoch()
                })
                .unwrap_or(false)
            {
                continue;
            }
            if let Some(old) = self.shards.get_with(&next.shard.id, Clone::clone)
                && old.group_id != next.group_id
                && old.epoch() >= next_epoch
            {
                continue;
            }

            let end = (!bounds.end.is_empty()).then_some(bounds.end.as_slice());
            let Some(remove) = table
                .overlapping(&bounds.start, end)
                .map(|old| Self::can_replace(old, &next, next_epoch).then(|| old.clone()))
                .collect::<Option<Vec<_>>>()
            else {
                continue;
            };
            for old in remove {
                let previous = old.bounds();
                table.remove(&previous.start);
                if self.prefetch.is_some()
                    && (previous.start < bounds.start
                        || (!bounds.end.is_empty()
                            && (previous.end.is_empty() || previous.end > bounds.end)))
                {
                    displaced.push(old.refresh_range(old.epoch(), None, None));
                }
                self.shards.remove_if(&old.shard.id, |p| {
                    p.shard.table_id == table_id && p.bounds().start == previous.start
                });
            }
            let id = next.shard.id;
            let next = Arc::new(next);
            self.shards.insert(id, next.clone());
            table.insert(next);
        }
        self.tables.insert(table_id, Arc::new(table));
    }

    fn can_replace(old: &Placement, next: &Placement, next_epoch: u64) -> bool {
        let old_epoch = old.epoch();
        let old_shard = Epoch(old_epoch).shard_epoch();
        let new_shard = Epoch(next_epoch).shard_epoch();
        if old.group_id == next.group_id {
            return new_shard > old_shard
                || (new_shard == old_shard
                    && old.shard == next.shard
                    && next_epoch >= old_epoch
                    && (!old.rejected || next_epoch > old_epoch));
        }
        if old.shard.id == next.shard.id {
            return next_epoch > old_epoch;
        }
        // Moving a range inherits both groups' epochs before it can be split or merged.
        new_shard > old_shard
    }

    pub(super) fn missing(&self, query: &LocateQuery, limit: usize) -> Vec<LocateRange> {
        let Some(Target::Range(range)) = &query.target else { return Vec::new() };
        self.tables
            .get_with(&query.table_id, |table| {
                let covered =
                    table.overlapping(&range.start, range.end.as_deref()).filter_map(|p| {
                        let route = self.route(p)?;
                        query
                            .refresh_after
                            .as_ref()
                            .is_none_or(|filter| {
                                filter.accepts(p.shard.id, p.group_id, route.group.epoch)
                            })
                            .then(|| p.bounds())
                    });
                refresh::uncovered_ranges(range, covered, limit)
            })
            .unwrap_or_else(|| refresh::uncovered_ranges(range, [], limit))
    }
}

impl Placement {
    fn bounds(&self) -> &RangePartition {
        self.shard.range.as_ref().unwrap()
    }

    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Relaxed)
    }

    fn refresh_range(
        &self,
        epoch: u64,
        focus_key: Option<Vec<u8>>,
        min_group_epoch: Option<u64>,
    ) -> LocateQuery {
        let range = self.bounds();
        LocateQuery {
            table_id: self.shard.table_id,
            target: Some(Target::Range(LocateRange {
                start: range.start.clone(),
                end: (!range.end.is_empty()).then(|| range.end.clone()),
                focus_key,
                ..Default::default()
            })),
            refresh_after: Some(LocateRefresh {
                rejected_shard_id: self.shard.id,
                rejected_group: Some(LocateGroupVersion { group_id: self.group_id, epoch }),
                min_group_epoch,
            }),
        }
    }

    fn route(&self, group: &Arc<RouterGroupState>) -> Option<Route> {
        (!self.rejected && Epoch(group.epoch).shard_epoch() == Epoch(self.epoch()).shard_epoch())
            .then(|| Route { group: group.clone(), shard: self.shard.clone() })
    }
}

fn placement_for<'a>(ranges: &'a Table, key: &[u8]) -> Option<&'a Arc<Placement>> {
    let placement = ranges.predecessor(key)?;
    shard::belong_to(&placement.shard, key).then_some(placement)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLE: u64 = 10;
    const GROUP: u64 = 20;
    const EPOCH: u64 = 1 << 32;
    const REPLICA: ReplicaDesc = ReplicaDesc { id: 30, node_id: 40, role: 0 };

    fn shard(id: u64, start: &[u8], end: &[u8]) -> ShardDesc {
        ShardDesc {
            id,
            table_id: TABLE,
            group_id: 0,
            range: Some(RangePartition { start: start.to_vec(), end: end.to_vec() }),
        }
    }

    fn old_reply() -> (LocateRequest, LocateResponse) {
        let request = LocateRequest {
            queries: vec![LocateQuery {
                table_id: TABLE,
                target: Some(Target::UserKey(b"z".to_vec())),
                ..Default::default()
            }],
        };
        let response = LocateResponse {
            root_term: 1,
            catalog_revision: 1,
            groups: vec![LocateGroup {
                group_id: GROUP,
                epoch: EPOCH,
                replicas: vec![REPLICA],
                ..Default::default()
            }],
            results: vec![LocateResult {
                result: Some(Outcome::Route(LocatedShard {
                    shard: Some(shard(1, b"", b"")),
                    group_id: GROUP,
                })),
            }],
            ..Default::default()
        };
        (request, response)
    }

    fn install_route(cache: &RouteCache, group_id: u64, epoch: u64, desc: ShardDesc) {
        let (mut request, mut response) = old_reply();
        request.queries[0].target =
            Some(Target::UserKey(desc.range.as_ref().unwrap().start.clone()));
        response.groups[0].group_id = group_id;
        response.groups[0].epoch = epoch;
        response.results[0].result =
            Some(Outcome::Route(LocatedShard { group_id, shard: Some(desc) }));
        cache.install(&request, &response).unwrap();
    }

    fn observe_route(cache: &RouteCache, id: u64, epoch: u64, desc: ShardDesc) {
        cache.observe_group(&GroupTopology {
            id,
            epoch,
            replicas: vec![REPLICA],
            shards: vec![desc],
            ..Default::default()
        });
    }

    #[test]
    fn observes_unchanged_shards_in_place() {
        let cache = RouteCache::default();
        let left = shard(1, b"a", b"m");
        let right = shard(2, b"m", b"z");
        install_route(&cache, GROUP, EPOCH, left.clone());
        install_route(&cache, GROUP, EPOCH, right.clone());
        let table = cache.tables.get_with(&TABLE, Arc::clone).unwrap();
        let placement = cache.shards.get_with(&2, Arc::clone).unwrap();
        let old_route = cache.key(TABLE, b"y").unwrap();

        cache.observe_group(&GroupTopology {
            id: GROUP,
            epoch: 2 * EPOCH,
            replicas: vec![REPLICA],
            shards: vec![left, right.clone()],
            ..Default::default()
        });
        assert!(cache.tables.get_with(&TABLE, |current| Arc::ptr_eq(current, &table)).unwrap());
        assert_eq!(placement.epoch(), 2 * EPOCH);

        cache.observe_group(&GroupTopology {
            id: GROUP,
            epoch: 3 * EPOCH,
            replicas: vec![REPLICA],
            shards: vec![shard(1, b"a", b"f"), shard(3, b"f", b"m"), right],
            ..Default::default()
        });
        let table = cache.tables.get_with(&TABLE, Arc::clone).unwrap();
        assert!(Arc::ptr_eq(placement_for(&table, b"y").unwrap(), &placement));
        assert!(cache.shards.get_with(&2, |current| Arc::ptr_eq(current, &placement)).unwrap());
        assert_eq!(cache.key(TABLE, b"g").unwrap().shard.id, 3);
        assert_eq!(cache.key(TABLE, b"y").unwrap().group.epoch, 3 * EPOCH);
        assert_eq!(old_route.group.epoch, EPOCH);
    }

    #[test]
    fn prefetch_keeps_the_epoch_captured_before_revalidation() {
        let (prefetch, mut jobs) = mpsc::channel(1);
        let cache = RouteCache::with_prefetch(prefetch);
        let desc = shard(1, b"a", b"z");
        install_route(&cache, GROUP, EPOCH, desc.clone());
        let placement = cache.shards.get_with(&1, Arc::clone).unwrap();
        let pending = placement.refresh_range(placement.epoch(), None, None);

        observe_route(&cache, GROUP, 2 * EPOCH, desc);
        assert_eq!(placement.epoch(), 2 * EPOCH);
        cache.observe_group(&GroupTopology {
            id: GROUP,
            epoch: 3 * EPOCH,
            replicas: vec![REPLICA],
            ..Default::default()
        });
        cache.prefetch_holes(vec![pending]);

        let refresh = jobs.try_recv().unwrap().refresh_after.unwrap();
        assert_eq!(refresh.rejected_group.unwrap().epoch, EPOCH);
        assert_eq!(refresh.min_group_epoch, Some(3 * EPOCH));
    }

    #[test]
    fn rejected_route_requires_a_newer_epoch() {
        let cache = RouteCache::default();
        let (request, response) = old_reply();
        cache.install(&request, &response).unwrap();
        cache.reject(1, GROUP, EPOCH);
        cache.install(&request, &response).unwrap();
        assert!(cache.key(TABLE, b"z").is_none());

        observe_route(&cache, GROUP, 2 * EPOCH, shard(1, b"", b""));
        cache.reject(1, GROUP, EPOCH);
        assert_eq!(cache.key(TABLE, b"z").unwrap().group.epoch, 2 * EPOCH);
    }

    #[test]
    fn merged_range_replaces_old_owners_from_either_source() {
        for (install_old, install_new) in [
            (
                observe_route as fn(&RouteCache, u64, u64, ShardDesc),
                install_route as fn(&RouteCache, u64, u64, ShardDesc),
            ),
            (install_route, observe_route),
        ] {
            let cache = RouteCache::default();
            install_old(&cache, GROUP, EPOCH, shard(1, b"a", b"m"));
            install_old(&cache, GROUP + 1, EPOCH, shard(2, b"m", b"z"));
            install_new(&cache, GROUP + 2, 2 * EPOCH, shard(1, b"a", b"z"));
            assert!(!cache.shards.get_with(&2, |_| true).unwrap_or(false));
            for (id, epoch) in [(GROUP + 1, EPOCH + 1), (GROUP + 3, 2 * EPOCH - 1)] {
                install_route(&cache, id, epoch, shard(2, b"m", b"z"));
            }
            for key in [b"b", b"y"] {
                let route = cache.key(TABLE, key).unwrap();
                assert_eq!((route.shard.id, route.group.id), (1, GROUP + 2));
            }
        }
    }

    #[test]
    fn partial_replacement_prefetches_only_uncovered_parts() {
        let (prefetch, mut jobs) = mpsc::channel(1);
        let cache = RouteCache::with_prefetch(prefetch);
        install_route(&cache, GROUP, EPOCH, shard(1, b"a", b"z"));
        observe_route(&cache, GROUP + 1, 2 * EPOCH, shard(2, b"m", b"p"));
        assert!(cache.key(TABLE, b"b").is_none());
        assert_eq!(cache.key(TABLE, b"n").unwrap().shard.id, 2);

        let query = jobs.try_recv().unwrap();
        let holes = cache.missing(&query, 2);
        let bounds: Vec<_> = holes.iter().map(|r| (r.start.as_slice(), r.end.as_deref())).collect();
        assert_eq!(bounds, vec![(b"a".as_slice(), Some(b"m".as_slice())), (b"p", Some(b"z"))]);

        // A foreground lookup can fill either hole before the job runs.
        install_route(&cache, GROUP, 2 * EPOCH, shard(1, b"a", b"m"));
        assert_eq!(cache.key(TABLE, b"b").unwrap().shard.id, 1);
        assert_eq!(cache.missing(&query, 2), holes[1..]);
        assert!(jobs.try_recv().is_err());
    }

    #[test]
    fn range_replacement_and_prefetch_cross_pages() {
        let (prefetch, mut jobs) = mpsc::channel(2);
        let cache = RouteCache::with_prefetch(prefetch);
        let key = u16::to_be_bytes;
        let shards = (0..400)
            .map(|i| {
                let end = key(2 * i + 2);
                shard(u64::from(i) + 1, &key(2 * i), if i == 399 { &[] } else { &end })
            })
            .collect();
        cache.observe_group(&GroupTopology {
            id: GROUP,
            epoch: EPOCH,
            replicas: vec![REPLICA],
            shards: shards,
            ..Default::default()
        });
        let old_table = cache.tables.get_with(&TABLE, Arc::clone).unwrap();

        observe_route(&cache, GROUP + 1, 2 * EPOCH, shard(401, &key(151), &key(651)));
        let mut uncovered = Vec::new();
        for (start, end) in [(150, 151), (651, 652)] {
            assert!(cache.key(TABLE, &key(start)).is_none());
            let holes = cache.missing(&jobs.try_recv().unwrap(), 1);
            assert_eq!(holes.len(), 1);
            assert_eq!(holes[0].start, key(start));
            assert_eq!(holes[0].end.as_deref(), Some(key(end).as_slice()));
            uncovered.extend(holes);
        }
        assert!(jobs.try_recv().is_err());
        for (k, id) in [(149, 75), (151, 401), (650, 401), (652, 327), (900, 400)] {
            assert_eq!(cache.key(TABLE, &key(k)).unwrap().shard.id, id);
        }
        assert!(cache.get(&Lookup::Shard(76)).is_none());
        assert!(cache.get(&Lookup::Shard(326)).is_none());
        assert_eq!(placement_for(&old_table, &key(650)).unwrap().shard.id, 326);
        let whole = LocateQuery {
            table_id: TABLE,
            target: Some(Target::Range(LocateRange {
                start: key(0).to_vec(),
                ..Default::default()
            })),
            ..Default::default()
        };
        assert_eq!(cache.missing(&whole, 2), uncovered);
    }

    #[test]
    fn delayed_root_reply_cannot_overwrite_replica_split() {
        let cache = RouteCache::default();
        let (request, response) = old_reply();
        cache.install(&request, &response).unwrap();
        let epoch = sekas_api::apply_shard_delta(EPOCH);
        cache.observe_group(&GroupTopology {
            id: GROUP,
            epoch,
            replicas: vec![REPLICA],
            shards: vec![shard(1, b"", b"m"), shard(2, b"m", b"")],
            ..Default::default()
        });
        cache.install(&request, &response).unwrap();
        assert_eq!(cache.key(TABLE, b"a").unwrap().shard.id, 1);
        let right = cache.key(TABLE, b"z").unwrap();
        assert_eq!((right.shard.id, right.group.epoch), (2, epoch));
    }

    #[test]
    fn stale_range_lookup_carries_the_new_epoch_floor() {
        let cache = RouteCache::default();
        let (request, mut response) = old_reply();
        cache.install(&request, &response).unwrap();
        let epoch = sekas_api::apply_shard_delta(EPOCH);
        cache.observe_group(&GroupTopology {
            id: GROUP,
            epoch,
            replicas: vec![REPLICA],
            shards: Default::default(),
            ..Default::default()
        });
        let query = cache.query(&Lookup::Key(TABLE, b"z".to_vec()));
        assert!(
            matches!(query.target, Some(Target::Range(ref r)) if r.focus_key.as_deref() == Some(b"z"))
        );
        assert_eq!(
            query.refresh_after,
            Some(LocateRefresh {
                rejected_shard_id: 1,
                rejected_group: Some(LocateGroupVersion { group_id: GROUP, epoch: EPOCH }),
                min_group_epoch: Some(epoch),
            })
        );
        response.catalog_revision += 1;
        cache.install(&LocateRequest { queries: vec![query] }, &response).unwrap();
        assert!(cache.key(TABLE, b"z").is_none());
    }
}
