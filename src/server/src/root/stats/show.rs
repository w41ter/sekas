// Copyright 2026-present The Sekas Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use sekas_api::server::v1::{
    GroupStats, GroupStatsSample, LeaderReplicationProgress, RaftRole, RangePartition,
    ReplicaState, ShardDesc, ShardStats, ShardTraffic,
};
use sekas_api::{Epoch, GroupMetadata};

const REQUEST_WINDOW: usize = 4;

/// Use the latest available size and traffic estimates for planning and SHOW.
/// Keep older estimates through report expiry, leader changes, splits, merges,
/// and moves so estimates stay available between reports. Use the last complete
/// group total for any metric that cannot be summed from its shards.
/// Leader and migration state require a current report.
#[derive(Default)]
pub(super) struct ShowStats {
    groups: HashMap<u64, GroupSample>,
    shard_metrics: HashMap<u64, ShardMetrics>,
    group_metrics: HashMap<u64, ShowMetrics>,
    merge_quiet: Option<MergeQuiet>,
}

struct MergeQuiet {
    write_qps: f64,
    max_gap: Duration,
}

struct ShardMetrics {
    group_id: u64,
    epoch: u64,
    table_id: u64,
    range: Option<RangePartition>,
    metrics: ShowMetrics,
    // Newest first. Each entry is one measured rate sample for this range.
    window: VecDeque<RequestUnits>,
}

struct ShardUpdate<'a> {
    shard: &'a ShardStats,
    metrics: ShowMetrics,
    // None keeps the current same-range window and applies `measured` in place.
    window: Option<VecDeque<RequestUnits>>,
    measured: Option<RequestUnits>,
    consumed: Vec<u64>,
}

enum RequestSource<'a> {
    Exact(&'a ShardMetrics),
    Split(&'a ShardMetrics),
    Merge(Vec<(&'a u64, &'a ShardMetrics)>),
    Missing,
}

struct GroupSample {
    metadata: GroupStatsSample,
    node_id: u64,
    received_at: Instant,
    traffic: HashMap<u64, ShardSample>,
    quiet_for: HashMap<u64, Duration>,
}

struct ShardSample {
    traffic: ShardTraffic,
    range: Option<RangePartition>,
    quiet_since: Option<Instant>,
}

#[derive(Clone, Copy, Default)]
pub(in crate::root) struct RequestUnits {
    pub read: Option<f64>,
    pub write: Option<f64>,
}

impl RequestUnits {
    pub const ZERO: Self = Self { read: Some(0.), write: Some(0.) };

    pub fn add(self, other: Self) -> Self {
        Self {
            read: self.read.zip(other.read).map(|(a, b)| a + b),
            write: self.write.zip(other.write).map(|(a, b)| a + b),
        }
    }

    pub fn total(self) -> Option<f64> {
        Some(self.read? + self.write?)
    }

    pub fn is_hot(self, config: &crate::BalanceConfig) -> Option<bool> {
        let (read, write) = self.read.zip(self.write)?;
        Some(read >= config.hot_read_units_per_sec || write >= config.hot_write_units_per_sec)
    }

    pub fn get(self, kind: crate::BalanceDimension) -> Option<f64> {
        match kind {
            crate::BalanceDimension::ReadUnits => self.read,
            crate::BalanceDimension::WriteUnits => self.write,
            _ => unreachable!("expected a request dimension"),
        }
    }

    fn scale(self, fraction: f64) -> Self {
        Self {
            read: self.read.map(|rate| rate * fraction),
            write: self.write.map(|rate| rate * fraction),
        }
    }

    fn is_known(self) -> bool {
        self.read.is_some() || self.write.is_some()
    }
}

fn window_mean(window: &VecDeque<RequestUnits>) -> RequestUnits {
    let mut read = (0., 0_u32);
    let mut write = (0., 0_u32);
    for sample in window {
        if let Some(value) = sample.read {
            read.0 += value;
            read.1 += 1;
        }
        if let Some(value) = sample.write {
            write.0 += value;
            write.1 += 1;
        }
    }
    RequestUnits {
        read: (read.1 > 0).then(|| read.0 / f64::from(read.1)),
        write: (write.1 > 0).then(|| write.0 / f64::from(write.1)),
    }
}

fn scale_window(window: &VecDeque<RequestUnits>, fraction: f64) -> VecDeque<RequestUnits> {
    window.iter().map(|units| units.scale(fraction)).collect()
}

fn sum_windows(windows: &[&VecDeque<RequestUnits>]) -> VecDeque<RequestUnits> {
    let len = windows.iter().map(|window| window.len()).max().unwrap_or(0);
    (0..len)
        .map(|index| {
            windows.iter().fold(RequestUnits::ZERO, |total, window| {
                let sample = window.get(index).copied().unwrap_or_else(|| window_mean(window));
                total.add(sample)
            })
        })
        .collect()
}

fn range_contains(outer: &Option<RangePartition>, inner: &Option<RangePartition>) -> bool {
    let (Some(outer), Some(inner)) = (outer, inner) else { return false };
    outer.start <= inner.start
        && (outer.end.is_empty() || (!inner.end.is_empty() && outer.end >= inner.end))
}

fn ranges_equal(left: &Option<RangePartition>, right: &Option<RangePartition>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.start == right.start && left.end == right.end,
        (None, None) => true,
        (None, Some(range)) | (Some(range), None) => {
            range.start.is_empty() && range.end.is_empty()
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::root) struct TrafficRates {
    pub read_qps: f64,
    pub write_qps: f64,
    pub read_bytes_per_sec: f64,
    pub write_bytes_per_sec: f64,
    pub read_units_per_sec: Option<f64>,
    pub write_units_per_sec: Option<f64>,
}

impl Default for TrafficRates {
    fn default() -> Self {
        Self {
            read_qps: 0.,
            write_qps: 0.,
            read_bytes_per_sec: 0.,
            write_bytes_per_sec: 0.,
            read_units_per_sec: Some(0.),
            write_units_per_sec: Some(0.),
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::root) struct ShowMetrics {
    pub num_shards: usize,
    pub bytes: Option<u64>,
    pub rates: Option<TrafficRates>,
}

#[derive(Clone, Default)]
pub(in crate::root) struct ShowSnapshot {
    shards: HashMap<u64, ShowMetrics>,
    group_metrics: HashMap<u64, ShowMetrics>,
    migration_states: HashMap<u64, bool>,
    migration_report_issues: HashMap<u64, String>,
    pub(in crate::root) leaders: HashMap<u64, ReplicaState>,
    pub(in crate::root) replication_progress: HashMap<u64, LeaderReplicationProgress>,
    quiet_for: HashMap<u64, Duration>,
    estimated_shard_requests: HashMap<(u64, u64), RequestUnits>,
}

impl ShowStats {
    pub(super) fn with_merge_quiet_tracking(write_qps: f64, max_gap: Duration) -> Self {
        Self { merge_quiet: Some(MergeQuiet { write_qps, max_gap }), ..Self::default() }
    }

    pub(super) fn update(&mut self, stats: &GroupStats, node_id: u64) -> bool {
        let Some(metadata) = stats.sample.as_ref() else { return false };
        let group = stats.group_id;
        let epoch = metadata.group_epoch;
        let previous = self.groups.get(&group);
        let Ok(interval) = previous.map_or(Ok(None), |old| old.sample_interval(metadata)) else {
            return false;
        };
        let now = Instant::now();
        let mut traffic = HashMap::with_capacity(stats.shard_stats.len());
        let mut quiet_for = HashMap::new();
        let reported_ids: HashSet<u64> =
            stats.shard_stats.iter().map(|shard| shard.shard_id).collect();
        let mut updates = Vec::with_capacity(stats.shard_stats.len());
        for shard in &stats.shard_stats {
            let id = shard.shard_id;
            let old_shard = previous.and_then(|sample| sample.traffic.get(&id));
            let rates = interval.and_then(|interval| {
                TrafficRates::between(old_shard?.traffic, shard.traffic?, interval)
            });
            let same_range = old_shard.is_some_and(|old| ranges_equal(&old.range, &shard.range));
            if let Some(counters) = shard.traffic {
                let quiet_since = self.merge_quiet.as_ref().and_then(|rule| {
                    rule.quiet_since(previous?.received_at, old_shard?, shard, rates?, now)
                });
                if let Some(since) = quiet_since {
                    quiet_for.insert(id, now.duration_since(since));
                }
                traffic.insert(
                    id,
                    ShardSample { traffic: counters, range: shard.range.clone(), quiet_since },
                );
            }
            let metrics = ShowMetrics { num_shards: 1, bytes: Some(shard.shard_size), rates };
            let measured = rates
                .filter(|_| same_range)
                .map(TrafficRates::request_units)
                .filter(|units| units.is_known());
            updates.push(self.prepare_shard_update(
                epoch,
                shard,
                metrics,
                measured,
                &stats.shard_stats,
                &reported_ids,
            ));
        }
        let mut total = ShowMetrics::default();
        let mut consumed = HashSet::new();
        for update in updates {
            let observed = self.apply_shard_update(group, epoch, update, &mut consumed);
            total.add(observed);
        }
        self.shard_metrics.retain(|id, _| !consumed.contains(id));
        self.cache_group_metrics(group, stats.shard_count, total);
        self.groups.insert(
            group,
            GroupSample { metadata: metadata.clone(), node_id, received_at: now, traffic, quiet_for },
        );
        true
    }

    fn prepare_shard_update<'a>(
        &self,
        epoch: u64,
        shard: &'a ShardStats,
        metrics: ShowMetrics,
        measured: Option<RequestUnits>,
        reported: &[ShardStats],
        reported_ids: &HashSet<u64>,
    ) -> ShardUpdate<'a> {
        let id = shard.shard_id;
        if self.shard_metrics.get(&id).is_some_and(|old| epoch < old.epoch) {
            return ShardUpdate {
                shard,
                metrics,
                window: None,
                measured: None,
                consumed: Vec::new(),
            };
        }
        let (window, consumed) = match self.request_source(id, shard.table_id, &shard.range) {
            RequestSource::Exact(_) => (None, Vec::new()),
            RequestSource::Split(parent) => {
                let fraction = self.split_fraction(parent, shard, reported);
                (Some(scale_window(&parent.window, fraction)), Vec::new())
            }
            RequestSource::Merge(merged) => {
                let windows: Vec<_> =
                    merged.iter().map(|(_, metrics)| &metrics.window).collect();
                let consumed = merged
                    .iter()
                    .map(|entry| *entry.0)
                    .filter(|old_id| *old_id != id && !reported_ids.contains(old_id))
                    .collect();
                (Some(sum_windows(&windows)), consumed)
            }
            RequestSource::Missing => (Some(VecDeque::new()), Vec::new()),
        };
        ShardUpdate { shard, metrics, window, measured, consumed }
    }

    fn request_source<'a>(
        &'a self,
        id: u64,
        table_id: u64,
        range: &Option<RangePartition>,
    ) -> RequestSource<'a> {
        let same_table = |metrics: &ShardMetrics| metrics.table_id == table_id;
        if let Some(current) = self.shard_metrics.get(&id)
            && same_table(current)
            && ranges_equal(&current.range, range)
        {
            return RequestSource::Exact(current);
        }
        if let Some((_, parent)) = self
            .shard_metrics
            .iter()
            .filter(|(_, metrics)| {
                same_table(metrics)
                    && !ranges_equal(&metrics.range, range)
                    && range_contains(&metrics.range, range)
            })
            .min_by_key(|entry| *entry.0)
        {
            return RequestSource::Split(parent);
        }
        let merged: Vec<(&u64, &ShardMetrics)> = self
            .shard_metrics
            .iter()
            .filter(|(_, metrics)| {
                same_table(metrics)
                    && !ranges_equal(&metrics.range, range)
                    && range_contains(range, &metrics.range)
            })
            .collect();
        if !merged.is_empty() {
            return RequestSource::Merge(merged);
        }
        RequestSource::Missing
    }

    fn split_fraction(
        &self,
        parent: &ShardMetrics,
        shard: &ShardStats,
        reported: &[ShardStats],
    ) -> f64 {
        let (count, total) = reported
            .iter()
            .filter(|candidate| {
                candidate.table_id == shard.table_id
                    && !ranges_equal(&candidate.range, &parent.range)
                    && range_contains(&parent.range, &candidate.range)
            })
            .fold((0usize, 0u64), |(count, total), candidate| {
                (count + 1, total.saturating_add(candidate.shard_size))
            });
        if total > 0 {
            return shard.shard_size as f64 / total as f64;
        }
        let count = count.max(1);
        (1. / count as f64).min(1.)
    }

    fn apply_shard_update(
        &mut self,
        group: u64,
        epoch: u64,
        update: ShardUpdate<'_>,
        consumed: &mut HashSet<u64>,
    ) -> ShowMetrics {
        let mut observed = update.metrics;
        let shard = update.shard;
        match self.shard_metrics.get_mut(&shard.shard_id) {
            Some(current) => {
                observed.fill_missing(current.metrics);
                if epoch >= current.epoch {
                    current.group_id = group;
                    current.epoch = epoch;
                    current.table_id = shard.table_id;
                    current.range = shard.range.clone();
                    current.metrics = observed;
                    if let Some(window) = update.window {
                        current.window = window;
                    }
                    if let Some(sample) = update.measured {
                        current.window.push_front(sample);
                        current.window.truncate(REQUEST_WINDOW);
                    }
                } else {
                    current.metrics.fill_missing(observed);
                }
            }
            None => {
                let mut window = update.window.unwrap_or_default();
                if let Some(sample) = update.measured {
                    window.push_front(sample);
                    window.truncate(REQUEST_WINDOW);
                }
                self.shard_metrics.insert(
                    shard.shard_id,
                    ShardMetrics {
                        group_id: group,
                        epoch,
                        table_id: shard.table_id,
                        range: shard.range.clone(),
                        metrics: observed,
                        window,
                    },
                );
            }
        }
        consumed.extend(update.consumed);
        observed
    }

    fn cache_group_metrics(&mut self, group: u64, shard_count: u64, mut total: ShowMetrics) {
        // Keep the last complete total as a fallback when some shards lack estimates.
        if shard_count == 0 {
            self.group_metrics.remove(&group);
        } else if total.num_shards as u64 == shard_count {
            if let Some(&cached) = self.group_metrics.get(&group) {
                total.fill_missing(cached);
            }
            self.group_metrics.insert(group, total);
        }
    }

    pub(super) fn snapshot(&self, groups: &[GroupMetadata], max_age: Duration) -> ShowSnapshot {
        let now = Instant::now();
        let mut snapshot = ShowSnapshot::default();
        for group in groups {
            self.copy_cached_samples(&mut snapshot, group, groups);
            match self.current_leader_report(group, now, max_age) {
                Ok(report) => snapshot.record_leader_report(group, report),
                Err(reason) => {
                    snapshot.migration_report_issues.insert(group.desc.id, reason);
                }
            }
        }
        snapshot
    }

    fn copy_cached_samples(
        &self,
        snapshot: &mut ShowSnapshot,
        group: &GroupMetadata,
        groups: &[GroupMetadata],
    ) {
        for shard in group.shards.values() {
            if let Some(sample) = self.shard_metrics.get(&shard.id) {
                snapshot.shards.insert(shard.id, sample.metrics);
            }
            if let Some(units) = self.estimate_for(shard, groups) {
                snapshot.estimated_shard_requests.insert((group.desc.id, shard.id), units);
            }
        }
        if let Some(&metrics) = self.group_metrics.get(&group.desc.id) {
            snapshot.group_metrics.insert(group.desc.id, metrics);
        }
    }

    fn estimate_for(&self, shard: &ShardDesc, groups: &[GroupMetadata]) -> Option<RequestUnits> {
        let units = match self.request_source(shard.id, shard.table_id, &shard.range) {
            RequestSource::Exact(metrics) => window_mean(&metrics.window),
            RequestSource::Split(parent) => {
                let fraction = self.catalog_split_fraction(parent, shard, groups);
                window_mean(&parent.window).scale(fraction)
            }
            RequestSource::Merge(merged) => {
                let windows: Vec<_> =
                    merged.iter().map(|(_, metrics)| &metrics.window).collect();
                window_mean(&sum_windows(&windows))
            }
            RequestSource::Missing => return None,
        };
        units.is_known().then_some(units)
    }

    fn catalog_split_fraction(
        &self,
        parent: &ShardMetrics,
        shard: &ShardDesc,
        groups: &[GroupMetadata],
    ) -> f64 {
        let known_bytes = |child: &ShardDesc| -> Option<u64> {
            self.shard_metrics
                .get(&child.id)
                .filter(|metrics| {
                    metrics.table_id == child.table_id && ranges_equal(&metrics.range, &child.range)
                })
                .and_then(|metrics| metrics.metrics.bytes)
        };
        let own = known_bytes(shard);
        let mut count = 0usize;
        let mut total = 0u64;
        let mut all_known = true;
        for child in groups.iter().flat_map(|group| group.shards.values()) {
            if child.table_id != shard.table_id
                || ranges_equal(&child.range, &parent.range)
                || !range_contains(&parent.range, &child.range)
            {
                continue;
            }
            count += 1;
            match known_bytes(child) {
                Some(bytes) if all_known => total = total.saturating_add(bytes),
                Some(_) => {}
                None => all_known = false,
            }
        }
        if all_known
            && total > 0
            && let Some(own) = own
        {
            return (own as f64 / total as f64).min(1.);
        }
        if let Some(own) = own
            && let Some(whole) = parent.metrics.bytes.filter(|&bytes| bytes > 0)
        {
            return (own as f64 / whole as f64).min(1.);
        }
        let count = count.max(1);
        (1. / count as f64).min(1.)
    }

    fn current_leader_report(
        &self,
        group: &GroupMetadata,
        now: Instant,
        max_age: Duration,
    ) -> Result<&GroupSample, String> {
        let report =
            self.groups.get(&group.desc.id).ok_or_else(|| "no leader stats received".to_owned())?;
        let age = now.duration_since(report.received_at);
        if age > max_age {
            return Err(format!("leader stats expired ({}s old)", age.as_secs()));
        }
        // A shard-only epoch change leaves the reporter's membership intact.
        let reported_config = Epoch(report.metadata.group_epoch).config_epoch();
        let current_config = Epoch(group.desc.epoch).config_epoch();
        if reported_config != current_config {
            return Err(format!(
                "reported configuration {reported_config}, current configuration {current_config}"
            ));
        }
        if !group.desc.replicas.iter().any(|replica| {
            replica.id == report.metadata.replica_id && replica.node_id == report.node_id
        }) {
            return Err("reporting replica is outside the current configuration".to_owned());
        }
        Ok(report)
    }

    pub(super) fn retain(&mut self, groups: &[GroupMetadata], moving_shards: &HashSet<u64>) {
        let group_epochs: HashMap<_, _> =
            groups.iter().map(|group| (group.desc.id, group.desc.epoch)).collect();
        let shards_alive: HashSet<_> =
            groups.iter().flat_map(|group| group.shards.values().map(|shard| shard.id)).collect();
        let alive_shards: Vec<_> = groups.iter().flat_map(|group| group.shards.values()).collect();
        self.groups.retain(|group, _| group_epochs.contains_key(group));
        self.group_metrics.retain(|group, _| group_epochs.contains_key(group));
        self.shard_metrics.retain(|shard, sample| {
            // A report can include a new shard before the catalog sees the split.
            shards_alive.contains(shard)
                || moving_shards.contains(shard)
                || group_epochs.get(&sample.group_id).is_some_and(|epoch| *epoch < sample.epoch)
                || alive_shards.iter().any(|alive| {
                    alive.table_id == sample.table_id
                        && (range_contains(&alive.range, &sample.range)
                            || range_contains(&sample.range, &alive.range))
                })
        });
    }

    pub(super) fn clear(&mut self) {
        self.groups.clear();
        self.shard_metrics.clear();
        self.group_metrics.clear();
    }
}

impl MergeQuiet {
    fn quiet_since(
        &self,
        previous_report_at: Instant,
        previous: &ShardSample,
        shard: &ShardStats,
        rates: TrafficRates,
        now: Instant,
    ) -> Option<Instant> {
        // A quiet period requires contiguous samples for the same key range.
        (rates.write_qps < self.write_qps
            && now.duration_since(previous_report_at) <= self.max_gap
            && shard.range.is_some()
            && previous.range == shard.range)
            .then(|| previous.quiet_since.unwrap_or(previous_report_at))
    }
}

impl GroupSample {
    /// Reject out-of-order reports. An accepted report can start a new
    /// baseline.
    fn sample_interval(&self, new: &GroupStatsSample) -> Result<Option<Duration>, ()> {
        let old = &self.metadata;
        if new.term < old.term || new.group_epoch < old.group_epoch {
            return Err(());
        }
        if new.term != old.term || new.replica_id != old.replica_id {
            return Ok(None);
        }
        match new.elapsed_nanos.checked_sub(old.elapsed_nanos) {
            Some(nanos) if nanos > 0 => Ok(Some(Duration::from_nanos(nanos))),
            // A new epoch can start a baseline with reset counters.
            _ if new.group_epoch > old.group_epoch => Ok(None),
            _ => Err(()),
        }
    }
}

impl TrafficRates {
    pub(in crate::root) fn request_units(self) -> RequestUnits {
        RequestUnits { read: self.read_units_per_sec, write: self.write_units_per_sec }
    }

    fn between(old: ShardTraffic, new: ShardTraffic, interval: Duration) -> Option<Self> {
        let seconds = interval.as_secs_f64();
        let units_per_sec =
            |old: Option<u64>, new: Option<u64>| Some(new?.checked_sub(old?)? as f64 / seconds);
        Some(Self {
            read_qps: new.reads.checked_sub(old.reads)? as f64 / seconds,
            write_qps: new.writes.checked_sub(old.writes)? as f64 / seconds,
            read_bytes_per_sec: new.read_bytes.checked_sub(old.read_bytes)? as f64 / seconds,
            write_bytes_per_sec: new.write_bytes.checked_sub(old.write_bytes)? as f64 / seconds,
            read_units_per_sec: units_per_sec(old.read_units, new.read_units),
            write_units_per_sec: units_per_sec(old.write_units, new.write_units),
        })
    }

    pub(in crate::root) fn add(self, other: Self) -> Self {
        Self {
            read_qps: self.read_qps + other.read_qps,
            write_qps: self.write_qps + other.write_qps,
            read_bytes_per_sec: self.read_bytes_per_sec + other.read_bytes_per_sec,
            write_bytes_per_sec: self.write_bytes_per_sec + other.write_bytes_per_sec,
            read_units_per_sec: self
                .read_units_per_sec
                .zip(other.read_units_per_sec)
                .map(|(a, b)| a + b),
            write_units_per_sec: self
                .write_units_per_sec
                .zip(other.write_units_per_sec)
                .map(|(a, b)| a + b),
        }
    }
}

impl Default for ShowMetrics {
    fn default() -> Self {
        Self { num_shards: 0, bytes: Some(0), rates: Some(TrafficRates::default()) }
    }
}

impl ShowMetrics {
    fn fill_missing(&mut self, cached: Self) {
        self.bytes = self.bytes.or(cached.bytes);
        match (&mut self.rates, cached.rates) {
            (Some(current), Some(last)) => {
                current.read_units_per_sec = current.read_units_per_sec.or(last.read_units_per_sec);
                current.write_units_per_sec =
                    current.write_units_per_sec.or(last.write_units_per_sec);
            }
            (None, last) => self.rates = last,
            _ => {}
        }
    }

    pub(in crate::root) fn unavailable(num_shards: usize) -> Self {
        Self { num_shards, bytes: None, rates: None }
    }

    pub(in crate::root) fn add(&mut self, other: Self) {
        self.num_shards += other.num_shards;
        self.bytes = self.bytes.zip(other.bytes).map(|(a, b)| a.saturating_add(b));
        self.rates = self.rates.zip(other.rates).map(|(a, b)| a.add(b));
    }
}

impl ShowSnapshot {
    fn record_leader_report(&mut self, group: &GroupMetadata, report: &GroupSample) {
        self.leaders.insert(
            group.desc.id,
            ReplicaState {
                group_id: group.desc.id,
                replica_id: report.metadata.replica_id,
                node_id: report.node_id,
                term: report.metadata.term,
                role: RaftRole::Leader as i32,
                ..Default::default()
            },
        );
        self.migration_states.insert(group.desc.id, report.metadata.shard_migration.is_some());
        if let Some(progress) = &report.metadata.replication_progress {
            self.replication_progress.insert(group.desc.id, progress.clone());
        }
        for (&shard, &quiet) in &report.quiet_for {
            self.quiet_for.insert(shard, quiet);
        }
    }

    pub(in crate::root) fn shard_request_units(&self, group: u64, shard: u64) -> RequestUnits {
        self.estimated_shard_requests.get(&(group, shard)).copied().unwrap_or_default()
    }

    pub(in crate::root) fn shard_is_quiet(&self, group: u64, shard: u64, period: Duration) -> bool {
        self.leader(group).is_some()
            && self.quiet_for.get(&shard).is_some_and(|&observed| observed >= period)
    }

    pub(in crate::root) fn group_request_units(&self, group: &GroupMetadata) -> RequestUnits {
        group.shards.values().fold(RequestUnits::ZERO, |total, shard| {
            total.add(self.shard_request_units(group.desc.id, shard.id))
        })
    }

    /// Carry the last measured load with a shard in a hypothetical placement.
    pub(in crate::root) fn project_shard_move(
        &mut self,
        shard: u64,
        from: &GroupMetadata,
        to: &GroupMetadata,
    ) {
        let units = self.shard_request_units(from.desc.id, shard);
        self.estimated_shard_requests.remove(&(from.desc.id, shard));
        self.estimated_shard_requests.insert((to.desc.id, shard), units);
        for (group, incoming) in [(from, false), (to, true)] {
            let mut metrics = self.group(group);
            metrics.bytes = metrics.bytes.zip(self.shard(shard).bytes).map(|(total, bytes)| {
                if incoming { total.saturating_add(bytes) } else { total.saturating_sub(bytes) }
            });
            metrics.rates = None;
            self.group_metrics.insert(group.desc.id, metrics);
        }
    }

    pub(in crate::root) fn project_shard_split(
        &mut self,
        group: u64,
        shard: u64,
        piece: u64,
        piece_bytes: u64,
    ) {
        let whole = self.shard(shard).bytes.unwrap();
        let units = self.shard_request_units(group, shard);
        self.estimated_shard_requests.remove(&(group, shard));
        // The actual split key and per-piece load are observed after execution.
        // For admission, use the same proportional estimate as shard placement.
        for (id, bytes) in [(shard, whole - piece_bytes), (piece, piece_bytes)] {
            let fraction = bytes as f64 / whole as f64;
            self.shards.insert(id, ShowMetrics { num_shards: 1, bytes: Some(bytes), rates: None });
            self.estimated_shard_requests.insert((group, id), units.scale(fraction));
        }
    }

    pub(in crate::root) fn migration_report_issue(&self, group: u64) -> Option<&str> {
        self.migration_report_issues.get(&group).map(String::as_str)
    }

    pub(in crate::root) fn migration_idle(&self, group_id: u64) -> bool {
        self.migration_states.get(&group_id) == Some(&false)
    }

    pub(in crate::root) fn leader(&self, group_id: u64) -> Option<ReplicaState> {
        self.leaders.get(&group_id).copied()
    }

    pub(in crate::root) fn shard(&self, shard_id: u64) -> ShowMetrics {
        self.shards.get(&shard_id).copied().unwrap_or(ShowMetrics::unavailable(1))
    }

    pub(in crate::root) fn group(&self, group: &GroupMetadata) -> ShowMetrics {
        let mut result = ShowMetrics::default();
        for shard in group.shards.values() {
            result.add(self.shard(shard.id));
        }
        if let Some(&cached) = self.group_metrics.get(&group.desc.id) {
            result.fill_missing(cached);
        }
        result
    }

    pub(in crate::root) fn tables(&self, groups: &[GroupMetadata]) -> HashMap<u64, ShowMetrics> {
        // Both groups can list the same shard during a move.
        let mut seen = HashSet::new();
        let mut tables = HashMap::<u64, ShowMetrics>::new();
        for group in groups {
            for shard in group.shards.values() {
                if seen.insert(shard.id) {
                    tables.entry(shard.table_id).or_default().add(self.shard(shard.id));
                }
            }
        }
        tables
    }
}

#[cfg(test)]
mod tests {
    use sekas_api::server::v1::{GroupDesc, ReplicaDesc, ShardDesc, ShardStats};

    use super::*;

    #[test]
    fn merge_requires_observed_quiet_ranges_without_gaps_or_writes() {
        let mut shard = ShardDesc::with_range(1, 2, b"a".to_vec(), b"z".to_vec());
        let group = |shard: &ShardDesc| {
            GroupMetadata::new(
                GroupDesc {
                    id: 1,
                    epoch: 1,
                    replicas: vec![ReplicaDesc { id: 1, node_id: 1, ..Default::default() }],
                    ..Default::default()
                },
                vec![shard.clone()],
            )
        };
        let sample = |shard: &ShardDesc, term, seconds: u64, writes| GroupStats {
            group_id: 1,
            shard_count: 1,
            sample: Some(GroupStatsSample {
                group_epoch: 1,
                replica_id: 1,
                term,
                elapsed_nanos: 1_000_000_000 * seconds,
                ..Default::default()
            }),
            shard_stats: vec![ShardStats {
                shard_id: shard.id,
                table_id: shard.table_id,
                range: shard.range.clone(),
                traffic: Some(ShardTraffic { writes, ..Default::default() }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let age = Duration::from_secs(30);
        let quiet = Duration::from_secs(20);
        let mut stats = ShowStats::with_merge_quiet_tracking(10., age);
        stats.update(&sample(&shard, 1, 1, 0), 1);
        stats.groups.get_mut(&1).unwrap().received_at -= quiet;
        assert!(!stats.snapshot(&[group(&shard)], age).shard_is_quiet(1, 1, quiet));
        stats.update(&sample(&shard, 1, 21, 5), 1);
        assert!(stats.snapshot(&[group(&shard)], age).shard_is_quiet(1, 1, quiet));
        stats.update(&sample(&shard, 1, 22, 15), 1);
        assert!(!stats.snapshot(&[group(&shard)], age).shard_is_quiet(1, 1, Duration::ZERO));

        stats.groups.get_mut(&1).unwrap().received_at -= age + Duration::from_secs(1);
        stats.update(&sample(&shard, 1, 53, 15), 1);
        assert!(!stats.snapshot(&[group(&shard)], age).shard_is_quiet(1, 1, Duration::ZERO));

        stats.update(&sample(&shard, 2, 54, 15), 1);
        assert!(!stats.snapshot(&[group(&shard)], age).shard_is_quiet(1, 1, Duration::ZERO));
        shard.range.as_mut().unwrap().end = b"m".to_vec();
        stats.update(&sample(&shard, 2, 55, 15), 1);
        assert!(!stats.snapshot(&[group(&shard)], age).shard_is_quiet(1, 1, Duration::ZERO));
    }

    #[test]
    fn samples_follow_shard_ownership_and_leader_term() {
        let shard = ShardDesc::whole(1, 2);
        let group = |id, epoch| {
            GroupMetadata::new(
                GroupDesc {
                    id,
                    epoch,
                    replicas: vec![ReplicaDesc { id, node_id: id, ..Default::default() }],
                    ..Default::default()
                },
                vec![shard.clone()],
            )
        };
        let groups = [group(1, 1), group(2, 2)];
        let sample = |id, epoch, term, sec, reads| GroupStats {
            group_id: id,
            shard_count: 1,
            sample: Some(GroupStatsSample {
                group_epoch: epoch,
                replica_id: id,
                term,
                elapsed_nanos: Duration::from_secs(sec).as_nanos() as u64,
                ..Default::default()
            }),
            shard_stats: vec![ShardStats {
                shard_id: shard.id,
                table_id: shard.table_id,
                shard_size: 1024 * id,
                traffic: Some(ShardTraffic {
                    reads,
                    read_bytes: 20 * reads,
                    read_units: Some(reads),
                    ..Default::default()
                }),
                range: shard.range.clone(),
            }],
            ..Default::default()
        };
        let table = |stats: &ShowStats| {
            stats.snapshot(&groups, Duration::from_secs(5)).tables(&groups)[&shard.table_id]
        };
        let mut stats = ShowStats::default();
        stats.update(&sample(1, 1, 1, 1, 10), 1);
        assert_eq!(table(&stats).num_shards, 1);
        assert_eq!(table(&stats).bytes, Some(1024));

        stats.update(&sample(2, 2, 1, 1, 10), 2);
        assert_eq!(table(&stats).bytes, Some(2048));
        assert!(table(&stats).rates.is_none());
        stats.update(&sample(2, 2, 1, 3, 11), 2);
        let rates = table(&stats).rates.unwrap();
        assert_eq!(rates.read_qps, 0.5);
        assert_eq!(rates.read_bytes_per_sec, 10.);
        stats.update(&sample(1, 1, 1, 4, 100), 1);
        assert_eq!(table(&stats).bytes, Some(2048));
        assert_eq!(table(&stats).rates.unwrap().read_qps, 0.5);
        // The old owner's trailing report cannot replace the new owner's estimate.
        stats.groups.get_mut(&2).unwrap().received_at -= Duration::from_secs(6);
        let age = Duration::from_secs(5);
        assert_eq!(
            stats.snapshot(&groups, age).shard_request_units(2, shard.id).read,
            Some(0.5)
        );

        stats.update(&sample(2, 2, 2, 4, 11), 2);
        assert!(!stats.update(&sample(2, 2, 1, 5, 100), 2));
        assert_eq!(table(&stats).rates.unwrap().read_qps, 0.5);
        stats.update(&sample(2, 2, 2, 6, 11), 2);
        assert_eq!(table(&stats).rates.unwrap().read_qps, 0.);

        stats.groups.get_mut(&2).unwrap().received_at -= Duration::from_secs(6);
        let mut without_shard = groups.clone();
        for group in &mut without_shard {
            group.shards.clear();
        }
        stats.retain(&without_shard, &HashSet::from([shard.id]));
        let snapshot = stats.snapshot(&groups, age);
        assert!(snapshot.leader(2).is_none());
        assert!(!snapshot.migration_idle(2));
        assert_eq!(snapshot.group_request_units(&groups[1]).read, Some(0.25));
        assert_eq!(snapshot.shard_request_units(2, shard.id).read, Some(0.25));
        let metrics = snapshot.tables(&groups)[&shard.table_id];
        assert_eq!(metrics.bytes, Some(2048));
        assert_eq!(metrics.rates.unwrap().read_qps, 0.);
    }

    #[test]
    fn shard_estimates_and_rate_baselines_survive_a_split() {
        let mut group = GroupMetadata::new(
            GroupDesc {
                id: 1,
                epoch: 1,
                replicas: vec![ReplicaDesc { id: 1, node_id: 1, ..Default::default() }],
                ..Default::default()
            },
            vec![
                ShardDesc::with_range(1, 2, vec![], b"m".to_vec()),
                ShardDesc::with_range(2, 2, b"m".to_vec(), vec![]),
            ],
        );
        let sample = |group: &GroupMetadata, second: u64, reads: u64| GroupStats {
            group_id: group.desc.id,
            shard_count: group.shards.len() as u64,
            sample: Some(GroupStatsSample {
                group_epoch: group.desc.epoch,
                replica_id: 1,
                term: 1,
                elapsed_nanos: second * 1_000_000_000,
                ..Default::default()
            }),
            shard_stats: group
                .shards
                .values()
                .map(|shard| ShardStats {
                    shard_id: shard.id,
                    table_id: shard.table_id,
                    shard_size: 1024,
                    traffic: Some(ShardTraffic {
                        reads,
                        read_bytes: reads * 20,
                        read_units: Some(reads),
                        ..Default::default()
                    }),
                    range: shard.range.clone(),
                })
                .collect(),
            ..Default::default()
        };
        let age = Duration::from_secs(30);
        let mut stats = ShowStats::default();
        stats.update(&sample(&group, 1, 10), 1);
        stats.update(&sample(&group, 2, 12), 1);

        let before_split = group.clone();
        let snapshot = stats.snapshot(std::slice::from_ref(&before_split), age);
        assert_eq!(snapshot.shard_request_units(group.desc.id, 1).read, Some(2.));
        group.desc.epoch = Epoch(group.desc.epoch).apply_shard_delta().0;
        group.shards.get_mut(&2).unwrap().range.as_mut().unwrap().end = b"t".to_vec();
        group.insert_shard(ShardDesc::with_range(3, 2, b"t".to_vec(), vec![]));
        let before = stats.snapshot(std::slice::from_ref(&group), age);
        assert!(before.migration_idle(group.desc.id));
        assert_eq!(before.shard_request_units(group.desc.id, 1).read, Some(2.));
        assert_eq!(before.shard_request_units(group.desc.id, 1).read, Some(2.));
        assert_eq!(before.shard_request_units(group.desc.id, 2).read, Some(1.));
        assert_eq!(before.shard_request_units(group.desc.id, 3).read, Some(1.));
        assert_eq!(before.shard(2).bytes, Some(1024));
        assert_eq!(before.shard(2).rates.unwrap().read_qps, 2.);
        assert!(before.shard(3).bytes.is_none());
        let group_before = before.group(&group);
        assert_eq!(group_before.num_shards, 3);
        assert_eq!(group_before.bytes, Some(2048));
        assert_eq!(group_before.rates.unwrap().read_qps, 4.);

        let mut split = sample(&group, 3, 18);
        for shard in split.shard_stats.iter_mut().filter(|shard| matches!(shard.shard_id, 2 | 3)) {
            shard.shard_size = 512;
        }
        stats.update(&split, 1);
        stats.retain(&[before_split], &HashSet::new());
        let after = stats.snapshot(std::slice::from_ref(&group), age);
        assert_eq!(after.shard(1).rates.unwrap().read_qps, 6.);
        assert_eq!(after.shard(2).bytes, Some(512));
        assert_eq!(after.shard(2).rates.unwrap().read_qps, 6.);
        assert_eq!(after.shard(3).bytes, Some(512));
        assert!(after.shard(3).rates.is_none());
        assert_eq!(after.group(&group).bytes, Some(2048));
        assert_eq!(after.group(&group).rates.unwrap().read_qps, 4.);

        stats.update(&sample(&group, 4, 21), 1);
        group.desc.epoch = Epoch(group.desc.epoch).apply_config_delta().0;
        let snapshot = stats.snapshot(std::slice::from_ref(&group), age);
        assert!(!snapshot.migration_idle(group.desc.id));
        assert_eq!(snapshot.group(&group).rates.unwrap().read_qps, 9.);
    }
}
