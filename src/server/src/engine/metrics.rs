// Copyright 2026 The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

use std::cell::Cell;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use prometheus::core::Collector;
use prometheus::proto::MetricFamily;
use prometheus::{
    Counter, Histogram, IntCounterVec, IntGauge, Opts, exponential_buckets, register_histogram,
};
use rocksdb::properties;
use rocksdb::statistics::Ticker;

use super::RawDb;

pub(super) static WRITE_DURATION: LazyLock<Histogram> = LazyLock::new(|| {
    register_histogram!(
        "rocksdb_write_batch_duration_seconds",
        "Time in RocksDB WriteBatch calls",
        exponential_buckets(0.000001, 2., 27).unwrap()
    )
    .unwrap()
});
static POINT_READ_DURATION: LazyLock<Histogram> = LazyLock::new(|| {
    register_histogram!(
        "rocksdb_point_read_duration_seconds",
        "Sampled active RocksDB iterator time per point snapshot",
        exponential_buckets(0.000001, 2., 27).unwrap()
    )
    .unwrap()
});
static SCAN_DURATION: LazyLock<Histogram> = LazyLock::new(|| {
    register_histogram!(
        "rocksdb_scan_duration_seconds",
        "Sampled active RocksDB iterator time per range snapshot",
        exponential_buckets(0.000001, 2., 27).unwrap()
    )
    .unwrap()
});

thread_local! {
    static POINT_READS: Cell<u32> = const { Cell::new(0) };
    static SCANS: Cell<u32> = const { Cell::new(0) };
}

pub(super) struct SnapshotRead {
    histogram: &'static Histogram,
    elapsed: Duration,
}

impl SnapshotRead {
    pub(super) fn sample(point: bool) -> Option<Self> {
        let counter = if point { &POINT_READS } else { &SCANS };
        let sampled = counter.with(|counter| {
            let previous = counter.get();
            counter.set(previous.wrapping_add(1));
            previous % 16 == 0
        });
        sampled.then(|| Self {
            histogram: if point { &POINT_READ_DURATION } else { &SCAN_DURATION },
            elapsed: Duration::ZERO,
        })
    }

    pub(super) fn measure<T>(sample: &mut Option<Self>, read: impl FnOnce() -> T) -> T {
        let Some(sample) = sample else { return read() };
        let start = Instant::now();
        let result = read();
        sample.elapsed += start.elapsed();
        result
    }
}

impl Drop for SnapshotRead {
    fn drop(&mut self) {
        self.histogram.observe(self.elapsed.as_secs_f64());
    }
}

impl RawDb {
    pub(super) fn collect_metrics(&self) -> Vec<MetricFamily> {
        let mut families = Vec::new();
        for (name, help, property) in [
            (
                "rocksdb_block_cache_usage_bytes",
                "Bytes used by the shared block cache",
                properties::BLOCK_CACHE_USAGE,
            ),
            (
                "rocksdb_block_cache_capacity_bytes",
                "Capacity of the shared block cache",
                properties::BLOCK_CACHE_CAPACITY,
            ),
            (
                "rocksdb_delayed_write_rate_bytes_per_second",
                "Current RocksDB delayed write rate",
                properties::ACTUAL_DELAYED_WRITE_RATE,
            ),
            (
                "rocksdb_write_stopped",
                "Whether RocksDB has stopped writes",
                properties::IS_WRITE_STOPPED,
            ),
        ] {
            if let Ok(Some(value)) = self.db.property_int_value(property) {
                collect_gauge(&mut families, name, help, value);
            }
        }

        let level_zero = properties::num_files_at_level(0);
        let mut pending = None;
        let mut l0_files = None;
        for name in self.db.cf_names() {
            let Some(cf) = self.db.cf_handle(&name) else { continue };
            if let Ok(Some(bytes)) =
                self.db.property_int_value_cf(&cf, properties::ESTIMATE_PENDING_COMPACTION_BYTES)
            {
                *pending.get_or_insert(0) += bytes;
            }
            if let Ok(Some(files)) = self.db.property_int_value_cf(&cf, &level_zero) {
                *l0_files.get_or_insert(0) += files;
            }
        }
        if let Some(pending) = pending {
            collect_gauge(
                &mut families,
                "rocksdb_pending_compaction_bytes",
                "Estimated bytes pending compaction across open column families",
                pending,
            );
        }
        if let Some(l0_files) = l0_files {
            collect_gauge(
                &mut families,
                "rocksdb_level_zero_files",
                "Level-zero files across open column families",
                l0_files,
            );
        }

        let cache = IntCounterVec::new(
            Opts::new("rocksdb_block_cache_accesses_total", "Block cache lookups"),
            &["result"],
        )
        .unwrap();
        for (result, ticker) in [("hit", Ticker::BlockCacheHit), ("miss", Ticker::BlockCacheMiss)] {
            cache.with_label_values(&[result]).inc_by(self.options.get_ticker_count(ticker));
        }
        families.extend(cache.collect());

        let bytes = IntCounterVec::new(
            Opts::new("rocksdb_operation_bytes_total", "Bytes attributed to RocksDB operations"),
            &["operation"],
        )
        .unwrap();
        for (operation, ticker) in [
            ("get", Ticker::BytesRead),
            ("iterate", Ticker::IterBytesRead),
            ("write", Ticker::BytesWritten),
            ("flush", Ticker::FlushWriteBytes),
            ("compaction_read", Ticker::CompactReadBytes),
            ("compaction_write", Ticker::CompactWriteBytes),
        ] {
            bytes.with_label_values(&[operation]).inc_by(self.options.get_ticker_count(ticker));
        }
        families.extend(bytes.collect());

        let stall = Counter::new(
            "rocksdb_write_stall_seconds_total",
            "Cumulative time spent stalling RocksDB writes",
        )
        .unwrap();
        stall.inc_by(self.options.get_ticker_count(Ticker::StallMicros) as f64 / 1_000_000.);
        families.extend(stall.collect());
        families
    }
}

fn collect_gauge(families: &mut Vec<MetricFamily>, name: &str, help: &str, value: u64) {
    let gauge = IntGauge::new(name, help).unwrap();
    gauge.set(value as i64);
    families.extend(gauge.collect());
}
