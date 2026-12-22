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

use std::sync::LazyLock;

use prometheus::{
    Histogram, HistogramVec, IntGauge, IntGaugeVec, exponential_buckets, register_histogram_vec,
    register_int_gauge_vec,
};

use super::{Queue, ReadKind};

pub(super) struct ReadMetrics {
    pub busy: IntGauge,
    pub queued: [IntGauge; 2],
    pub queue: Histogram,
    pub read: Histogram,
    pub finish: Histogram,
    pub total: Histogram,
}

static READ_METRICS: LazyLock<[ReadMetrics; ReadKind::COUNT]> = LazyLock::new(|| {
    let busy: IntGaugeVec = register_int_gauge_vec!(
        "replica_read_io_workers_busy",
        "Read I/O workers currently executing tasks",
        &["type"],
    )
    .unwrap();
    let queued: IntGaugeVec = register_int_gauge_vec!(
        "replica_read_io_tasks_queued",
        "Read I/O tasks waiting for a worker",
        &["type", "queue"],
    )
    .unwrap();
    let duration: HistogramVec = register_histogram_vec!(
        "replica_read_io_duration_seconds",
        "Read I/O task time spent waiting, executing, and delivering the result",
        &["type", "phase"],
        exponential_buckets(0.000001, 2.0, 27).unwrap(),
    )
    .unwrap();

    ReadKind::ALL.map(|kind| {
        let label = kind.label();
        ReadMetrics {
            busy: busy.with_label_values(&[label]),
            queued: Queue::ALL.map(|queue| queued.with_label_values(&[label, queue.label()])),
            queue: duration.with_label_values(&[label, "queue"]),
            read: duration.with_label_values(&[label, "read"]),
            finish: duration.with_label_values(&[label, "finish"]),
            total: duration.with_label_values(&[label, "total"]),
        }
    })
});

pub(super) fn for_kind(kind: ReadKind) -> &'static ReadMetrics {
    &READ_METRICS[kind as usize]
}
