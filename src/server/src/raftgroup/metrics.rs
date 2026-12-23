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

use std::time::Instant;

use lazy_static::lazy_static;
use prometheus::*;
use prometheus_static_metric::make_static_metric;

use super::ReadPolicy;
use crate::{Error, Result};

/// Kept with the queued request so rejection and worker shutdown release the
/// gauge.
pub(crate) struct QueuedRequest {
    pub(super) started: Instant,
    depth: &'static IntGauge,
    count: usize,
}

impl QueuedRequest {
    pub(super) fn new(depth: &'static IntGauge) -> Self {
        Self::with_count(depth, 1)
    }

    pub(super) fn with_count(depth: &'static IntGauge, count: usize) -> Self {
        depth.add(count as i64);
        Self { started: Instant::now(), depth, count }
    }

    pub(super) fn dequeue(self, wait: &Histogram) {
        let elapsed = elapsed_seconds(self.started);
        let count = self.count;
        drop(self);
        for _ in 0..count {
            wait.observe(elapsed);
        }
    }
}

impl Drop for QueuedRequest {
    fn drop(&mut self) {
        self.depth.sub(self.count as i64);
    }
}

lazy_static! {
    pub(super) static ref PROPOSALS_QUEUED: IntGauge = register_int_gauge!(
        "raftgroup_proposals_queued",
        "Proposals waiting to be dequeued by local Raft workers",
    )
    .unwrap();
    pub(super) static ref PROPOSAL_QUEUE_DURATION: Histogram = register_histogram!(
        "raftgroup_proposal_queue_duration_seconds",
        "Time from proposal admission to worker dequeue",
        exponential_buckets(0.000001, 2.0, 28).unwrap(),
    )
    .unwrap();
    pub(super) static ref PROPOSAL_ENQUEUE_REJECTIONS: IntCounter = register_int_counter!(
        "raftgroup_proposal_enqueue_rejections_total",
        "Proposals rejected by the worker channel",
    )
    .unwrap();
    pub(super) static ref SNAPSHOT_RESTORE_DURATION: Histogram = register_histogram!(
        "raftgroup_snapshot_restore_duration_seconds",
        "Successful snapshot restores from preparation through persistence",
        exponential_buckets(0.005, 2.0, 23).unwrap(),
    )
    .unwrap();
    static ref RAFT_TRANSPORT_BYTES: IntCounterVec = register_int_counter_vec!(
        "raftgroup_transport_payload_bytes_total",
        "Protobuf bytes handed to Raft streams or received",
        &["direction"],
    )
    .unwrap();
    pub(super) static ref RAFT_TRANSPORT_SENT: IntCounter =
        RAFT_TRANSPORT_BYTES.with_label_values(&["sent"]);
    pub(crate) static ref RAFT_TRANSPORT_RECEIVED: IntCounter =
        RAFT_TRANSPORT_BYTES.with_label_values(&["received"]);
    pub(super) static ref RAFT_TRANSPORT_SEND_DURATION: Histogram = register_histogram!(
        "raftgroup_transport_send_duration_seconds",
        "Time submitting a message to a Raft stream",
        exponential_buckets(0.00001, 2.0, 24).unwrap(),
    )
    .unwrap();
    pub(super) static ref RAFT_TRANSPORT_QUEUE_DURATION: Histogram = register_histogram!(
        "raftgroup_transport_queue_duration_seconds",
        "Time a Raft message waits for its stream sender",
        exponential_buckets(0.00001, 2.0, 24).unwrap(),
    )
    .unwrap();
    pub(super) static ref RAFT_TRANSPORT_QUEUED: IntGauge = register_int_gauge!(
        "raftgroup_transport_messages_queued",
        "Raft messages waiting in stream sender queues",
    )
    .unwrap();
    pub(super) static ref RAFT_TRANSPORT_FAILURES: IntCounter = register_int_counter!(
        "raftgroup_transport_stream_failures_total",
        "Raft streams that failed",
    )
    .unwrap();
    pub(super) static ref PROPOSAL_SIZE: Histogram = register_histogram!(
        "raftgroup_proposal_size_bytes",
        "Encoded payload size of each accepted proposal",
        exponential_buckets(64.0, 2.0, 19).unwrap(),
    )
    .unwrap();
    pub(super) static ref LOG_WRITES_QUEUED: IntGauge = register_int_gauge!(
        "raftgroup_log_writes_queued",
        "Raft log write requests waiting for the shared log writer",
    )
    .unwrap();
    pub(super) static ref SNAPSHOT_IO_QUEUED: IntGauge = register_int_gauge!(
        "raftgroup_snapshot_io_queued",
        "Snapshot I/O jobs waiting for a worker or queue capacity",
    )
    .unwrap();
    pub(super) static ref ENTRY_CACHE_BYTES: IntGauge = register_int_gauge!(
        "raftgroup_entry_cache_bytes",
        "Estimated live entry bytes in Raft storage caches, excluding deque slack",
    )
    .unwrap();
}

make_static_metric! {
    struct ProposeTotal: IntCounter {
        "type" => {
            ok,
            busy,
            not_leader,
            unknown,
        }
    }
    struct ProposeDuration: Histogram {
        "type" => {
            ok,
            busy,
            not_leader,
            unknown,
        }
    }
    struct ReadTotal: IntCounter {
        "type" => {
            lease_based,
            read_index,
        }
    }
    struct ReadDuration: Histogram {
        "type" => {
            lease_based,
            read_index,
        }
    }
}

lazy_static! {
    pub static ref RAFTGROUP_PROPOSE_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "raftgroup_propose_total",
        "The total of propose invoked of raftgroup",
        &["type"],
    )
    .unwrap();
    pub static ref RAFTGROUP_PROPOSE_TOTAL: ProposeTotal =
        ProposeTotal::from(&RAFTGROUP_PROPOSE_TOTAL_VEC);
    pub static ref RAFTGROUP_PROPOSE_BYTES_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_propose_bytes_total",
        "The encoded payload bytes of proposals accepted by the local Raft node",
    )
    .unwrap();
}

lazy_static! {
    pub static ref RAFTGROUP_PROPOSE_DURATION_SECONDS_VEC: HistogramVec = register_histogram_vec!(
        "raftgroup_propose_duration_seconds",
        "The intervals of propose of raftgroup",
        &["type"],
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref RAFTGROUP_PROPOSE_DURATION_SECONDS: ProposeDuration =
        ProposeDuration::from(&RAFTGROUP_PROPOSE_DURATION_SECONDS_VEC);
}

lazy_static! {
    pub static ref RAFTGROUP_READ_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "raftgroup_read_total",
        "The total of read of raftgroup",
        &["type"]
    )
    .unwrap();
    pub static ref RAFTGROUP_READ_TOTAL: ReadTotal = ReadTotal::from(&RAFTGROUP_READ_TOTAL_VEC);
}

lazy_static! {
    pub static ref RAFTGROUP_READ_DURATION_SECONDS_VEC: HistogramVec = register_histogram_vec!(
        "raftgroup_read_duration_seconds",
        "The intervals of read of raftgroup",
        &["type"],
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref RAFTGROUP_READ_DURATION_SECONDS: ReadDuration =
        ReadDuration::from(&RAFTGROUP_READ_DURATION_SECONDS_VEC);
}

lazy_static! {
    pub static ref RAFTGROUP_CONFIG_CHANGE_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_config_change_total",
        "The total of config change of raftgroup",
    )
    .unwrap();
    pub static ref RAFTGROUP_TRANSFER_LEADER_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_transfer_leader_total",
        "The total of transfer leader of raftgroup",
    )
    .unwrap();
    pub static ref RAFTGROUP_UNREACHABLE_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_unreachable_total",
        "The total of unreachable of raftgroup",
    )
    .unwrap();
}

lazy_static! {
    pub static ref RAFTGROUP_SNAPSHOT_IO_QUEUE_DURATION_SECONDS: HistogramVec =
        register_histogram_vec!(
            "raftgroup_snapshot_io_queue_duration_seconds",
            "Time a snapshot I/O job spends waiting for a worker",
            &["operation"],
            exponential_buckets(0.0001, 2.0, 20).unwrap(),
        )
        .unwrap();
    pub static ref RAFTGROUP_SNAPSHOT_IO_DURATION_SECONDS: HistogramVec = register_histogram_vec!(
        "raftgroup_snapshot_io_duration_seconds",
        "Time a snapshot I/O worker spends on a job",
        &["operation"],
        exponential_buckets(0.0001, 2.0, 24).unwrap(),
    )
    .unwrap();
    pub static ref RAFTGROUP_SEND_SNAPSHOT_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_send_snapshot_total",
        "The total of send snapshot of raftgroup",
    )
    .unwrap();
    pub static ref RAFTGROUP_SEND_SNAPSHOT_BYTES_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_send_snapshot_bytes_total",
        "The total bytes of send snapshot of raftgroup",
    )
    .unwrap();
}

lazy_static! {
    pub static ref RAFTGROUP_DOWNLOAD_SNAPSHOT_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_download_snapshot_total",
        "The total of download snapshot of raftgroup",
    )
    .unwrap();
    pub static ref RAFTGROUP_DOWNLOAD_SNAPSHOT_BYTES_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_download_snapshot_bytes_total",
        "The total bytes of download snapshot of raftgroup",
    )
    .unwrap();
    pub static ref RAFTGROUP_DOWNLOAD_SNAPSHOT_DURATION_SECONDS: Histogram = register_histogram!(
        "raftgroup_download_snapshot_duration_seconds",
        "The intervals of download snapshot of raftgroup",
        exponential_buckets(0.005, 1.8, 22).unwrap(),
    )
    .unwrap();
}

lazy_static! {
    pub static ref RAFTGROUP_SNAPSHOT_RESTORE_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_apply_snapshot_total",
        "Total Raft snapshot restores completed after persistence",
    )
    .unwrap();
    pub static ref RAFTGROUP_PREPARE_SNAPSHOT_DURATION_SECONDS: Histogram = register_histogram!(
        "raftgroup_apply_snapshot_duration_seconds",
        "Time spent downloading and preparing Raft snapshots",
        exponential_buckets(0.005, 1.8, 22).unwrap(),
    )
    .unwrap();
}

lazy_static! {
    pub static ref RAFTGROUP_CREATE_SNAPSHOT_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_create_snapshot_total",
        "The total of create snapshot of raftgroup",
    )
    .unwrap();
    pub static ref RAFTGROUP_CREATE_SNAPSHOT_DURATION_SECONDS: Histogram = register_histogram!(
        "raftgroup_create_snapshot_duration_seconds",
        "The intervals of create snapshot of raftgroup",
        exponential_buckets(0.005, 1.8, 22).unwrap(),
    )
    .unwrap();
}

lazy_static! {
    pub static ref RAFTGROUP_WORKER_ADVANCE_TOTAL: IntCounter = register_int_counter!(
        "raftgroup_worker_advance_total",
        "The total of worker advance of raftgroup",
    )
    .unwrap();
    pub static ref RAFTGROUP_WORKER_ADVANCE_DURATION_SECONDS: Histogram = register_histogram!(
        "raftgroup_worker_advance_duration_seconds",
        "Time spent in Raft advance, including ready extraction, applying committed entries, and preparing log entries",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref RAFTGROUP_WORKER_POST_ADVANCE_DURATION_SECONDS: Histogram = register_histogram!(
        "raftgroup_worker_post_advance_duration_seconds",
        "Time spent completing Raft advance after persistence, including sending persisted messages",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref RAFTGROUP_WORKER_REQUEST_IN_QUEUE_DURATION_SECONDS: Histogram =
        register_histogram!(
            "raftgroup_worker_request_in_queue_duration_seconds",
            "The intervals of worker request in queue",
            exponential_buckets(0.00005, 1.8, 26).unwrap()
        )
        .unwrap();
    pub static ref RAFTGROUP_WORKER_COMPACT_LOG_DURATION_SECONDS: Histogram = register_histogram!(
        "raftgroup_worker_compact_log_duration_seconds",
        "The intervals of worker compact log of raftgroup",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref RAFTGROUP_WORKER_APPLY_DURATION_SECONDS: Histogram = register_histogram!(
        "raftgroup_worker_apply_duration_seconds",
        "Time spent applying committed entries inside Raft advance",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref RAFTGROUP_WORKER_WRITE_DURATION_SECONDS: Histogram = register_histogram!(
        "raftgroup_worker_write_duration_seconds",
        "Time from submitting a Raft log batch to the log writer until persistence completes",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref RAFTGROUP_WORKER_CONSUME_REQUESTS_DURATION_SECONDS: Histogram =
        register_histogram!(
            "raftgroup_worker_consume_requests_duration_seconds",
            "Time spent draining and handling a batch of Raft worker requests after wakeup",
            exponential_buckets(0.00005, 1.8, 26).unwrap()
        )
        .unwrap();
    pub static ref RAFTGROUP_WORKER_ACCUMULATED_BYTES_SIZE: Histogram = register_histogram!(
        "raftgroup_worker_accumulated_bytes_size",
        "THe accumulated bytes size of each batching of raft worker",
        exponential_buckets(256.0, 1.8, 22).unwrap(),
    )
    .unwrap();
    pub static ref RAFTGROUP_WORKER_APPLY_ENTRIES_SIZE: Histogram = register_histogram!(
        "raftgroup_worker_apply_entries_size",
        "The size of entries to apply",
        exponential_buckets(1.0, 1.8, 22).unwrap(),
    )
    .unwrap();
    pub static ref RAFTGROUP_LOG_WRITER_QUEUE_DURATION_SECONDS: Histogram = register_histogram!(
        "raftgroup_log_writer_queue_duration_seconds",
        "The time a raft log write request waits in the shared log writer queue",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref RAFTGROUP_LOG_WRITER_WRITE_DURATION_SECONDS: Histogram = register_histogram!(
        "raftgroup_log_writer_write_duration_seconds",
        "The time spent by the shared log writer thread in engine.write",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref RAFTGROUP_LOG_WRITER_BATCH_REQUESTS_SIZE: Histogram = register_histogram!(
        "raftgroup_log_writer_batch_requests_size",
        "The number of raft worker write requests merged by the shared log writer",
        exponential_buckets(1.0, 1.8, 22).unwrap(),
    )
    .unwrap();
    pub static ref RAFTGROUP_LOG_WRITER_BATCH_BYTES_SIZE: Histogram = register_histogram!(
        "raftgroup_log_writer_batch_bytes_size",
        "The approximate bytes merged by the shared log writer",
        exponential_buckets(256.0, 1.8, 22).unwrap(),
    )
    .unwrap();
    pub static ref REPLICA_ROW_LATCH_ACQUIRE_DURATION_SECONDS: Histogram = register_histogram!(
        "replica_row_latch_acquire_duration_seconds",
        "The time spent acquiring replica row latches",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref REPLICA_WRITE_VIEW_COMMITTED_VALUES_DURATION_SECONDS: Histogram =
        register_histogram!(
            "replica_write_view_committed_values_duration_seconds",
            "The time spent loading committed MVCC values for a single key",
            exponential_buckets(0.00005, 1.8, 26).unwrap()
        )
        .unwrap();
    pub static ref REPLICA_WRITE_VIEW_COMMITTED_VALUES_SIZE: Histogram = register_histogram!(
        "replica_write_view_committed_values_size",
        "The number of committed MVCC values loaded for a single key",
        exponential_buckets(1.0, 1.8, 22).unwrap(),
    )
    .unwrap();
}

pub fn take_read_metrics(read_policy: ReadPolicy) -> &'static Histogram {
    match read_policy {
        ReadPolicy::LeaseRead => {
            RAFTGROUP_READ_TOTAL.lease_based.inc();
            &RAFTGROUP_READ_DURATION_SECONDS.lease_based
        }
        ReadPolicy::ReadIndex => {
            RAFTGROUP_READ_TOTAL.read_index.inc();
            &RAFTGROUP_READ_DURATION_SECONDS.read_index
        }
        ReadPolicy::Relaxed => unreachable!(),
    }
}

pub fn take_propose_metrics(start_at: Instant, result: Result<()>) -> Result<()> {
    let elapsed = elapsed_seconds(start_at);
    match &result {
        Ok(()) => {
            RAFTGROUP_PROPOSE_TOTAL.ok.inc();
            RAFTGROUP_PROPOSE_DURATION_SECONDS.ok.observe(elapsed);
        }
        Err(Error::NotLeader(..)) => {
            RAFTGROUP_PROPOSE_TOTAL.not_leader.inc();
            RAFTGROUP_PROPOSE_DURATION_SECONDS.not_leader.observe(elapsed);
        }
        Err(Error::ServiceIsBusy(_)) => {
            RAFTGROUP_PROPOSE_TOTAL.busy.inc();
            RAFTGROUP_PROPOSE_DURATION_SECONDS.busy.observe(elapsed);
        }
        _ => {
            RAFTGROUP_PROPOSE_TOTAL.unknown.inc();
            RAFTGROUP_PROPOSE_DURATION_SECONDS.unknown.observe(elapsed);
        }
    }
    result
}

pub fn take_download_snapshot_metrics() -> &'static Histogram {
    RAFTGROUP_DOWNLOAD_SNAPSHOT_TOTAL.inc();
    &RAFTGROUP_DOWNLOAD_SNAPSHOT_DURATION_SECONDS
}

pub fn take_create_snapshot_metrics() -> &'static Histogram {
    RAFTGROUP_CREATE_SNAPSHOT_TOTAL.inc();
    &RAFTGROUP_CREATE_SNAPSHOT_DURATION_SECONDS
}

pub fn elapsed_seconds(instant: Instant) -> f64 {
    let d = instant.elapsed();
    d.as_secs() as f64 + (d.subsec_nanos() as f64) / 1e9
}

#[cfg(test)]
mod tests {
    use std::sync::LazyLock;

    use super::*;

    #[test]
    fn queue_depth_tracks_requests_that_are_dequeued_or_dropped() {
        static DEPTH: LazyLock<IntGauge> =
            LazyLock::new(|| IntGauge::new("test_queue_depth", "Test queue depth").unwrap());
        let wait =
            Histogram::with_opts(HistogramOpts::new("test_queue_wait", "Test queue wait")).unwrap();
        let dropped = QueuedRequest::with_count(&DEPTH, 2);
        let pending = QueuedRequest::with_count(&DEPTH, 3);
        assert_eq!(DEPTH.get(), 5);

        drop(dropped);
        assert_eq!(DEPTH.get(), 3);
        assert_eq!(wait.get_sample_count(), 0);

        pending.dequeue(&wait);
        assert_eq!(DEPTH.get(), 0);
        assert_eq!(wait.get_sample_count(), 3);
    }
}
