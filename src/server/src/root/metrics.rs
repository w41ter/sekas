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

use lazy_static::lazy_static;
use prometheus::*;
use prometheus_static_metric::make_static_metric;

lazy_static! {
    pub(super) static ref VERSION_RANGE_EXTENSION_DURATION: Histogram = register_histogram!(
        "root_version_range_extension_duration_seconds",
        "Time extending the durable version range",
        exponential_buckets(0.00005, 1.8, 26).unwrap(),
    )
    .unwrap();
    pub(super) static ref VERSION_RANGE_EXTENSION_FAILURES: IntCounter = register_int_counter!(
        "root_version_range_extension_failures_total",
        "Version range extensions that failed",
    )
    .unwrap();
    pub(super) static ref LOCATE_REBUILDS: Histogram = register_histogram!(
        "root_locate_rebuild_duration_seconds",
        "Time rebuilding the Locate catalog index",
        exponential_buckets(0.0001, 2.0, 24).unwrap(),
    )
    .unwrap();
    pub(super) static ref LOCATE_REJECTIONS: IntCounter = register_int_counter!(
        "root_locate_admission_rejections_total",
        "Locate RPCs rejected by the working quota",
    )
    .unwrap();
    pub(super) static ref HEARTBEAT_RPC_DURATION: Histogram = register_histogram!(
        "root_heartbeat_node_rpc_duration_seconds",
        "Time to obtain one node heartbeat result",
        exponential_buckets(0.00005, 1.8, 26).unwrap(),
    )
    .unwrap();
    pub(super) static ref HEARTBEAT_RPC_IN_FLIGHT: IntGauge = register_int_gauge!(
        "root_heartbeat_node_rpc_in_flight",
        "Node heartbeat attempts currently in flight",
    )
    .unwrap();
    pub(super) static ref HEARTBEAT_BATCH_WAITING: IntGauge = register_int_gauge!(
        "root_heartbeat_batch_waiting_nodes",
        "Nodes in the active round awaiting a fan-out slot",
    )
    .unwrap();
    pub(super) static ref HEARTBEAT_SCHEDULE_DELAY: Histogram = register_histogram!(
        "root_heartbeat_schedule_delay_seconds",
        "Time from scheduled heartbeat deadline to polling",
        exponential_buckets(0.001, 2.0, 21).unwrap(),
    )
    .unwrap();
    pub(super) static ref HEARTBEAT_ROUND_STARTED: Gauge = register_gauge!(
        "root_heartbeat_round_started_timestamp_seconds",
        "Unix timestamp of the active heartbeat round, or zero while idle",
    )
    .unwrap();
    pub(super) static ref HEARTBEAT_RPC_BYTES: IntCounterVec = register_int_counter_vec!(
        "root_heartbeat_rpc_payload_bytes_total",
        "Protobuf payload bytes submitted or received for node heartbeats",
        &["direction"],
    )
    .unwrap();
}

pub(super) struct HeartbeatRound;

impl HeartbeatRound {
    pub(super) fn start() -> Self {
        HEARTBEAT_ROUND_STARTED.set(sekas_rock::time::timestamp_millis() as f64 / 1000.);
        Self
    }
}

impl Drop for HeartbeatRound {
    fn drop(&mut self) {
        HEARTBEAT_ROUND_STARTED.set(0.);
    }
}

pub(super) struct HeartbeatRpc;

pub(super) struct HeartbeatBatch;

impl HeartbeatBatch {
    pub(super) fn start(nodes: usize) -> Self {
        HEARTBEAT_BATCH_WAITING.set(nodes as i64);
        Self
    }

    pub(super) fn dispatch(&self) -> HeartbeatRpc {
        HEARTBEAT_BATCH_WAITING.dec();
        HEARTBEAT_RPC_IN_FLIGHT.inc();
        HeartbeatRpc
    }
}

impl Drop for HeartbeatBatch {
    fn drop(&mut self) {
        HEARTBEAT_BATCH_WAITING.set(0);
    }
}

impl Drop for HeartbeatRpc {
    fn drop(&mut self) {
        HEARTBEAT_RPC_IN_FLIGHT.dec();
    }
}

// root status.
lazy_static! {
    pub static ref LEADER_STATE_INFO: IntGauge =
        register_int_gauge!("root_service_node_as_leader_info", "the node as root leader count")
            .unwrap();
}

// bootstrap root.

lazy_static! {
    pub static ref BOOTSTRAP_DURATION_SECONDS: Histogram = register_histogram!(
        "root_bootstrap_duration_seconds",
        "the duration of bootstrap root service",
        exponential_buckets(0.00005, 1.8, 26).unwrap(),
    )
    .unwrap();
    pub static ref BOOTSTRAP_FAIL_TOTAL: IntCounter =
        register_int_counter!("root_boostrap_fail_total", "the count of boostrap root fail")
            .unwrap();
}

// reconcile.

make_static_metric! {
    pub struct ReconcileScheduleHandleTaskTotal: IntCounter {
        "type" => {
            reallocate_replica,
            migrate_shard,
            transfer_leader,
            create_group,
            split_shard,
            merge_shard,
        }
    }
    pub struct ReconcileScheduleHandleTaskDuration: Histogram {
        "type" => {
            create_group,
            reallocate_replica,
            migrate_shard,
            transfer_leader,
            split_shard,
            merge_shard,
        }
    }
    pub struct ReconcileScheduleCreateGroupStepDuration: Histogram {
        "type" => {
            init,
            create,
            rollback,
            finish,
        }
    }
    pub struct ReconcileScheduleCreateTableStepDuration: Histogram {
        "type" => {
            create,
            write_desc,
            rollback,
            finish,
        }
    }
    pub struct ReconcileScheduleBalanceInfo: IntGauge {
        "type" => {
            cluster_groups,
            node_replica_count,
            node_leader_count,
            group_shard_count,
            group_shard_size
        }
    }
}

lazy_static! {
    pub static ref RECONCILE_REQUEST_LOAD: GaugeVec = register_gauge_vec!(
        "root_reconcile_node_request_load",
        "Capacity-normalized request units per second from the last complete placement sample",
        &["operation", "stat"]
    )
    .unwrap();
    pub static ref RECONCILE_REQUEST_LOAD_FRESH: IntGaugeVec = register_int_gauge_vec!(
        "root_reconcile_node_request_load_fresh",
        "Whether the latest placement snapshot had complete node request samples",
        &["operation"]
    )
    .unwrap();
    pub static ref RECONCILE_CHECK_DURATION_SECONDS: Histogram = register_histogram!(
        "root_reconcile_scheduler_check_task_duration_seconds",
        "the duration of scheduler check and prepare tasks",
    )
    .unwrap();
    pub static ref RECONCILE_STEP_DURATION_SECONDS: Histogram = register_histogram!(
        "root_reconcile_step_duration_seconds",
        "the duration of one reconcile step"
    )
    .unwrap();
    pub static ref RECONCILE_ALREADY_BALANCED_INFO_VEC: IntGaugeVec = register_int_gauge_vec!(
        "root_reconcile_already_balanced_info",
        "the status of observe cluster is already balanced in root reconcile task",
        &["type"],
    )
    .unwrap();
    pub static ref RECONCILE_ALREADY_BALANCED_INFO: ReconcileScheduleBalanceInfo =
        ReconcileScheduleBalanceInfo::from(&RECONCILE_ALREADY_BALANCED_INFO_VEC);
    pub static ref RECONCILE_SCHEDULER_TASK_QUEUE_SIZE: IntGauge = register_int_gauge!(
        "root_reconcile_scheduler_task_queue_size",
        "the size of scheduler task queue size during each reconcile step"
    )
    .unwrap();
    pub static ref RECONCILE_HANDLE_TASK_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "root_reconcile_scheduler_task_handle_total",
        "The total handle count of root reconcile scheduler",
        &["type"]
    )
    .unwrap();
    pub static ref RECONCILE_HANDLE_TASK_TOTAL: ReconcileScheduleHandleTaskTotal =
        ReconcileScheduleHandleTaskTotal::from(&RECONCILE_HANDLE_TASK_TOTAL_VEC);
    pub static ref RECONCILE_HANDLE_TASK_DURATION_SECONDS_VEC: HistogramVec =
        register_histogram_vec!(
            "root_reconcile_scheduler_task_handle_duration_seconds",
            "the total handle duration of root reconcile scheduler",
            &["type"]
        )
        .unwrap();
    pub static ref RECONCILE_HANDLE_TASK_DURATION_SECONDS: ReconcileScheduleHandleTaskDuration =
        ReconcileScheduleHandleTaskDuration::from(&RECONCILE_HANDLE_TASK_DURATION_SECONDS_VEC);
    pub static ref RECONCILE_CREATE_GROUP_STEP_DURATION_SECONDS_VEC: HistogramVec =
        register_histogram_vec!(
            "root_reconcile_scheduler_create_group_step_duration_seconds",
            "the step create_group handle duration of root reconcile scheduler",
            &["type"]
        )
        .unwrap();
    pub static ref RECONCILE_CREATE_GROUP_STEP_DURATION_SECONDS: ReconcileScheduleCreateGroupStepDuration =
        ReconcileScheduleCreateGroupStepDuration::from(
            &RECONCILE_CREATE_GROUP_STEP_DURATION_SECONDS_VEC
        );
    pub static ref RECONCILE_CREATE_TABLE_STEP_DURATION_SECONDS_VEC: HistogramVec =
        register_histogram_vec!(
            "root_reconcile_scheduler_create_table_step_duration_seconds",
            "the step create_ table shards handle duration of root reconcile scheduler",
            &["type"]
        )
        .unwrap();
    pub static ref RECONCILE_CREATE_TABLE_STEP_DURATION_SECONDS: ReconcileScheduleCreateTableStepDuration =
        ReconcileScheduleCreateTableStepDuration::from(
            &RECONCILE_CREATE_TABLE_STEP_DURATION_SECONDS_VEC
        );
    pub static ref RECONCILE_RETRY_TASK_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "root_reconcile_scheduler_task_retry_total",
        "The total retry count of root reconcile scheduler",
        &["type"]
    )
    .unwrap();
    pub static ref RECONCILE_RETRY_TASK_TOTAL: ReconcileScheduleHandleTaskTotal =
        ReconcileScheduleHandleTaskTotal::from(&RECONCILE_RETRY_TASK_TOTAL_VEC);
}

pub(super) fn record_request_load(
    kind: crate::BalanceDimension,
    load: Option<super::allocator::BalanceThresholds>,
    fresh: bool,
) {
    let operation = kind.name();
    for (stat, value) in [("mean", load.map(|load| load.avg)), ("max", load.map(|load| load.max))] {
        RECONCILE_REQUEST_LOAD.with_label_values(&[operation, stat]).set(value.unwrap_or(f64::NAN));
    }
    RECONCILE_REQUEST_LOAD_FRESH.with_label_values(&[operation]).set(i64::from(fresh));
}

// hearbeat & report

make_static_metric! {
    pub struct UpdateGroupDesc: IntCounter {
        "type" => {
            report,
            heartbeat,
        }
    }
    pub struct UpdateReplicaState: IntCounter {
        "type" => {
            report,
            heartbeat,
        }
    }
}

lazy_static! {
    pub static ref HEARTBEAT_STEP_DURATION_SECONDS: Histogram = register_histogram!(
        "root_heartbeat_step_duration_seconds",
        "the duration of one heartbeat step",
        exponential_buckets(0.00005, 1.8, 26).unwrap(),
    )
    .unwrap();
    pub static ref HEARTBEAT_TASK_QUEUE_SIZE: IntGauge = register_int_gauge!(
        "root_heartbeat_task_queue_size",
        "the size of heartbeat task queue size during each heartbeat step observered"
    )
    .unwrap();
    pub static ref HEARTBEAT_TASK_FAIL_TOTAL: IntCounterVec = register_int_counter_vec!(
        "root_heartbeat_fail_total",
        "the count of heartbeat fail",
        &["node"]
    )
    .unwrap();
    pub static ref HEARTBEAT_RESCHEDULE_EARLY_INTERVAL_SECONDS: Histogram = register_histogram!(
        "root_heartbeat_reschedule_early_interval_seconds",
        "the interval of heartbeat be rescheduled early"
    )
    .unwrap();
    pub static ref HEARTBEAT_NODES_RPC_DURATION_SECONDS: Histogram = register_histogram!(
        "root_heartbeat_rpc_nodes_duration_seconds",
        "the duration of rpc heartbeat multiple nodes together",
        exponential_buckets(0.00005, 1.8, 26).unwrap(),
    )
    .unwrap();
    pub static ref HEARTBEAT_NODES_BATCH_SIZE: IntGauge = register_int_gauge!(
        "root_heartbeat_nodes_batch_size",
        "the number of nodes be sent in one heartbeat step"
    )
    .unwrap();
    pub static ref HEARTBEAT_HANDLE_GROUP_DETAIL_DURATION_SECONDS: Histogram = register_histogram!(
        "root_heartbeat_handle_group_detail_seconds",
        "the duration of handle update group detail after receive heartbeat response",
        exponential_buckets(0.00005, 1.8, 26).unwrap(),
    )
    .unwrap();
    pub static ref HEARTBEAT_HANDLE_NODE_STATS_DURATION_SECONDS: Histogram = register_histogram!(
        "root_heartbeat_handle_node_stats_seconds",
        "the duration of handle update stats after receive heartbeat response",
        exponential_buckets(0.00005, 1.8, 26).unwrap(),
    )
    .unwrap();
    pub static ref HEARTBEAT_UPDATE_NODE_STATS_TOTAL: IntCounter = register_int_counter!(
        "root_heartbeat_update_node_stats_total",
        "the count of real update node stats after receive heartbeat response",
    )
    .unwrap();
    pub static ref ROOT_UPDATE_GROUP_DESC_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "root_update_group_desc_total",
        "The count of update group_desc",
        &["type"]
    )
    .unwrap();
    pub static ref ROOT_UPDATE_GROUP_DESC_TOTAL: UpdateGroupDesc =
        UpdateGroupDesc::from(&ROOT_UPDATE_GROUP_DESC_TOTAL_VEC);
    pub static ref ROOT_UPDATE_REPLICA_STATE_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "root_update_replica_state_total",
        "The count of update replica_state",
        &["type"]
    )
    .unwrap();
    pub static ref ROOT_UPDATE_REPLICA_STATE_TOTAL: UpdateReplicaState =
        UpdateReplicaState::from(&ROOT_UPDATE_REPLICA_STATE_TOTAL_VEC);
}
