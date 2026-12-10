// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

macro_rules! status {
    ($name:ident { $first:ident => $default:literal, $($variant:ident => $value:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
        pub enum $name {
            #[default]
            #[serde(rename = $default)]
            $first,
            $(#[serde(rename = $value)] $variant,)+
        }
        impl $name {
            pub fn as_str(self) -> &'static str {
                match self {
                    Self::$first => $default,
                    $(Self::$variant => $value,)+
                }
            }
        }
    };
}

status!(GroupStatus {
    Unknown => "UNKNOWN", Normal => "NORMAL", Unhealthy => "UNHEALTHY",
    Healing => "HEALING", Broken => "BROKEN",
});
status!(BalanceStatus {
    Unknown => "unknown", Disabled => "disabled", Deferred => "deferred",
    Blocked => "blocked", NoAction => "no_action", ActionNeeded => "action_needed", Error => "error",
});
status!(TaskState {
    Unknown => "unknown", Ready => "ready", Running => "running", Waiting => "waiting",
});

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct AdminTrafficRates {
    pub read_qps: f64,
    pub write_qps: f64,
    pub read_bytes_per_sec: f64,
    pub write_bytes_per_sec: f64,
    pub read_units_per_sec: Option<f64>,
    pub write_units_per_sec: Option<f64>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct AdminObjectStats {
    pub num_shards: u64,
    pub size_bytes: Option<u64>,
    pub traffic: Option<AdminTrafficRates>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DatabaseInfo {
    pub id: u64,
    pub name: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct TableInfo {
    pub id: u64,
    pub name: String,
    pub properties: HashMap<String, String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Catalog<T> {
    pub entries: Vec<T>,
    pub stats: HashMap<u64, AdminObjectStats>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct GroupSummary {
    pub id: u64,
    pub status: GroupStatus,
    pub leader_node: Option<u64>,
    pub epoch: u64,
    #[serde(default)]
    pub gc_version: u64,
    pub num_replicas: u64,
    pub stats: Option<AdminObjectStats>,
    pub detail: Option<String>,
    pub missing_voters: u64,
    pub issues: Vec<ReplicaIssueStatus>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct NodeInfo {
    pub id: u64,
    #[serde(default)]
    pub health: String,
    pub status: String,
    pub addr: String,
    pub cpu_nums: f64,
    pub replica_count: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct ResourceUsage {
    pub cpu_used: Option<f64>,
    pub cpu_capacity: f64,
    pub worker_busy_percent: Option<f64>,
    pub max_worker_busy_percent: Option<f64>,
    pub memory_used: u64,
    pub memory_capacity: u64,
    pub disk_used: u64,
    pub disk_capacity: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct NodeSummary {
    pub node: NodeInfo,
    pub leader_count: u64,
    pub bad_replica_count: u64,
    pub resources: Option<ResourceUsage>,
    pub traffic: Option<AdminTrafficRates>,
    pub read_units_per_sec: Option<f64>,
    pub write_units_per_sec: Option<f64>,
    pub request_weight: f64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ShardInfo {
    pub id: u64,
    pub table_id: u64,
    pub start: Vec<u8>,
    pub end: Vec<u8>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ShardSummary {
    pub shard: ShardInfo,
    pub stats: AdminObjectStats,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ReplicaInfo {
    pub id: u64,
    pub node_id: u64,
    pub role: String,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Progress {
    pub wal_index: u64,
    pub committed_index: u64,
    pub applied_index: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReplicaSummary {
    pub replica: ReplicaInfo,
    pub progress: Option<Progress>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ReplicaIssueStatus {
    pub replica: ReplicaInfo,
    pub reason: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct BadReplicaSummary {
    pub group_id: u64,
    pub issue: ReplicaIssueStatus,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct BalancerPolicyStatus {
    pub policy: String,
    #[serde(default)]
    pub enabled: bool,
    pub status: BalanceStatus,
    pub priority: Option<u64>,
    pub deadline: Option<f64>,
    pub thresholds: Option<BalancePolicyThresholds>,
    pub detail: Option<String>,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
pub struct BalancePolicyThresholds {
    pub avg: f64,
    pub low: f64,
    pub high: f64,
    pub max: f64,
    pub tolerance: f64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SchedulerStatus {
    #[serde(default)]
    pub automatic_placement: bool,
    pub ready: u64,
    pub running: u64,
    pub waiting: u64,
    pub background_jobs: u64,
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct SchedulerTaskStatus {
    pub kind: String,
    pub target: Option<TaskTarget>,
    pub state: TaskState,
    pub age_s: u64,
    pub error_retries: Option<u32>,
    pub ready_in_s: Option<u64>,
    pub policy: Option<String>,
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskTarget {
    Placement { job_id: u64, description: String },
    ReplicaChange { group_id: u64, incoming: Vec<ReplicaInfo>, outgoing: Vec<ReplicaInfo> },
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CreateDatabase {
    pub name: String,
    #[serde(default)]
    pub if_not_exists: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CreateTable {
    pub database: String,
    pub name: String,
    #[serde(default)]
    pub if_not_exists: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CreateResult {
    pub created: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct BalanceConfig {
    pub key: String,
    pub value: String,
}

status!(NodeTargetState {
    Active => "ACTIVE", Cordoned => "CORDONED", Drained => "DRAINED", Evacuated => "EVACUATED",
    Decommissioned => "DECOMMISSIONED",
});

#[derive(Debug, Deserialize, Serialize)]
pub struct SetNodeState {
    pub id: u64,
    pub state: NodeTargetState,
    #[serde(default)]
    pub preview: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct NodeMaintenance {
    pub node_id: u64,
    pub state: String,
    pub target_state: NodeTargetState,
    pub leaders: Vec<u64>,
    pub leader_unknown: Vec<u64>,
    pub replicas: Vec<u64>,
    pub quorum_at_risk: Vec<u64>,
    pub degraded: Vec<u64>,
    pub evacuation: Vec<EvacuationReplica>,
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct RestartImpact {
    pub offline_nodes: Vec<u64>,
    pub affected_groups: Vec<u64>,
    pub leaders: Vec<u64>,
    pub leader_unknown: Vec<u64>,
    pub quorum_at_risk: Vec<u64>,
    pub degraded: Vec<u64>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct RestartCheck {
    pub offline_nodes: Vec<u64>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct EvacuationReplica {
    pub group_id: u64,
    pub replica_id: u64,
    pub to_node: Option<u64>,
    pub estimated_bytes: Option<u64>,
    pub blocked: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ManualPlacement {
    pub request_id: String,
    #[serde(default)]
    pub preview: bool,
    #[serde(flatten)]
    pub operation: PlacementOperation,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum PlacementOperation {
    TransferLeader { group_id: u64, to_replica: u64 },
    MoveReplica { replica_id: u64, to_node: u64 },
    MoveShard { shard_id: u64, to_group: u64 },
    SplitShard { shard_id: u64 },
    MergeShards { shard_id: u64, with_shard: u64 },
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PlacementSubmission {
    pub job_id: Option<u64>,
    pub request_id: String,
    pub action: String,
    pub target: String,
    pub state: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PlacementJobStatus {
    pub id: u64,
    pub action: String,
    pub target: String,
    pub state: String,
    pub source: String,
    pub request_id: Option<String>,
    pub created_at_ms: u64,
    pub finished_at_ms: Option<u64>,
    pub detail: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReplicaLocation {
    pub addr: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SnapshotRequest {
    pub replica_id: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct LocalSnapshot {
    pub replica_id: u64,
    pub snapshot_id: String,
    pub index: u64,
    pub term: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct LocalRaftPeer {
    pub replica_id: u64,
    pub matched: u64,
    pub recent_active: bool,
    pub receiving_snapshot: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct LocalReplica {
    pub node_id: u64,
    pub group_id: u64,
    pub replica_id: u64,
    pub epoch: u64,
    pub gc_version: u64,
    pub role: Option<String>,
    pub term: Option<u64>,
    pub leader_id: Option<u64>,
    pub first_index: Option<u64>,
    pub wal_index: Option<u64>,
    pub committed_index: Option<u64>,
    pub applied_index: Option<u64>,
    pub peers: Vec<LocalRaftPeer>,
    pub snapshots: Vec<LocalSnapshot>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ConfigurationEntry {
    pub key: String,
    pub value: Option<String>,
    pub source: String,
    pub mode: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SetConfiguration {
    pub key: String,
    pub value: Option<String>,
    #[serde(default)]
    pub preview: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct KeyInspection {
    pub database: String,
    pub table: String,
    pub key: Vec<u8>,
    pub start_version: Option<u64>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct KeyLocation {
    pub table_id: u64,
    pub shard_id: u64,
    pub group_id: u64,
    pub route_epoch: u64,
    pub catalog_epoch: Option<u64>,
    pub leader_replica: Option<u64>,
    pub leader_node: Option<u64>,
    pub term: Option<u64>,
    pub intent: Option<IntentInspection>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct IntentInspection {
    pub found: bool,
    pub async_commit: Option<bool>,
    pub candidate_version: Option<u64>,
    pub deadline_ms: Option<u64>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct RetryPlacement {
    pub id: u64,
    pub request_id: String,
    #[serde(default)]
    pub preview: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct NodeReplica {
    pub node_id: u64,
    pub group_id: u64,
    pub replica_id: u64,
    pub membership_role: String,
    pub size_bytes: Option<u64>,
}

pub mod path {
    pub const NODE_REPLICAS: &str = "/admin/node_replicas";
    pub const RETRY_PLACEMENT: &str = "/admin/retry_placement";
    pub const KEY_INSPECTION: &str = "/admin/key_inspection";
    pub const CONFIGURATION: &str = "/admin/configuration";
    pub const LOCAL_REPLICAS: &str = "/admin/local_replicas";
    pub const LOCAL_SNAPSHOT: &str = "/admin/local_snapshot";
    pub const REPLICA_LOCATION: &str = "/admin/replica_location";
    pub const PLACEMENT: &str = "/admin/placement";
    pub const JOBS: &str = "/admin/jobs";
    pub const RESTART_CHECK: &str = "/admin/restart_check";
    pub const NODE_MAINTENANCE: &str = "/admin/node_maintenance";
    pub const DATABASES: &str = "/admin/databases";
    pub const TABLES: &str = "/admin/tables";
    pub const GROUPS: &str = "/admin/groups";
    pub const NODES: &str = "/admin/nodes";
    pub const SHARDS: &str = "/admin/shards";
    pub const REPLICAS: &str = "/admin/replicas";
    pub const BAD_REPLICAS: &str = "/admin/bad_replicas";
    pub const BALANCER: &str = "/admin/balancer";
    pub const SCHEDULER: &str = "/admin/scheduler";
    pub const SCHEDULER_TASKS: &str = "/admin/scheduler_tasks";
}
