// Copyright 2023-present The Sekas Authors.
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

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use rocksdb::DBCompressionType;
use sekas_runtime::ExecutorConfig;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::constants::REPLICA_PER_GROUP;

#[derive(Default, Clone, Debug, Deserialize, Serialize)]
pub struct Config {
    /// The root dir of sekas server.
    pub root_dir: PathBuf,

    pub addr: String,

    pub cpu_nums: u32,

    pub init: bool,

    pub enable_proxy_service: bool,

    pub join_list: Vec<String>,

    #[serde(default)]
    pub node: NodeConfig,

    #[serde(default)]
    pub raft: RaftConfig,

    #[serde(default)]
    pub root: RootConfig,

    #[serde(default)]
    pub executor: ExecutorConfig,

    #[serde(default)]
    pub db: DbConfig,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct NodeConfig {
    /// Number of workers for replica RocksDB reads.
    pub read_io_threads: usize,

    /// The limit bytes of each shard chunk during moving shard.
    ///
    /// Default: 64KB.
    pub shard_chunk_size: usize,

    /// The limit number of keys for gc shard after moving shard.
    ///
    /// Default: 256.
    pub shard_gc_keys: usize,

    /// The max number of MVCC versions to delete in one background GC batch.
    ///
    /// Default: 256.
    pub mvcc_gc_keys: usize,

    /// The interval of background MVCC GC, in millis. 0 disables the task.
    ///
    /// Default: 0.
    pub mvcc_gc_interval_ms: u64,

    /// MVCC versions older than this retention are GC candidates, in millis.
    ///
    /// Default: 0.
    pub mvcc_gc_retention_ms: u64,

    #[serde(default)]
    pub replica: ReplicaConfig,

    #[serde(default)]
    pub engine: EngineConfig,
}

#[derive(Clone, Debug, Default)]
pub struct ReplicaTestingKnobs {
    pub disable_scheduler_orphan_replica_detecting_intervals: bool,
    pub disable_scheduler_durable_task: bool,
    pub disable_scheduler_remove_orphan_replica_task: bool,
    pub after_overlay_insert: Option<Arc<TestingBarrier>>,
    pub after_moving_shard_setup: Option<Arc<TestingBarrier>>,
}

#[derive(Default)]
pub struct TestingBarrier {
    armed: AtomicBool,
    released: AtomicBool,
    reached_count: AtomicU64,
    reached: Notify,
    release: Notify,
}

impl std::fmt::Debug for TestingBarrier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TestingBarrier").finish_non_exhaustive()
    }
}

impl TestingBarrier {
    pub fn new() -> Self {
        TestingBarrier::default()
    }

    pub fn arm(&self) -> u64 {
        let observed = self.reached_count.load(Ordering::SeqCst);
        self.released.store(false, Ordering::SeqCst);
        self.armed.store(true, Ordering::SeqCst);
        observed
    }

    pub async fn wait_reached(&self, observed: u64) {
        loop {
            let reached = self.reached.notified();
            if self.reached_count.load(Ordering::SeqCst) != observed {
                return;
            }
            reached.await;
        }
    }

    pub fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.release.notify_waiters();
    }

    pub(crate) async fn on_reached(&self) {
        if !self.armed.swap(false, Ordering::SeqCst) {
            return;
        }
        self.reached_count.fetch_add(1, Ordering::SeqCst);
        self.reached.notify_waiters();
        loop {
            let released = self.release.notified();
            if self.released.load(Ordering::SeqCst) {
                return;
            }
            released.await;
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct ReplicaConfig {
    /// The max number of MVCC entries to delete one by one before falling back
    /// to RocksDB delete-range when deleting a shard.
    ///
    /// Default: 128.
    pub delete_shard_range_threshold: usize,

    #[serde(skip)]
    pub testing_knobs: ReplicaTestingKnobs,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct EngineConfig {
    /// Log slow io requests if it exceeds the specified threshold.
    ///
    /// Default: disabled
    pub engine_slow_io_threshold_ms: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct DbConfig {
    // io related configs
    pub max_background_jobs: i32,
    pub max_sub_compactions: u32,
    pub max_manifest_file_size: usize,
    pub bytes_per_sync: u64,
    pub compaction_readahead_size: usize,
    pub use_direct_read: bool,
    pub use_direct_io_for_flush_and_compaction: bool,
    pub avoid_unnecessary_blocking_io: bool,

    pub block_size: usize,
    /// RocksDB block cache capacity in bytes for the entire node process.
    pub block_cache_size: usize,

    // write buffer related configs
    pub write_buffer_size: usize,
    pub max_write_buffer_number: i32,
    pub min_write_buffer_number_to_merge: i32,

    pub num_levels: i32,
    pub compression_per_level: [DBCompressionType; 7],

    // compaction related configs
    pub level0_file_num_compaction_trigger: i32,
    pub target_file_size_base: u64,
    pub max_bytes_for_level_base: u64,
    pub max_bytes_for_level_multiplier: f64,
    pub max_compaction_bytes: u64,
    pub level_compaction_dynamic_level_bytes: bool,

    // write slowdown related configs
    pub level0_stop_write_trigger: i32,
    pub level0_slowdown_writes_trigger: i32,
    pub soft_pending_compaction_bytes_limit: usize,
    pub hard_pending_compaction_bytes_limit: usize,

    // rate limiter related configs
    pub rate_limiter_bytes_per_sec: i64,
    pub rate_limiter_refill_period: i64,
    pub rate_limiter_auto_tuned: bool,

    /// MVCC versions older than this retention are GC candidates during RocksDB
    /// compaction, in millis.
    ///
    /// Default: 0.
    pub mvcc_gc_retention_ms: u64,
}

#[derive(Clone, Debug, Default)]
pub struct RaftTestingKnobs {
    pub force_new_peer_receiving_snapshot: bool,
    pub before_proposal_advance: Option<Arc<TestingBarrier>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct RaftConfig {
    /// The intervals of tick, in millis.
    ///
    /// Default: 500ms.
    pub tick_interval_ms: u64,

    /// The size of inflights requests.
    ///
    /// Default: 102400
    pub max_inflight_requests: usize,

    /// Before a follower begin election, it must wait a randomly election ticks
    /// and does not receives any messages from leader.
    ///
    /// Default: 3.
    pub election_tick: usize,

    /// Limit the entries batched in an append message(in size). 0 means one
    /// entry per message.
    ///
    /// Default: 64KB
    pub max_size_per_msg: u64,

    /// Limit the total bytes per io batch requests.
    ///
    /// Default: 64KB
    pub max_io_batch_size: u64,

    /// Limit the number of inflights messages which send to one peer.
    ///
    /// Default: 10K
    pub max_inflight_msgs: usize,

    /// Log slow io requests if it exceeds the specified threshold.
    ///
    /// Default: disabled
    pub engine_slow_io_threshold_ms: Option<u64>,

    /// Enable recycle log files to reduce allocating overhead?
    ///
    /// Default: false
    pub enable_log_recycle: bool,

    #[serde(skip)]
    pub testing_knobs: RaftTestingKnobs,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct RootConfig {
    pub replicas_per_group: usize,
    /// Enable balance groups to match desired groups.
    ///
    /// Default: true
    pub enable_group_balance: bool,
    /// Logical bytes per user group above which placement prioritizes capacity
    /// relief.
    pub group_size_limit: u64,
    /// Allow Root to replace a healthy follower as a fallback for sustained
    /// disk pressure. Group repair is independent of this setting.
    ///
    /// Default: true
    pub enable_replica_balance: bool,
    /// Enable balance shards between groups.
    ///
    /// Default: true
    pub enable_shard_balance: bool,
    /// Balance approximate shard bytes between user groups before balancing
    /// shard counts. Requires current size and migration status reports.
    ///
    /// Default: true
    pub enable_shard_size_balance: bool,
    pub enable_read_balance: bool,
    pub enable_write_balance: bool,
    pub enable_cpu_balance: bool,
    pub enable_memory_balance: bool,
    pub enable_disk_balance: bool,
    pub enable_node_request_balance: bool,
    pub enable_hot_shard_split: bool,
    pub balance: BalanceConfig,
    /// Minimum allowed deviation from mean group size, in bytes. The policy
    /// uses the larger of this value and 10% of the mean.
    ///
    /// Default: 8 MiB
    pub shard_size_balance_tolerance_bytes: u64,
    /// Enable balance leaders between nodes.
    ///
    /// Default: true
    pub enable_leader_balance: bool,
    /// Enable split shards by dynamic size in auto.
    ///
    /// Default: true
    pub enable_auto_shard_split: bool,
    /// Scan for oversized shards and split them before placement needs them.
    ///
    /// Default: false
    pub enable_proactive_shard_split: bool,
    /// The max approximate bytes of a shard that can be moved directly.
    /// Larger shards are split before moving.
    ///
    /// Default: 64MB.
    pub move_shard_size_limit: u64,
    /// Enable merge shards by dynamic size in auto.
    ///
    /// Default: true
    pub enable_auto_shard_merge: bool,
    /// Both ranges must stay below this write QPS for the entire quiet period.
    pub shard_merge_write_qps: f64,
    pub shard_merge_quiet_period_sec: u64,
    /// Set the interval to determine whether a node is still alive, in seconds.
    ///
    /// Default: 30s
    pub liveness_threshold_sec: u64,
    /// Set the heartbeat scheduing intervals, in seconds.
    ///
    /// Default: 4s
    pub heartbeat_timeout_sec: u64,
    /// Set the task scheduling invervals, in seconds.
    ///
    /// Default: 3s.
    pub schedule_interval_sec: u64,
    /// MVCC versions older than this retention are safe to GC, in millis.
    ///
    /// Default: 0.
    pub mvcc_gc_retention_ms: u64,
    pub max_create_group_retry_before_rollback: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BalanceDimension {
    ReadUnits,
    WriteUnits,
    Cpu,
    Memory,
    LeaderCount,
    Disk,
    ShardSize,
    ReplicaCount,
    ShardCount,
}

impl BalanceDimension {
    pub(crate) const REQUESTS: [Self; 2] = [Self::ReadUnits, Self::WriteUnits];
    pub(crate) const ALL: [Self; 9] = [
        Self::ReadUnits,
        Self::WriteUnits,
        Self::Cpu,
        Self::Memory,
        Self::LeaderCount,
        Self::Disk,
        Self::ShardSize,
        Self::ReplicaCount,
        Self::ShardCount,
    ];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Cpu => "cpu",
            Self::Memory => "memory",
            Self::Disk => "disk",
            Self::ReadUnits => "read_units",
            Self::WriteUnits => "write_units",
            Self::ShardSize => "shard_size",
            Self::LeaderCount => "leader_count",
            Self::ReplicaCount => "replica_count",
            Self::ShardCount => "shard_count",
        }
    }

    pub(crate) fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|dimension| dimension.name() == name)
    }

    pub(crate) fn enabled(self, cfg: &RootConfig) -> bool {
        match self {
            Self::Cpu => cfg.enable_cpu_balance,
            Self::Memory => cfg.enable_memory_balance,
            Self::Disk => cfg.enable_disk_balance,
            Self::ReadUnits => cfg.enable_read_balance,
            Self::WriteUnits => cfg.enable_write_balance,
            Self::ShardSize => cfg.enable_shard_size_balance,
            Self::LeaderCount => cfg.enable_leader_balance,
            Self::ReplicaCount => cfg.enable_replica_balance,
            Self::ShardCount => cfg.enable_shard_balance,
        }
    }

    pub(crate) fn is_resource(self) -> bool {
        matches!(self, Self::Cpu | Self::Memory | Self::Disk)
    }

    pub(crate) fn request_index(self) -> Option<usize> {
        Self::REQUESTS.iter().position(|&kind| kind == self)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct BalanceConfig {
    /// Allow new ordinary automatic placement. Maintenance and repair still
    /// progress.
    pub automatic_placement: bool,
    pub policy_overrides: BTreeMap<String, bool>,
    /// Expiration in Unix milliseconds for holds on ordinary Group placement.
    pub group_holds: BTreeMap<u64, u64>,
    /// Maximum active placement jobs and concurrent Root placement steps.
    pub max_concurrent_tasks: std::num::NonZeroUsize,
    /// Bound estimated logical bytes reserved by concurrent placement copies.
    pub max_concurrent_copy_bytes: Option<std::num::NonZeroU64>,
    /// Highest priority first. Omitted dimensions follow in the default order.
    pub priority: Vec<BalanceDimension>,
    /// Resource deadlines are percentages, while other deadlines use the
    /// dimension's native unit. The shell accepts "unlimited" to clear a cap.
    pub deadlines: BTreeMap<BalanceDimension, Option<f64>>,
    /// Per-shard traffic thresholds used to classify neighboring ranges.
    pub hot_read_units_per_sec: f64,
    pub hot_write_units_per_sec: f64,
    /// Relative sustainable request throughput, keyed by catalog node ID.
    pub node_request_weights: BTreeMap<String, f64>,
    /// Percentage of the Root leader's worker capacity reserved for load
    /// spikes. Zero disables the Root-specific placement policy.
    pub root_worker_reserve_percent: f64,
    /// Nodes sharing a host or filesystem can name the same resource domain.
    pub resource_domains: BTreeMap<String, ResourceDomains>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct ResourceDomains {
    pub cpu: Option<String>,
    pub memory: Option<String>,
    pub disk: Option<String>,
}

impl Default for BalanceConfig {
    fn default() -> Self {
        Self {
            automatic_placement: true,
            policy_overrides: BTreeMap::new(),
            group_holds: BTreeMap::new(),
            max_concurrent_tasks: std::num::NonZeroUsize::new(8).unwrap(),
            max_concurrent_copy_bytes: None,
            priority: BalanceDimension::ALL.to_vec(),
            deadlines: BTreeMap::new(),
            hot_read_units_per_sec: 1000.,
            hot_write_units_per_sec: 1000.,
            node_request_weights: BTreeMap::new(),
            root_worker_reserve_percent: 15.,
            resource_domains: BTreeMap::new(),
        }
    }
}

impl RootConfig {
    fn balance_policy_mut(&mut self, name: &str) -> Option<&mut bool> {
        if name == "group_count" {
            return Some(&mut self.enable_group_balance);
        }
        Some(match BalanceDimension::parse(name)? {
            BalanceDimension::Cpu => &mut self.enable_cpu_balance,
            BalanceDimension::Memory => &mut self.enable_memory_balance,
            BalanceDimension::Disk => &mut self.enable_disk_balance,
            BalanceDimension::ReadUnits => &mut self.enable_read_balance,
            BalanceDimension::WriteUnits => &mut self.enable_write_balance,
            BalanceDimension::ShardSize => &mut self.enable_shard_size_balance,
            BalanceDimension::LeaderCount => &mut self.enable_leader_balance,
            BalanceDimension::ReplicaCount => &mut self.enable_replica_balance,
            BalanceDimension::ShardCount => &mut self.enable_shard_balance,
        })
    }
}

impl BalanceConfig {
    pub(crate) fn deadline(&self, dimension: BalanceDimension) -> Option<f64> {
        if dimension == BalanceDimension::ReplicaCount {
            return None;
        }
        self.deadlines
            .get(&dimension)
            .copied()
            .unwrap_or_else(|| dimension.is_resource().then_some(90.))
    }

    pub(crate) fn dimensions(&self, node_requests: bool) -> impl Iterator<Item = BalanceDimension> {
        use BalanceDimension::*;
        const REQUEST_FIRST: [BalanceDimension; BalanceDimension::ALL.len()] = [
            ReadUnits,
            WriteUnits,
            Cpu,
            Memory,
            Disk,
            ShardSize,
            LeaderCount,
            ReplicaCount,
            ShardCount,
        ];
        let mut seen = [false; BalanceDimension::ALL.len()];
        let order = if node_requests { REQUEST_FIRST.as_slice() } else { &self.priority };
        order
            .iter()
            .copied()
            .chain(BalanceDimension::ALL)
            .filter(move |kind| !std::mem::replace(&mut seen[*kind as usize], true))
    }

    pub(crate) fn request_weight(&self, node: u64) -> f64 {
        self.node_request_weights.get(&node.to_string()).copied().unwrap_or(1.)
    }

    pub(crate) fn validate_request_weights(&self) -> Result<(), crate::Error> {
        if !(0. ..100.).contains(&self.root_worker_reserve_percent) {
            return Err(crate::Error::InvalidArgument(
                "root_worker_reserve_percent must be in [0, 100)".into(),
            ));
        }
        for (node, &weight) in &self.node_request_weights {
            if node.parse::<u64>().ok().is_none_or(|id| id.to_string() != *node)
                || !weight.is_finite()
                || weight <= 0.
            {
                return Err(crate::Error::InvalidArgument(format!(
                    "invalid request weight for node {node}: {weight}"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn effective_root<'a>(
        &self,
        defaults: &'a RootConfig,
    ) -> std::borrow::Cow<'a, RootConfig> {
        if self.policy_overrides.is_empty() {
            return std::borrow::Cow::Borrowed(defaults);
        }
        let mut config = defaults.clone();
        for (name, &enabled) in &self.policy_overrides {
            if let Some(setting) = config.balance_policy_mut(name) {
                *setting = enabled;
            }
        }
        std::borrow::Cow::Owned(config)
    }

    pub(crate) fn set(&mut self, key: &str, value: &str) -> Result<(), crate::Error> {
        let invalid =
            || crate::Error::InvalidArgument(format!("invalid balancer setting {key}={value}"));
        if key == "automatic_placement" {
            self.automatic_placement = value.parse().map_err(|_| invalid())?;
            return Ok(());
        }
        if let Some(name) = key.strip_prefix("enabled.") {
            if name != "group_count" && BalanceDimension::parse(name).is_none() {
                return Err(invalid());
            }
            self.policy_overrides.insert(name.into(), value.parse().map_err(|_| invalid())?);
            return Ok(());
        }
        if let Some(group) = key.strip_prefix("hold.group.") {
            let group = group.parse().map_err(|_| invalid())?;
            self.group_holds.insert(group, value.parse().map_err(|_| invalid())?);
            return Ok(());
        }
        if key == "max_concurrent_copy_bytes" {
            self.max_concurrent_copy_bytes = if value == "unlimited" {
                None
            } else {
                Some(value.parse().map_err(|_| invalid())?)
            };
            return Ok(());
        }
        if key == "max_concurrent_tasks" {
            self.max_concurrent_tasks = value.parse().map_err(|_| invalid())?;
            return Ok(());
        }
        if key == "priority" {
            let mut priority = Vec::new();
            for name in value.split(',') {
                let kind = BalanceDimension::parse(name.trim()).ok_or_else(invalid)?;
                if priority.contains(&kind) {
                    return Err(invalid());
                }
                priority.push(kind);
            }
            self.priority = priority;
            return Ok(());
        }
        let kind =
            key.strip_prefix("deadline.").and_then(BalanceDimension::parse).ok_or_else(invalid)?;
        let deadline = if value.eq_ignore_ascii_case("unlimited") {
            None
        } else {
            let limit = value.parse::<f64>().map_err(|_| invalid())?;
            if !limit.is_finite() || limit < 0. || (kind.is_resource() && limit > 100.) {
                return Err(invalid());
            }
            Some(limit)
        };
        self.deadlines.insert(kind, deadline);
        Ok(())
    }
}

impl Default for NodeConfig {
    fn default() -> Self {
        NodeConfig {
            read_io_threads: 4,
            shard_chunk_size: 64 * 1024,
            shard_gc_keys: 256,
            mvcc_gc_keys: 256,
            mvcc_gc_interval_ms: 0,
            mvcc_gc_retention_ms: 0,
            replica: ReplicaConfig::default(),
            engine: EngineConfig::default(),
        }
    }
}

impl Default for ReplicaConfig {
    fn default() -> Self {
        ReplicaConfig {
            delete_shard_range_threshold: 128,
            testing_knobs: ReplicaTestingKnobs::default(),
        }
    }
}

impl Default for DbConfig {
    fn default() -> Self {
        DbConfig {
            max_background_jobs: adaptive_max_background_jobs(),
            max_sub_compactions: 1,
            max_manifest_file_size: 1 << 30,
            bytes_per_sync: 1 << 20,
            compaction_readahead_size: 0,
            use_direct_read: true,
            use_direct_io_for_flush_and_compaction: true,
            avoid_unnecessary_blocking_io: true,

            block_size: 16 << 10,
            block_cache_size: adaptive_block_cache_size(),
            write_buffer_size: 128 << 20,
            max_write_buffer_number: 5,
            min_write_buffer_number_to_merge: 1,

            num_levels: 7,
            compression_per_level: [
                DBCompressionType::None,
                DBCompressionType::None,
                DBCompressionType::Lz4,
                DBCompressionType::Lz4,
                DBCompressionType::Lz4,
                DBCompressionType::Zstd,
                DBCompressionType::Zstd,
            ],

            level0_file_num_compaction_trigger: 4,
            target_file_size_base: 64 << 20,
            max_bytes_for_level_base: 256 << 20,
            max_bytes_for_level_multiplier: 10.0,
            max_compaction_bytes: 0,
            level_compaction_dynamic_level_bytes: true,

            level0_stop_write_trigger: 36,
            level0_slowdown_writes_trigger: 20,
            soft_pending_compaction_bytes_limit: 64 << 30,
            hard_pending_compaction_bytes_limit: 256 << 30,

            rate_limiter_bytes_per_sec: 10 << 30,
            rate_limiter_refill_period: 100_000,
            rate_limiter_auto_tuned: true,

            mvcc_gc_retention_ms: 0,
        }
    }
}

impl RaftConfig {
    pub(crate) fn to_raft_config(&self, replica_id: u64, applied: u64) -> raft::Config {
        raft::Config {
            id: replica_id,
            election_tick: self.election_tick,
            heartbeat_tick: 1,
            applied,
            pre_vote: true,
            batch_append: true,
            check_quorum: true,
            max_size_per_msg: self.max_size_per_msg,
            max_inflight_msgs: self.max_inflight_msgs,
            max_committed_size_per_ready: self.max_io_batch_size,
            read_only_option: raft::ReadOnlyOption::Safe,
            ..Default::default()
        }
    }
}

impl Default for RaftConfig {
    fn default() -> Self {
        RaftConfig {
            tick_interval_ms: 500,
            max_inflight_requests: 102400,
            election_tick: 3,
            max_size_per_msg: 64 << 10,
            max_io_batch_size: 64 << 10,
            max_inflight_msgs: 10 * 1000,
            engine_slow_io_threshold_ms: None,
            enable_log_recycle: false,
            testing_knobs: RaftTestingKnobs::default(),
        }
    }
}

impl RootConfig {
    pub(crate) fn min_split_side_bytes(&self) -> u64 {
        (self.move_shard_size_limit / 64).max(1)
    }

    pub(crate) fn max_merged_shard_bytes(&self) -> u64 {
        // Leave room for the merged range to grow and still move as a whole.
        self.move_shard_size_limit / 2
    }

    pub(crate) fn validate(&self) -> Result<(), crate::Error> {
        if !self.shard_merge_write_qps.is_finite() || self.shard_merge_write_qps < 0. {
            return Err(crate::Error::InvalidArgument("invalid shard_merge_write_qps".into()));
        }
        self.balance.validate_request_weights()
    }

    pub fn heartbeat_interval(&self) -> Duration {
        Duration::from_secs(self.liveness_threshold_sec - self.heartbeat_timeout_sec)
    }

    pub(crate) fn stats_report_max_age(&self) -> Duration {
        Duration::from_secs(self.liveness_threshold_sec) + self.heartbeat_interval()
    }
}

impl Default for RootConfig {
    fn default() -> Self {
        Self {
            replicas_per_group: REPLICA_PER_GROUP,
            enable_group_balance: true,
            group_size_limit: 100 * 1024 * 1024 * 1024,
            enable_replica_balance: true,
            enable_shard_balance: true,
            enable_shard_size_balance: true,
            enable_read_balance: true,
            enable_write_balance: true,
            enable_cpu_balance: true,
            enable_memory_balance: true,
            enable_disk_balance: true,
            enable_node_request_balance: true,
            enable_hot_shard_split: true,
            balance: BalanceConfig::default(),
            shard_size_balance_tolerance_bytes: 8 * 1024 * 1024,
            enable_leader_balance: true,
            enable_auto_shard_split: true,
            enable_proactive_shard_split: false,
            move_shard_size_limit: 64 * 1024 * 1024,
            enable_auto_shard_merge: true,
            shard_merge_write_qps: 10.,
            shard_merge_quiet_period_sec: 180,
            liveness_threshold_sec: 30,
            heartbeat_timeout_sec: 4,
            schedule_interval_sec: 3,
            mvcc_gc_retention_ms: 0,
            max_create_group_retry_before_rollback: 10,
        }
    }
}

fn adaptive_block_cache_size() -> usize {
    if cfg!(test) {
        return 32 << 20;
    }

    use sysinfo::{MemoryRefreshKind, RefreshKind, System};
    let info = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::everything()),
    );
    (info.total_memory() / 2) as usize
}

fn adaptive_max_background_jobs() -> i32 {
    let cpus = std::thread::available_parallelism().map(usize::from).unwrap_or(1) as i32;
    cpus.clamp(2, 8)
}
