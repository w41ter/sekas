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

use anyhow::Result;
use sekas_api::Epoch;
use sekas_rock::ascii::escape_bytes;
use sekas_schema::property::{REPLICAS_PER_GROUP, REPLICATION, TABLE_TYPE};
use sekas_server::admin::*;
use serde_json::Value;

use super::{AdminClient, Column, Kind, Scope, SystemTable, Table};

const GROUP_SCOPE: Scope<u64> = Scope::required("group_id", Value::as_u64);

pub(super) static SYSTEM_TABLES: &[&dyn SystemTable] = &[
    &Table::new("databases", &DATABASES, list_databases),
    &Table::scoped(
        "tables",
        &TABLES,
        Scope::required("database", |value| value.as_str().map(str::to_owned)),
        list_tables,
    ),
    &Table::new("groups", &GROUPS, list_groups),
    &Table::new("nodes", &NODES, list_nodes).with_aliases(&["node"]),
    &Table::scoped(
        "node_replicas",
        &NODE_REPLICAS,
        Scope::required("node_id", Value::as_u64),
        list_node_replicas,
    ),
    &Table::scoped(
        "node_maintenance",
        &NODE_MAINTENANCE,
        Scope::required("node_id", Value::as_u64),
        node_maintenance,
    ),
    &Table::scoped("shards", &SHARDS, GROUP_SCOPE, list_shards),
    &Table::scoped("replicas", &REPLICAS, GROUP_SCOPE, list_replicas),
    &Table::new("bad_replicas", &BAD_REPLICAS, list_bad_replicas),
    &Table::new("balancer", &BALANCER, list_balancer_policies),
    &Table::new("scheduler", &SCHEDULER, get_scheduler_status),
    &Table::new("configuration", &CONFIGURATION, list_configuration),
    &Table::new("scheduler_tasks", &SCHEDULER_TASKS, list_scheduler_tasks),
    &Table::new("jobs", &PLACEMENT_JOBS, list_placement_jobs),
    &Table::new("local_replicas", &LOCAL_REPLICAS, list_local_replicas),
    &Table::new("local_snapshots", &LOCAL_SNAPSHOTS, list_local_snapshots),
];

async fn list_databases(client: &AdminClient, (): ()) -> Result<Vec<DatabaseRow>> {
    let mut response: Catalog<DatabaseInfo> = client.get(path::DATABASES, &[]).await?;
    Ok(response
        .entries
        .into_iter()
        .map(|desc| CatalogRow { stats: response.stats.remove(&desc.id).unwrap_or_default(), desc })
        .collect())
}

async fn list_tables(client: &AdminClient, database: String) -> Result<Vec<TableRow>> {
    let mut response: Catalog<TableInfo> =
        client.get(path::TABLES, &[("database", &database)]).await?;
    Ok(response
        .entries
        .into_iter()
        .map(|desc| CatalogRow {
            stats: response.stats.remove(&desc.id).unwrap_or_default(),
            desc: (database.clone(), desc),
        })
        .collect())
}

async fn list_groups(client: &AdminClient, (): ()) -> Result<Vec<GroupSummary>> {
    Ok(client.get(path::GROUPS, &[]).await?)
}

async fn list_node_replicas(client: &AdminClient, node_id: u64) -> Result<Vec<NodeReplica>> {
    Ok(client.get(path::NODE_REPLICAS, &[("node_id", &node_id.to_string())]).await?)
}

async fn node_maintenance(client: &AdminClient, node_id: u64) -> Result<Vec<NodeMaintenance>> {
    Ok(vec![client.get(path::NODE_MAINTENANCE, &[("node_id", &node_id.to_string())]).await?])
}

async fn list_nodes(client: &AdminClient, (): ()) -> Result<Vec<NodeSummary>> {
    Ok(client.get(path::NODES, &[]).await?)
}

async fn list_shards(client: &AdminClient, group_id: u64) -> Result<Vec<ShardRow>> {
    Ok(client
        .get::<Vec<ShardSummary>>(path::SHARDS, &[("group_id", &group_id.to_string())])
        .await?
        .into_iter()
        .map(|summary| (group_id, summary))
        .collect())
}

async fn list_replicas(client: &AdminClient, group_id: u64) -> Result<Vec<ReplicaRow>> {
    Ok(client
        .get::<Vec<ReplicaSummary>>(path::REPLICAS, &[("group_id", &group_id.to_string())])
        .await?
        .into_iter()
        .map(|summary| (group_id, summary))
        .collect())
}

async fn list_bad_replicas(client: &AdminClient, (): ()) -> Result<Vec<BadReplicaSummary>> {
    Ok(client.get(path::BAD_REPLICAS, &[]).await?)
}

async fn list_configuration(client: &AdminClient, (): ()) -> Result<Vec<ConfigurationEntry>> {
    Ok(client.get(path::CONFIGURATION, &[]).await?)
}

async fn list_balancer_policies(client: &AdminClient, (): ()) -> Result<Vec<BalancerPolicyStatus>> {
    Ok(client.get(path::BALANCER, &[]).await?)
}

async fn get_scheduler_status(client: &AdminClient, (): ()) -> Result<Vec<SchedulerStatus>> {
    Ok(vec![client.get(path::SCHEDULER, &[]).await?])
}

async fn list_local_replicas(client: &AdminClient, (): ()) -> Result<Vec<LocalReplica>> {
    Ok(client.get_local(path::LOCAL_REPLICAS).await?)
}

async fn list_local_snapshots(client: &AdminClient, (): ()) -> Result<Vec<LocalSnapshot>> {
    Ok(list_local_replicas(client, ())
        .await?
        .into_iter()
        .flat_map(|replica| replica.snapshots)
        .collect())
}

async fn list_placement_jobs(client: &AdminClient, (): ()) -> Result<Vec<PlacementJobStatus>> {
    client.get(path::JOBS, &[]).await.map_err(Into::into)
}

async fn list_scheduler_tasks(client: &AdminClient, (): ()) -> Result<Vec<SchedulerTaskStatus>> {
    Ok(client.get(path::SCHEDULER_TASKS, &[]).await?)
}

macro_rules! column {
    ($name:ident : $kind:ident, $get:expr) => {
        Column { name: stringify!($name), kind: Kind::$kind, get: |row| ($get)(row).into() }
    };
}

struct CatalogRow<T> {
    desc: T,
    stats: AdminObjectStats,
}

type DatabaseRow = CatalogRow<DatabaseInfo>;
type TableRow = CatalogRow<(String, TableInfo)>;
type ShardRow = (u64, ShardSummary);
type ReplicaRow = (u64, ReplicaSummary);

macro_rules! rate {
    ($row:ident, $source:expr, $field:ident) => {
        ($source)($row).map(|rate| rate.$field)
    };
}

macro_rules! rates {
    ($row:ty, $source:expr) => {{
        [
            column!(read_qps: Float, |r: &$row| rate!(r, $source, read_qps)),
            column!(write_qps: Float, |r: &$row| rate!(r, $source, write_qps)),
            column!(read_bytes_per_sec: ByteRate, |r: &$row| rate!(r, $source, read_bytes_per_sec)),
            column!(write_bytes_per_sec: ByteRate, |r: &$row| rate!(r, $source, write_bytes_per_sec)),
        ]
    }};
}

const fn catalog_metrics<T>() -> [Column<CatalogRow<T>>; 8] {
    [
        column!(size_bytes: Bytes, |r: &CatalogRow<T>| r.stats.size_bytes),
        column!(read_qps: Float, |r: &CatalogRow<T>| r.stats.traffic.as_ref().map(|t| t.read_qps)),
        column!(write_qps: Float, |r: &CatalogRow<T>| r.stats.traffic.as_ref().map(|t| t.write_qps)),
        column!(num_shards: Unsigned, |r: &CatalogRow<T>| r.stats.num_shards),
        column!(read_bytes_per_sec: ByteRate, |r: &CatalogRow<T>| r.stats.traffic.as_ref().map(|t| t.read_bytes_per_sec)),
        column!(write_bytes_per_sec: ByteRate, |r: &CatalogRow<T>| r.stats.traffic.as_ref().map(|t| t.write_bytes_per_sec)),
        column!(read_units_per_sec: Float, |r: &CatalogRow<T>| r.stats.traffic.as_ref().and_then(|t| t.read_units_per_sec)),
        column!(write_units_per_sec: Float, |r: &CatalogRow<T>| r.stats.traffic.as_ref().and_then(|t| t.write_units_per_sec)),
    ]
}

const DATABASES: [Column<DatabaseRow>; 10] = {
    let [size, read, write, shards, read_bytes, write_bytes, read_units, write_units] =
        catalog_metrics();
    [
        column!(id: Unsigned, |r: &DatabaseRow| r.desc.id),
        column!(name: Text, |r: &DatabaseRow| r.desc.name.clone()),
        size,
        read,
        write,
        shards,
        read_bytes,
        write_bytes,
        read_units,
        write_units,
    ]
};

const TABLES: [Column<TableRow>; 15] = {
    let [size, read, write, shards, read_bytes, write_bytes, read_units, write_units] =
        catalog_metrics();
    [
        column!(id: Unsigned, |r: &TableRow| r.desc.1.id),
        column!(name: Text, |r: &TableRow| r.desc.1.name.clone()),
        column!(type: Text, |r: &TableRow| property(&r.desc.1, TABLE_TYPE)),
        column!(replication: Text, |r: &TableRow| property(&r.desc.1, REPLICATION)),
        column!(replicas_per_group: Text, |r: &TableRow| property(&r.desc.1, REPLICAS_PER_GROUP)),
        column!(properties: Text, |r: &TableRow| table_properties(&r.desc.1)),
        size,
        read,
        write,
        shards,
        read_bytes,
        write_bytes,
        read_units,
        write_units,
        column!(database: Text, |r: &TableRow| r.desc.0.clone()),
    ]
};

const GROUPS: [Column<GroupSummary>; 15] = {
    let [read, write, read_bytes, write_bytes] = rates!(GroupSummary, group_traffic);
    [
        column!(id: Unsigned, |g: &GroupSummary| g.id),
        column!(status: Text, |g: &GroupSummary| g.status.as_str()),
        column!(leader_node: Unsigned, |g: &GroupSummary| g.leader_node),
        column!(shard_epoch: Unsigned, |g: &GroupSummary| Epoch(g.epoch).shard_epoch()),
        column!(config_epoch: Unsigned, |g: &GroupSummary| Epoch(g.epoch).config_epoch()),
        column!(gc_version: Unsigned, |g: &GroupSummary| g.gc_version),
        column!(num_replicas: Unsigned, |g: &GroupSummary| g.num_replicas),
        column!(num_shards: Unsigned, |g: &GroupSummary| g.stats.as_ref().map(|s| s.num_shards)),
        column!(size_bytes: Bytes, |g: &GroupSummary| g.stats.as_ref().and_then(|s| s.size_bytes)),
        read,
        write,
        read_bytes,
        write_bytes,
        column!(detail: Text, |g: &GroupSummary| g.detail.clone()),
        column!(issues: Text, group_issues),
    ]
};

const SHARDS: [Column<ShardRow>; 10] = {
    let [read, write, read_bytes, write_bytes] = rates!(ShardRow, shard_traffic);
    [
        column!(id: Unsigned, |r: &ShardRow| r.1.shard.id),
        column!(table_id: Unsigned, |r: &ShardRow| r.1.shard.table_id),
        column!(start: Text, |r: &ShardRow| escape_bytes(&r.1.shard.start)),
        column!(end: Text, |r: &ShardRow| escape_bytes(&r.1.shard.end)),
        column!(size_bytes: Bytes, |r: &ShardRow| r.1.stats.size_bytes),
        read,
        write,
        read_bytes,
        write_bytes,
        column!(group_id: Unsigned, |r: &ShardRow| r.0),
    ]
};

const REPLICAS: [Column<ReplicaRow>; 7] = [
    column!(id: Unsigned, |r: &ReplicaRow| r.1.replica.id),
    column!(node_id: Unsigned, |r: &ReplicaRow| r.1.replica.node_id),
    column!(role: Text, |r: &ReplicaRow| r.1.replica.role.clone()),
    column!(wal_index: Unsigned, |r: &ReplicaRow| r.1.progress.as_ref().map(|p| p.wal_index)),
    column!(committed_index: Unsigned, |r: &ReplicaRow| r.1.progress.as_ref().map(|p| p.committed_index)),
    column!(applied_index: Unsigned, |r: &ReplicaRow| r.1.progress.as_ref().map(|p| p.applied_index)),
    column!(group_id: Unsigned, |r: &ReplicaRow| r.0),
];

const BAD_REPLICAS: [Column<BadReplicaSummary>; 5] = [
    column!(group_id: Unsigned, |r: &BadReplicaSummary| r.group_id),
    column!(replica_id: Unsigned, |r: &BadReplicaSummary| r.issue.replica.id),
    column!(node_id: Unsigned, |r: &BadReplicaSummary| r.issue.replica.node_id),
    column!(role: Text, |r: &BadReplicaSummary| r.issue.replica.role.clone()),
    column!(reason: Text, |r: &BadReplicaSummary| r.issue.reason.clone()),
];

const NODES: [Column<NodeSummary>; 26] = {
    let [read, write, read_bytes, write_bytes] = rates!(NodeSummary, node_traffic);
    [
        column!(id: Unsigned, |r: &NodeSummary| r.node.id),
        column!(status: Text, |r: &NodeSummary| r.node.status.clone()),
        column!(health: Text, |r: &NodeSummary| r.node.health.clone()),
        column!(addr: Text, |r: &NodeSummary| r.node.addr.clone()),
        column!(cpu_nums: Float, |r: &NodeSummary| r.node.cpu_nums),
        column!(leader_count: Unsigned, |r: &NodeSummary| r.leader_count),
        column!(replica_count: Unsigned, |r: &NodeSummary| r.node.replica_count),
        column!(bad_replica_count: Unsigned, |r: &NodeSummary| r.bad_replica_count),
        column!(cpu: Text, |r: &NodeSummary| display_cpu(r.resources.as_ref()?)),
        column!(mem: Text, |r: &NodeSummary| r.resources.as_ref().and_then(|u| display_storage(u.memory_used, u.memory_capacity))),
        column!(disk: Text, |r: &NodeSummary| r.resources.as_ref().and_then(|u| display_storage(u.disk_used, u.disk_capacity))),
        read,
        write,
        read_bytes,
        write_bytes,
        column!(read_units_per_sec: Float, |r: &NodeSummary| r.read_units_per_sec),
        column!(write_units_per_sec: Float, |r: &NodeSummary| r.write_units_per_sec),
        column!(request_weight: Float, |r: &NodeSummary| r.request_weight),
        column!(cpu_used: Float, |r: &NodeSummary| r.resources.as_ref().and_then(|u| u.cpu_used)),
        column!(cpu_capacity: Float, |r: &NodeSummary| r.resources.as_ref().map(|u| u.cpu_capacity)),
        column!(worker_busy_percent: Float, |r: &NodeSummary| r.resources.as_ref().and_then(|u| u.worker_busy_percent)),
        column!(max_worker_busy_percent: Float, |r: &NodeSummary| r.resources.as_ref().and_then(|u| u.max_worker_busy_percent)),
        column!(memory_used_bytes: Bytes, |r: &NodeSummary| r.resources.as_ref().map(|u| u.memory_used)),
        column!(memory_capacity_bytes: Bytes, |r: &NodeSummary| r.resources.as_ref().map(|u| u.memory_capacity)),
        column!(disk_used_bytes: Bytes, |r: &NodeSummary| r.resources.as_ref().map(|u| u.disk_used)),
        column!(disk_capacity_bytes: Bytes, |r: &NodeSummary| r.resources.as_ref().map(|u| u.disk_capacity)),
    ]
};

const NODE_REPLICAS: [Column<NodeReplica>; 5] = [
    column!(node_id: Unsigned, |r: &NodeReplica| r.node_id),
    column!(group_id: Unsigned, |r: &NodeReplica| r.group_id),
    column!(replica_id: Unsigned, |r: &NodeReplica| r.replica_id),
    column!(membership_role: Text, |r: &NodeReplica| r.membership_role.clone()),
    column!(size_bytes: Bytes, |r: &NodeReplica| r.size_bytes),
];

const LOCAL_REPLICAS: [Column<LocalReplica>; 13] = [
    column!(group_id: Unsigned, |r: &LocalReplica| r.group_id),
    column!(replica_id: Unsigned, |r: &LocalReplica| r.replica_id),
    column!(node_id: Unsigned, |r: &LocalReplica| r.node_id),
    column!(role: Text, |r: &LocalReplica| r.role.clone()),
    column!(term: Unsigned, |r: &LocalReplica| r.term),
    column!(leader_id: Unsigned, |r: &LocalReplica| r.leader_id),
    column!(epoch: Unsigned, |r: &LocalReplica| r.epoch),
    column!(gc_version: Unsigned, |r: &LocalReplica| r.gc_version),
    column!(first_index: Unsigned, |r: &LocalReplica| r.first_index),
    column!(wal_index: Unsigned, |r: &LocalReplica| r.wal_index),
    column!(committed_index: Unsigned, |r: &LocalReplica| r.committed_index),
    column!(applied_index: Unsigned, |r: &LocalReplica| r.applied_index),
    column!(peers: Text, |r: &LocalReplica| serde_json::to_string(&r.peers).ok()),
];

const LOCAL_SNAPSHOTS: [Column<LocalSnapshot>; 4] = [
    column!(replica_id: Unsigned, |r: &LocalSnapshot| r.replica_id),
    column!(snapshot_id: Text, |r: &LocalSnapshot| r.snapshot_id.clone()),
    column!(index: Unsigned, |r: &LocalSnapshot| r.index),
    column!(term: Unsigned, |r: &LocalSnapshot| r.term),
];

const PLACEMENT_JOBS: [Column<PlacementJobStatus>; 9] = [
    column!(id: Unsigned, |r: &PlacementJobStatus| r.id),
    column!(action: Text, |r: &PlacementJobStatus| r.action.clone()),
    column!(target: Text, |r: &PlacementJobStatus| r.target.clone()),
    column!(state: Text, |r: &PlacementJobStatus| r.state.clone()),
    column!(source: Text, |r: &PlacementJobStatus| r.source.clone()),
    column!(request_id: Text, |r: &PlacementJobStatus| r.request_id.clone()),
    column!(created_at_ms: Unsigned, |r: &PlacementJobStatus| r.created_at_ms),
    column!(finished_at_ms: Unsigned, |r: &PlacementJobStatus| r.finished_at_ms),
    column!(detail: Text, |r: &PlacementJobStatus| r.detail.clone()),
];

const NODE_MAINTENANCE: [Column<NodeMaintenance>; 9] = [
    column!(node_id: Unsigned, |r: &NodeMaintenance| r.node_id),
    column!(state: Text, |r: &NodeMaintenance| r.state.clone()),
    column!(target_state: Text, |r: &NodeMaintenance| r.target_state.as_str()),
    column!(leaders: Text, |r: &NodeMaintenance| format!("{:?}", r.leaders)),
    column!(leader_unknown: Text, |r: &NodeMaintenance| format!("{:?}", r.leader_unknown)),
    column!(replicas: Text, |r: &NodeMaintenance| format!("{:?}", r.replicas)),
    column!(quorum_at_risk: Text, |r: &NodeMaintenance| format!("{:?}", r.quorum_at_risk)),
    column!(degraded: Text, |r: &NodeMaintenance| format!("{:?}", r.degraded)),
    column!(evacuation: Text, |r: &NodeMaintenance| serde_json::to_string(&r.evacuation).ok()),
];

const CONFIGURATION: [Column<ConfigurationEntry>; 4] = [
    column!(key: Text, |r: &ConfigurationEntry| r.key.clone()),
    column!(value: Text, |r: &ConfigurationEntry| r.value.clone()),
    column!(source: Text, |r: &ConfigurationEntry| r.source.clone()),
    column!(mode: Text, |r: &ConfigurationEntry| r.mode.clone()),
];

const BALANCER: [Column<BalancerPolicyStatus>; 11] = [
    column!(policy: Text, |r: &BalancerPolicyStatus| r.policy.clone()),
    column!(enabled: Text, |r: &BalancerPolicyStatus| r.enabled.to_string()),
    column!(status: Text, |r: &BalancerPolicyStatus| r.status.as_str()),
    column!(priority: Unsigned, |r: &BalancerPolicyStatus| r.priority),
    column!(deadline: Float, |r: &BalancerPolicyStatus| r.deadline),
    column!(avg: Float, |r: &BalancerPolicyStatus| r.thresholds.as_ref().map(|t| t.avg)),
    column!(low: Float, |r: &BalancerPolicyStatus| r.thresholds.as_ref().map(|t| t.low)),
    column!(high: Float, |r: &BalancerPolicyStatus| r.thresholds.as_ref().map(|t| t.high)),
    column!(max: Float, |r: &BalancerPolicyStatus| r.thresholds.as_ref().map(|t| t.max)),
    column!(tolerance: Float, |r: &BalancerPolicyStatus| r.thresholds.as_ref().map(|t| t.tolerance)),
    column!(decision: Text, |r: &BalancerPolicyStatus| r.detail.clone()),
];

const SCHEDULER: [Column<SchedulerStatus>; 5] = [
    column!(automatic_placement: Text, |r: &SchedulerStatus| r.automatic_placement.to_string()),
    column!(ready: Unsigned, |r: &SchedulerStatus| r.ready),
    column!(running: Unsigned, |r: &SchedulerStatus| r.running),
    column!(waiting: Unsigned, |r: &SchedulerStatus| r.waiting),
    column!(background_jobs: Unsigned, |r: &SchedulerStatus| r.background_jobs),
];

const SCHEDULER_TASKS: [Column<SchedulerTaskStatus>; 8] = [
    column!(task: Text, |r: &SchedulerTaskStatus| r.kind.clone()),
    column!(target: Text, task_target),
    column!(state: Text, |r: &SchedulerTaskStatus| r.state.as_str()),
    column!(age_s: Unsigned, |r: &SchedulerTaskStatus| r.age_s),
    column!(error_retries: Unsigned, |r: &SchedulerTaskStatus| r.error_retries),
    column!(ready_in_s: Unsigned, |r: &SchedulerTaskStatus| r.ready_in_s),
    column!(balancer: Text, |r: &SchedulerTaskStatus| r.policy.clone()),
    column!(reason: Text, |r: &SchedulerTaskStatus| r.reason.clone()),
];

fn group_traffic(group: &GroupSummary) -> Option<&AdminTrafficRates> {
    group.stats.as_ref()?.traffic.as_ref()
}

fn shard_traffic(row: &ShardRow) -> Option<&AdminTrafficRates> {
    row.1.stats.traffic.as_ref()
}

fn node_traffic(row: &NodeSummary) -> Option<&AdminTrafficRates> {
    row.traffic.as_ref()
}

fn property(table: &TableInfo, key: &str) -> String {
    table.properties.get(key).cloned().unwrap_or_default()
}

fn table_properties(table: &TableInfo) -> String {
    let mut properties = table
        .properties
        .iter()
        .filter(|(key, _)| !matches!(key.as_str(), REPLICATION | REPLICAS_PER_GROUP | TABLE_TYPE))
        .map(|(key, value)| format!("{key}:{value}"))
        .collect::<Vec<_>>();
    properties.sort_unstable();
    properties.join(", ")
}

fn group_issues(group: &GroupSummary) -> Option<String> {
    let mut issues = Vec::new();
    if group.missing_voters > 0 {
        issues.push(format!("{} unfilled voter slots", group.missing_voters));
    }
    issues.extend(group.issues.iter().map(|issue| {
        let replica = &issue.replica;
        format!("r{}@n{} {}", replica.id, replica.node_id, issue.reason)
    }));
    (!issues.is_empty()).then(|| issues.join(", "))
}

fn task_target(task: &SchedulerTaskStatus) -> Option<String> {
    match task.target.as_ref()? {
        TaskTarget::Placement { job_id, description } => {
            Some(format!("job {job_id} {description}"))
        }
        TaskTarget::ReplicaChange { group_id, incoming, outgoing } => {
            let peers = |sign, replicas: &[ReplicaInfo]| {
                let mut replicas: Vec<_> = replicas.iter().collect();
                replicas.sort_unstable_by_key(|replica| replica.id);
                replicas
                    .into_iter()
                    .map(|replica| format!("{sign}r{}@n{}", replica.id, replica.node_id))
                    .collect::<Vec<_>>()
            };
            let replicas = peers('+', incoming)
                .into_iter()
                .chain(peers('-', outgoing))
                .collect::<Vec<_>>()
                .join(", ");
            Some(format!("g{group_id} {replicas}"))
        }
    }
}

fn display_cpu(usage: &ResourceUsage) -> Option<String> {
    let capacity = (usage.cpu_capacity > 0.).then(|| usage.cpu_capacity.to_string());
    (usage.cpu_used.is_some() || capacity.is_some()).then(|| {
        let used = usage.cpu_used.map_or_else(|| "-".to_owned(), |used| format!("{used:.2}"));
        format!("{used}/{}", capacity.as_deref().unwrap_or("-"))
    })
}

fn display_storage(used: u64, total: u64) -> Option<String> {
    const BYTES_PER_GIB: f64 = (1_u64 << 30) as f64;
    (total > 0).then(|| {
        format!("{:.2}/{:.2} GiB", used as f64 / BYTES_PER_GIB, total as f64 / BYTES_PER_GIB)
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use GroupStatus as Status;
    use serde_json::json;

    use super::super::{describe, find_table, system_tables_help};
    use super::*;
    use crate::shell::parser::{SelectStatement, Statement, parse};

    fn select(input: &str) -> SelectStatement {
        let Some(Statement::Select(stmt)) = parse(input).unwrap() else {
            panic!("expected SELECT statement");
        };
        stmt
    }

    #[test]
    fn select_filters_before_limiting_and_sorts_by_column_type() {
        let runtime = sekas_runtime::ExecutorOwner::new(1);
        runtime.executor().block_on(async {
            let table = Table::new("groups", &GROUPS, async |_: &(), ()| {
                let groups = [
                    (1, Status::Healing, Some((1 << 53) + 1), Some(2.5)),
                    (2, Status::Normal, Some(0), Some(10.0)),
                    (3, Status::Healing, None, None),
                    (4, Status::Healing, Some(1 << 53), Some(10.5)),
                    (u64::MAX, Status::Broken, None, Some(1.05)),
                ];
                Ok(groups
                    .into_iter()
                    .map(|(id, status, size_bytes, read_qps)| GroupSummary {
                        id,
                        status,
                        stats: Some(AdminObjectStats {
                            size_bytes,
                            traffic: read_qps.map(|read_qps| AdminTrafficRates {
                                read_qps,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .collect())
            });
            for (input, expected) in [
                ("WHERE status == 'HEALING' ORDER BY size_bytes LIMIT 2", &[4, 1][..]),
                ("WHERE status = 'HEALING' ORDER BY size_bytes DESC", &[1, 4, 3]),
                ("ORDER BY READ_QPS DESC", &[4, 2, 1, u64::MAX, 3]),
                ("ORDER BY status ASC", &[u64::MAX, 1, 3, 4, 2]),
                ("WHERE id != 4 ORDER BY id DESC", &[u64::MAX, 3, 2, 1]),
            ] {
                let stmt = select(&format!("SeLeCt ID FROM groups {input}"));
                let result = table.read(&stmt, &()).await.unwrap();
                assert_eq!(result.columns, ["id"]);
                let ids: Vec<_> =
                    result.rows.iter().map(|row| row.values[0].as_u64().unwrap()).collect();
                assert_eq!(ids, expected, "{input}");
            }
        });
    }

    #[test]
    fn byte_columns_compare_base_units_and_display_binary_units() {
        let runtime = sekas_runtime::ExecutorOwner::new(1);
        runtime.executor().block_on(async {
            let table = Table::new("groups", &GROUPS, async |_: &(), ()| {
                Ok([(1, 8192, 9.99 * 1024.0), (2, 1024, 10240.0), (3, 1536, 11000.0)]
                    .map(|(id, size_bytes, read_bytes_per_sec)| GroupSummary {
                        id,
                        stats: Some(AdminObjectStats {
                            size_bytes: Some(size_bytes),
                            traffic: Some(AdminTrafficRates {
                                read_bytes_per_sec,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .into_iter()
                    .chain([GroupSummary::default()])
                    .collect())
            });
            for threshold in ["10KiB", "10KiB/s", "10240"] {
                let stmt = select(&format!(
                    "SELECT size_bytes, read_bytes_per_sec FROM groups \
                     WHERE read_bytes_per_sec >= {threshold} ORDER BY read_bytes_per_sec DESC"
                ));
                let result = table.read(&stmt, &()).await.unwrap();
                assert_eq!(result.rows.len(), 2);
                assert_eq!(result.rows[0].values, [json!("1.50 KiB"), json!("10.74 KiB/s")]);
                assert_eq!(result.rows[1].values, [json!("1.00 KiB"), json!("10.00 KiB/s")]);
            }
            let stmt =
                select("SELECT id FROM groups WHERE size_bytes <= 1.5KiB ORDER BY size_bytes");
            let result = table.read(&stmt, &()).await.unwrap();
            assert_eq!(result.rows.len(), 2);
            assert_eq!(result.rows[0].values, [json!(2)]);
            assert_eq!(result.rows[1].values, [json!(3)]);

            for input in [
                "SELECT * FROM groups WHERE size_bytes = 0.1B",
                "SELECT * FROM groups WHERE size_bytes = 16EiB",
                "SELECT * FROM groups WHERE size_bytes = 1KiB/s",
                "SELECT * FROM groups WHERE read_bytes_per_sec >= 1e308EiB",
                "SELECT * FROM groups WHERE read_qps >= 10KiB",
            ] {
                assert!(table.read(&select(input), &()).await.is_err(), "{input}");
            }
        });
    }

    #[test]
    fn describe_and_help_use_the_registered_schema_and_scope() {
        let result = describe("RePlIcAs").unwrap();
        assert_eq!(result.columns, ["column", "type"]);
        assert_eq!(result.rows[2].values, [json!("role"), json!("text")]);
        assert_eq!(result.rows[6].values, [json!("group_id"), json!("uint64")]);
        let groups = describe("groups").unwrap();
        assert!(groups.rows.iter().any(|row| row.values == [json!("size_bytes"), json!("bytes")]));
        assert!(
            groups
                .rows
                .iter()
                .any(|row| { row.values == [json!("read_bytes_per_sec"), json!("bytes/s")] })
        );

        assert_eq!(find_table("NoDe").unwrap().info().name, "nodes");
        assert!(describe("unknown").is_err());
        let help = system_tables_help();
        for table in SYSTEM_TABLES {
            let info = table.info();
            assert!(help.lines().any(|line| line.split_whitespace().next() == Some(info.name)));
            if let Some(column) = info.required_filter {
                assert!(table.describe().rows.iter().any(|row| row.values[0] == column));
                assert!(
                    help.contains(&format!("{} (requires WHERE {column} = <value>)", info.name))
                );
            }
        }
    }

    #[test]
    fn select_validates_columns_and_required_equality_before_fetching() {
        let runtime = sekas_runtime::ExecutorOwner::new(1);
        runtime.executor().block_on(async {
            let table = Table::scoped(
                "replicas",
                &REPLICAS,
                GROUP_SCOPE,
                async |requested_group: &Mutex<Option<u64>>, group_id| {
                    *requested_group.lock().unwrap() = Some(group_id);
                    Ok(vec![(
                        group_id,
                        ReplicaSummary { replica: ReplicaInfo::default(), progress: None },
                    )])
                },
            );
            let fetched = Mutex::new(None);
            for input in [
                "SELECT missing FROM replicas WHERE group_id = 0",
                "SELECT * FROM replicas WHERE group_id = '0'",
                "SELECT * FROM replicas WHERE group_id = 0 ORDER BY missing LIMIT 0",
                "SELECT * FROM replicas LIMIT 0",
                "SELECT * FROM replicas WHERE node_id = 0",
                "SELECT * FROM replicas WHERE group_id >= 0",
            ] {
                assert!(table.read(&select(input), &fetched).await.is_err(), "{input}");
                assert_eq!(*fetched.lock().unwrap(), None);
            }

            let stmt = select("SELECT id FROM replicas WHERE group_id = 0 LIMIT 0");
            let result = table.read(&stmt, &fetched).await.unwrap();
            assert_eq!(result.columns, ["id"]);
            assert!(result.rows.is_empty());
            assert_eq!(*fetched.lock().unwrap(), None);

            let stmt = select("SELECT group_id FROM replicas WHERE GROUP_ID == 0");
            let result = table.read(&stmt, &fetched).await.unwrap();
            assert_eq!(*fetched.lock().unwrap(), Some(0));
            assert_eq!(result.rows[0].values, [json!(0)]);
        });
    }
}
