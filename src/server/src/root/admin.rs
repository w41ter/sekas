// Copyright 2024-present The Sekas Authors.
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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use futures::future::try_join_all;
use futures::try_join;
use sekas_api::GroupMetadata;
use sekas_api::server::v1::{
    DatabaseDesc, GetReplicaProgressRequest, NodeDesc, NodeResourceUsage, NodeStatus, ReplicaDesc,
    ReplicaProgress, ReplicaRole, TableDesc,
};
use sekas_rock::time::timestamp_millis;

use super::Root;
use super::allocator::BalanceDecision;
use super::schedule::{Policy, TaskState as SchedulerState};
use super::stats::{
    ClusterHealth, GroupHealth, ReplicaIssue, RequestUnits, ShowMetrics, ShowSnapshot, TrafficRates,
};
use crate::admin::{
    AdminObjectStats, AdminTrafficRates, BadReplicaSummary, BalancePolicyThresholds, BalanceStatus,
    BalancerPolicyStatus, ConfigurationEntry, GroupStatus, GroupSummary, NodeInfo, NodeMaintenance,
    NodeSummary, NodeTargetState, Progress, ReplicaInfo, ReplicaIssueStatus, ReplicaSummary,
    ResourceUsage, SchedulerStatus, SchedulerTaskStatus, SetConfiguration, ShardInfo, ShardSummary,
    TaskState, TaskTarget,
};
use crate::constants::ROOT_GROUP_ID;
use crate::{BalanceDimension, Error, Result};

impl Root {
    pub(crate) async fn ensure_leader(&self) -> Result<()> {
        self.schema()?.term().await?;
        Ok(())
    }

    pub(crate) async fn leader_addr_for_admin(&self) -> Option<String> {
        let transport = &self.shared.transport_manager;
        let node = transport.root_client().known_leader().await?;
        if node.id == self.current_node_id() {
            return None;
        }
        let addr = transport.address_resolver().find_node_addr(node.id).unwrap_or(node.addr);
        (!addr.is_empty()).then_some(addr)
    }

    pub(crate) async fn update_balance_config(&self, key: &str, value: &str) -> Result<()> {
        let value = value.trim();
        self.cfg.balance.clone().set(key, value)?;
        self.scheduler.configure_placement(key, Some(value)).await
    }

    pub(crate) async fn configuration(&self) -> Result<Vec<ConfigurationEntry>> {
        let overrides = self.schema()?.balance_overrides().await?;
        self.configuration_rows(&overrides)
    }

    pub(crate) async fn set_configuration(
        &self,
        req: SetConfiguration,
    ) -> Result<ConfigurationEntry> {
        let group_hold = req
            .key
            .strip_prefix("group.")
            .and_then(|key| key.strip_suffix(".automatic_placement_paused_until_ms"));
        let key = if let Some(group) = group_hold {
            let id = group
                .parse::<u64>()
                .map_err(|_| Error::InvalidArgument("invalid group ID".into()))?;
            if id.to_string() != group || self.schema()?.get_group_desc(id).await?.is_none() {
                return Err(Error::InvalidArgument(format!("group {group} does not exist")));
            }
            format!("hold.group.{group}")
        } else if req.key == "scheduler.automatic_placement" {
            "automatic_placement".to_owned()
        } else if let Some(key) = req.key.strip_prefix("balancer.").filter(|key| {
            matches!(*key, "max_concurrent_tasks" | "max_concurrent_copy_bytes")
                || key.starts_with("enabled.")
                || key
                    .strip_prefix("deadline.")
                    .and_then(BalanceDimension::parse)
                    .is_some_and(|kind| kind != BalanceDimension::ReplicaCount)
        }) {
            key.to_owned()
        } else {
            return Err(Error::InvalidArgument(format!("{} is not an online setting", req.key)));
        };

        let mut overrides = self.schema()?.balance_overrides().await?;
        if let Some(value) = &req.value {
            self.cfg.balance.clone().set(&key, value)?;
            overrides.insert(key.clone(), value.clone());
        } else {
            overrides.remove(&key);
        }
        let rows = self.configuration_rows(&overrides)?;
        let entry =
            rows.into_iter().find(|row| row.key == req.key).unwrap_or_else(|| ConfigurationEntry {
                key: req.key,
                value: None,
                source: "startup".into(),
                mode: "online".into(),
            });
        if !req.preview {
            self.scheduler.configure_placement(&key, req.value.as_deref()).await?;
        }
        Ok(entry)
    }

    fn configuration_rows(
        &self,
        overrides: &BTreeMap<String, String>,
    ) -> Result<Vec<ConfigurationEntry>> {
        let mut options = self.cfg.balance.clone();
        for (key, value) in overrides {
            options.set(key, value)?;
        }
        let config = options.effective_root(&self.cfg);
        let online = |key: String, stored_key: &str, value: String| ConfigurationEntry {
            key,
            value: Some(value),
            source: if overrides.contains_key(stored_key) { "override" } else { "startup" }.into(),
            mode: "online".into(),
        };
        let mut rows = vec![
            online(
                "scheduler.automatic_placement".into(),
                "automatic_placement",
                options.automatic_placement.to_string(),
            ),
            online(
                "balancer.max_concurrent_tasks".into(),
                "max_concurrent_tasks",
                options.max_concurrent_tasks.to_string(),
            ),
        ];
        rows.push(online(
            "balancer.max_concurrent_copy_bytes".into(),
            "max_concurrent_copy_bytes",
            options
                .max_concurrent_copy_bytes
                .map_or_else(|| "unlimited".into(), |bytes| bytes.to_string()),
        ));
        for policy in Policy::ALL {
            let key = format!("enabled.{}", policy.name());
            rows.push(online(format!("balancer.{key}"), &key, policy.enabled(&config).to_string()));
            if let Policy::Placement(kind) = policy
                && kind != BalanceDimension::ReplicaCount
            {
                let key = format!("deadline.{}", kind.name());
                let value = options
                    .deadline(kind)
                    .map_or_else(|| "unlimited".into(), |limit| limit.to_string());
                rows.push(online(format!("balancer.{key}"), &key, value));
            }
        }
        for (group, until) in options.group_holds {
            rows.push(online(
                format!("group.{group}.automatic_placement_paused_until_ms"),
                &format!("hold.group.{group}"),
                until.to_string(),
            ));
        }
        for (key, value) in [
            ("root.replicas_per_group", config.replicas_per_group.to_string()),
            ("root.schedule_interval_sec", config.schedule_interval_sec.to_string()),
            ("root.enable_node_request_balance", config.enable_node_request_balance.to_string()),
            (
                "root.balance.root_worker_reserve_percent",
                options.root_worker_reserve_percent.to_string(),
            ),
        ] {
            rows.push(ConfigurationEntry {
                key: key.into(),
                value: Some(value),
                source: "startup".into(),
                mode: "restart".into(),
            });
        }
        rows.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Ok(rows)
    }

    pub(crate) async fn list_balancer_policies(&self) -> Result<Vec<BalancerPolicyStatus>> {
        let schema = self.schema()?;
        schema.term().await?;
        let config = schema.balance_config(self.cfg.balance.clone()).await?;
        let effective = config.effective_root(&self.cfg);
        let paired = effective.enable_node_request_balance
            && effective.enable_read_balance
            && effective.enable_write_balance;
        let priorities: HashMap<_, _> = config
            .dimensions(effective.enable_node_request_balance)
            .filter(|kind| kind.enabled(&effective))
            .enumerate()
            .map(|(index, kind)| (kind as usize, (index + usize::from(!paired)).max(1) as u64))
            .collect();
        let snapshot = self.scheduler.balance_status();
        let mut policies: Vec<_> = snapshot
            .iter()
            .map(|(policy, report)| {
                let enabled = policy.enabled(&effective);
                let (status, detail) = match report {
                    _ if !enabled => (BalanceStatus::Disabled, None),
                    _ if !config.automatic_placement => {
                        (BalanceStatus::Deferred, Some("automatic placement is paused"))
                    }
                    BalanceDecision::Disabled => {
                        (BalanceStatus::Unknown, Some("awaiting first check"))
                    }
                    BalanceDecision::Unknown => {
                        (BalanceStatus::Unknown, Some("awaiting first check"))
                    }
                    BalanceDecision::Deferred(reason) => {
                        (BalanceStatus::Deferred, Some(reason.as_ref()))
                    }
                    BalanceDecision::Blocked(detail) => {
                        (BalanceStatus::Blocked, Some(detail.as_str()))
                    }
                    BalanceDecision::NoAction(detail) => {
                        (BalanceStatus::NoAction, Some(detail.as_str()))
                    }
                    BalanceDecision::ActionNeeded(detail) => {
                        (BalanceStatus::ActionNeeded, Some(detail.as_str()))
                    }
                    BalanceDecision::Error(detail) => (BalanceStatus::Error, Some(detail.as_str())),
                };
                let (priority, deadline) = match policy {
                    Policy::GroupCount => (effective.enable_group_balance.then_some(0), None),
                    Policy::Placement(kind) => {
                        (priorities.get(&(kind as usize)).copied(), config.deadline(kind))
                    }
                };
                let thresholds =
                    snapshot.thresholds(policy).map(|values| BalancePolicyThresholds {
                        avg: values.avg,
                        low: values.low,
                        high: values.high,
                        max: values.max,
                        tolerance: values.tolerance,
                    });
                BalancerPolicyStatus {
                    policy: policy.name().to_owned(),
                    enabled,
                    status,
                    priority,
                    deadline,
                    thresholds,
                    detail: detail.map(str::to_owned),
                }
            })
            .collect();
        policies.sort_by_key(|policy| policy.priority.unwrap_or(u64::MAX));
        Ok(policies)
    }

    pub(crate) async fn get_scheduler_status(&self) -> Result<SchedulerStatus> {
        let schema = self.schema()?;
        let config = schema.balance_config(self.cfg.balance.clone()).await?;
        let summary = self.scheduler.scheduler_status(timestamp_millis());
        Ok(SchedulerStatus {
            automatic_placement: config.automatic_placement,
            ready: summary.ready as u64,
            running: summary.running as u64,
            waiting: summary.waiting as u64,
            background_jobs: self.jobs.pending_jobs() as u64,
        })
    }

    pub(crate) async fn list_scheduler_tasks(&self) -> Result<Vec<SchedulerTaskStatus>> {
        self.schema()?.term().await?;
        let now = timestamp_millis();
        let mut tasks: Vec<_> = self
            .scheduler
            .task_statuses()
            .into_iter()
            .map(|task| {
                let state = match task.state(now) {
                    SchedulerState::Ready => TaskState::Ready,
                    SchedulerState::Running => TaskState::Running,
                    SchedulerState::Waiting => TaskState::Waiting,
                };
                SchedulerTaskStatus {
                    kind: task.kind.to_owned(),
                    target: Some(TaskTarget::Placement {
                        job_id: task.job_id,
                        description: task.target,
                    }),
                    state,
                    age_s: now.saturating_sub(task.created_at) / 1000,
                    error_retries: Some(task.retry_count),
                    ready_in_s: (task.fire_at > now).then(|| (task.fire_at - now).div_ceil(1000)),
                    policy: task.reason.policy.map(|p| p.name().to_owned()),
                    reason: Some(task.reason.detail.to_string()),
                }
            })
            .collect();
        tasks.extend(self.cluster_stats.replica_changes().into_iter().map(|repair| {
            SchedulerTaskStatus {
                kind: if repair.repair { "replica_repair" } else { "replica_change" }.to_owned(),
                target: Some(TaskTarget::ReplicaChange {
                    group_id: repair.group,
                    incoming: repair
                        .change
                        .incoming_replicas
                        .into_iter()
                        .map(replica_info)
                        .collect(),
                    outgoing: repair
                        .change
                        .outgoing_replicas
                        .into_iter()
                        .map(replica_info)
                        .collect(),
                }),
                state: TaskState::Running,
                age_s: repair.age_s,
                ..Default::default()
            }
        }));
        Ok(tasks)
    }

    pub(crate) async fn database_stats(
        &self,
        databases: &[DatabaseDesc],
    ) -> Result<HashMap<u64, AdminObjectStats>> {
        let tables = self.schema()?.list_table().await?;
        let metrics = self.table_metrics().await?;
        let mut db_stats = HashMap::<u64, ShowMetrics>::new();
        for table in tables {
            db_stats.entry(table.db).or_default().add(metrics_for_table(&metrics, table.id));
        }
        Ok(databases
            .iter()
            .map(|db| (db.id, object_stats(db_stats.get(&db.id).copied().unwrap_or_default())))
            .collect())
    }

    pub(crate) async fn table_stats(
        &self,
        tables: &[TableDesc],
    ) -> Result<HashMap<u64, AdminObjectStats>> {
        let metrics = self.table_metrics().await?;
        Ok(tables
            .iter()
            .map(|table| (table.id, object_stats(metrics_for_table(&metrics, table.id))))
            .collect())
    }

    async fn table_metrics(&self) -> Result<HashMap<u64, ShowMetrics>> {
        let groups = self.schema()?.list_group().await?;
        Ok(self.show_snapshot(&groups).tables(&groups))
    }

    pub(crate) async fn list_groups(&self) -> Result<Vec<GroupSummary>> {
        let schema = self.schema()?;
        let (groups, nodes) = try_join!(schema.list_group(), schema.list_node())?;
        let stats = self.show_snapshot(&groups);
        let repairs: HashSet<_> = self
            .cluster_stats
            .replica_changes()
            .into_iter()
            .filter_map(|change| change.repair.then_some(change.group))
            .collect();
        let health = self.show_cluster_health(&groups, &nodes);
        Ok(health
            .groups
            .into_iter()
            .map(|health| {
                let group = health.group;
                let missing = self.cfg.replicas_per_group.saturating_sub(health.voters);
                let (status, detail) =
                    group_status(&health, missing, repairs.contains(&group.desc.id));
                GroupSummary {
                    id: group.desc.id,
                    status,
                    leader_node: health.leader_node_id,
                    epoch: group.desc.epoch,
                    gc_version: group.desc.gc_version,
                    num_replicas: group.desc.replicas.len() as u64,
                    stats: Some(object_stats(stats.group(group))),
                    detail: detail.map(str::to_owned),
                    missing_voters: missing as u64,
                    issues: health.issues.into_iter().map(issue_from_health).collect(),
                }
            })
            .collect())
    }

    pub(crate) async fn list_bad_replicas(&self) -> Result<Vec<BadReplicaSummary>> {
        let schema = self.schema()?;
        let (groups, nodes) = try_join!(schema.list_group(), schema.list_node())?;
        let health = self.show_cluster_health(&groups, &nodes);
        Ok(health
            .groups
            .into_iter()
            .flat_map(|health| {
                health.issues.into_iter().map(move |issue| BadReplicaSummary {
                    group_id: health.group.desc.id,
                    issue: issue_from_health(issue),
                })
            })
            .collect())
    }

    pub(crate) async fn list_replicas(&self, group_id: u64) -> Result<Vec<ReplicaSummary>> {
        let schema = self.schema()?;
        let group =
            schema.get_group_desc(group_id).await?.ok_or_else(|| unknown_group(group_id))?;
        let timeout = Duration::from_secs(self.cfg.heartbeat_timeout_sec);
        let transport = &self.shared.transport_manager;
        let stats = &self.cluster_stats;
        try_join_all(group.replicas.into_iter().map(|replica| {
            let schema = &schema;
            async move {
                let progress = if let Some(node) = schema.get_node(replica.node_id).await?
                    && let Ok(client) = transport.get_node_client(node.addr)
                {
                    client
                        .get_replica_progress(
                            GetReplicaProgressRequest { group_id, replica_id: replica.id },
                            timeout,
                        )
                        .await
                        .ok()
                        .flatten()
                } else {
                    None
                };
                let progress = stats.display_replica_progress(group_id, &replica, progress);
                Ok(ReplicaSummary {
                    replica: replica_info(replica),
                    progress: progress.map(progress_info),
                })
            }
        }))
        .await
    }

    pub(crate) async fn list_shards(&self, group_id: u64) -> Result<Vec<ShardSummary>> {
        let group =
            self.schema()?.get_group(group_id).await?.ok_or_else(|| unknown_group(group_id))?;
        let stats = self.show_snapshot(std::slice::from_ref(&group));
        let mut shards: Vec<_> = group.shards.into_values().collect();
        shards.sort_unstable_by_key(|shard| shard.id);
        Ok(shards
            .into_iter()
            .map(|shard| ShardSummary {
                stats: object_stats(stats.shard(shard.id)),
                shard: {
                    let range = shard.range.unwrap_or_default();
                    ShardInfo {
                        id: shard.id,
                        table_id: shard.table_id,
                        start: range.start,
                        end: range.end,
                    }
                },
            })
            .collect())
    }

    pub(crate) async fn inspect_key(
        &self,
        req: crate::admin::KeyInspection,
    ) -> Result<crate::admin::KeyLocation> {
        use sekas_api::server::v1::group_request_union::Request;
        use sekas_api::server::v1::group_response_union::Response;
        use sekas_api::server::v1::{QueryIntentRequest, ShardKey, query_intent_result};

        let schema = self.schema()?;
        let database = schema
            .get_database(&req.database)
            .await?
            .ok_or_else(|| Error::DatabaseNotFound(req.database))?;
        let table = schema
            .get_table(database.id, &req.table)
            .await?
            .ok_or_else(|| Error::InvalidArgument(format!("unknown table {}", req.table)))?;
        let transport = &self.shared.transport_manager;
        let (group, shard) =
            transport.router().find_shard(table.id, &req.key).await.map_err(|error| {
                Error::InvalidArgument(format!("unable to resolve key route: {error}"))
            })?;
        let catalog_epoch = schema.get_group_desc(group.id).await?.map(|desc| desc.epoch);
        let intent = if let Some(start_version) = req.start_version {
            let response = transport
                .lazy_group_client(group.id)
                .request(&Request::QueryIntent(QueryIntentRequest {
                    start_version,
                    shard_keys: vec![ShardKey { shard_id: shard.id, user_key: req.key }],
                }))
                .await?;
            let Response::QueryIntent(response) = response else {
                return Err(Error::InvalidData("missing query-intent response".into()));
            };
            let result = response.shard_keys.into_iter().next().and_then(|item| item.result);
            Some(match result {
                Some(query_intent_result::Result::Found(intent)) => {
                    crate::admin::IntentInspection {
                        found: true,
                        async_commit: Some(intent.async_commit),
                        candidate_version: Some(intent.candidate_version),
                        deadline_ms: Some(intent.deadline_ms),
                    }
                }
                Some(query_intent_result::Result::Missing(_)) => crate::admin::IntentInspection {
                    found: false,
                    async_commit: None,
                    candidate_version: None,
                    deadline_ms: None,
                },
                Some(query_intent_result::Result::Error(error)) => return Err(error.into()),
                None => return Err(Error::InvalidData("missing query-intent result".into())),
            })
        } else {
            None
        };
        let leader = group.leader_state.and_then(|(replica, term)| {
            Some((replica, term, group.replicas.get(&replica)?.node_id))
        });
        Ok(crate::admin::KeyLocation {
            table_id: table.id,
            group_id: group.id,
            shard_id: shard.id,
            route_epoch: group.epoch,
            catalog_epoch,
            leader_replica: leader.map(|(replica, _, _)| replica),
            term: leader.map(|(_, term, _)| term),
            leader_node: leader.map(|(_, _, node)| node),
            intent,
        })
    }

    pub(crate) async fn replica_location(&self, id: u64) -> Result<crate::admin::ReplicaLocation> {
        let schema = self.schema()?;
        let node_id = schema
            .list_group()
            .await?
            .into_iter()
            .flat_map(|group| group.desc.replicas)
            .find(|replica| replica.id == id)
            .map(|replica| replica.node_id)
            .ok_or_else(|| Error::InvalidArgument(format!("replica {id} not found")))?;
        let node = schema
            .get_node(node_id)
            .await?
            .ok_or_else(|| Error::InvalidArgument(format!("node {node_id} not found")))?;
        Ok(crate::admin::ReplicaLocation { addr: node.addr })
    }

    pub(crate) async fn submit_manual_placement(
        &self,
        request: crate::admin::ManualPlacement,
    ) -> Result<crate::admin::PlacementSubmission> {
        self.scheduler.submit_manual(request).await
    }

    pub(crate) async fn retry_placement(
        &self,
        request: crate::admin::RetryPlacement,
    ) -> Result<crate::admin::PlacementSubmission> {
        self.scheduler.retry_manual(request).await
    }

    pub(crate) async fn cancel_placement(
        &self,
        id: u64,
    ) -> Result<crate::admin::PlacementJobStatus> {
        self.scheduler.cancel_manual(id).await
    }

    pub(crate) async fn placement_jobs(
        &self,
        id: Option<u64>,
    ) -> Result<Vec<crate::admin::PlacementJobStatus>> {
        let schema = self.schema()?;
        let jobs = match id {
            Some(id) => schema.get_job(id).await?.into_iter().collect(),
            None => schema.list_job().await?,
        };
        let mut jobs: Vec<_> =
            jobs.iter().filter_map(|job| self.scheduler.placement_status(job)).collect();
        jobs.sort_unstable_by_key(|job| job.id);
        Ok(jobs)
    }

    pub(crate) async fn check_restart(
        &self,
        mut nodes: Vec<u64>,
    ) -> Result<crate::admin::RestartImpact> {
        nodes.sort_unstable();
        nodes.dedup();
        if nodes.is_empty() {
            return Err(Error::InvalidArgument("specify at least one node".into()));
        }
        let schema = self.schema()?;
        let (groups, catalog_nodes) = try_join!(schema.list_group(), schema.list_node())?;
        let known: HashSet<_> = catalog_nodes.iter().map(|node| node.id).collect();
        if let Some(id) = nodes.iter().find(|id| !known.contains(id)) {
            return Err(Error::InvalidArgument(format!("node {id} does not exist")));
        }
        Ok(self.restart_impact(&groups, &catalog_nodes, nodes))
    }

    fn restart_impact(
        &self,
        groups: &[GroupMetadata],
        nodes: &[NodeDesc],
        offline_nodes: Vec<u64>,
    ) -> crate::admin::RestartImpact {
        let current = self.show_cluster_health(groups, nodes);
        let offline: HashSet<_> = offline_nodes.iter().copied().collect();
        let survivors: Vec<_> = nodes
            .iter()
            .filter(|node| {
                !offline.contains(&node.id) && current.reporting_nodes.contains(&node.id)
            })
            .cloned()
            .collect();
        let projected = self.show_cluster_health(groups, &survivors);
        let mut impact = crate::admin::RestartImpact { offline_nodes, ..Default::default() };
        for (before, after) in current.groups.into_iter().zip(projected.groups) {
            if !before.group.desc.replicas.iter().any(|r| offline.contains(&r.node_id)) {
                continue;
            }
            let group = before.group.desc.id;
            impact.affected_groups.push(group);
            match before.leader_node_id {
                Some(leader) if offline.contains(&leader) => impact.leaders.push(group),
                None => impact.leader_unknown.push(group),
                _ => {}
            }
            if !after.has_quorum {
                impact.quorum_at_risk.push(group);
            }
            if before.leader_node_id.is_none()
                || !before.issues.is_empty()
                || before.voters < self.cfg.replicas_per_group
            {
                impact.degraded.push(group);
            }
        }
        impact
    }

    pub(crate) async fn node_maintenance(
        &self,
        node_id: u64,
        target: Option<NodeTargetState>,
        preview: bool,
    ) -> Result<NodeMaintenance> {
        let schema = self.schema()?;
        let (groups, nodes) = try_join!(schema.list_group(), schema.list_node())?;
        let node = nodes
            .iter()
            .find(|node| node.id == node_id)
            .ok_or_else(|| Error::InvalidArgument(format!("node {node_id} does not exist")))?;
        let current = node.status();
        let mut state = current;
        let target_state = target.unwrap_or(match current {
            NodeStatus::Active => NodeTargetState::Active,
            NodeStatus::Draining | NodeStatus::Drained => NodeTargetState::Drained,
            NodeStatus::Evacuating | NodeStatus::Evacuated => NodeTargetState::Evacuated,
            NodeStatus::Decommissioning | NodeStatus::Decommissioned => {
                NodeTargetState::Decommissioned
            }
            NodeStatus::Cordoned => NodeTargetState::Cordoned,
        });
        if let Some(target) = target {
            if target != NodeTargetState::Decommissioned
                && matches!(current, NodeStatus::Decommissioning | NodeStatus::Decommissioned)
            {
                return Err(Error::InvalidArgument(format!(
                    "node {node_id} is {}",
                    current.as_str_name()
                )));
            }
            let next = match (target, current) {
                (NodeTargetState::Active, _) => NodeStatus::Active,
                (NodeTargetState::Cordoned, _) => NodeStatus::Cordoned,
                (NodeTargetState::Drained, NodeStatus::Drained) => NodeStatus::Drained,
                (NodeTargetState::Drained, _) => NodeStatus::Draining,
                (NodeTargetState::Evacuated, NodeStatus::Evacuated) => NodeStatus::Evacuated,
                (NodeTargetState::Evacuated, _) => NodeStatus::Evacuating,
                (NodeTargetState::Decommissioned, NodeStatus::Decommissioned) => current,
                (NodeTargetState::Decommissioned, NodeStatus::Evacuated)
                    if !groups.iter().any(|group| {
                        group.desc.replicas.iter().any(|replica| replica.node_id == node_id)
                    }) =>
                {
                    NodeStatus::Decommissioned
                }
                (NodeTargetState::Decommissioned, _) => {
                    return Err(Error::InvalidArgument(format!(
                        "node {node_id} must finish evacuation before decommissioning"
                    )));
                }
            };
            if !preview && next != current {
                let mut updated = node.clone();
                updated.status = next as i32;
                if !schema.replace_node(node, &updated).await? {
                    return Err(Error::InvalidArgument(format!(
                        "node {node_id} changed concurrently"
                    )));
                }
                self.scheduler.wake();
                state = next;
            }
        }

        let impact = self.restart_impact(&groups, &nodes, vec![node_id]);
        let evacuation =
            if target_state == NodeTargetState::Evacuated && !impact.affected_groups.is_empty() {
                self.scheduler.evacuation_preview(&schema, node_id).await?
            } else {
                Vec::new()
            };
        Ok(NodeMaintenance {
            node_id,
            state: state.as_str_name().into(),
            target_state,
            leaders: impact.leaders,
            leader_unknown: impact.leader_unknown,
            replicas: impact.affected_groups,
            quorum_at_risk: impact.quorum_at_risk,
            degraded: impact.degraded,
            evacuation,
        })
    }

    pub(crate) async fn node_replicas(
        &self,
        node_id: u64,
    ) -> Result<Vec<crate::admin::NodeReplica>> {
        let schema = self.schema()?;
        if schema.get_node(node_id).await?.is_none() {
            return Err(Error::InvalidArgument(format!("node {node_id} does not exist")));
        }
        let groups = schema.list_group().await?;
        let stats = self.show_snapshot(&groups);
        Ok(groups
            .iter()
            .flat_map(|group| {
                let size_bytes = stats.group(group).bytes;
                group.desc.replicas.iter().filter(move |replica| replica.node_id == node_id).map(
                    move |replica| crate::admin::NodeReplica {
                        node_id,
                        group_id: group.desc.id,
                        replica_id: replica.id,
                        membership_role: replica.role().as_str_name().into(),
                        size_bytes,
                    },
                )
            })
            .collect())
    }

    pub(crate) async fn list_nodes(&self) -> Result<Vec<NodeSummary>> {
        let schema = self.schema()?;
        let (groups, nodes) = try_join!(schema.list_group(), schema.list_node())?;
        let resources = self.cluster_stats.display_node_resources();
        let stats = self.show_snapshot(&groups);
        let health = self.show_cluster_health(&groups, &nodes);
        let mut bad_counts = HashMap::<u64, u64>::new();
        let mut node_rates = HashMap::<u64, Option<TrafficRates>>::new();
        let mut node_request_units = HashMap::<u64, RequestUnits>::new();
        let mut leader_counts = HashMap::<u64, u64>::new();
        for group in health.groups {
            for issue in group.issues {
                *bad_counts.entry(issue.replica.node_id).or_default() += 1;
            }
            if let Some(leader) = group.leader_node_id {
                *leader_counts.entry(leader).or_default() += 1;
                let total =
                    node_rates.entry(leader).or_insert_with(|| Some(TrafficRates::default()));
                let rates = stats.group(group.group).rates;
                *total = total.zip(rates).map(|(a, b)| a.add(b));
                if group.group.desc.id != ROOT_GROUP_ID {
                    let total = node_request_units.entry(leader).or_insert(RequestUnits::ZERO);
                    *total = total.add(rates.map(TrafficRates::request_units).unwrap_or_default());
                }
            }
        }
        Ok(nodes
            .into_iter()
            .map(|node| {
                let id = node.id;
                let reporting = health.reporting_nodes.contains(&id);
                let rates = node_rates
                    .get(&id)
                    .copied()
                    .unwrap_or_else(|| reporting.then(TrafficRates::default));
                let request_units = node_request_units.get(&id).copied().unwrap_or_else(|| {
                    if reporting { RequestUnits::ZERO } else { RequestUnits::default() }
                });
                NodeSummary {
                    node: NodeInfo {
                        id,
                        status: node.status().as_str_name().to_owned(),
                        health: if self.liveness.get(&id).is_dead() {
                            "UNREACHABLE"
                        } else if reporting {
                            "REPORTING"
                        } else {
                            "UNCONFIRMED"
                        }
                        .into(),
                        addr: node.addr,
                        cpu_nums: node.capacity.as_ref().map_or(0., |capacity| capacity.cpu_nums),
                        replica_count: node
                            .capacity
                            .as_ref()
                            .map_or(0, |capacity| capacity.replica_count),
                    },
                    leader_count: leader_counts.get(&id).copied().unwrap_or_default(),
                    bad_replica_count: bad_counts.get(&id).copied().unwrap_or_default(),
                    resources: resources.get(&id).map(resource_usage),
                    traffic: rates.map(|rates| AdminTrafficRates {
                        read_units_per_sec: None,
                        write_units_per_sec: None,
                        ..traffic_rates(rates)
                    }),
                    read_units_per_sec: request_units.read,
                    write_units_per_sec: request_units.write,
                    request_weight: self.cfg.balance.request_weight(id),
                }
            })
            .collect())
    }

    fn show_snapshot(&self, groups: &[GroupMetadata]) -> ShowSnapshot {
        let max_age = Duration::from_secs(self.cfg.liveness_threshold_sec);
        self.cluster_stats.show_snapshot(groups, max_age)
    }

    fn show_cluster_health<'a>(
        &self,
        groups: &'a [GroupMetadata],
        nodes: &[NodeDesc],
    ) -> ClusterHealth<'a> {
        let max_age = Duration::from_secs(self.cfg.liveness_threshold_sec);
        self.cluster_stats.cluster_health(groups, nodes, &self.liveness, max_age)
    }
}

fn group_status(
    health: &GroupHealth<'_>,
    missing_voters: usize,
    repairing: bool,
) -> (GroupStatus, Option<&'static str>) {
    if !health.has_quorum {
        (GroupStatus::Broken, Some("voter quorum unavailable"))
    } else if health.leader_node_id.is_none() {
        (GroupStatus::Unhealthy, Some("no leader reported"))
    } else if repairing {
        (GroupStatus::Healing, Some("replica repair in progress"))
    } else if missing_voters > 0 {
        (GroupStatus::Unhealthy, Some("unfilled voter slots"))
    } else if !health.issues.is_empty() {
        (GroupStatus::Unhealthy, Some("replicas have issues"))
    } else {
        (GroupStatus::Normal, None)
    }
}

fn unknown_group(group_id: u64) -> Error {
    Error::InvalidArgument(format!("no such group {group_id}"))
}

fn metrics_for_table(metrics: &HashMap<u64, ShowMetrics>, id: u64) -> ShowMetrics {
    metrics.get(&id).copied().unwrap_or(ShowMetrics::unavailable(0))
}

fn replica_info(replica: ReplicaDesc) -> ReplicaInfo {
    let role = ReplicaRole::try_from(replica.role).map_or("UNKNOWN", |role| role.as_str_name());
    ReplicaInfo { id: replica.id, node_id: replica.node_id, role: role.to_owned() }
}

fn issue_from_health(issue: ReplicaIssue) -> ReplicaIssueStatus {
    ReplicaIssueStatus { replica: replica_info(issue.replica), reason: issue.reason.to_owned() }
}

fn progress_info(progress: ReplicaProgress) -> Progress {
    Progress {
        wal_index: progress.wal_index,
        committed_index: progress.committed_index,
        applied_index: progress.applied_index,
    }
}

fn resource_usage(usage: &NodeResourceUsage) -> ResourceUsage {
    ResourceUsage {
        cpu_used: usage.cpu_used,
        cpu_capacity: usage.cpu_capacity,
        worker_busy_percent: usage.workers.map(|workers| workers.average_busy_percent),
        max_worker_busy_percent: usage.workers.map(|workers| workers.max_busy_percent),
        memory_used: usage.memory_used,
        memory_capacity: usage.memory_capacity,
        disk_used: usage.disk_used,
        disk_capacity: usage.disk_capacity,
    }
}

fn object_stats(metrics: ShowMetrics) -> AdminObjectStats {
    AdminObjectStats {
        num_shards: metrics.num_shards as u64,
        size_bytes: metrics.bytes,
        traffic: metrics.rates.map(traffic_rates),
    }
}

fn traffic_rates(rates: TrafficRates) -> AdminTrafficRates {
    AdminTrafficRates {
        read_qps: rates.read_qps,
        write_qps: rates.write_qps,
        read_bytes_per_sec: rates.read_bytes_per_sec,
        write_bytes_per_sec: rates.write_bytes_per_sec,
        read_units_per_sec: rates.read_units_per_sec,
        write_units_per_sec: rates.write_units_per_sec,
    }
}
