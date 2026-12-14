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

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use prometheus::core::Collector;
use prometheus::*;
use prometheus_static_metric::make_static_metric;
use sekas_api::server::v1::NodeStatus;

use super::allocator::BalanceDecision;
use super::schedule::Policy;
use crate::Server;
use crate::constants::ROOT_GROUP_ID;

make_static_metric! {
    struct NodeTotal: IntGauge {
        "type" => {
            all,
            alive,
            schedulable,
        }
    }
}

fn balancer_gauges() -> (GaugeVec, IntGaugeVec) {
    let values = GaugeVec::new(
        Opts::new(
            "root_balancer_value",
            "Load and limits from the latest complete balance observation",
        ),
        &["policy", "stat"],
    )
    .unwrap();
    let states = IntGaugeVec::new(
        Opts::new(
            "root_balancer_state",
            "Observed balance: 1 balanced, 0 imbalanced, -1 unknown, -2 disabled",
        ),
        &["policy"],
    )
    .unwrap();
    (values, states)
}

#[derive(Clone)]
pub struct RootCollector {
    shared: Arc<RootCollectorShared>,
}

struct RootCollectorShared {
    server: Server,
    descs: Vec<core::Desc>,

    is_root_leader: AtomicBool,

    nodes: NodeTotal,
    groups: IntGauge,
    replica_counts: IntGaugeVec,
    leader_counts: IntGaugeVec,
    shard_counts: IntGaugeVec,
    node_status: IntGaugeVec,
    node_cpu: GaugeVec,
    node_worker_busy: GaugeVec,
    node_memory: GaugeVec,
    node_disk: GaugeVec,
    scheduler_tasks: IntGaugeVec,
    heartbeat_success: GaugeVec,
    heartbeat_due: IntGauge,
    heartbeat_oldest: Gauge,
    locate_work: IntGaugeVec,
}

impl RootCollectorShared {
    fn new(namespace: &str, server: Server) -> Self {
        let mut descs = Vec::new();
        let nodes = {
            let nodes_vec = IntGaugeVec::new(
                Opts::new("cluster_node_total", "total nodes in cluster.").namespace(namespace),
                &["type"],
            )
            .unwrap();
            descs.extend(nodes_vec.desc().into_iter().cloned());
            NodeTotal::from(&nodes_vec)
        };
        let groups = IntGauge::with_opts(
            Opts::new("cluster_group_total", "total groups in cluster.").namespace(namespace),
        )
        .unwrap();
        descs.extend(groups.desc().into_iter().cloned());
        let replica_counts = IntGaugeVec::new(
            Opts::new("cluster_node_replica_total", "replica count for each node"),
            &["node"],
        )
        .unwrap();
        descs.extend(replica_counts.desc().into_iter().cloned());
        let leader_counts = IntGaugeVec::new(
            Opts::new("cluster_node_leader_total", "leader count for each node"),
            &["node"],
        )
        .unwrap();
        descs.extend(leader_counts.desc().into_iter().cloned());
        let shard_counts = IntGaugeVec::new(
            Opts::new("cluster_group_shard_total", "shard count for each group"),
            &["group"],
        )
        .unwrap();
        descs.extend(shard_counts.desc().into_iter().cloned());
        let node_status = IntGaugeVec::new(
            Opts::new("cluster_node_status_info", "Current catalog status of each node"),
            &["node", "status"],
        )
        .unwrap();
        let node_cpu = GaugeVec::new(
            Opts::new(
                "cluster_node_cpu_cores",
                "CPU usage and capacity in cores from fresh heartbeats",
            ),
            &["node", "kind"],
        )
        .unwrap();
        let node_worker_busy = GaugeVec::new(
            Opts::new(
                "cluster_node_worker_busy_percent",
                "Sekas runtime worker utilization from fresh heartbeats",
            ),
            &["node", "kind"],
        )
        .unwrap();
        let node_memory = GaugeVec::new(
            Opts::new("cluster_node_memory_bytes", "Host and Sekas memory from fresh heartbeats"),
            &["node", "kind"],
        )
        .unwrap();
        let node_disk = GaugeVec::new(
            Opts::new(
                "cluster_node_data_disk_bytes",
                "Capacity and used bytes of the data filesystem",
            ),
            &["node", "kind"],
        )
        .unwrap();
        let scheduler_tasks = IntGaugeVec::new(
            Opts::new("root_scheduler_tasks", "Placement tasks by their current execution state"),
            &["state"],
        )
        .unwrap();
        let heartbeat_success = GaugeVec::new(
            Opts::new(
                "root_heartbeat_last_success_timestamp_seconds",
                "Last successful node heartbeat seen by this Root leader",
            ),
            &["node"],
        )
        .unwrap();
        let heartbeat_due =
            IntGauge::new("root_heartbeat_due_nodes", "Scheduled node heartbeats already due")
                .unwrap();
        let heartbeat_oldest = Gauge::new(
            "root_heartbeat_oldest_due_seconds",
            "Time since the oldest scheduled heartbeat became due",
        )
        .unwrap();
        let locate_work = IntGaugeVec::new(
            Opts::new("root_locate_work_units", "Current and maximum admitted Locate work"),
            &["kind"],
        )
        .unwrap();
        let is_root_leader = false.into();
        let mut shared = Self {
            server,
            descs,
            nodes,
            groups,
            replica_counts,
            leader_counts,
            shard_counts,
            is_root_leader,
            node_status,
            node_cpu,
            node_worker_busy,
            node_memory,
            node_disk,
            scheduler_tasks,
            heartbeat_success,
            heartbeat_due,
            heartbeat_oldest,
            locate_work,
        };
        let status_descs: Vec<_> = shared
            .status_collectors()
            .into_iter()
            .flat_map(|collector| collector.desc().into_iter().cloned())
            .collect();
        shared.descs.extend(status_descs);
        let (values, states) = balancer_gauges();
        shared.descs.extend(values.desc().into_iter().chain(states.desc()).cloned());
        shared
    }

    fn status_collectors(&self) -> [&dyn Collector; 10] {
        [
            &self.node_status,
            &self.node_cpu,
            &self.node_worker_busy,
            &self.node_memory,
            &self.node_disk,
            &self.scheduler_tasks,
            &self.heartbeat_success,
            &self.heartbeat_due,
            &self.heartbeat_oldest,
            &self.locate_work,
        ]
    }
}

impl RootCollector {
    pub fn new(namespace: &str, server: Server) -> Self {
        let shared = Arc::new(RootCollectorShared::new(namespace, server));
        Self { shared }
    }

    fn collect_balancers(&self, metrics: &mut Vec<proto::MetricFamily>) {
        let root = &self.shared.server.root;
        let Ok(core) = root.shared.root_core() else {
            return;
        };
        let balance = root.scheduler.balance_status();
        let max_age =
            root.cfg.liveness_threshold_sec.max(root.cfg.schedule_interval_sec.saturating_mul(2));
        let recent = balance.observed_at.elapsed() < Duration::from_secs(max_age);
        // Keep the metric families local so concurrent scrapes each encode one
        // snapshot.
        let (values, states) = balancer_gauges();
        for (policy, decision) in balance.iter() {
            let name = policy.name();
            let balanced = match policy {
                Policy::GroupCount => balance.group_count.filter(|_| recent).map(|groups| {
                    values.with_label_values(&[name, "current"]).set(groups.current as f64);
                    values.with_label_values(&[name, "target"]).set(groups.target as f64);
                    groups.current >= groups.target
                }),
                Policy::Placement(_) => {
                    balance.fresh_observation(policy).filter(|_| recent).and_then(|observation| {
                        let balanced = observation.balanced?;
                        let load = observation.thresholds;
                        let (low, high) = observation.common_limits.unzip();
                        for (stat, value) in [
                            ("min", Some(load.min)),
                            ("avg", Some(load.avg)),
                            ("max", Some(load.max)),
                            ("low", low),
                            ("high", high),
                            ("deadline", observation.deadline),
                        ] {
                            if let Some(value) = value {
                                values.with_label_values(&[name, stat]).set(value);
                            }
                        }
                        Some(balanced)
                    })
                }
            };
            let state = if matches!(decision, BalanceDecision::Disabled) {
                -2
            } else {
                balanced.map_or(-1, i64::from)
            };
            states.with_label_values(&[name]).set(state);
        }
        if root.shared.root_core().is_ok_and(|active| active.term == core.term) {
            metrics.extend(values.collect());
            metrics.extend(states.collect());
        }
    }

    pub async fn try_refresh(&self) {
        let root = self.shared.server.root.to_owned();
        let Ok(core) = root.shared.root_core() else {
            self.shared.is_root_leader.store(false, Ordering::Relaxed);
            return;
        };
        if let Ok(info) = root.info().await {
            let (due, oldest) = root.heartbeat_queue.backlog().await;
            let schedule = root.scheduler.scheduler_status(sekas_rock::time::timestamp_millis());
            let successes = root.liveness.last_successful_heartbeats(core.term);
            let resources = root
                .cluster_stats
                .node_resources(std::time::Duration::from_secs(root.cfg.liveness_threshold_sec));
            let (work, capacity) = root.shared.locate.admitted_work();
            if !root.shared.root_core().is_ok_and(|active| active.term == core.term) {
                self.shared.is_root_leader.store(false, Ordering::Relaxed);
                return;
            }
            self.shared.heartbeat_due.set(due as i64);
            self.shared.heartbeat_oldest.set(oldest.as_secs_f64());
            for (state, count) in [
                ("ready", schedule.ready),
                ("running", schedule.running),
                ("waiting", schedule.waiting),
            ] {
                self.shared.scheduler_tasks.with_label_values(&[state]).set(count as i64);
            }
            self.shared.locate_work.with_label_values(&["used"]).set(work as i64);
            self.shared.locate_work.with_label_values(&["capacity"]).set(capacity as i64);
            // nodes count & status.
            self.shared.nodes.all.set(info.nodes.len() as i64);
            self.shared.nodes.alive.set(
                info.nodes
                    .iter()
                    .filter(|n| {
                        !matches!(
                            NodeStatus::try_from(n.status).unwrap(),
                            NodeStatus::Decommissioning | NodeStatus::Decommissioned
                        )
                    })
                    .count() as i64,
            );
            self.shared.nodes.schedulable.set(
                info.nodes
                    .iter()
                    .filter(|n| {
                        matches!(NodeStatus::try_from(n.status).unwrap(), NodeStatus::Active)
                    })
                    .count() as i64,
            );

            // groups count.
            self.shared.groups.set(info.groups.len() as i64);
            self.shared.shard_counts.reset();
            for g in &info.groups {
                if g.id == ROOT_GROUP_ID {
                    continue;
                }
                self.shared
                    .shard_counts
                    .with_label_values(&[&g.id.to_string()])
                    .set(g.shards.len() as i64);
            }

            // replica cnt & leader cnt.
            self.shared.replica_counts.reset();
            self.shared.leader_counts.reset();
            self.shared.node_status.reset();
            self.shared.node_cpu.reset();
            self.shared.node_worker_busy.reset();
            self.shared.node_memory.reset();
            self.shared.node_disk.reset();
            self.shared.heartbeat_success.reset();
            for n in &info.nodes {
                let id = n.id.to_string();
                self.shared
                    .node_status
                    .with_label_values(&[
                        &id,
                        NodeStatus::try_from(n.status).unwrap().as_str_name(),
                    ])
                    .set(1);
                if let Some(timestamp) = successes.get(&n.id) {
                    self.shared
                        .heartbeat_success
                        .with_label_values(&[&id])
                        .set(*timestamp as f64 / 1000.);
                }
                if let Some(usage) = resources.get(&n.id) {
                    if let Some(workers) = usage.workers {
                        self.shared
                            .node_worker_busy
                            .with_label_values(&[&id, "average"])
                            .set(workers.average_busy_percent);
                        self.shared
                            .node_worker_busy
                            .with_label_values(&[&id, "max"])
                            .set(workers.max_busy_percent);
                    }
                    for (kind, value) in [
                        ("host", usage.cpu_used),
                        ("process", usage.process_cpu_used),
                        ("capacity", Some(usage.cpu_capacity)),
                    ] {
                        if let Some(value) = value {
                            self.shared.node_cpu.with_label_values(&[&id, kind]).set(value);
                        }
                    }
                    for (kind, value) in [
                        ("host", usage.memory_used),
                        ("process", usage.process_memory_used),
                        ("capacity", usage.memory_capacity),
                    ] {
                        self.shared.node_memory.with_label_values(&[&id, kind]).set(value as f64);
                    }
                    if usage.disk_capacity > 0 {
                        self.shared
                            .node_disk
                            .with_label_values(&[&id, "used"])
                            .set(usage.disk_used as f64);
                        self.shared
                            .node_disk
                            .with_label_values(&[&id, "capacity"])
                            .set(usage.disk_capacity as f64);
                    }
                }
                self.shared
                    .replica_counts
                    .with_label_values(&[&n.id.to_string()])
                    .set(n.replicas.len() as i64);
                self.shared
                    .leader_counts
                    .with_label_values(&[&n.id.to_string()])
                    .set(n.leaders.len() as i64);
            }
            self.shared.is_root_leader.store(true, Ordering::Relaxed);
        } else {
            self.shared.is_root_leader.store(false, Ordering::Relaxed);
        }
    }
}

impl core::Collector for RootCollector {
    fn desc(&self) -> Vec<&core::Desc> {
        self.shared.descs.iter().collect()
    }

    fn collect(&self) -> Vec<proto::MetricFamily> {
        let mut mfs = Vec::new();
        if self.shared.is_root_leader.load(Ordering::Relaxed) && self.shared.server.root.is_root() {
            mfs.extend(self.shared.nodes.all.collect());
            mfs.extend(self.shared.nodes.alive.collect());
            mfs.extend(self.shared.nodes.schedulable.collect());
            mfs.extend(self.shared.groups.collect());
            mfs.extend(self.shared.replica_counts.collect());
            mfs.extend(self.shared.leader_counts.collect());
            mfs.extend(self.shared.shard_counts.collect());
            for collector in self.shared.status_collectors() {
                mfs.extend(collector.collect());
            }
            self.collect_balancers(&mut mfs);
        }
        mfs
    }
}
