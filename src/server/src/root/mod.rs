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

mod admin;
mod allocator;
mod bg_job;
mod collector;
mod heartbeat;
mod liveness;
mod locate;
mod metrics;
mod schedule;
mod schema;
mod stats;
mod store;

use std::collections::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::*;
use std::task::Poll;
use std::time::Duration;

use log::{error, info, trace, warn};
use schedule::BackgroundJob;
use sekas_api::ALLOC_REPLICA_EPOCH_NOT_MATCH_KEYWORD;
use sekas_api::server::v1::report_request::GroupUpdates;
use sekas_api::server::v1::*;
use sekas_rock::time::timestamp_nanos;
use sekas_runtime::TaskGroup;
use sekas_schema::shard::{SHARD_MAX, SHARD_MIN};
use tokio::time::Instant;
use tokio_util::time::delay_queue;

use self::bg_job::Jobs;
pub use self::collector::RootCollector;
use self::diagnosis::Metadata;
use self::schedule::ReconcileScheduler;
pub(crate) use self::schema::*;
use self::stats::ClusterStats;
use self::store::RootStore;
use crate::constants::ROOT_GROUP_ID;
use crate::node::{Node, Replica, ReplicaRouteTable};
use crate::serverpb::v1::*;
use crate::transport::TransportManager;
use crate::{Config, Error, Result, RootConfig};

#[derive(Clone)]
pub struct Root {
    cfg: RootConfig,
    shared: Arc<RootShared>,
    alloc: Arc<allocator::Allocator>,
    liveness: Arc<liveness::Liveness>,
    scheduler: Arc<ReconcileScheduler>,
    heartbeat_queue: Arc<HeartbeatQueue>,
    cluster_stats: Arc<ClusterStats>,
    jobs: Arc<Jobs>,
    task_group: TaskGroup,
}

pub struct RootShared {
    transport_manager: TransportManager,
    node_ident: NodeIdent,
    local_addr: String,
    cfg_cpu_nums: u32,
    core: Mutex<Option<RootCore>>,
    locate: Arc<locate::LocateCatalog>,
}

impl RootShared {
    pub fn schema(&self) -> Result<Arc<Schema>> {
        let core = self.core.lock().unwrap();
        core.as_ref()
            .map(|c| c.schema.clone())
            .ok_or_else(|| Error::NotRootLeader(RootDesc::default(), 0, None))
    }

    fn root_core(&self) -> Result<RootCore> {
        self.core
            .lock()
            .expect("Poisoned")
            .as_ref()
            .cloned()
            .ok_or_else(|| Error::NotRootLeader(RootDesc::default(), 0, None))
    }
}

#[derive(Clone)]
struct RootCore {
    term: u64,
    schema: Arc<Schema>,
    next_txn_id: Arc<AtomicU64>,
    max_txn_id: Arc<AtomicU64>,
}

impl RootCore {
    async fn bump_txn_id(&self) -> Result<()> {
        let _timer = metrics::VERSION_RANGE_EXTENSION_DURATION.start_timer();
        let txn_id = std::cmp::max(self.max_txn_id.load(Ordering::Relaxed), timestamp_nanos());
        let next_txn_id = txn_id + 5000000000;
        self.schema.set_txn_id(next_txn_id).await.inspect_err(|_| {
            metrics::VERSION_RANGE_EXTENSION_FAILURES.inc();
        })?;
        self.max_txn_id.store(next_txn_id, Ordering::Release);
        Ok(())
    }
}

impl Root {
    pub(crate) async fn enqueue_test_leader_transfer(
        &self,
        inspected: &InspectGroupResponse,
        target: u64,
    ) -> Result<()> {
        use self::schedule::action::{Action, GroupVersion, PlacementJob, TransferLeader};

        let group = inspected.group.as_ref().expect("test must inspect a group");
        let job = PlacementJob {
            action: Some(Action::TransferLeader(TransferLeader {
                group: group.id,
                source: inspected.leader_id,
                target,
                version: GroupVersion { epoch: group.epoch, term: inspected.term },
                ..Default::default()
            })),
            reason: "Test leader transfer".into(),
            ..Default::default()
        };
        self.enqueue_test_placement(job).await
    }

    pub(crate) async fn enqueue_test_replica_move(
        &self,
        group: u64,
        outgoing: u64,
        target_node: u64,
    ) -> Result<()> {
        use self::schedule::action::{Action, MoveReplica, PlacementJob};

        self.enqueue_test_placement(PlacementJob {
            action: Some(Action::MoveReplica(MoveReplica {
                group,
                outgoing,
                target_node,
                ..Default::default()
            })),
            reason: "Test replica move".into(),
            ..Default::default()
        })
        .await
    }

    async fn enqueue_test_placement(&self, job: schedule::PlacementJob) -> Result<()> {
        let job = BackgroundJob {
            id: 0,
            job: Some(schedule::background_job::Job::Placement(Box::new(job))),
        };
        self.jobs.submit(job, false).await?;
        self.scheduler.wake();
        Ok(())
    }

    pub(crate) async fn poll_with_stats(&self, stats: Vec<GroupStats>) -> Result<()> {
        let schema = self.shared.schema()?;
        for group in stats {
            if let Some(sample) = group.sample.as_ref()
                && let Some(desc) = schema.get_group_desc(group.group_id).await?
                && let Some(replica) =
                    desc.replicas.iter().find(|replica| replica.id == sample.replica_id)
            {
                self.cluster_stats.handle_show_group_stats(&group, replica.node_id);
            }
        }
        self.scheduler.poll_and_schedule().await;
        self.scheduler.wake();
        Ok(())
    }

    pub(crate) fn new(
        transport_manager: TransportManager,
        node_ident: &NodeIdent,
        cfg: Config,
    ) -> Self {
        let local_addr = cfg.addr.clone();
        let cfg_cpu_nums = cfg.cpu_nums;
        let cluster_stats = Arc::new(ClusterStats::new(&cfg.root));
        let shared = Arc::new(RootShared {
            transport_manager,
            local_addr,
            cfg_cpu_nums,
            core: Mutex::new(None),
            node_ident: node_ident.to_owned(),
            locate: Default::default(),
        });
        let liveness =
            Arc::new(liveness::Liveness::new(Duration::from_secs(cfg.root.liveness_threshold_sec)));
        let alloc = Arc::new(allocator::Allocator::new(
            shared.clone(),
            liveness.clone(),
            cluster_stats.clone(),
            cfg.root.to_owned(),
        ));
        let heartbeat_queue = Arc::new(HeartbeatQueue::default());
        let jobs =
            Arc::new(Jobs::new(shared.to_owned(), alloc.to_owned(), heartbeat_queue.to_owned()));
        let sched_ctx = schedule::ScheduleContext::new(
            shared.clone(),
            alloc.clone(),
            heartbeat_queue.clone(),
            cluster_stats.clone(),
            jobs.to_owned(),
            cfg.root.to_owned(),
        );
        let scheduler = Arc::new(schedule::ReconcileScheduler::new(sched_ctx));
        Root {
            cfg: cfg.root,
            alloc,
            shared,
            liveness,
            scheduler,
            heartbeat_queue,
            cluster_stats,
            jobs,
            task_group: TaskGroup::default(),
        }
    }

    pub fn is_root(&self) -> bool {
        self.shared.core.lock().unwrap().is_some()
    }

    pub fn current_node_id(&self) -> u64 {
        self.shared.node_ident.node_id
    }

    pub async fn bootstrap(&self, node: &Node) -> Result<Vec<NodeDesc>> {
        self.task_group.add_task(sekas_runtime::spawn(self.clone().run_heartbeat()));
        self.task_group.add_task(sekas_runtime::spawn(self.clone().run_background_jobs()));
        let replica_table = node.replica_table().clone();
        self.task_group.add_task(sekas_runtime::spawn(self.clone().run_schedule(replica_table)));

        if let Some(replica) = node.replica_table().current_root_replica(None) {
            Schema::list_node_raw(&replica).await
        } else {
            Ok(vec![])
        }
    }

    pub fn schema(&self) -> Result<Arc<Schema>> {
        self.shared.schema()
    }

    // A Daemon task to:
    // - check root leadership
    // - schedule group/replica/shard
    // - schedule heartbeat sending
    async fn run_schedule(self, replica_table: ReplicaRouteTable) {
        let mut bootstrapped = false;
        loop {
            let root_replica = fetch_root_replica(&replica_table).await;

            // Wait the current root replica becomes a leader.
            if let Ok(Some(_)) = root_replica.on_leader("root", false).await {
                match self
                    .step_leader(
                        &self.shared.local_addr,
                        self.shared.cfg_cpu_nums,
                        root_replica,
                        &mut bootstrapped,
                    )
                    .await
                {
                    Ok(()) | Err(Error::NotLeader(..) | Error::NotRootLeader(..)) => {
                        // Step follower
                        continue;
                    }
                    Err(err) => {
                        todo!("handle error: {}", err)
                    }
                }
            }
        }
    }

    // A Deamon task to finish handle task scheduled in heartbeat_queue and
    // reschedule for next heartbeat.
    async fn run_heartbeat(self) {
        loop {
            if let Ok(core) = self.shared.root_core() {
                let _timer = metrics::HEARTBEAT_STEP_DURATION_SECONDS.start_timer();
                let nodes = self.heartbeat_queue.try_poll().await;
                if !nodes.is_empty() {
                    let _round = metrics::HeartbeatRound::start();
                    metrics::HEARTBEAT_TASK_QUEUE_SIZE.set(nodes.len() as i64);
                    if let Err(err) = self.send_heartbeat(&core, &nodes).await {
                        warn!("send heartbeat: {err:?}");
                    }
                }
            }
            sekas_runtime::time::sleep(Duration::from_secs(1)).await;
        }
    }

    async fn run_background_jobs(self) {
        let mut prune_at = Instant::now();
        loop {
            if let Ok(schema) = self.schema() {
                if let Err(err) = self.jobs.advance_jobs().await {
                    warn!("run background job: {err:?}");
                    sekas_runtime::time::sleep(Duration::from_secs(3)).await;
                    continue;
                }
                if Instant::now() >= prune_at {
                    prune_at = Instant::now() + Duration::from_secs(30);
                    if let Err(error) = schema.prune_schedule_history().await {
                        warn!("prune scheduling history: {error:?}");
                    }
                }
                if self.jobs.pending_jobs() == 0 {
                    let until_prune = prune_at.saturating_duration_since(Instant::now());
                    let _ =
                        sekas_runtime::time::timeout(until_prune, self.jobs.wait_more_jobs()).await;
                } else {
                    sekas_runtime::time::sleep(Duration::from_millis(250)).await;
                }
            } else {
                sekas_runtime::time::sleep(Duration::from_secs(1)).await;
            };
        }
    }

    async fn step_leader(
        &self,
        local_addr: &str,
        cfg_cpu_nums: u32,
        root_replica: Arc<Replica>,
        bootstrapped: &mut bool,
    ) -> Result<()> {
        let store = Arc::new(RootStore::new(root_replica.to_owned()));
        let mut schema = Schema::new(store.clone(), self.shared.locate.clone());
        let term = schema.term().await?;

        // Only when the program is initialized is it checked for bootstrap, after which
        // the leadership change does not need to check for whether bootstrap or
        // not.
        if !*bootstrapped {
            let cluster_id = self.shared.node_ident.cluster_id.clone();
            if let Err(err) = schema.try_bootstrap_root(local_addr, cfg_cpu_nums, cluster_id).await
            {
                metrics::BOOTSTRAP_FAIL_TOTAL.inc();
                error!("boostrap: {err:?}");
                panic!("boostrap cluster failure")
            }
            *bootstrapped = true;
        }

        let max_txn_id = schema.max_txn_id().await?;
        let root_core = RootCore {
            term,
            schema: Arc::new(schema.to_owned()),
            next_txn_id: Arc::new(AtomicU64::new(max_txn_id)),
            max_txn_id: Arc::new(AtomicU64::new(max_txn_id)),
        };
        root_core.bump_txn_id().await?;
        let nodes = schema.list_node().await?;
        self.jobs.on_step_leader(&schema).await?;

        let cloned_root_core = root_core.clone();
        let txn_bumper_handle = sekas_runtime::spawn(async move {
            const INTERVAL: Duration = Duration::from_secs(30);
            loop {
                sekas_runtime::time::sleep(INTERVAL).await;
                if let Err(err) = cloned_root_core.bump_txn_id().await {
                    warn!("bump txn id: {err:?}");
                    break;
                }
            }
        });

        self.scheduler.reset_status();
        {
            let mut core = self.shared.core.lock().unwrap();
            *core = Some(root_core.clone());
        }
        self::metrics::LEADER_STATE_INFO.set(1);

        self.cluster_stats.reset();
        self.heartbeat_queue.enable(true).await;

        let node_id = self.shared.node_ident.node_id;
        info!(
            "node {node_id} step root service leader, heartbeat_interval: {:?}, liveness_threshold: {:?}",
            self.cfg.heartbeat_interval(),
            Duration::from_secs(self.cfg.liveness_threshold_sec),
        );

        // try schedule a full cluster heartbeat when current node become new root
        // leader.
        self.heartbeat_queue
            .try_schedule(
                nodes.iter().map(|n| HeartbeatTask { node_id: n.id }).collect::<Vec<_>>(),
                Instant::now(),
            )
            .await;

        while matches!(root_replica.on_leader("root", true).await, Ok(Some(current)) if current == term)
        {
            let next_interval = self.scheduler.poll_and_schedule().await;
            self.scheduler.wait(next_interval).await;
        }
        info!("node {node_id} current root node drop leader");

        // After that, RootCore needs to be set to None before returning.
        drop(txn_bumper_handle);
        // Notify txn allocators to exit.
        root_core.max_txn_id.store(0, Ordering::Release);
        self.heartbeat_queue.enable(false).await;
        self.jobs.on_drop_leader();
        self.cluster_stats.reset();
        {
            self.liveness.reset();

            let mut core = self.shared.core.lock().unwrap();
            *core = None;
        }

        self::metrics::LEADER_STATE_INFO.set(0);
        for kind in crate::BalanceDimension::REQUESTS {
            self::metrics::record_request_load(kind, None, false);
        }

        Ok(())
    }

    pub async fn cordon_node(&self, node_id: u64) -> Result<()> {
        let schema = self.schema()?;
        let mut node_desc = schema
            .get_node(node_id)
            .await?
            .ok_or_else(|| crate::Error::InvalidArgument("node not found".into()))?;

        let current_status = NodeStatus::try_from(node_desc.status).unwrap();
        if !matches!(current_status, NodeStatus::Active) {
            return Err(crate::Error::InvalidArgument("node already cordoned".into()));
        }
        let old = node_desc.clone();
        node_desc.status = NodeStatus::Cordoned as i32;
        if !schema.replace_node(&old, &node_desc).await? {
            return Err(Error::InvalidArgument("node changed during cordon".into()));
        }
        Ok(())
    }

    pub async fn uncordon_node(&self, node_id: u64) -> Result<()> {
        let schema = self.schema()?;
        let mut node_desc = schema
            .get_node(node_id)
            .await?
            .ok_or_else(|| crate::Error::InvalidArgument("node not found".into()))?;

        let current_status = NodeStatus::try_from(node_desc.status).unwrap();
        if !matches!(
            current_status,
            NodeStatus::Cordoned
                | NodeStatus::Draining
                | NodeStatus::Drained
                | NodeStatus::Decommissioned
        ) {
            return Err(crate::Error::InvalidArgument("node status unsupport uncordon".into()));
        }

        let old = node_desc.clone();
        node_desc.status = NodeStatus::Active as i32;
        if !schema.replace_node(&old, &node_desc).await? {
            return Err(Error::InvalidArgument("node changed during uncordon".into()));
        }
        Ok(())
    }

    pub async fn begin_drain(&self, node_id: u64) -> Result<()> {
        let schema = self.schema()?;

        let mut node_desc = schema
            .get_node(node_id)
            .await?
            .ok_or_else(|| crate::Error::InvalidArgument("node not found".into()))?;

        let current_status = NodeStatus::try_from(node_desc.status).unwrap();
        if !matches!(current_status, NodeStatus::Cordoned) {
            return Err(crate::Error::InvalidArgument(
                "only in cordoned status node can be drain".into(),
            ));
        }

        let old = node_desc.clone();
        node_desc.status = NodeStatus::Draining as i32;
        if !schema.replace_node(&old, &node_desc).await? {
            return Err(Error::InvalidArgument("node changed during drain".into()));
        }

        Ok(())
    }

    pub async fn node_status(&self, node_id: u64) -> Result<NodeStatus> {
        let schema = self.schema()?;
        let node_desc = schema
            .get_node(node_id)
            .await?
            .ok_or_else(|| crate::Error::InvalidArgument("node not found".into()))?;

        let current_status = NodeStatus::try_from(node_desc.status).unwrap();

        Ok(current_status)
    }

    pub async fn nodes(&self) -> Option<u64> {
        if let Ok(schema) = self.shared.schema() {
            if let Ok(nodes) = schema.list_node().await {
                return Some(nodes.len() as u64);
            }
        }
        None
    }

    pub async fn job_state(&self) -> Result<String> {
        use serde_json::json;

        let schema = self.schema()?;
        let ongoing_jobs = schema.list_job().await?;
        let history_jobs = schema.list_history_job().await?;
        let (ongoing_placement, completed_placement): (Vec<_>, Vec<_>) =
            ongoing_jobs.iter().partition(|job| job.is_active());
        let ongoing = ongoing_placement.into_iter().map(BackgroundJob::to_json).collect::<Vec<_>>();
        let history = history_jobs
            .iter()
            .chain(completed_placement)
            .map(BackgroundJob::to_json)
            .collect::<Vec<_>>();
        Ok(json!({"ongoing": ongoing, "history": history}).to_string())
    }

    pub async fn info(&self) -> Result<Metadata> {
        let schema = self.schema()?;
        let nodes = schema.list_node().await?;
        let groups = schema.list_group().await?;
        let replicas = groups
            .iter()
            .filter(|g| g.desc.id != ROOT_GROUP_ID)
            .flat_map(|g| g.desc.replicas.iter().map(|r| (r, g.desc.id)).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        let states = schema.list_replica_state().await?;
        let dbs = schema.list_database().await?;
        let tables = schema.list_table().await?;

        let balanced = !self.scheduler.need_reconcile();
        let scheduler_tasks = self.scheduler.pending_tasks();
        let ongoing_jobs = self.jobs.pending_jobs();
        let groups_ready = groups.iter().all(|group| {
            group.desc.replicas.len() == self.cfg.replicas_per_group
                && group
                    .desc
                    .replicas
                    .iter()
                    .all(|replica| replica.role == ReplicaRole::Voter as i32)
                && states.iter().any(|state| {
                    state.group_id == group.desc.id && state.role == RaftRole::Leader as i32
                })
        });
        let stable = balanced && groups_ready && scheduler_tasks == 0 && ongoing_jobs == 0;

        use diagnosis::*;

        Ok(Metadata {
            nodes: nodes
                .iter()
                .map(|n| {
                    let replicas = replicas
                        .iter()
                        .filter(|(r, _)| r.node_id == n.id)
                        .map(|(r, g)| NodeReplica {
                            id: r.id,
                            group: g.to_owned(),
                            replica_role: r.role,
                            raft_role: states
                                .iter()
                                .find(|s| s.replica_id == r.id)
                                .map(|s| s.role)
                                .unwrap_or(-1),
                        })
                        .collect::<Vec<_>>();
                    let leaders = replicas
                        .iter()
                        .filter(|r| r.raft_role == RaftRole::Leader as i32)
                        .cloned()
                        .collect::<Vec<_>>();
                    Node { id: n.id, addr: n.addr.to_owned(), replicas, leaders, status: n.status }
                })
                .collect::<Vec<_>>(),
            databases: dbs
                .iter()
                .map(|d| Database {
                    id: d.id,
                    name: d.name.to_owned(),
                    tables: tables
                        .iter()
                        .filter(|c| c.db == d.id)
                        .map(|c| Table { id: c.id, name: c.name.to_owned() })
                        .collect::<Vec<_>>(),
                })
                .collect::<Vec<_>>(),
            groups: groups
                .iter()
                .map(|g| Group {
                    id: g.desc.id,
                    epoch: g.desc.epoch,
                    replicas: g
                        .desc
                        .replicas
                        .iter()
                        .map(|r| {
                            let s = states.iter().find(|s| s.replica_id == r.id);
                            GroupReplica {
                                id: r.id,
                                node: r.node_id,
                                replica_role: r.role,
                                raft_role: s.map(|s| s.role).unwrap_or(-1),
                                term: s.map(|s| s.term).unwrap_or(0),
                            }
                        })
                        .collect::<Vec<_>>(),
                    shards: {
                        let mut shards: Vec<_> = g
                            .shards
                            .values()
                            .map(|s| {
                                let range = s.range.as_ref().unwrap();
                                let range = format!("range: {:?} to {:?}", range.start, range.end);
                                GroupShard { id: s.id, table: s.table_id, range }
                            })
                            .collect();
                        shards.sort_unstable_by_key(|shard| shard.id);
                        shards
                    },
                })
                .collect::<Vec<_>>(),
            balanced,
            groups_ready,
            scheduler_tasks,
            ongoing_jobs,
            stable,
        })
    }
}

impl Root {
    pub async fn create_database(&self, name: String) -> Result<DatabaseDesc> {
        let desc = self
            .schema()?
            .create_database(DatabaseDesc { name: name.to_owned(), ..Default::default() })
            .await?;
        info!("create database. database_id={}, database={}", desc.id, name);
        Ok(desc)
    }

    pub async fn update_database(&self, desc: DatabaseDesc) -> Result<DatabaseDesc> {
        if desc.id == sekas_schema::system::db::ID {
            return Err(Error::InvalidArgument("not support update system database".into()));
        }
        let desc = self.schema()?.update_database(desc).await?;
        info!("update database. database_id={}, database={}", desc.id, desc.name);
        Ok(desc)
    }

    pub async fn delete_database(&self, name: &str) -> Result<()> {
        let db = self.get_database(name).await?;
        if db.is_none() {
            return Err(Error::DatabaseNotFound(name.to_owned()));
        }
        let db = db.unwrap();
        if db.id == sekas_schema::system::db::ID {
            return Err(Error::InvalidArgument("not support delete system database".into()));
        }
        self.jobs.submit_purge_database_job(db.id, db.name.to_owned(), false).await?;
        let schema = self.schema()?;
        schema.delete_database(&db).await?;
        info!("delete database. database={name}");
        Ok(())
    }

    pub async fn create_table(&self, name: String, database: String) -> Result<TableDesc> {
        let schema = self.schema()?;
        let db = schema
            .get_database(&database)
            .await?
            .ok_or_else(|| Error::DatabaseNotFound(database.to_owned()))?;
        let mut properties = sekas_schema::system::table::default_user_properties();
        properties.insert(
            sekas_schema::property::REPLICAS_PER_GROUP.to_owned(),
            self.cfg.replicas_per_group.to_string(),
        );

        let table = schema
            .prepare_create_table(TableDesc {
                name: name.to_owned(),
                db: db.id,
                properties,
                ..Default::default()
            })
            .await?;
        info!("prepare create table. database={database}, table={table:?}, table_id={}", table.id);

        self.do_create_table(schema.to_owned(), table.to_owned()).await?;

        Ok(table)
    }

    pub async fn update_table(&self, table: TableDesc) -> Result<TableDesc> {
        if table.id < sekas_schema::FIRST_USER_TABLE_ID {
            return Err(Error::InvalidArgument("unsupported update system table".into()));
        }
        let table = self.schema()?.update_table(table).await?;
        info!(
            "update table. database_id={}, table={}, table_id={}",
            table.db, table.name, table.id
        );
        Ok(table)
    }

    async fn do_create_table(&self, schema: Arc<Schema>, table: TableDesc) -> Result<()> {
        let wait_create = {
            let range = RangePartition { start: SHARD_MIN.to_owned(), end: SHARD_MAX.to_owned() };
            let id = schema.next_shard_id().await?;
            vec![ShardDesc { id, table_id: table.id, range: Some(range), group_id: 0 }]
        };

        self.jobs.submit_create_table_job(table, wait_create).await
    }

    pub async fn delete_table(&self, name: &str, database: &DatabaseDesc) -> Result<()> {
        let schema = self.schema()?;
        let db = self
            .get_database(&database.name)
            .await?
            .ok_or_else(|| Error::DatabaseNotFound(database.name.clone()))?;
        let table = schema.get_table(db.id, name).await?;
        if let Some(table) = table {
            let table_id = table.id;
            if table_id < sekas_schema::FIRST_USER_TABLE_ID {
                return Err(Error::InvalidArgument("unsupported delete system table".into()));
            }
            self.jobs.submit_purge_table_job(&db, &table, false).await?;
            schema.delete_table(table).await?;
        }
        info!("delete table, database {}, table={}", database.name, name);
        Ok(())
    }

    pub async fn list_database(&self) -> Result<Vec<DatabaseDesc>> {
        self.schema()?.list_database().await
    }

    pub async fn get_database(&self, name: &str) -> Result<Option<DatabaseDesc>> {
        self.schema()?.get_database(name).await
    }

    pub async fn list_table(&self, database: &DatabaseDesc) -> Result<Vec<TableDesc>> {
        let schema = self.schema()?;
        let db = schema
            .get_database(&database.name)
            .await?
            .ok_or_else(|| Error::DatabaseNotFound(database.name.clone()))?;
        Ok(schema.list_table().await?.iter().filter(|c| c.db == db.id).cloned().collect::<Vec<_>>())
    }

    pub async fn get_table(
        &self,
        name: &str,
        database: &DatabaseDesc,
    ) -> Result<Option<TableDesc>> {
        let db = self
            .get_database(&database.name)
            .await?
            .ok_or_else(|| Error::DatabaseNotFound(database.name.clone()))?;
        self.schema()?.get_table(db.id, name).await
    }

    pub async fn locate(&self, request: LocateRequest) -> Result<LocateResponse> {
        let core = self.shared.root_core()?;
        self.shared.locate.locate(&core.schema, core.term, request).await
    }

    pub async fn join(
        &self,
        addr: String,
        capacity: NodeCapacity,
    ) -> Result<(Vec<u8>, NodeDesc, RootDesc)> {
        let schema = self.schema()?;
        let node = schema
            .add_node(NodeDesc { addr, capacity: Some(capacity), ..Default::default() })
            .await?;

        let cluster_id = schema.cluster_id().await?.unwrap();
        let mut root = schema.get_root_desc().await?;
        root.root_nodes = {
            let mut nodes = ReplicaNodes(root.root_nodes);
            nodes.move_first(node.id);
            nodes.0
        };
        self.heartbeat_queue
            .try_schedule(vec![HeartbeatTask { node_id: node.id }], Instant::now())
            .await;
        self.scheduler.wake();
        info!("new node join cluster. node={}, addr={}", node.id, node.addr);
        Ok((cluster_id, node, root))
    }

    pub async fn report(&self, updates: Vec<GroupUpdates>) -> Result<()> {
        let schema = self.schema()?;
        let mut catalog_changed = false;
        let mut first_error = None;
        for u in updates {
            if let Some(desc) = u.group_desc {
                let (id, epoch, shard_count, replica_count) =
                    (desc.id, sekas_api::Epoch(desc.epoch), desc.shards.len(), desc.replicas.len());
                match schema.record_group(desc).await {
                    Ok(true) => {
                        info!(
                            "update group_desc from node report. group={}, epoch={}, num shards={}, num replicas={}",
                            id, epoch, shard_count, replica_count,
                        );
                        if id == ROOT_GROUP_ID {
                            self.heartbeat_queue
                                .try_schedule(
                                    vec![HeartbeatTask { node_id: self.current_node_id() }],
                                    Instant::now(),
                                )
                                .await;
                        }
                        metrics::ROOT_UPDATE_GROUP_DESC_TOTAL.report.inc();
                        catalog_changed = true;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        warn!("record group report. group={}, epoch={}: {error}", id, epoch,);
                        first_error.get_or_insert(error);
                    }
                }
            }

            if let Some(state) = u.replica_state {
                match schema.record_replica_state(&state).await {
                    Ok(true) => {
                        info!(
                            "update replica_state from node report. group={}, replica={}, state={:?}",
                            state.group_id, state.replica_id, state,
                        );
                        metrics::ROOT_UPDATE_REPLICA_STATE_TOTAL.report.inc();
                        catalog_changed = true;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        warn!(
                            "record replica report. group={}, replica={}, node={}, term={}: {error}",
                            state.group_id, state.replica_id, state.node_id, state.term,
                        );
                        first_error.get_or_insert(error);
                    }
                }
            }
            if let Some(sched_state) = u.schedule_state {
                self.cluster_stats.handle_schedule_update(&[sched_state]);
            }
        }

        if catalog_changed {
            self.scheduler.wake();
        }

        first_error.map_or(Ok(()), Err)
    }

    pub async fn alloc_replica(
        &self,
        group_id: u64,
        epoch: u64,
        requested_cnt: u64,
    ) -> Result<Vec<ReplicaDesc>> {
        let schema = self.schema()?;
        let group_desc = schema.get_group(group_id).await?.ok_or(Error::GroupNotFound(group_id))?;
        if group_desc.desc.epoch != epoch {
            return Err(Error::InvalidArgument(ALLOC_REPLICA_EPOCH_NOT_MATCH_KEYWORD.to_owned()));
        }
        let replica_bytes = self
            .cluster_stats
            .show_snapshot(std::slice::from_ref(&group_desc), self.cfg.stats_report_max_age())
            .group(&group_desc)
            .bytes
            .unwrap_or(0);
        let mut existing_replicas =
            group_desc.desc.replicas.iter().map(|r| r.node_id).collect::<HashSet<u64>>();
        let replica_states = schema.group_replica_states(group_id).await?;
        for replica in replica_states {
            existing_replicas.insert(replica.node_id);
        }
        info!("attempt allocate {requested_cnt} replicas for exist group {group_id}");

        let nodes = self
            .alloc
            .allocate_group_replica(
                existing_replicas.into_iter().collect(),
                requested_cnt as usize,
                replica_bytes,
            )
            .await?;
        if nodes.len() != requested_cnt as usize {
            warn!(
                "non enough nodes to allocate replicas, exist nodes: {}, requested: {requested_cnt}",
                nodes.len()
            );
            return Err(Error::ResourceExhausted("no enough nodes".to_owned()));
        }

        let mut replicas = Vec::with_capacity(nodes.len());
        for n in &nodes {
            let replica_id = schema.next_replica_id().await?;
            replicas.push(ReplicaDesc {
                id: replica_id,
                node_id: n.id,
                role: ReplicaRole::Voter.into(),
            });
        }
        info!(
            "advise allocate new group {group_id} replicas in nodes: {:?}",
            replicas.iter().map(|r| r.node_id).collect::<Vec<_>>()
        );
        Ok(replicas)
    }

    pub async fn alloc_txn_id(&self, num_required: u64) -> Result<u64> {
        let root_core = self.shared.root_core()?;
        loop {
            let next_txn_id = root_core.next_txn_id.load(Ordering::Relaxed);
            let max_txn_id = root_core.max_txn_id.load(Ordering::Acquire);
            if max_txn_id == 0 {
                return Err(Error::NotLeader(0, 0, None));
            }

            let candidate_txn_id = next_txn_id.max(timestamp_nanos());
            if candidate_txn_id + num_required > max_txn_id {
                root_core.bump_txn_id().await?;
                continue;
            }
            if root_core
                .next_txn_id
                .compare_exchange(
                    next_txn_id,
                    candidate_txn_id + num_required,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                // TODO(walter) ensure leadership before return.
                return Ok(candidate_txn_id);
            }
        }
    }

    /// List the descripton of groups.
    pub async fn list_group(&self) -> Result<Vec<GroupTopology>> {
        Ok(self.schema()?.list_group().await?.into_iter().map(Into::into).collect())
    }

    /// Get the description of the specified group.
    pub async fn get_group(&self, group_id: u64) -> Result<Option<GroupTopology>> {
        Ok(self.schema()?.get_group(group_id).await?.map(Into::into))
    }

    /// List nodes.
    pub async fn list_node(&self) -> Result<Vec<NodeDesc>> {
        self.schema()?.list_node().await
    }

    /// Get the cluster stats.
    #[inline]
    pub fn get_cluster_stats(&self) -> &ClusterStats {
        &self.cluster_stats
    }
}

pub async fn fetch_root_replica(replica_table: &ReplicaRouteTable) -> Arc<Replica> {
    use futures::future::poll_fn;
    poll_fn(|ctx| match replica_table.current_root_replica(Some(ctx.waker().clone())) {
        Some(root_replica) => Poll::Ready(root_replica),
        None => Poll::Pending,
    })
    .await
}

#[derive(Debug)]
pub struct HeartbeatTask {
    node_id: u64,
}

#[derive(Default)]
pub struct HeartbeatQueue {
    core: Arc<futures::lock::Mutex<HeartbeatQueueCore>>,
}

#[derive(Default)]
struct HeartbeatQueueCore {
    enable: bool,
    delay: delay_queue::DelayQueue<HeartbeatTask>,
    node_scheduled: HashMap<u64, (delay_queue::Key, Instant)>,
}

impl HeartbeatQueue {
    async fn backlog(&self) -> (usize, Duration) {
        let core = self.core.lock().await;
        let now = Instant::now();
        let mut due = 0;
        let mut oldest = Duration::ZERO;
        for (_, scheduled) in core.node_scheduled.values() {
            if let Some(delay) = now.checked_duration_since(*scheduled) {
                due += 1;
                oldest = oldest.max(delay);
            }
        }
        (due, oldest)
    }

    pub async fn try_schedule(&self, tasks: Vec<HeartbeatTask>, when: Instant) {
        let mut core = self.core.lock().await;
        if !core.enable {
            return;
        }
        for (i, task) in tasks.into_iter().enumerate() {
            let node = task.node_id;
            if let Some((scheduled_key, old_when)) =
                core.node_scheduled.get(&node).map(ToOwned::to_owned)
            {
                if when < old_when {
                    metrics::HEARTBEAT_RESCHEDULE_EARLY_INTERVAL_SECONDS
                        .observe(old_when.saturating_duration_since(when).as_secs_f64());
                    core.delay.reset_at(&scheduled_key, when);
                    core.node_scheduled.insert(node, (scheduled_key, when));
                    trace!("update next heartbeat. node={node}, when={when:?}");
                }
            } else {
                let key = core.delay.insert_at(task, when);
                core.node_scheduled.insert(node, (key, when));
                trace!("schedule next heartbeat. node={node}, when={when:?}");
            }
            if i % 10 == 0 {
                sekas_runtime::yield_now().await;
            }
        }
    }

    async fn try_poll(&self) -> Vec<HeartbeatTask> {
        let mut core = self.core.lock().await;
        if !core.enable {
            return vec![];
        }
        let tasks = futures::future::poll_fn(|cx| {
            let mut tasks = Vec::new();
            while let Poll::Ready(Some(task)) = core.delay.poll_expired(cx) {
                tasks.push(task);
            }
            Poll::Ready(tasks)
        })
        .await;
        let tasks = tasks.into_iter().map(|e| e.into_inner()).collect::<Vec<_>>();
        let now = Instant::now();
        for task in &tasks {
            if let Some((_, scheduled)) = core.node_scheduled.remove(&task.node_id) {
                metrics::HEARTBEAT_SCHEDULE_DELAY
                    .observe(now.saturating_duration_since(scheduled).as_secs_f64());
            }
        }
        tasks
    }

    async fn enable(&self, enable: bool) {
        let mut core = self.core.lock().await;
        if core.enable != enable {
            core.node_scheduled.clear();
            core.delay.clear();
            core.enable = enable;
        }
    }
}

#[cfg(test)]
mod root_test {
    use std::pin::pin;
    use std::sync::Arc;
    use std::time::Duration;

    use sekas_api::MAX_VALUE_SIZE;
    use sekas_api::server::v1::group_request_union::Request;
    use sekas_api::server::v1::group_response_union::Response;
    use sekas_api::server::v1::report_request::GroupUpdates;
    use sekas_api::server::v1::{
        DatabaseDesc, GroupRequest, GroupRequestUnion, GroupTopology, RaftRole, ReplicaState,
        ShardDesc, ShardGetRequest, ShardWriteRequest,
    };
    use sekas_rock::fn_name;
    use sekas_schema::system::table;

    use super::store::RootStore;
    use super::store::record::StoredRecord;
    use super::{Config, Schema};
    use crate::bootstrap::bootstrap_cluster;
    use crate::constants::{INITIAL_EPOCH, ROOT_GROUP_ID};
    use crate::engine::Engines;
    use crate::node::Node;
    use crate::replica::ExecCtx;
    use crate::root::Root;
    use crate::serverpb::v1::NodeIdent;
    use crate::testutil::TempDir;
    use crate::transport::TransportManager;

    async fn create_root_and_node(config: &Config, node_ident: &NodeIdent) -> (Root, Node) {
        let engines = Engines::open(&config.root_dir, &config.db).unwrap();
        let root_list =
            if config.init { vec![config.addr.clone()] } else { config.join_list.clone() };
        let transport_manager = TransportManager::new(root_list, engines.state()).await;
        let root = Root::new(transport_manager.clone(), node_ident, config.clone());
        let node = Node::new(config.clone(), engines, transport_manager).await.unwrap();
        (root, node)
    }

    async fn wait_for_schema(root: &Root) -> Arc<Schema> {
        sekas_runtime::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(schema) = root.schema() {
                    return schema;
                }
                sekas_runtime::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }

    #[sekas_macro::test]
    async fn boostrap_root() {
        let tmp_dir = TempDir::new(fn_name!()).unwrap();
        let config = Config { root_dir: tmp_dir.path().to_owned(), ..Default::default() };
        let ident = NodeIdent { cluster_id: vec![], node_id: 1 };

        let (root, node) = create_root_and_node(&config, &ident).await;
        bootstrap_cluster(&node, "0.0.0.0:8888").await.unwrap();
        node.bootstrap(&ident).await.unwrap();
        root.bootstrap(&node).await.unwrap();
        // TODO: test on leader logic later.
    }

    #[sekas_macro::test]
    async fn bootstrap_pending_root_replica() {
        let tmp_dir = TempDir::new(fn_name!()).unwrap();
        let config = Config { root_dir: tmp_dir.path().to_owned(), ..Default::default() };
        let ident = NodeIdent { cluster_id: vec![], node_id: 1 };

        let (root, node) = create_root_and_node(&config, &ident).await;
        node.bootstrap(&ident).await.unwrap();
        node.create_replica(
            3,
            GroupTopology {
                id: ROOT_GROUP_ID,
                epoch: INITIAL_EPOCH,
                shards: Default::default(),
                replicas: vec![],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        root.bootstrap(&node).await.unwrap();
    }

    async fn bootstrap_single_root(prefix: &str) -> (TempDir, Root, Node, Arc<Schema>) {
        let tmp_dir = TempDir::new(prefix).unwrap();
        let config =
            Config { root_dir: tmp_dir.path().to_owned(), cpu_nums: 1, ..Default::default() };
        let ident = NodeIdent { cluster_id: vec![], node_id: 0 };
        let (root, node) = create_root_and_node(&config, &ident).await;
        bootstrap_cluster(&node, "0.0.0.0:8888").await.unwrap();
        node.bootstrap(&ident).await.unwrap();
        root.bootstrap(&node).await.unwrap();
        let schema = wait_for_schema(&root).await;
        (tmp_dir, root, node, schema)
    }

    #[sekas_macro::test]
    async fn locate_publishes_catalog_changes_after_initial_load() {
        use sekas_api::server::v1::locate_query::Target;
        use sekas_api::server::v1::locate_result::Result as Outcome;
        use sekas_api::server::v1::{
            LocateGroupVersion, LocateMiss, LocateQuery, LocateRange, LocateRefresh, LocateRequest,
            NodeDesc, ReplicaDesc, TableDesc,
        };

        let (_dir, root, _node, schema) = bootstrap_single_root(fn_name!()).await;
        let table = schema
            .prepare_create_table(TableDesc { name: "locate-test".into(), ..Default::default() })
            .await
            .unwrap();
        let point = LocateQuery {
            table_id: table.id,
            target: Some(Target::UserKey(b"z".to_vec())),
            refresh_after: None,
        };
        let old = root.locate(LocateRequest { queries: vec![point.clone()] }).await.unwrap();
        assert_eq!(old.results[0].result, Some(Outcome::Miss(LocateMiss::TableNotFound as i32)));

        schema.create_table(table.clone()).await.unwrap();
        let peer = schema
            .add_node(NodeDesc { addr: "127.0.0.1:8889".into(), ..Default::default() })
            .await
            .unwrap();
        let mut group = GroupTopology {
            id: 100,
            epoch: INITIAL_EPOCH,
            replicas: vec![ReplicaDesc { id: 100, node_id: peer.id, ..Default::default() }],
            shards: vec![ShardDesc::with_range(101, table.id, vec![], vec![])],
            ..Default::default()
        };
        schema.record_group(group.clone()).await.unwrap();
        let before_split = root.locate(LocateRequest { queries: vec![point] }).await.unwrap();
        assert!(
            matches!(&before_split.results[0].result, Some(Outcome::Route(route)) if route.shard.as_ref().unwrap().id == 101)
        );
        assert!(before_split.catalog_revision > old.catalog_revision);

        group.epoch = sekas_api::Epoch(group.epoch).apply_shard_delta().0;
        group.shards[0].range.as_mut().unwrap().end = b"m".to_vec();
        group.shards.push(ShardDesc::with_range(102, table.id, b"m".to_vec(), vec![]));
        schema.record_group(group.clone()).await.unwrap();
        let after_split = root
            .locate(LocateRequest {
                queries: vec![LocateQuery {
                    table_id: table.id,
                    target: Some(Target::Range(LocateRange {
                        focus_key: Some(b"z".to_vec()),
                        ..Default::default()
                    })),
                    refresh_after: Some(LocateRefresh {
                        rejected_shard_id: 101,
                        rejected_group: Some(LocateGroupVersion {
                            group_id: group.id,
                            epoch: INITIAL_EPOCH,
                        }),
                        min_group_epoch: Some(group.epoch),
                    }),
                }],
            })
            .await
            .unwrap();
        let Some(Outcome::Range(page)) = &after_split.results[0].result else {
            panic!("expected Locate page")
        };
        assert_eq!(page.prefix.len(), 2);
        assert!(page.extra.is_empty());
        assert!(page.next.is_none());
        assert_eq!(after_split.groups.len(), 1);
        assert_eq!(after_split.nodes[0].id, peer.id);
        assert_eq!(after_split.groups[0].epoch, group.epoch);
        assert!(after_split.catalog_revision > before_split.catalog_revision);
    }

    #[sekas_macro::test]
    async fn locate_updates_leader_without_a_group_epoch_change() {
        use sekas_api::server::v1::locate_query::Target;
        use sekas_api::server::v1::{
            LocateQuery, LocateRequest, NodeDesc, ReplicaDesc, ReplicaRole,
        };

        let (_dir, root, _node, schema) = bootstrap_single_root(fn_name!()).await;
        let first = schema
            .add_node(NodeDesc { addr: "127.0.0.1:8888".into(), ..Default::default() })
            .await
            .unwrap()
            .id;
        let second = schema
            .add_node(NodeDesc { addr: "127.0.0.1:8889".into(), ..Default::default() })
            .await
            .unwrap()
            .id;
        let group = GroupTopology {
            id: 100,
            epoch: INITIAL_EPOCH,
            replicas: vec![
                ReplicaDesc { id: 101, node_id: first, ..Default::default() },
                ReplicaDesc { id: 102, node_id: second, ..Default::default() },
                ReplicaDesc { id: 103, node_id: 100, role: ReplicaRole::Learner.into() },
            ],
            ..Default::default()
        };
        schema.record_group(group.clone()).await.unwrap();
        let leader = ReplicaState {
            group_id: group.id,
            node_id: first,
            replica_id: 101,
            term: 2,
            role: RaftRole::Leader.into(),
            ..Default::default()
        };
        schema.record_replica_state(&leader).await.unwrap();
        let request = LocateRequest {
            queries: vec![LocateQuery {
                target: Some(Target::GroupId(group.id)),
                ..Default::default()
            }],
        };
        let initial = root.locate(request.clone()).await.unwrap();
        assert_eq!(initial.groups[0].replicas.len(), 3);
        assert_eq!(initial.nodes.len(), 2);
        assert_eq!(initial.groups[0].leader_replica_id, Some(101));
        assert_eq!(initial.groups[0].leader_term, 2);

        let next = ReplicaState { node_id: second, replica_id: 102, term: 3, ..leader };
        schema.record_replica_state(&next).await.unwrap();
        let updated = root.locate(request.clone()).await.unwrap();
        assert_eq!(updated.groups[0].epoch, initial.groups[0].epoch);
        assert_eq!(updated.groups[0].leader_replica_id, Some(102));
        assert_eq!(updated.groups[0].leader_term, 3);
        assert!(updated.catalog_revision > initial.catalog_revision);

        schema.remove_replica_state(group.id, 101).await.unwrap();
        schema.remove_replica_state(group.id, 102).await.unwrap();
        let removed = root.locate(request).await.unwrap();
        assert_eq!(removed.groups[0].leader_replica_id, None);
    }

    #[sekas_macro::test]
    async fn catalog_group_updates_shards_independently_and_rejects_stale_reports() {
        use crate::serverpb::v1::GroupCatalogRecord;
        use crate::serverpb::v1::group_catalog_record::Value;

        let (_tmp_dir, root, node, schema) = bootstrap_single_root(fn_name!()).await;
        let store = RootStore::new(node.replica_table().current_root_replica(None).unwrap());
        let shard_id = table::shard_id(table::GROUP_ID);
        let submit = |topology: GroupTopology| {
            root.report(vec![GroupUpdates {
                group_id: topology.id,
                group_desc: Some(topology),
                ..Default::default()
            }])
        };
        let mut group = GroupTopology { id: 100, epoch: INITIAL_EPOCH, ..Default::default() };
        let key = group.id.to_be_bytes();
        submit(group.clone()).await.unwrap();
        group.epoch = sekas_api::apply_shard_delta(group.epoch);
        group.shards = (1..=512_u64)
            .map(|id| {
                let mut shard = ShardDesc::with_range(
                    id,
                    sekas_schema::FIRST_USER_TABLE_ID,
                    id.to_be_bytes().to_vec(),
                    (id + 1).to_be_bytes().to_vec(),
                );
                shard.group_id = group.id;
                shard
            })
            .collect();
        submit(group.clone()).await.unwrap();

        let rows = store.scan_records::<GroupCatalogRecord>(shard_id, &key).await.unwrap();
        assert_eq!(rows.len(), 1 + group.shards.len());
        assert!(matches!(&rows[0].value.value, Some(Value::Group(desc)) if desc == &group.group()));
        assert_eq!(schema.get_group(group.id).await.unwrap(), Some(group.clone().into()));

        let mut retained_key = key.to_vec();
        retained_key.extend_from_slice(&group.shards[0].id.to_be_bytes());
        let retained =
            store.get_record::<GroupCatalogRecord>(shard_id, &retained_key).await.unwrap().unwrap();
        let mut shortened = group.clone();
        shortened.epoch = sekas_api::apply_shard_delta(shortened.epoch);
        shortened.shards.truncate(1);

        // The destination can publish ownership before the source publishes removal.
        let destination = GroupTopology {
            id: 101,
            epoch: shortened.epoch,
            shards: vec![ShardDesc { group_id: 101, ..group.shards[1].clone() }],
            ..Default::default()
        };
        submit(destination.clone()).await.unwrap();
        submit(shortened.clone()).await.unwrap();
        submit(group.clone()).await.unwrap();
        assert_eq!(schema.get_group(destination.id).await.unwrap(), Some(destination.into()));

        // The retained record was not rewritten while the other shards were removed.
        let mut guarded = ShardWriteRequest { shard_id, ..Default::default() };
        retained.replace(&mut guarded, &retained.value).unwrap();
        store.batch_write(guarded).await.unwrap();
        assert_eq!(schema.get_group(group.id).await.unwrap(), Some(shortened.into()));
        assert_eq!(
            store.scan_records::<GroupCatalogRecord>(shard_id, &key).await.unwrap().len(),
            2
        );

        schema.delete_group(group.id).await.unwrap();
        assert!(store.scan_records::<GroupCatalogRecord>(shard_id, &key).await.unwrap().is_empty());
        assert!(schema.get_group(group.id).await.unwrap().is_none());
    }

    #[sekas_macro::test]
    async fn catalog_range_scan_reads_after_adding_root_learner() {
        let (_tmp_dir, _root, node, schema) = bootstrap_single_root(fn_name!()).await;
        let replica = node.replica_table().current_root_replica(None).unwrap();
        let epoch = replica.epoch();
        let add_learner = GroupRequest::add_learner(ROOT_GROUP_ID, epoch, 123, 1);
        node.execute_request(&ExecCtx::default(), &add_learner).await.unwrap();
        let new_epoch = sekas_api::apply_config_delta(epoch);
        assert_eq!(replica.epoch(), new_epoch);

        let stale_read = GroupRequest {
            group_id: ROOT_GROUP_ID,
            epoch,
            request: Some(GroupRequestUnion {
                request: Some(Request::Get(ShardGetRequest {
                    shard_id: table::shard_id(table::DATABASE_ID),
                    start_version: u64::MAX,
                    user_key: b"missing".to_vec(),
                })),
            }),
            expected_term: None,
        };
        let response = node.execute_request(&ExecCtx::default(), &stale_read).await.unwrap();
        assert!(matches!(response.response.unwrap().response, Some(Response::Get(_))));
        assert!(matches!(
            response.error.unwrap().into(),
            crate::Error::EpochNotMatch(topology) if topology.epoch == new_epoch
        ));

        assert!(
            schema.list_group().await.unwrap().iter().any(|group| group.desc.id == ROOT_GROUP_ID)
        );
    }

    #[sekas_macro::test]
    async fn catalog_range_scan_keeps_one_snapshot_across_batches() {
        let (_tmp_dir, _root, node, _schema) = bootstrap_single_root(fn_name!()).await;
        let store = RootStore::new(node.replica_table().current_root_replica(None).unwrap());
        let shard_id = table::shard_id(table::DATABASE_ID);
        let key = b"paged";
        let original = DatabaseDesc { id: 100, name: "a".repeat(65 * MAX_VALUE_SIZE) };
        let mut batch = ShardWriteRequest { shard_id, ..Default::default() };
        StoredRecord::insert(&mut batch, key, &original).unwrap();
        store.batch_write(batch).await.unwrap();

        let mut scan = pin!(store.scan_records::<DatabaseDesc>(shard_id, key));
        assert!(futures::poll!(&mut scan).is_pending());

        let previous = store.get_record::<DatabaseDesc>(shard_id, key).await.unwrap().unwrap();
        let updated = DatabaseDesc { id: original.id, name: "b".repeat(original.name.len()) };
        let mut batch = ShardWriteRequest { shard_id, ..Default::default() };
        previous.replace(&mut batch, &updated).unwrap();
        store.batch_write(batch).await.unwrap();

        let records = scan.await.unwrap();
        assert_eq!(records.len(), 1);
        // The read worker can capture its snapshot on either side of the write.
        assert!(records[0].value == original || records[0].value == updated);
        let records = store.scan_records::<DatabaseDesc>(shard_id, key).await.unwrap();
        assert_eq!(records.len(), 1);
        assert!(records[0].value == updated);
    }
}

pub mod diagnosis {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Serialize, Deserialize)]
    pub struct Metadata {
        pub databases: Vec<Database>,
        pub nodes: Vec<Node>,
        pub groups: Vec<Group>,
        pub balanced: bool,
        #[serde(default)]
        pub groups_ready: bool,
        #[serde(default)]
        pub scheduler_tasks: usize,
        #[serde(default)]
        pub ongoing_jobs: usize,
        #[serde(default)]
        pub stable: bool,
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub struct Database {
        pub id: u64,
        pub name: String,
        pub tables: Vec<Table>,
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub struct Table {
        pub id: u64,
        pub name: String,
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub struct Node {
        pub addr: String,
        pub id: u64,
        pub replicas: Vec<NodeReplica>,
        pub leaders: Vec<NodeReplica>,
        pub status: i32,
    }

    #[derive(Debug, Serialize, Deserialize, Clone)]
    pub struct NodeReplica {
        pub group: u64,
        pub id: u64,
        pub raft_role: i32,
        pub replica_role: i32,
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub struct Group {
        pub epoch: u64,
        pub id: u64,
        pub replicas: Vec<GroupReplica>,
        pub shards: Vec<GroupShard>,
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub struct GroupReplica {
        pub id: u64,
        pub node: u64,
        pub raft_role: i32,
        pub replica_role: i32,
        pub term: u64,
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub struct GroupShard {
        pub table: u64,
        pub id: u64,
        pub range: String,
    }
}
