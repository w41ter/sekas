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

use std::collections::HashSet;
use std::sync::{Arc, Mutex, atomic};
use std::task::{Poll, Waker};
use std::time::Duration;

use futures::future::poll_fn;
use log::{error, info, warn};
use prometheus::HistogramTimer;
use sekas_api::server::v1::*;
use sekas_client::RetryState;
use sekas_schema::property::REPLICAS_PER_GROUP;
use tokio::time::Instant;

use super::allocator::*;
use super::schedule::background_job::Job;
use super::schedule::*;
use super::{HeartbeatQueue, HeartbeatTask, RootShared, Schema};
use crate::Result;
use crate::constants::INITIAL_EPOCH;
use crate::root::metrics;

pub struct Jobs {
    core: JobCore,
}

impl Jobs {
    pub fn new(
        root_shared: Arc<RootShared>,
        alloc: Arc<Allocator>,
        heartbeat_queue: Arc<HeartbeatQueue>,
    ) -> Self {
        Self {
            core: JobCore {
                root_shared,
                alloc,
                heartbeat_queue,
                mem_jobs: Default::default(),
                res_locks: Default::default(),
                enable: Default::default(),
            },
        }
    }

    pub async fn submit(&self, job: BackgroundJob, wait_result: bool) -> Result<()> {
        let job = self.append(job).await?;
        if wait_result {
            self.core.wait_and_check_result(&job.id).await?;
        }
        Ok(())
    }

    pub(super) async fn append(&self, job: BackgroundJob) -> Result<BackgroundJob> {
        self.core.check_root_leader()?;
        self.core.append(job).await
    }

    pub async fn wait_more_jobs(&self) {
        self.core.wait_more_jobs().await;
    }

    pub fn pending_jobs(&self) -> usize {
        self.core.pending_jobs()
    }

    /// A snapshot of active placement work recovered from the Root job table.
    pub(super) fn placement_jobs(&self) -> Vec<BackgroundJob> {
        let mem_jobs = self.core.mem_jobs.lock().expect("poisoned lock");
        mem_jobs
            .jobs
            .iter()
            .filter(|job| matches!(job.job.as_ref(), Some(Job::Placement(_))))
            .cloned()
            .collect()
    }

    pub(super) fn moving_shards(&self) -> HashSet<u64> {
        let jobs = self.core.mem_jobs.lock().unwrap();
        jobs.jobs
            .iter()
            .filter_map(|job| {
                let Some(Job::Placement(job)) = &job.job else { return None };
                let Some(Action::MoveShard(action)) = &job.action else { return None };
                Some(action.copying()?.get_shard_id())
            })
            .collect()
    }

    pub(super) fn split_awaiting_move(
        &self,
        movement: &MoveShardDesc,
        now: u64,
    ) -> Option<BackgroundJob> {
        self.core.mem_jobs.lock().unwrap().jobs.iter().find(|job| {
            let Some(Job::Placement(job)) = &job.job else { return false };
            matches!(&job.action, Some(Action::SplitShard(split)) if split.can_continue_as(movement, now))
        }).cloned()
    }

    pub(super) fn creating_groups(&self) -> (usize, HashSet<u64>) {
        let jobs = self.core.mem_jobs.lock().unwrap();
        let mut expected = 0;
        let mut ids = HashSet::new();
        for job in &jobs.jobs {
            if let Some(Job::CreateOneGroup(job)) = &job.job {
                if !matches!(
                    job.status(),
                    CreateOneGroupStatus::Rollbacking | CreateOneGroupStatus::Abort
                ) {
                    expected += 1;
                }
                if let Some(group) = &job.group_desc {
                    ids.insert(group.id);
                }
            }
        }
        (expected, ids)
    }

    pub(super) async fn replace_schedule_job(
        &self,
        old: &BackgroundJob,
        new: BackgroundJob,
    ) -> Result<()> {
        let schema = self.core.root_shared.schema()?;
        if !schema.replace_job(old, &new).await? {
            return Err(crate::Error::InvalidData(format!("schedule job {} changed", old.id)));
        }
        let mut jobs = self.core.mem_jobs.lock().unwrap();
        jobs.jobs.retain(|job| job.id != new.id);
        if new.is_active() {
            jobs.jobs.push(new);
        }
        Ok(())
    }

    /// Reconcile a write whose result was lost before admitting new placement.
    pub(super) async fn recover_placement(&self) -> Result<()> {
        let schema = self.core.root_shared.schema()?;
        let jobs = schema.list_job().await?;
        let mut cached = self.core.mem_jobs.lock().unwrap();
        cached.jobs.retain(|job| !matches!(job.job, Some(Job::Placement(_))));
        cached.jobs.extend(
            jobs.into_iter()
                .filter(|job| matches!(job.job, Some(Job::Placement(_))) && job.is_active()),
        );
        Ok(())
    }

    pub async fn advance_jobs(&self) -> Result<()> {
        let jobs = self.core.need_handle_jobs();
        for job in &jobs {
            if let Err(error) = self.handle_job(job).await {
                warn!("Root job {}: {error}", job.id);
            }
        }
        Ok(())
    }

    pub async fn on_step_leader(&self, schema: &Schema) -> Result<()> {
        self.core.recovery(schema).await?;
        self.core.enable.store(true, atomic::Ordering::Relaxed);
        Ok(())
    }

    pub fn on_drop_leader(&self) {
        self.core.enable.store(false, atomic::Ordering::Relaxed);
        self.core.on_drop_leader()
    }

    async fn handle_job(&self, job: &BackgroundJob) -> Result<()> {
        info!("start background job: {job:?}");
        let r = match job.job.as_ref().unwrap() {
            background_job::Job::CreateTable(create_table) => {
                self.handle_create_table(job, create_table).await
            }
            background_job::Job::CreateOneGroup(create_group) => {
                self.handle_create_one_group(job, create_group).await
            }
            background_job::Job::PurgeTable(purge_table) => {
                self.handle_purge_table(job, purge_table).await
            }
            background_job::Job::PurgeDatabase(purge_database) => {
                self.handle_purge_database(job, purge_database).await
            }
            Job::Placement(_) => unreachable!("placement has its own execution loop"),
        };
        info!("background job: {job:?}, handle result: {r:?}");
        r
    }

    /// Submit purge database job.
    pub async fn submit_purge_database_job(
        &self,
        database_id: u64,
        database_name: String,
        wait_result: bool,
    ) -> Result<()> {
        self.submit(
            BackgroundJob {
                job: Some(Job::PurgeDatabase(PurgeDatabaseJob {
                    database_id,
                    database_name,
                    created_time: format!("{:?}", Instant::now()),
                })),
                ..Default::default()
            },
            wait_result,
        )
        .await
    }

    /// Submit create table job.
    pub async fn submit_create_table_job(
        &self,
        table: TableDesc,
        wait_create: Vec<ShardDesc>,
    ) -> Result<()> {
        self.submit(
            BackgroundJob {
                job: Some(Job::CreateTable(CreateTableJob {
                    database: table.db,
                    table_name: table.name.to_owned(),
                    wait_create,
                    status: CreateTableJobStatus::Creating as i32,
                    desc: Some(table.to_owned()),
                    ..Default::default()
                })),
                ..Default::default()
            },
            true,
        )
        .await
    }

    /// Submit pruge table job.
    pub async fn submit_purge_table_job(
        &self,
        db: &DatabaseDesc,
        table: &TableDesc,
        wait_result: bool,
    ) -> Result<()> {
        let table_id = table.id;
        let database_name = db.name.to_owned();
        let table_name = table.name.to_owned();
        self.submit(
            BackgroundJob {
                job: Some(Job::PurgeTable(PurgeTableJob {
                    database_id: db.id,
                    table_id,
                    database_name,
                    table_name,
                    created_time: format!("{:?}", Instant::now()),
                })),
                ..Default::default()
            },
            wait_result,
        )
        .await
    }

    /// Submit create group job.
    pub async fn submit_create_group_job(&self) -> Result<()> {
        let status = CreateOneGroupStatus::Init as i32;
        let request_replica_cnt = self.core.alloc.replicas_per_group() as u64;
        self.submit(
            BackgroundJob {
                job: Some(Job::CreateOneGroup(CreateOneGroupJob {
                    request_replica_cnt,
                    status,
                    ..Default::default()
                })),
                ..Default::default()
            },
            false,
        )
        .await
    }
}

impl Jobs {
    // handle create_table.
    async fn handle_create_table(
        &self,
        job: &BackgroundJob,
        create_table: &CreateTableJob,
    ) -> Result<()> {
        let mut create_table = create_table.to_owned();
        loop {
            let status = CreateTableJobStatus::try_from(create_table.status).unwrap();
            let _timer = Self::record_create_table_step(&status);
            match status {
                CreateTableJobStatus::Creating => {
                    self.handle_wait_create_shard(job.id, &mut create_table).await?;
                }
                CreateTableJobStatus::Rollbacking => {
                    self.handle_wait_cleanup_shard(job.id, &mut create_table).await?;
                }
                CreateTableJobStatus::WriteDesc => {
                    self.handle_write_desc(job.id, &mut create_table).await?;
                }
                CreateTableJobStatus::Finish | CreateTableJobStatus::Abort => {
                    self.handle_finish_create_table(job, create_table).await?;
                    break;
                }
            }
        }
        Ok(())
    }

    async fn handle_wait_create_shard(
        &self,
        job_id: u64,
        create_table: &mut CreateTableJob,
    ) -> Result<()> {
        let table = create_table.desc.as_ref().ok_or_else(|| {
            crate::Error::InvalidData("create table job misses table desc".into())
        })?;
        let required_replicas = table
            .properties
            .get(REPLICAS_PER_GROUP)
            .ok_or_else(|| {
                crate::Error::InvalidArgument(format!(
                    "table {} misses property {REPLICAS_PER_GROUP}",
                    table.name
                ))
            })?
            .parse::<usize>()
            .map_err(|err| {
                crate::Error::InvalidArgument(format!(
                    "invalid {REPLICAS_PER_GROUP} of table {}: {err}",
                    table.name
                ))
            })?;
        if required_replicas == 0 {
            return Err(crate::Error::InvalidArgument(format!(
                "{REPLICAS_PER_GROUP} of table {} must be greater than zero",
                table.name
            )));
        }

        while let Some(shard) = create_table.wait_create.pop() {
            let groups = self
                .core
                .alloc
                .place_group_for_shard(1, required_replicas, &self.creating_groups().1)
                .await?;
            if groups.is_empty() {
                return Err(crate::Error::ResourceExhausted(format!(
                    "no group with {required_replicas} replicas"
                )));
            }
            let group = groups.first().unwrap();
            info!("try create shard at group {}, shards: {}", group.desc.id, group.shards.len());
            if let Err(err) = self.try_create_shard(group.desc.id, &shard).await {
                error!(
                    "create table shard error and try to rollback: {err:?}. group={}, shard={}",
                    group.desc.id, shard.id
                );
                create_table.remark = format!("{err:?}");
                create_table.wait_cleanup.push(shard);
                create_table.status = CreateTableJobStatus::Rollbacking as i32;
                self.save_create_table(job_id, create_table).await?;
                return Ok(());
            }
            create_table.wait_cleanup.push(shard);
            self.save_create_table(job_id, create_table).await?;
        }
        create_table.status = CreateTableJobStatus::WriteDesc as i32;
        self.save_create_table(job_id, create_table).await?;
        Ok(())
    }

    async fn handle_write_desc(
        &self,
        job_id: u64,
        create_table: &mut CreateTableJob,
    ) -> Result<()> {
        // FIXME(walter) what happen if create_table success but save_create_table
        // failed?
        let schema = self.core.root_shared.schema()?;
        schema.create_table(create_table.desc.as_ref().unwrap().to_owned()).await?;
        create_table.status = CreateTableJobStatus::Finish as i32;
        self.save_create_table(job_id, create_table).await?;
        Ok(())
    }

    async fn handle_wait_cleanup_shard(
        &self,
        job_id: u64,
        create_table: &mut CreateTableJob,
    ) -> Result<()> {
        loop {
            let shard = create_table.wait_cleanup.pop();
            if shard.is_none() {
                break;
            }
            let shard = shard.unwrap();
            if let Err(err) = self.try_remove_shard(None, shard.id).await {
                error!(
                    "rollback temp shard of new table fail and retry later: {err:?}. shard={}",
                    shard.id
                );
                create_table.wait_cleanup.push(shard);
                self.save_create_table(job_id, create_table).await?;
                return Err(err);
            }
            self.save_create_table(job_id, create_table).await?;
        }
        create_table.status = CreateTableJobStatus::Abort as i32;
        self.save_create_table(job_id, create_table).await?;
        Ok(())
    }

    async fn handle_finish_create_table(
        &self,
        job: &BackgroundJob,
        create_table: CreateTableJob,
    ) -> Result<()> {
        let mut job = job.to_owned();
        job.job = Some(background_job::Job::CreateTable(create_table));
        self.core.finish(job).await?;
        Ok(())
    }

    async fn save_create_table(&self, job_id: u64, create_table: &CreateTableJob) -> Result<()> {
        self.core
            .update(BackgroundJob {
                id: job_id,
                job: Some(background_job::Job::CreateTable(create_table.to_owned())),
            })
            .await?;
        Ok(())
    }

    fn record_create_table_step(step: &CreateTableJobStatus) -> Option<HistogramTimer> {
        match step {
            CreateTableJobStatus::Creating => {
                Some(metrics::RECONCILE_CREATE_TABLE_STEP_DURATION_SECONDS.create.start_timer())
            }
            CreateTableJobStatus::Rollbacking => {
                Some(metrics::RECONCILE_CREATE_TABLE_STEP_DURATION_SECONDS.rollback.start_timer())
            }
            CreateTableJobStatus::WriteDesc => {
                Some(metrics::RECONCILE_CREATE_TABLE_STEP_DURATION_SECONDS.write_desc.start_timer())
            }
            CreateTableJobStatus::Finish | CreateTableJobStatus::Abort => {
                Some(metrics::RECONCILE_CREATE_TABLE_STEP_DURATION_SECONDS.finish.start_timer())
            }
        }
    }
}

impl Jobs {
    // handle create_one_group
    async fn handle_create_one_group(
        &self,
        job: &BackgroundJob,
        create_group: &CreateOneGroupJob,
    ) -> Result<()> {
        let mut create_group = create_group.clone();
        let status = create_group.status();
        let _timer = Self::record_create_group_step(&status);
        match status {
            CreateOneGroupStatus::Init => {
                self.handle_init_create_group_replicas(job, &mut create_group).await
            }
            CreateOneGroupStatus::Creating => {
                self.handle_wait_create_group_replicas(job, &mut create_group).await
            }
            CreateOneGroupStatus::Rollbacking => {
                self.handle_rollback_group_replicas(job, &mut create_group).await
            }
            CreateOneGroupStatus::Finish | CreateOneGroupStatus::Abort => {
                unreachable!("finished group job is not active")
            }
        }
    }

    async fn handle_init_create_group_replicas(
        &self,
        job: &BackgroundJob,
        create_group: &mut CreateOneGroupJob,
    ) -> Result<()> {
        let schema = self.core.root_shared.schema()?;
        let nodes = self
            .core
            .alloc
            .allocate_group_replica(vec![], create_group.request_replica_cnt as usize, 0)
            .await?;
        if nodes.len() != create_group.request_replica_cnt as usize {
            return Ok(());
        }
        let group_id = schema.next_group_id().await?;
        let mut replicas = Vec::new();
        for n in &nodes {
            let replica_id = schema.next_replica_id().await?;
            replicas.push(ReplicaDesc {
                id: replica_id,
                node_id: n.id,
                role: ReplicaRole::Voter.into(),
            });
        }
        let group_desc = GroupTopology {
            id: group_id,
            epoch: INITIAL_EPOCH,
            gc_version: 0,
            joint_config: None,
            shards: Default::default(),
            replicas,
        };
        create_group.wait_cleanup = group_desc.replicas.clone();
        create_group.group_desc = Some(group_desc);
        create_group.wait_create = nodes;
        create_group.status = CreateOneGroupStatus::Creating as i32;
        self.save_create_group(job, create_group).await
    }

    async fn handle_wait_create_group_replicas(
        &self,
        job: &BackgroundJob,
        create_group: &mut CreateOneGroupJob,
    ) -> Result<()> {
        let schema = self.core.root_shared.schema()?;
        let group_desc = create_group.group_desc.as_ref().expect("creating group has a descriptor");
        if let Some(node) = create_group.wait_create.last() {
            let replica =
                group_desc.replicas.iter().find(|replica| replica.node_id == node.id).unwrap();
            let create = self.try_create_replica(&node.addr, &replica.id, group_desc.clone());
            match sekas_runtime::time::timeout(Duration::from_secs(2), create).await {
                Ok(Ok(())) => {
                    create_group.create_retry = 0;
                    create_group.wait_create.pop();
                }
                failure => {
                    warn!("create group {} on node {}: {failure:?}", group_desc.id, node.id);
                    metrics::RECONCILE_RETRY_TASK_TOTAL.create_group.inc();
                    create_group.create_retry += 1;
                    if create_group.create_retry >= 20 {
                        create_group.status = CreateOneGroupStatus::Rollbacking as i32;
                    }
                }
            }
            return self.save_create_group(job, create_group).await;
        }

        let ready = schema.get_group_desc(group_desc.id).await?.is_some_and(|group| {
            group.replicas.len() == group_desc.replicas.len()
                && group_desc.replicas.iter().all(|replica| group.replicas.contains(replica))
        }) && schema
            .group_replica_states(group_desc.id)
            .await?
            .iter()
            .any(|state| state.role() == RaftRole::Leader);
        if ready {
            create_group.status = CreateOneGroupStatus::Finish as i32;
            return self.save_create_group(job, create_group).await;
        }
        self.core
            .heartbeat_queue
            .try_schedule(
                group_desc
                    .replicas
                    .iter()
                    .map(|replica| HeartbeatTask { node_id: replica.node_id })
                    .collect(),
                Instant::now(),
            )
            .await;
        Ok(())
    }

    async fn handle_rollback_group_replicas(
        &self,
        job: &BackgroundJob,
        create_group: &mut CreateOneGroupJob,
    ) -> Result<()> {
        let group = create_group.group_desc.as_ref().unwrap().id;
        let schema = self.core.root_shared.schema()?;
        if let Some(replica) = create_group.wait_cleanup.last() {
            let node = schema.get_node(replica.node_id).await?.ok_or_else(|| {
                crate::Error::InvalidData(format!("missing node {}", replica.node_id))
            })?;
            let client = self.core.root_shared.transport_manager.get_node_client(node.addr)?;
            let removed = client
                .remove_replica(replica.id, GroupTopology { id: group, ..Default::default() });
            sekas_runtime::time::timeout(Duration::from_secs(2), removed).await.map_err(
                |_| crate::Error::DeadlineExceeded("replica retirement timed out".into()),
            )??;
            schema.remove_replica_state(group, replica.id).await?;
            create_group.wait_cleanup.pop();
        } else {
            schema.delete_group(group).await?;
            create_group.status = CreateOneGroupStatus::Abort as i32;
        }
        self.save_create_group(job, create_group).await
    }

    async fn save_create_group(
        &self,
        old: &BackgroundJob,
        create_group: &CreateOneGroupJob,
    ) -> Result<()> {
        let new =
            BackgroundJob { id: old.id, job: Some(Job::CreateOneGroup(create_group.clone())) };
        if let Err(error) = self.replace_schedule_job(old, new).await {
            let persisted = self.core.root_shared.schema()?.get_job(old.id).await?;
            let mut jobs = self.core.mem_jobs.lock().unwrap();
            if jobs.jobs.contains(old) {
                jobs.jobs.retain(|job| job.id != old.id);
                jobs.jobs.extend(persisted.into_iter().filter(BackgroundJob::is_active));
            }
            return Err(error);
        }
        Ok(())
    }

    fn record_create_group_step(step: &CreateOneGroupStatus) -> Option<HistogramTimer> {
        match step {
            CreateOneGroupStatus::Init => {
                Some(metrics::RECONCILE_CREATE_GROUP_STEP_DURATION_SECONDS.init.start_timer())
            }
            CreateOneGroupStatus::Creating => {
                Some(metrics::RECONCILE_CREATE_GROUP_STEP_DURATION_SECONDS.create.start_timer())
            }
            CreateOneGroupStatus::Rollbacking => {
                Some(metrics::RECONCILE_CREATE_GROUP_STEP_DURATION_SECONDS.rollback.start_timer())
            }
            CreateOneGroupStatus::Finish | CreateOneGroupStatus::Abort => {
                Some(metrics::RECONCILE_CREATE_GROUP_STEP_DURATION_SECONDS.finish.start_timer())
            }
        }
    }
}

impl Jobs {
    async fn handle_purge_table(
        &self,
        job: &BackgroundJob,
        purge_table: &PurgeTableJob,
    ) -> Result<()> {
        self.purge_table_shards(purge_table.table_id).await?;
        self.core.finish(job.to_owned()).await?;
        Ok(())
    }

    async fn purge_table_shards(&self, table_id: u64) -> Result<()> {
        let schema = self.core.root_shared.schema()?;
        let mut group_shards = schema.get_table_shards(table_id).await?;
        while let Some((group, shard)) = group_shards.pop() {
            self.try_remove_shard(Some(group), shard.id).await?;
        }
        Ok(())
    }

    async fn handle_purge_database(
        &self,
        job: &BackgroundJob,
        purge_database: &PurgeDatabaseJob,
    ) -> Result<()> {
        let schema = self.core.root_shared.schema()?;
        let mut tables = schema.list_database_tables(purge_database.database_id).await?;
        loop {
            if let Some(co) = tables.pop() {
                let purge_table = PurgeTableJob {
                    database_id: co.db,
                    table_id: co.id,
                    database_name: "".to_owned(),
                    table_name: co.name.to_owned(),
                    created_time: format!("{:?}", Instant::now()),
                };
                self.purge_table_shards(purge_table.table_id).await?;
                schema.delete_table(co).await?;
                continue;
            }
            break;
        }
        self.core.finish(job.to_owned()).await?;
        Ok(())
    }
}

impl Jobs {
    async fn try_create_shard(&self, group_id: u64, desc: &ShardDesc) -> Result<()> {
        let mut group_client = self.core.root_shared.transport_manager.lazy_group_client(group_id);
        let mut retry_state = RetryState::new(Duration::from_secs(10));
        loop {
            match group_client.create_shard(desc).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    retry_state.retry(err).await?;
                }
            }
        }
    }

    async fn try_create_replica(
        &self,
        addr: &str,
        replica_id: &u64,
        group: GroupTopology,
    ) -> Result<()> {
        let client = self.core.root_shared.transport_manager.get_node_client(addr.to_owned())?;
        client.create_replica(replica_id.to_owned(), group).await?;
        Ok(())
    }

    async fn try_remove_shard(&self, group: Option<u64>, shard: u64) -> Result<()> {
        let group = if let Some(group) = group {
            group
        } else {
            let schema = self.core.root_shared.schema()?;
            let groups = schema.list_group().await?;
            match groups.into_iter().find(|group| group.shards.contains_key(&shard)) {
                Some(group) => group.desc.id,
                None => return Ok(()),
            }
        };
        let mut group_client = self.core.root_shared.transport_manager.lazy_group_client(group);
        let mut retry_state = RetryState::new(Duration::from_secs(10));
        loop {
            match group_client.delete_shard(shard).await {
                Ok(()) => {
                    return Ok(());
                }
                Err(err) => {
                    retry_state.retry(err).await?;
                }
            }
        }
    }
}

struct JobCore {
    root_shared: Arc<RootShared>,
    mem_jobs: Arc<Mutex<MemJobs>>,
    res_locks: Arc<Mutex<HashSet<Vec<u8>>>>,
    alloc: Arc<Allocator>,
    heartbeat_queue: Arc<HeartbeatQueue>,
    enable: atomic::AtomicBool,
}

#[derive(Default)]
struct MemJobs {
    jobs: Vec<BackgroundJob>,
    removed_wakers: Vec<Waker>,
    added_waker: Option<Waker>,
}

impl JobCore {
    fn check_root_leader(&self) -> Result<()> {
        if !self.enable.load(atomic::Ordering::Relaxed) {
            return Err(crate::Error::NotRootLeader(RootDesc::default(), 0, None));
        }
        Ok(())
    }

    pub async fn recovery(&self, schema: &Schema) -> Result<()> {
        let jobs: Vec<_> =
            schema.list_job().await?.into_iter().filter(BackgroundJob::is_active).collect();
        {
            let mut mem_jobs = self.mem_jobs.lock().unwrap();
            mem_jobs.jobs.clear();
            let wakers = std::mem::take(&mut mem_jobs.removed_wakers);
            for waker in wakers {
                waker.wake();
            }
            mem_jobs.jobs.extend_from_slice(&jobs);
            if let Some(waker) = mem_jobs.added_waker.take() {
                waker.wake();
            }
        }
        {
            let mut res_locks = self.res_locks.lock().unwrap();
            res_locks.clear();
            for job in &jobs {
                if let Some(key) = res_key(job) {
                    res_locks.insert(key);
                }
            }
        }
        Ok(())
    }

    pub fn on_drop_leader(&self) {
        {
            let mut mem_jobs = self.mem_jobs.lock().unwrap();
            let wakers = std::mem::take(&mut mem_jobs.removed_wakers);
            for waker in wakers {
                waker.wake();
            }
            if let Some(waker) = mem_jobs.added_waker.take() {
                waker.wake();
            }
        }
        {
            let mut res_locks = self.res_locks.lock().unwrap();
            res_locks.clear();
        }
    }

    pub async fn append(&self, job: BackgroundJob) -> Result<BackgroundJob> {
        let schema = self.root_shared.schema()?;
        if let Some(res_key) = res_key(&job) {
            if !self.try_lock_res(res_key) {
                return Err(crate::Error::AlreadyExists(
                    "job for target resource already exist".into(),
                ));
            }
        }
        let job = schema.append_job(job).await?;
        {
            let mut mem_jobs = self.mem_jobs.lock().unwrap();
            mem_jobs.jobs.push(job.to_owned());
            if let Some(waker) = mem_jobs.added_waker.take() {
                waker.wake();
            }
        }
        Ok(job)
    }

    pub async fn finish(&self, job: BackgroundJob) -> Result<()> {
        let schema = self.root_shared.schema()?;
        schema.remove_job(&job).await?;
        {
            let mut mem_jobs = self.mem_jobs.lock().unwrap();
            mem_jobs.jobs.retain(|j| j.id != job.id);
            let wakers = std::mem::take(&mut mem_jobs.removed_wakers);
            for waker in wakers {
                waker.wake();
            }
        }
        if let Some(res_key) = res_key(&job) {
            self.unlock_res(&res_key);
        }
        Ok(())
    }

    pub async fn update(&self, job: BackgroundJob) -> Result<()> {
        let schema = self.root_shared.schema()?;
        let updated = schema.update_job(job.to_owned()).await?;
        if updated {
            let mut mem_jobs = self.mem_jobs.lock().unwrap();
            if let Some(idx) = mem_jobs.jobs.iter().position(|j| j.id == job.id) {
                let _ = std::mem::replace(&mut mem_jobs.jobs[idx], job);
            }
        }
        Ok(())
    }

    pub async fn wait_more_jobs(&self) {
        poll_fn(|ctx| {
            let mut mem_jobs = self.mem_jobs.lock().unwrap();
            if !mem_jobs.jobs.iter().any(is_background_job) {
                mem_jobs.added_waker = Some(ctx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }

    pub async fn wait_and_check_result(&self, id: &u64) -> Result<()> {
        poll_fn(|ctx| {
            let mut mem_jobs = self.mem_jobs.lock().unwrap();
            if mem_jobs.jobs.iter().any(|j| j.id == *id) {
                mem_jobs.removed_wakers.push(ctx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;

        let job = self.get_history(id).await?;
        if job.is_none() {
            self.check_root_leader()?;
            unreachable!()
        }
        match job.unwrap().job.as_ref().unwrap() {
            background_job::Job::CreateTable(job) => {
                match CreateTableJobStatus::try_from(job.status).unwrap() {
                    CreateTableJobStatus::Finish => Ok(()),
                    CreateTableJobStatus::Abort => Err(crate::Error::InvalidArgument(format!(
                        "create table fail {}",
                        job.remark
                    ))),
                    _ => unreachable!(),
                }
            }
            background_job::Job::CreateOneGroup(job) => {
                match CreateOneGroupStatus::try_from(job.status).unwrap() {
                    CreateOneGroupStatus::Finish => Ok(()),
                    CreateOneGroupStatus::Abort => {
                        Err(crate::Error::InvalidArgument("create group fail".into()))
                    }
                    _ => unreachable!(),
                }
            }
            background_job::Job::PurgeTable(_) | background_job::Job::PurgeDatabase(_) => Ok(()),
            Job::Placement(_) => unreachable!("placement has no background job waiter"),
        }
    }

    pub async fn get_history(&self, id: &u64) -> Result<Option<BackgroundJob>> {
        let schema = self.root_shared.schema()?;
        schema.get_job_history(id).await
    }

    pub fn need_handle_jobs(&self) -> Vec<BackgroundJob> {
        let jobs = self.mem_jobs.lock().unwrap();
        jobs.jobs.iter().filter(|job| is_background_job(job)).cloned().collect()
    }

    fn pending_jobs(&self) -> usize {
        self.mem_jobs.lock().unwrap().jobs.iter().filter(|job| is_background_job(job)).count()
    }

    fn try_lock_res(&self, res_key: Vec<u8>) -> bool {
        let mut res_locks = self.res_locks.lock().unwrap();
        res_locks.insert(res_key)
    }

    fn unlock_res(&self, res_key: &[u8]) {
        let mut res_locks = self.res_locks.lock().unwrap();
        res_locks.remove(res_key);
    }
}

fn res_key(job: &BackgroundJob) -> Option<Vec<u8>> {
    match job.job.as_ref().unwrap() {
        background_job::Job::CreateTable(job) => {
            let mut key = job.database.to_le_bytes().to_vec();
            key.extend_from_slice(job.table_name.as_bytes());
            Some(key)
        }
        background_job::Job::PurgeTable(job) => {
            let mut key = job.database_id.to_le_bytes().to_vec();
            key.extend_from_slice(job.table_name.as_bytes());
            Some(key)
        }
        background_job::Job::CreateOneGroup(_)
        | background_job::Job::PurgeDatabase(_)
        | Job::Placement(_) => None,
    }
}

fn is_background_job(job: &BackgroundJob) -> bool {
    !matches!(job.job, Some(Job::Placement(_)))
}
