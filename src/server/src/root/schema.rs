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

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use futures::lock::Mutex;
use lazy_static::lazy_static;
use log::{debug, info, warn};
use prost::Message;
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::watch_response::{DeleteEvent, UpdateEvent, delete_event, update_event};
use sekas_api::server::v1::*;
use sekas_client::RetryState;
use sekas_rock::memcomparable;
use sekas_rock::time::timestamp_nanos;
use sekas_schema::system::table;

use super::schedule::BackgroundJob;
use super::store::record::{self, StoredRecord};
use super::store::{
    RootStore, check_write_response, decode_scan, record_range_request, scan_request,
};
use crate::constants::*;
use crate::engine::{GroupEngine, SnapshotMode};
use crate::transport::TransportManager;
use crate::{BalanceConfig, Error, Result};

const META_CLUSTER_ID_KEY: &str = "cluster_id";
const META_TABLE_ID_KEY: &str = "table_id";
const META_DATABASE_ID_KEY: &str = "database_id";
const META_GROUP_ID_KEY: &str = "group_id";
const META_NODE_ID_KEY: &str = "node_id";
const META_REPLICA_ID_KEY: &str = "replica_id";
const META_SHARD_ID_KEY: &str = "shard_id";
const META_JOB_ID_KEY: &str = "job_id";
const META_TXN_ID_KEY: &str = "txn_id";
const META_BALANCER_PREFIX: &str = "balancer.";

lazy_static! {
    pub static ref ID_GEN_LOCKS: HashMap<String, Mutex<()>> = HashMap::from([
        (META_CLUSTER_ID_KEY.to_owned(), Mutex::new(())),
        (META_TABLE_ID_KEY.to_owned(), Mutex::new(())),
        (META_DATABASE_ID_KEY.to_owned(), Mutex::new(())),
        (META_GROUP_ID_KEY.to_owned(), Mutex::new(())),
        (META_NODE_ID_KEY.to_owned(), Mutex::new(())),
        (META_REPLICA_ID_KEY.to_owned(), Mutex::new(())),
        (META_SHARD_ID_KEY.to_owned(), Mutex::new(())),
        (META_JOB_ID_KEY.to_owned(), Mutex::new(())),
    ]);
}

#[derive(Clone)]
pub struct Schema {
    store: Arc<RootStore>,
}

// public interface.
impl Schema {
    pub fn new(store: Arc<RootStore>) -> Self {
        Self { store }
    }

    pub async fn balance_config(&self, mut config: BalanceConfig) -> Result<BalanceConfig> {
        for (key, value) in self.balance_overrides().await? {
            config.set(&key, &value)?;
        }
        Ok(config)
    }

    pub(super) async fn balance_overrides(&self) -> Result<BTreeMap<String, String>> {
        let values = self
            .store
            .list_entries(table::shard_id(table::META_ID), META_BALANCER_PREFIX.as_bytes())
            .await?;
        values
            .into_iter()
            .map(|(key, value)| {
                let key = std::str::from_utf8(&key)
                    .ok()
                    .and_then(|key| key.strip_prefix(META_BALANCER_PREFIX))
                    .ok_or_else(|| {
                        Error::InvalidArgument("invalid balancer metadata key".into())
                    })?;
                let value = std::str::from_utf8(&value).map_err(|_| {
                    Error::InvalidArgument("invalid balancer metadata value".into())
                })?;
                Ok((key.to_owned(), value.to_owned()))
            })
            .collect()
    }

    pub(super) async fn reset_balance_config(&self, key: &str) -> Result<()> {
        self.store
            .batch_write(ShardWriteRequest {
                shard_id: table::shard_id(table::META_ID),
                deletes: vec![DeleteRequest {
                    key: format!("{META_BALANCER_PREFIX}{key}").into_bytes(),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .await
    }

    pub async fn set_balance_config(&self, key: &str, value: &str) -> Result<()> {
        self.put_meta(format!("{META_BALANCER_PREFIX}{key}").as_bytes(), value.as_bytes().to_vec())
            .await
    }

    pub async fn cluster_id(&self) -> Result<Option<Vec<u8>>> {
        self.get_meta(META_CLUSTER_ID_KEY.as_bytes()).await
    }

    pub async fn create_database(&self, desc: DatabaseDesc) -> Result<DatabaseDesc> {
        if self.get_database(&desc.name).await?.is_some() {
            warn!("create database but it already exists. database={}", desc.name);
            return Err(Error::AlreadyExists(format!("database {}", desc.name.to_owned())));
        }

        let mut desc = desc.to_owned();
        desc.id = self.next_id(META_DATABASE_ID_KEY).await?;
        if !self
            .write_record(table::DATABASE_ID, desc.name.as_bytes(), &desc, |current| {
                Ok(current.is_none())
            })
            .await?
        {
            return Err(Error::AlreadyExists(format!("database {}", desc.name)));
        }
        Ok(desc)
    }

    pub async fn get_database(&self, name: &str) -> Result<Option<DatabaseDesc>> {
        self.get_record_value(table::DATABASE_ID, name.as_bytes()).await
    }

    pub async fn update_database(&self, desc: DatabaseDesc) -> Result<DatabaseDesc> {
        // Databases are keyed by name in the root schema. This API therefore
        // updates only non-key descriptor fields and intentionally does not
        // express rename.
        self.write_record(table::DATABASE_ID, desc.name.as_bytes(), &desc, |current| {
            let current = current.ok_or_else(|| Error::DatabaseNotFound(desc.name.clone()))?;
            if current.id != desc.id {
                return Err(Error::InvalidArgument(format!(
                    "database id mismatch, expected {}, got {}",
                    current.id, desc.id
                )));
            }
            Ok(true)
        })
        .await?;
        Ok(desc)
    }

    pub async fn delete_database(&self, db: &DatabaseDesc) -> Result<u64> {
        self.delete_record::<DatabaseDesc>(table::DATABASE_ID, db.name.as_bytes()).await?;
        Ok(db.id)
    }

    pub async fn list_database(&self) -> Result<Vec<DatabaseDesc>> {
        self.list_record_values(table::DATABASE_ID, &[]).await
    }

    pub async fn prepare_create_table(&self, desc: TableDesc) -> Result<TableDesc> {
        if self.get_table(desc.db, &desc.name).await?.is_some() {
            return Err(Error::AlreadyExists(format!("table {}", desc.name.to_owned())));
        }
        let mut desc = desc.to_owned();
        desc.id = self.next_id(META_TABLE_ID_KEY).await?;
        Ok(desc)
    }

    pub async fn create_table(&self, desc: TableDesc) -> Result<TableDesc> {
        let key = table_key(desc.db, &desc.name);
        if !self.write_record(table::TABLE_ID, &key, &desc, |current| Ok(current.is_none())).await?
        {
            return Err(Error::AlreadyExists(format!("table {}", desc.name)));
        }
        Ok(desc)
    }

    pub async fn get_table(&self, database: u64, table: &str) -> Result<Option<TableDesc>> {
        self.get_record_value(table::TABLE_ID, &table_key(database, table)).await
    }

    pub async fn get_table_shards(&self, table_id: u64) -> Result<Vec<(u64, ShardDesc)>> {
        Ok(self
            .list_group()
            .await?
            .iter()
            .flat_map(|g| {
                g.shards.iter().filter(|s| s.table_id == table_id).map(|s| (g.id, s.to_owned()))
            })
            .collect::<Vec<_>>())
    }

    pub async fn update_table(&self, desc: TableDesc) -> Result<TableDesc> {
        // Tables are keyed by (db, name) in the root schema. This API therefore
        // updates only non-key descriptor fields and intentionally does not
        // express rename or moving between databases.
        let key = table_key(desc.db, &desc.name);
        self.write_record(table::TABLE_ID, &key, &desc, |current| {
            let current = current.ok_or_else(|| {
                Error::InvalidArgument(format!(
                    "table {} not found in database {}; update_table does not support rename or move",
                    desc.name, desc.db
                ))
            })?;
            if current.id != desc.id {
                return Err(Error::InvalidArgument(format!(
                    "table id mismatch, expected {}, got {}",
                    current.id, desc.id
                )));
            }
            Ok(true)
        })
        .await?;
        Ok(desc)
    }

    pub async fn delete_table(&self, table: TableDesc) -> Result<()> {
        self.delete_record::<TableDesc>(table::TABLE_ID, &table_key(table.db, &table.name)).await
    }

    pub async fn list_table(&self) -> Result<Vec<TableDesc>> {
        self.list_record_values(table::TABLE_ID, &[]).await
    }

    pub async fn list_database_tables(&self, database: u64) -> Result<Vec<TableDesc>> {
        self.list_record_values(table::TABLE_ID, &database.to_le_bytes()).await
    }

    pub async fn add_node(&self, desc: NodeDesc) -> Result<NodeDesc> {
        let mut desc = desc.to_owned();
        desc.id = self.next_id(META_NODE_ID_KEY).await?;
        self.put_node(desc.clone()).await?;
        Ok(desc)
    }

    pub async fn get_node(&self, id: u64) -> Result<Option<NodeDesc>> {
        self.get_record_value(table::NODE_ID, &id.to_le_bytes()).await
    }

    pub async fn delete_node(&self, id: u64) -> Result<()> {
        self.delete_record::<NodeDesc>(table::NODE_ID, &id.to_le_bytes()).await
    }

    pub async fn update_node(&self, desc: NodeDesc) -> Result<()> {
        self.put_node(desc).await?;
        Ok(())
    }

    pub async fn list_node(&self) -> Result<Vec<NodeDesc>> {
        self.list_record_values(table::NODE_ID, &[]).await
    }

    pub(crate) async fn list_node_raw(engine: GroupEngine) -> Result<Vec<NodeDesc>> {
        let shard_id = table::shard_id(table::NODE_ID);
        let mut snapshot = match engine.snapshot(shard_id, SnapshotMode::Prefix { key: &[] }) {
            Ok(snapshot) => snapshot,
            Err(Error::ShardNotFound(_)) => {
                // This replica of root group haven't initialized.
                return Ok(vec![]);
            }
            Err(e) => {
                warn!("root list nodes raw: {e:?}");
                return Err(e);
            }
        };
        let mut rows = Vec::new();
        while let Some(entries) = snapshot.next() {
            if let Some(entry) = entries?.next().transpose()?
                && let Some(value) = entry.value()
            {
                rows.push((
                    entry.user_key().to_vec(),
                    Value { version: entry.version(), content: Some(value.to_vec()) },
                ));
            }
        }
        Ok(record::decode_records(rows).await?.into_iter().map(|record| record.value).collect())
    }

    pub(super) async fn record_group(&self, desc: &GroupDesc) -> Result<bool> {
        self.write_record(table::GROUP_ID, &desc.id.to_le_bytes(), desc, |current| {
            Ok(current
                .is_none_or(|old| (old.epoch, old.gc_version) < (desc.epoch, desc.gc_version)))
        })
        .await
    }

    pub(super) async fn record_replica_state(&self, state: &ReplicaState) -> Result<bool> {
        let key = replica_key(state.group_id, state.replica_id);
        self.write_record(table::REPLICA_STATE_ID, &key, state, |current| {
            Ok(current.is_none_or(|old| {
                old.term < state.term || (old.term == state.term && old.role != state.role)
            }))
        })
        .await
    }

    pub async fn remove_replica_state(&self, group_id: u64, replica_id: u64) -> Result<()> {
        let key = replica_key(group_id, replica_id);
        self.delete_record::<ReplicaState>(table::REPLICA_STATE_ID, &key).await
    }

    pub async fn get_group(&self, id: u64) -> Result<Option<GroupDesc>> {
        self.get_record_value(table::GROUP_ID, &id.to_le_bytes()).await
    }

    pub async fn delete_group(&self, id: u64) -> Result<()> {
        // TODO: prefix delete replica_state
        self.delete_record::<GroupDesc>(table::GROUP_ID, &id.to_le_bytes()).await
    }

    pub async fn list_group(&self) -> Result<Vec<GroupDesc>> {
        self.list_record_values(table::GROUP_ID, &[]).await
    }

    pub async fn get_replica_state(
        &self,
        group_id: u64,
        replica_id: u64,
    ) -> Result<Option<ReplicaState>> {
        let key = replica_key(group_id, replica_id);
        self.get_record_value(table::REPLICA_STATE_ID, &key).await
    }

    pub async fn list_replica_state(&self) -> Result<Vec<ReplicaState>> {
        self.list_record_values(table::REPLICA_STATE_ID, &[]).await
    }

    pub async fn group_replica_states(&self, group_id: u64) -> Result<Vec<ReplicaState>> {
        self.list_record_values(table::REPLICA_STATE_ID, &group_id.to_le_bytes()).await
    }

    pub async fn list_group_state(&self) -> Result<Vec<GroupState>> {
        let mut states: HashMap<u64, GroupState> = HashMap::new();
        for state in self.list_replica_state().await? {
            match states.entry(state.group_id) {
                Entry::Occupied(mut ent) => {
                    let group = ent.get_mut();
                    if state.role == RaftRole::Leader as i32 {
                        group.leader_id = Some(state.replica_id);
                    } else if group.leader_id == Some(state.replica_id) {
                        group.leader_id = None;
                    }
                    group.replicas.retain(|desc| desc.replica_id != state.replica_id);
                    group.replicas.push(state);
                }
                Entry::Vacant(ent) => {
                    let leader_id = if state.role == RaftRole::Leader as i32 {
                        Some(state.replica_id)
                    } else {
                        None
                    };
                    ent.insert(GroupState {
                        group_id: state.group_id,
                        leader_id,
                        replicas: vec![state],
                    });
                }
            }
        }
        Ok(states.into_values().collect())
    }

    pub async fn get_root_desc(&self) -> Result<RootDesc> {
        let group_desc =
            self.get_group(ROOT_GROUP_ID).await?.ok_or(Error::GroupNotFound(ROOT_GROUP_ID))?;
        let mut nodes = BTreeMap::new();
        for replica in &group_desc.replicas {
            let node = replica.node_id;
            if nodes.contains_key(&node) {
                continue;
            }
            let node = self
                .get_node(node)
                .await?
                .ok_or_else(|| Error::InvalidData(format!("node {} data not found", node)))?;
            nodes.insert(node.id, node);
        }
        Ok(RootDesc {
            epoch: group_desc.epoch,
            root_nodes: nodes.into_values().collect::<Vec<_>>(),
        })
    }

    pub async fn list_all_events(
        &self,
        cur_groups: HashMap<u64, u64>,
    ) -> Result<(Vec<UpdateEvent>, Vec<DeleteEvent>)> {
        let mut updates = Vec::new();
        let mut deletes = Vec::new();

        // list nodes.
        let nodes = self
            .list_node()
            .await?
            .into_iter()
            .map(|desc| UpdateEvent { event: Some(update_event::Event::Node(desc)) })
            .collect::<Vec<UpdateEvent>>();
        updates.extend_from_slice(&nodes);

        // list databases.
        let dbs = self
            .list_database()
            .await?
            .into_iter()
            .map(|desc| UpdateEvent { event: Some(update_event::Event::Database(desc)) })
            .collect::<Vec<UpdateEvent>>();
        updates.extend_from_slice(&dbs);

        // list tables.
        let tables = self
            .list_table()
            .await?
            .into_iter()
            .map(|desc| UpdateEvent { event: Some(update_event::Event::Table(desc)) })
            .collect::<Vec<UpdateEvent>>();
        updates.extend_from_slice(&tables);

        // list groups.
        let groups = self
            .list_group()
            .await?
            .into_iter()
            .map(|desc| (desc.id, desc))
            .collect::<HashMap<u64, GroupDesc>>();

        let changed_groups = groups
            .iter()
            .filter(|(_, desc)| {
                if let Some(cur_epoch) = cur_groups.get(&desc.id) {
                    desc.epoch > *cur_epoch
                } else {
                    true
                }
            })
            .map(|(id, desc)| (id.to_owned(), desc.to_owned()))
            .collect::<HashMap<u64, GroupDesc>>();

        updates.extend_from_slice(
            &changed_groups
                .values()
                .map(|desc| UpdateEvent {
                    event: Some(update_event::Event::Group(desc.to_owned())),
                })
                .collect::<Vec<_>>(),
        );

        if !cur_groups.is_empty() {
            let deleted = cur_groups
                .keys()
                .filter(|group_id| !groups.contains_key(group_id))
                .collect::<Vec<_>>();
            let delete_desc = deleted
                .iter()
                .map(|id| DeleteEvent { event: Some(delete_event::Event::Group(**id)) })
                .collect::<Vec<_>>();
            let delete_state = deleted
                .iter()
                .map(|id| DeleteEvent { event: Some(delete_event::Event::GroupState(**id)) })
                .collect::<Vec<_>>();
            deletes.extend_from_slice(&delete_desc);
            deletes.extend_from_slice(&delete_state);
        }

        // A Raft election can change the leader without changing the group epoch.
        let group_states = self
            .list_group_state()
            .await?
            .into_iter()
            .filter(|desc| groups.contains_key(&desc.group_id))
            .map(|desc| UpdateEvent { event: Some(update_event::Event::GroupState(desc)) })
            .collect::<Vec<UpdateEvent>>();
        updates.extend_from_slice(&group_states);

        Ok((updates, deletes))
    }

    pub async fn append_job(&self, desc: BackgroundJob) -> Result<BackgroundJob> {
        let mut desc = desc.to_owned();
        desc.id = self.next_id(META_JOB_ID_KEY).await?;
        let key = desc.id.to_le_bytes();
        match self.write_record(table::JOB_ID, &key, &desc, |current| Ok(current.is_none())).await {
            Ok(true) => Ok(desc),
            Ok(false) => Err(Error::AlreadyExists(format!("job {}", desc.id))),
            Err(error) => match self.get_job(desc.id).await {
                Ok(Some(persisted)) if persisted == desc => Ok(desc),
                _ => Err(error),
            },
        }
    }

    /// Save a prepared step or terminal result, conditional on the exact prior
    /// job.
    pub(super) async fn replace_job(
        &self,
        old: &BackgroundJob,
        new: &BackgroundJob,
    ) -> Result<bool> {
        self.write_record(table::JOB_ID, &old.id.to_le_bytes(), new, |current| {
            Ok(current == Some(old))
        })
        .await
    }

    pub(super) async fn replace_node(&self, old: &NodeDesc, new: &NodeDesc) -> Result<bool> {
        self.write_record(table::NODE_ID, &old.id.to_le_bytes(), new, |current| {
            Ok(current == Some(old))
        })
        .await
    }

    pub(super) async fn term(&self) -> Result<u64> {
        self.store.term().await
    }

    pub async fn remove_job(&self, job: &BackgroundJob) -> Result<()> {
        // FIXME(walter) not atomic!!!
        self.put_record(table::JOB_HISTORY_ID, &job.id.to_le_bytes(), job).await?;
        self.delete_record::<BackgroundJob>(table::JOB_ID, &job.id.to_le_bytes()).await
    }

    pub async fn update_job(&self, desc: BackgroundJob) -> Result<bool> {
        self.write_record(table::JOB_ID, &desc.id.to_le_bytes(), &desc, |current| {
            Ok(current.is_some())
        })
        .await
    }

    pub(super) async fn get_job(&self, id: u64) -> Result<Option<BackgroundJob>> {
        self.get_record_value(table::JOB_ID, &id.to_le_bytes()).await
    }

    pub async fn list_job(&self) -> Result<Vec<BackgroundJob>> {
        self.list_record_values(table::JOB_ID, &[]).await
    }

    /// Scheduling jobs finish in place. Trim old terminal rows in one batch.
    pub(super) async fn prune_schedule_history(&self) -> Result<()> {
        const KEEP: usize = 256;
        let shard_id = table::shard_id(table::JOB_ID);
        let mut finished: Vec<_> = self
            .store
            .scan_records::<BackgroundJob>(shard_id, &[])
            .await?
            .into_iter()
            .filter(|job| !job.value.is_active())
            .collect();
        if finished.len() <= KEEP {
            return Ok(());
        }
        finished.sort_unstable_by_key(|job| job.value.id);
        let mut batch = ShardWriteRequest { shard_id, ..Default::default() };
        for job in &finished[..finished.len() - KEEP] {
            job.delete(&mut batch);
        }
        self.store.batch_write(batch).await
    }

    pub async fn list_history_job(&self) -> Result<Vec<BackgroundJob>> {
        self.list_record_values(table::JOB_HISTORY_ID, &[]).await
    }

    pub async fn get_job_history(&self, id: &u64) -> Result<Option<BackgroundJob>> {
        self.get_record_value(table::JOB_HISTORY_ID, &id.to_le_bytes()).await
    }

    pub async fn max_txn_id(&self) -> Result<u64> {
        let txn_id = self
            .get_meta(META_TXN_ID_KEY.as_bytes())
            .await?
            .ok_or_else(|| Error::InvalidData("txn id".to_owned()))?;
        Ok(u64::from_le_bytes(
            txn_id.try_into().map_err(|_| Error::InvalidData("txn id".to_owned()))?,
        ))
    }

    pub async fn set_txn_id(&self, next_txn_id: u64) -> Result<()> {
        // TODO(walter) how about add a write condition here?
        self.put_meta(META_TXN_ID_KEY.as_bytes(), next_txn_id.to_le_bytes().to_vec()).await?;
        Ok(())
    }
}

pub struct ReplicaNodes(pub Vec<NodeDesc>);

impl From<ReplicaNodes> for Vec<NodeDesc> {
    fn from(r: ReplicaNodes) -> Self {
        r.0
    }
}

impl ReplicaNodes {
    pub fn move_first(&mut self, id: u64) {
        if let Some(idx) = self.0.iter().position(|n| n.id == id) {
            self.0[..=idx].rotate_right(1);
        }
    }
}

// bootstrap schema.
impl Schema {
    pub async fn try_bootstrap_root(
        &mut self,
        addr: &str,
        cfg_cpu_nums: u32,
        cluster_id: Vec<u8>,
    ) -> Result<()> {
        debug_assert_ne!(cfg_cpu_nums, 0);
        let _timer = super::metrics::BOOTSTRAP_DURATION_SECONDS.start_timer();

        if let Some(exist_cluster_id) = self.cluster_id().await? {
            if exist_cluster_id != cluster_id {
                warn!(
                    "cluster not match. exist_cluster={}, new_cluster={}",
                    String::from_utf8_lossy(&exist_cluster_id),
                    String::from_utf8_lossy(&cluster_id)
                );
                return Err(Error::ClusterNotMatch);
            }
            debug!(
                "cluster has been bootstrapped, cluster={}",
                String::from_utf8_lossy(&cluster_id)
            );
            return Ok(());
        }

        info!("start boostrap root. cluster={}", String::from_utf8_lossy(&cluster_id));

        self.put_database(sekas_schema::system::db::database_desc()).await?;
        let node_desc = NodeDesc {
            id: FIRST_NODE_ID,
            addr: addr.into(),
            capacity: Some(NodeCapacity {
                cpu_nums: cfg_cpu_nums as f64,
                replica_count: 1,
                leader_count: 0,
            }),
            status: NodeStatus::Active as i32,
        };
        self.put_node(node_desc).await?;

        // Put root group and replica state.
        self.put_group(sekas_schema::system::root_group()).await?;

        let replica_state = ReplicaState {
            replica_id: FIRST_REPLICA_ID,
            group_id: ROOT_GROUP_ID,
            term: 0,
            voted_for: FIRST_REPLICA_ID,
            role: RaftRole::Leader.into(),
            node_id: FIRST_NODE_ID,
        };
        self.put_replica_state(replica_state).await?;

        // Put user group and replica state.
        self.put_group(sekas_schema::system::init_group()).await?;

        let replica_state = ReplicaState {
            replica_id: INIT_USER_REPLICA_ID,
            group_id: FIRST_GROUP_ID,
            term: 0,
            voted_for: INIT_USER_REPLICA_ID,
            role: RaftRole::Leader.into(),
            node_id: FIRST_NODE_ID,
        };
        self.put_replica_state(replica_state).await?;

        for table in sekas_schema::system::tables() {
            self.put_record(table::TABLE_ID, &table_key(table.db, &table.name), &table).await?;
        }

        // ATTN: init meta table will setup cluster id, so it must be the last step
        // of bootstrap root.
        self.init_meta_table(cluster_id.to_owned()).await?;

        info!("boostrap root successfully. cluster={}", String::from_utf8_lossy(&cluster_id));

        Ok(())
    }

    pub async fn next_group_id(&self) -> Result<u64> {
        self.next_id(META_GROUP_ID_KEY).await
    }

    pub async fn next_replica_id(&self) -> Result<u64> {
        self.next_id(META_REPLICA_ID_KEY).await
    }

    pub async fn next_shard_id(&self) -> Result<u64> {
        self.next_id(META_SHARD_ID_KEY).await
    }

    async fn init_meta_table(&self, cluster_id: Vec<u8>) -> Result<()> {
        let mut batch =
            ShardWriteRequest { shard_id: table::shard_id(table::META_ID), ..Default::default() };
        let mut put_meta =
            |key, value| batch.puts.push(PutRequest { key, value, ..Default::default() });
        put_meta(META_CLUSTER_ID_KEY.into(), cluster_id);
        put_meta(
            META_DATABASE_ID_KEY.into(),
            sekas_schema::FIRST_USER_DATABASE_ID.to_le_bytes().to_vec(),
        );
        put_meta(
            META_TABLE_ID_KEY.into(),
            sekas_schema::FIRST_USER_TABLE_ID.to_le_bytes().to_vec(),
        );
        put_meta(META_GROUP_ID_KEY.into(), (FIRST_GROUP_ID + 1).to_le_bytes().to_vec());
        put_meta(META_NODE_ID_KEY.into(), (FIRST_NODE_ID + 1).to_le_bytes().to_vec());
        put_meta(META_REPLICA_ID_KEY.into(), (INIT_USER_REPLICA_ID + 1).to_le_bytes().to_vec());
        put_meta(
            META_SHARD_ID_KEY.into(),
            sekas_schema::FIRST_USER_SHARD_ID.to_le_bytes().to_vec(),
        );
        put_meta(META_JOB_ID_KEY.into(), INITIAL_JOB_ID.to_le_bytes().to_vec());
        put_meta(META_TXN_ID_KEY.into(), timestamp_nanos().to_le_bytes().to_vec());
        self.store.batch_write(batch).await?;
        Ok(())
    }
}

// internal methods.
impl Schema {
    async fn get_meta(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let rs = self.store.get(table::shard_id(table::META_ID), key).await;
        sekas_runtime::yield_now().await;
        rs
    }

    async fn get_record_value<M: Message + Default>(
        &self,
        table_id: u64,
        key: &[u8],
    ) -> Result<Option<M>> {
        let record = self.store.get_record(table::shard_id(table_id), key).await?;
        sekas_runtime::yield_now().await;
        Ok(record.map(|record| record.value))
    }

    async fn list_record_values<M: Message + Default>(
        &self,
        table_id: u64,
        prefix: &[u8],
    ) -> Result<Vec<M>> {
        let records = self.store.scan_records(table::shard_id(table_id), prefix).await?;
        sekas_runtime::yield_now().await;
        Ok(records.into_iter().map(|record| record.value).collect())
    }

    async fn put_record<M: Message + Default>(
        &self,
        table_id: u64,
        key: &[u8],
        value: &M,
    ) -> Result<()> {
        self.write_record(table_id, key, value, |_| Ok(true)).await?;
        Ok(())
    }

    /// Re-evaluate the caller's precondition after a concurrent catalog write.
    async fn write_record<M: Message + Default>(
        &self,
        table_id: u64,
        key: &[u8],
        value: &M,
        accepts: impl Fn(Option<&M>) -> Result<bool>,
    ) -> Result<bool> {
        let shard_id = table::shard_id(table_id);
        loop {
            let current = self.store.get_record::<M>(shard_id, key).await?;
            if !accepts(current.as_ref().map(|record| &record.value))? {
                return Ok(false);
            }
            let mut batch = ShardWriteRequest { shard_id, ..Default::default() };
            match current {
                Some(record) => record.replace(&mut batch, value)?,
                None => StoredRecord::insert(&mut batch, key, value)?,
            }
            match self.store.batch_write(batch).await {
                Ok(()) => return Ok(true),
                Err(Error::CasFailed(..)) => continue,
                Err(error) => return Err(error),
            }
        }
    }

    async fn delete_record<M: Message + Default>(&self, table_id: u64, key: &[u8]) -> Result<()> {
        let shard_id = table::shard_id(table_id);
        while let Some(record) = self.store.get_record::<M>(shard_id, key).await? {
            let mut batch = ShardWriteRequest { shard_id, ..Default::default() };
            record.delete(&mut batch);
            match self.store.batch_write(batch).await {
                Err(Error::CasFailed(..)) => continue,
                result => return result,
            }
        }
        Ok(())
    }

    async fn next_id(&self, id_type: &str) -> Result<u64> {
        let _mutex = ID_GEN_LOCKS.get(id_type).expect("id gen lock not found").lock().await;
        let key = id_type.as_bytes();
        loop {
            let previous = self
                .get_meta(key)
                .await?
                .ok_or_else(|| Error::InvalidData(format!("missing {id_type} counter")))?;
            let id = u64::from_le_bytes(
                previous
                    .as_slice()
                    .try_into()
                    .map_err(|_| Error::InvalidData(format!("invalid {id_type} counter")))?,
            );
            let next = id
                .checked_add(1)
                .ok_or_else(|| Error::InvalidData(format!("exhausted {id_type} counter")))?;
            let batch = ShardWriteRequest {
                shard_id: table::shard_id(table::META_ID),
                puts: vec![PutRequest {
                    key: key.to_vec(),
                    value: next.to_le_bytes().to_vec(),
                    conditions: vec![WriteCondition {
                        r#type: WriteConditionType::ExpectValue.into(),
                        value: previous,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            };
            match self.store.batch_write(batch).await {
                Ok(()) => return Ok(id),
                Err(Error::CasFailed(..)) => continue,
                Err(error) => return Err(error),
            }
        }
    }
}

/// A set of helper functions to simplify put logic.
impl Schema {
    #[inline]
    async fn put_database(&self, desc: DatabaseDesc) -> Result<()> {
        self.put_record(table::DATABASE_ID, desc.name.as_bytes(), &desc).await
    }

    #[inline]
    async fn put_group(&self, desc: GroupDesc) -> Result<()> {
        self.put_record(table::GROUP_ID, &desc.id.to_le_bytes(), &desc).await
    }

    #[inline]
    async fn put_replica_state(&self, state: ReplicaState) -> Result<()> {
        self.put_record(
            table::REPLICA_STATE_ID,
            &replica_key(state.group_id, state.replica_id),
            &state,
        )
        .await
    }

    #[inline]
    async fn put_meta(&self, key: &[u8], value: Vec<u8>) -> Result<()> {
        self.store.put(table::shard_id(table::META_ID), key.to_owned(), value).await
    }

    #[inline]
    async fn put_node(&self, desc: NodeDesc) -> Result<()> {
        self.put_record(table::NODE_ID, &desc.id.to_le_bytes(), &desc).await
    }
}

#[derive(Clone)]
pub struct RemoteStore {
    transport_manager: TransportManager,
}

impl RemoteStore {
    pub(crate) fn new(transport_manager: TransportManager) -> Self {
        RemoteStore { transport_manager }
    }

    pub async fn list_replica_state(&self, group_id: u64) -> Result<Vec<ReplicaState>> {
        let shard_id = table::shard_id(table::REPLICA_STATE_ID);
        let scan = record_range_request(shard_id, &group_id.to_le_bytes());
        let records = self.scan_replica_records(&scan).await?;
        Ok(records.into_iter().map(|record| record.value).collect())
    }

    pub async fn clear_replica_state(&self, group_id: u64, replica_id: u64) -> Result<()> {
        let shard_id = table::shard_id(table::REPLICA_STATE_ID);
        let key = replica_key(group_id, replica_id);
        let scan = scan_request(shard_id, memcomparable::encode(&key));
        while let Some(record) = self.scan_replica_records(&scan).await?.pop() {
            let mut batch = ShardWriteRequest { shard_id, ..Default::default() };
            record.delete(&mut batch);
            let counts = (batch.deletes.len(), 0);
            let response = self.request(&Request::Write(batch)).await?;
            match check_write_response(response, counts) {
                Err(Error::CasFailed(..)) => continue,
                result => return result,
            }
        }
        Ok(())
    }

    async fn scan_replica_records(
        &self,
        scan: &Request,
    ) -> Result<Vec<StoredRecord<ReplicaState>>> {
        let response = self.request(scan).await?;
        let Response::Scan(response) = response else {
            return Err(Error::InvalidData("replica catalog scan response".into()));
        };
        decode_scan(response.data).await
    }

    async fn request(&self, request: &Request) -> Result<Response> {
        let mut retry = RetryState::default();
        loop {
            let mut client = self.transport_manager.lazy_group_client(ROOT_GROUP_ID);
            match client.request(request).await {
                Ok(response) => return Ok(response),
                Err(error) => retry.retry(error).await?,
            }
        }
    }
}

#[inline]
fn table_key(database_id: u64, table_name: &str) -> Vec<u8> {
    let mut buf = Vec::with_capacity(core::mem::size_of::<u64>() + table_name.len());
    buf.extend_from_slice(database_id.to_le_bytes().as_slice());
    buf.extend_from_slice(table_name.as_bytes());
    buf
}

#[inline]
fn replica_key(group_id: u64, replica_id: u64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(core::mem::size_of::<u64>() * 2);
    buf.extend_from_slice(group_id.to_le_bytes().as_slice());
    buf.extend_from_slice(replica_id.to_le_bytes().as_slice());
    buf
}
