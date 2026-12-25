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

pub mod metrics;

pub mod job;
pub mod move_shard;
mod resources;
pub mod route_table;
pub(crate) mod txn_resolver;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::channel::mpsc;
use futures::lock::Mutex;
use log::{debug, info, warn};
use sekas_api::Epoch;
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::*;
use sekas_client::ClientOptions;
use sekas_client::trace::{TraceFutureExt, local_span, span_name};
use sekas_rock::lexical::lexical_next_boundary;
use sekas_runtime::TaskGroup;

use self::job::StateChannel;
use self::move_shard::{ForwardCtx, MoveShardController};
pub use self::route_table::{RaftRouteTable, ReplicaRouteTable};
use crate::engine::{Engines, GroupEngine, StateEngine};
use crate::raftgroup::snap::RecycleSnapMode;
use crate::raftgroup::{ChannelManager, RaftGroup, RaftManager, SnapManager};
use crate::read_io::ReadIo;
pub use crate::replica::Replica;
use crate::replica::fsm::{GroupStateMachine, WatchHub};
use crate::replica::metrics::{WriteMetrics, WriteStage};
use crate::replica::{ExecCtx, LeaseState, LeaseStateObserver, ReplicaInfo};
use crate::schedule::MoveReplicasProvider;
use crate::serverpb::v1::*;
use crate::transport::TransportManager;
use crate::{Config, Error, NodeConfig, Result};

struct ReplicaContext {
    #[allow(dead_code)]
    info: Arc<ReplicaInfo>,
    task_group: TaskGroup,
}

/// A structure holds the states of node. Eg create replica.
#[derive(Default)]
struct NodeState
where
    Self: Send,
{
    ident: Option<NodeIdent>,

    serving_replicas: HashMap<u64, ReplicaContext>,

    /// `serving_groups` used to record the groups that has replicas being
    /// served on this node. Only one replica of a group is allowed on a
    /// node.
    serving_groups: HashSet<u64>,

    root: RootDesc,
    channel: Option<Arc<StateChannel>>,
}

/// Node is used to manage replicas lifecycle, and provides replica query.
pub struct Node
where
    Self: Send + Sync,
{
    cfg: NodeConfig,
    raft_route_table: RaftRouteTable,
    replica_route_table: ReplicaRouteTable,
    pub(crate) txn_resolver: Arc<txn_resolver::TxnResolver>,

    raft_mgr: Arc<RaftManager>,
    move_shard_ctrl: MoveShardController,
    transport_manager: TransportManager,
    engines: Arc<Engines>,
    read_io: Arc<ReadIo>,
    state_engine: StateEngine,
    task_group: TaskGroup,

    /// Node related metadata, including serving replicas, root desc.
    node_state: Arc<Mutex<NodeState>>,

    /// A lock is used to ensure serialization of create/terminate replica
    /// operations.
    replica_mutation: Arc<Mutex<()>>,
    resources: std::sync::Mutex<resources::ResourceSampler>,
}

impl Node {
    pub(crate) async fn new(
        cfg: Config,
        engines: Engines,
        transport_manager: TransportManager,
    ) -> Result<Self> {
        let raft_route_table = RaftRouteTable::new();
        let trans_mgr = Arc::new(ChannelManager::new(
            transport_manager.address_resolver(),
            raft_route_table.clone(),
        ));
        let snap_dir = engines.snap_dir();
        let snap_mgr = SnapManager::recovery(snap_dir).await?;
        let raft_mgr = Arc::new(
            RaftManager::open(cfg.raft.clone(), engines.log(), snap_mgr, trans_mgr).await?,
        );
        let migrate_ctrl = MoveShardController::new(transport_manager.clone(), cfg.node.clone());
        let state_engine = engines.state();
        let read_io = Arc::new(ReadIo::new(cfg.node.read_io_threads)?);
        let replica_route_table = ReplicaRouteTable::new();
        let client = transport_manager.build_client(ClientOptions::default());
        let cleanup_routes = txn_resolver::CleanupRoutes {
            replicas: replica_route_table.downgrade(),
            router: transport_manager.router().clone(),
            client: client.clone(),
        };
        let txn_resolver = Arc::new(txn_resolver::TxnResolver::new(client, Some(cleanup_routes)));
        let task_group = TaskGroup::default();
        task_group.add_task(engines.db().start_cf_recycler());
        task_group.add_task(self::job::setup_shard_size_refresh(replica_route_table.clone()));
        let resolver = txn_resolver.clone();
        task_group.add_task(sekas_runtime::spawn(async move {
            resolver.evict_expired_decisions().await;
        }));
        Ok(Node {
            cfg: cfg.node,
            transport_manager,
            raft_route_table,
            replica_route_table,
            txn_resolver,
            raft_mgr,
            move_shard_ctrl: migrate_ctrl,
            engines: Arc::new(engines),
            read_io,
            state_engine,
            task_group,
            node_state: Arc::new(Mutex::new(NodeState::default())),
            replica_mutation: Arc::default(),
            resources: std::sync::Mutex::new(resources::ResourceSampler::new(
                sekas_runtime::current().worker_usage_sampler(),
            )),
        })
    }

    /// Bootstrap node and recover alive replicas.
    pub async fn bootstrap(&self, node_ident: &NodeIdent) -> Result<()> {
        use self::job::*;

        let mutation = self.replica_mutation.clone().lock_owned().await;
        let replicas = self.state_engine.replica_states().await?;
        let db = self.engines.db();
        let (_mutation, replicas) = sekas_runtime::spawn_blocking(move || {
            recover_column_families(&db, &replicas)?;
            Ok::<_, Error>((mutation, replicas))
        })
        .await??;
        let mut node_state = self.node_state.lock().await;
        debug_assert!(
            node_state.serving_replicas.is_empty(),
            "some replicas are serving before recovery?"
        );

        node_state.ident = Some(node_ident.to_owned());
        let state_channel = Arc::new(setup_report_state(&self.transport_manager));

        let node_id = node_ident.node_id;
        for (group_id, replica_id, state) in replicas {
            if state == ReplicaLocalState::Terminated {
                let destory_replica_handle =
                    setup_destory_replica(group_id, replica_id, &self.engines);
                self.task_group.add_task(destory_replica_handle);
            }
            if matches!(state, ReplicaLocalState::Tombstone | ReplicaLocalState::Terminated) {
                self.raft_mgr
                    .snapshot_manager()
                    .recycle_snapshots(replica_id, RecycleSnapMode::All);
                continue;
            }

            let desc = ReplicaDesc { id: replica_id, node_id, ..Default::default() };
            let context = self.serve_replica(group_id, desc, state, state_channel.clone()).await?;
            node_state.serving_replicas.insert(replica_id, context);
            node_state.serving_groups.insert(group_id);
        }
        node_state.channel = Some(state_channel);

        Ok(())
    }

    /// Create a replica. If this node has been bootstrapped, start the replica.
    ///
    /// The replica state is determined by the `GroupTopology`.
    ///
    /// NOTE: This function is idempotent.
    pub async fn create_replica(&self, replica_id: u64, group: GroupTopology) -> Result<()> {
        let group_id = group.id;
        let mutation = self.replica_mutation.clone().lock_owned().await;
        if self.check_replica_existence(group_id, replica_id).await? {
            return Ok(());
        }

        // Cluster initialization can restart after publishing a replica and before
        // saving NodeIdent. Resume the existing replica when initialization is retried.
        let (_mutation, local_state) =
            if let Some(meta) = self.state_engine.replica_state(replica_id)? {
                let state = ReplicaLocalState::try_from(meta.state)
                    .map_err(|err| Error::InvalidData(err.to_string()))?;
                if meta.group_id != group_id
                    || matches!(state, ReplicaLocalState::Terminated | ReplicaLocalState::Tombstone)
                {
                    return Err(Error::AlreadyExists(format!("replica {replica_id}")));
                }
                (mutation, state)
            } else {
                let cfg = self.cfg.engine.clone();
                let raft = self.raft_mgr.clone();
                let db = self.engines.db();
                let state = self.state_engine.clone();
                sekas_runtime::spawn_blocking(move || {
                    info!(
                        "create replica {replica_id} group {group_id} with {} members",
                        group.replicas.len()
                    );
                    Replica::create(replica_id, &group, &raft.cfg, &raft.engine())?;
                    let engine = GroupEngine::create(&cfg, db.clone(), group_id, replica_id)?;
                    // Publish ReplicaMeta only after the log and the active CF are durable.
                    db.set_active_cf(replica_id, &engine.column_family())?;
                    state.save_replica_state(group_id, replica_id, ReplicaLocalState::Initial)?;
                    Ok::<_, Error>((mutation, ReplicaLocalState::Initial))
                })
                .await??
            };

        // If this node has not completed initialization, then there is no need to
        // record `ReplicaInfo`. Because the recovery operation will be
        // performed later, `ReplicaMeta` will be read again and the
        // corresponding `ReplicaInfo` will be created.
        //
        // See `Node::bootstrap` for details.
        let mut node_state = self.node_state.lock().await;
        if node_state.is_bootstrapped() {
            let node_id = node_state.ident.as_ref().unwrap().node_id;
            let desc = ReplicaDesc { id: replica_id, node_id, ..Default::default() };
            let context = self
                .serve_replica(
                    group_id,
                    desc,
                    local_state,
                    node_state.channel.as_ref().unwrap().clone(),
                )
                .await?;
            node_state.serving_replicas.insert(replica_id, context);
            node_state.serving_groups.insert(group_id);
        }

        Ok(())
    }

    async fn check_replica_existence(&self, group_id: u64, replica_id: u64) -> Result<bool> {
        let node_state = self.node_state.lock().await;
        if node_state.serving_replicas.contains_key(&replica_id) {
            debug!("group {group_id} create replica {replica_id}: already exists");
            return Ok(true);
        }

        if node_state.serving_groups.contains(&group_id) {
            warn!("group {group_id} create replica {replica_id}: already exists another replica");
            return Err(Error::AlreadyExists(format!("group {group_id}")));
        }

        Ok(false)
    }

    /// Remove the specified replica.
    pub async fn remove_replica(&self, replica_id: u64, actual_desc: &GroupTopology) -> Result<()> {
        let _mut_guard = self.replica_mutation.lock().await;

        let group_id = actual_desc.id;
        debug!("group {group_id} remove replica {replica_id}");
        let replica = match self.replica_route_table.find(group_id) {
            Some(replica) if replica.replica_info().replica_id == replica_id => replica,
            _ => {
                match self.state_engine.replica_state(replica_id)? {
                    None => {
                        self.state_engine.save_replica_state(
                            group_id,
                            replica_id,
                            ReplicaLocalState::Tombstone,
                        )?;
                    }
                    Some(meta) if meta.group_id != group_id => {
                        return Err(Error::InvalidArgument(
                            "replica belongs to another group".into(),
                        ));
                    }
                    Some(meta)
                        if matches!(
                            meta.state(),
                            ReplicaLocalState::Terminated | ReplicaLocalState::Tombstone
                        ) => {}
                    Some(_) => {
                        self.state_engine.save_replica_state(
                            group_id,
                            replica_id,
                            ReplicaLocalState::Terminated,
                        )?;
                        self.task_group.add_task(self::job::setup_destory_replica(
                            group_id,
                            replica_id,
                            &self.engines,
                        ));
                    }
                }
                return Ok(());
            }
        };

        replica.shutdown(actual_desc).await?;
        self.replica_route_table.remove(group_id);
        self.raft_route_table.delete(replica_id);

        let task_group = {
            let mut node_state = self.node_state.lock().await;
            node_state.serving_groups.remove(&group_id);
            let ctx = node_state
                .serving_replicas
                .remove(&replica_id)
                .expect("replica should exists before removing");
            ctx.task_group
        };
        drop(task_group);

        // This replica is shutdowned, we need to update and persisted states.
        self.state_engine.save_replica_state(
            group_id,
            replica_id,
            ReplicaLocalState::Terminated,
        )?;

        self.raft_mgr.snapshot_manager().recycle_snapshots(replica_id, RecycleSnapMode::All);

        // Clean group engine data in asynchronously.
        let destory_replica_handle =
            self::job::setup_destory_replica(group_id, replica_id, &self.engines);
        self.task_group.add_task(destory_replica_handle);

        info!("group {group_id} remove replica {replica_id} success");

        Ok(())
    }

    /// Open, recover replica and start serving.
    async fn serve_replica(
        &self,
        group_id: u64,
        desc: ReplicaDesc,
        local_state: ReplicaLocalState,
        channel: Arc<StateChannel>,
    ) -> Result<ReplicaContext> {
        use crate::schedule::setup_scheduler;

        let db = self.engines.db();
        let cfg = self.cfg.engine.clone();
        let replica_id = desc.id;
        let group_engine = sekas_runtime::spawn_blocking(move || {
            let name = db.active_cf(replica_id)?.ok_or_else(|| {
                Error::InvalidData(format!(
                    "group {group_id} replica {replica_id} has no column family mapping"
                ))
            })?;
            GroupEngine::open(&cfg, db, group_id, replica_id, name)
        })
        .await??;
        let task_group = TaskGroup::default();
        let (sender, receiver) = mpsc::unbounded();

        let info = Arc::new(ReplicaInfo::new(&desc, group_id, local_state));
        let lease_state = Arc::new(std::sync::Mutex::new(LeaseState::new(
            group_engine.group_desc(),
            group_engine.move_shard_state(),
            sender,
        )));
        let (watcher_sender, watcher_receiver) = std::sync::mpsc::channel();
        let watch_hub = WatchHub::new(watcher_receiver);
        let raft_node = start_raft_group(
            &self.cfg,
            &self.raft_mgr,
            info.clone(),
            lease_state.clone(),
            channel.clone(),
            group_engine.clone(),
            &task_group,
            watch_hub,
        )
        .await?;

        let replica_id = info.replica_id;
        let move_replicas_provider = Arc::new(MoveReplicasProvider::new());
        let schedule_state_observer = Arc::new(LeaseStateObserver::new(
            info.clone(),
            lease_state.clone(),
            channel,
            group_engine.clone(),
        ));

        // TODO: config client options.
        let client = self.transport_manager.build_client(ClientOptions::default());
        let replica = Replica::new(
            info.clone(),
            lease_state,
            raft_node.clone(),
            group_engine,
            self.read_io.clone(),
            client,
            self.txn_resolver.clone(),
            move_replicas_provider.clone(),
            watcher_sender,
            self.cfg.replica.clone(),
        );
        let replica = Arc::new(replica);
        self.replica_route_table.update(replica.clone());
        self.raft_route_table.update(replica_id, raft_node);

        // Setup jobs
        let migrate_handle = self.move_shard_ctrl.watch_state_changes(replica.clone(), receiver);
        task_group.add_task(migrate_handle);

        let scheduler_handle = setup_scheduler(
            self.cfg.replica.clone(),
            replica.clone(),
            self.transport_manager.clone(),
            move_replicas_provider,
            schedule_state_observer,
        );
        task_group.add_task(scheduler_handle);

        if let Some(mvcc_gc_handle) = self::job::setup_mvcc_gc(self.cfg.clone(), replica.clone()) {
            task_group.add_task(mvcc_gc_handle);
        }
        if let Some(async_txn_resolver_handle) =
            self::job::setup_async_txn_resolver(self.cfg.clone(), replica.clone())
        {
            task_group.add_task(async_txn_resolver_handle);
        }

        // Now that all initialization work is done, the replica is ready to serve, mark
        // it as normal state.
        if matches!(local_state, ReplicaLocalState::Initial) {
            info.as_normal_state();
            self.state_engine.save_replica_state(
                group_id,
                replica_id,
                ReplicaLocalState::Normal,
            )?;
        }

        info!("group {group_id} replica {replica_id} is ready for serving");

        Ok(ReplicaContext { info, task_group })
    }

    /// Get root desc that known by node.
    pub async fn get_root(&self) -> RootDesc {
        self.node_state.lock().await.root.clone()
    }

    // Update recent known root nodes.
    pub async fn update_root(&self, root_desc: RootDesc) -> Result<()> {
        let local_root_desc = self.get_root().await;
        if local_root_desc == root_desc {
            return Ok(());
        }

        // TODO(walter) reject staled update root request.
        self.state_engine().save_root_desc(&root_desc).await?;
        self.reload_root_from_engine().await?;
        if root_routing_changed(&local_root_desc, &root_desc) {
            info!(
                "root routing updated. epoch={}->{}, preferred_node_id={:?}->{:?}, endpoints={:?}->{:?}",
                Epoch(local_root_desc.epoch),
                Epoch(root_desc.epoch),
                local_root_desc.root_nodes.first().map(|node| node.id),
                root_desc.root_nodes.first().map(|node| node.id),
                local_root_desc
                    .root_nodes
                    .iter()
                    .map(|node| (node.id, &node.addr))
                    .collect::<Vec<_>>(),
                root_desc.root_nodes.iter().map(|node| (node.id, &node.addr)).collect::<Vec<_>>(),
            );
        } else {
            debug!(
                "root descriptor refreshed. epoch={}, nodes={:?}->{:?}",
                Epoch(root_desc.epoch),
                local_root_desc.root_nodes,
                root_desc.root_nodes,
            );
        }
        Ok(())
    }

    pub async fn reload_root_from_engine(&self) -> Result<()> {
        let root_desc = self
            .state_engine()
            .load_root_desc()
            .await?
            .ok_or_else(|| Error::InvalidData("root not found".into()))?;
        self.node_state.lock().await.root = root_desc;
        Ok(())
    }

    pub async fn execute_request(
        &self,
        exec_ctx: &ExecCtx,
        request: &GroupRequest,
    ) -> Result<GroupResponse> {
        use crate::replica::retry::execute;

        let Some(replica) = self.replica_route_table.find(request.group_id) else {
            return Err(Error::GroupNotFound(request.group_id));
        };
        let inner = request
            .request
            .as_ref()
            .and_then(|request| request.request.as_ref())
            .ok_or_else(|| Error::InvalidArgument("GroupRequest::request is None".into()))?;
        let metrics = WriteMetrics::for_request(inner);
        let _request = metrics.timer(WriteStage::Request);

        let mut exec_ctx = exec_ctx.clone();
        exec_ctx.epoch = request.epoch;
        exec_ctx.expected_term = request.expected_term;
        let response = match execute(&replica, &mut exec_ctx, inner).await {
            Err(Error::PartialForward(partial)) => {
                let _forward = metrics.timer(WriteStage::Forward);
                self.complete_partial_forward(partial)
                    .in_trace(span_name::NODE_FORWARD_REQUEST)
                    .await
            }
            Err(Error::Forward(forward_ctx)) => {
                if let Request::Scan(scan_request) = inner {
                    let scan_resp = self
                        .forward_scan_request(replica.clone(), forward_ctx, scan_request)
                        .in_trace(span_name::NODE_FORWARD_SCAN)
                        .await?;
                    Ok(GroupResponse::new(Response::Scan(scan_resp)))
                } else {
                    let _forward = metrics.timer(WriteStage::Forward);
                    let resp = self
                        .move_shard_ctrl
                        .forward(forward_ctx, inner)
                        .in_trace(span_name::NODE_FORWARD_REQUEST)
                        .await?;
                    Ok(GroupResponse::new(resp))
                }
            }
            Ok((resp, Some(topology))) => Ok(GroupResponse::with_routing_hint(
                resp,
                group_response::RoutingHint::RefreshedTopology(topology),
            )),
            Ok((resp, None)) => Ok(GroupResponse::new(resp)),
            Err(err) => Err(err),
        }?;
        // The final response includes any forwarded parts. Account once at ingress.
        if let Some(result) =
            response.response.as_ref().and_then(|response| response.response.as_ref())
        {
            replica.record_traffic(inner, result);
        }
        Ok(response)
    }

    async fn complete_partial_forward(
        &self,
        mut partial: crate::replica::PartialForward,
    ) -> Result<GroupResponse> {
        let mut handles = Vec::with_capacity(partial.parts.len());
        for part in partial.parts {
            let ctrl = self.move_shard_ctrl.clone();
            let handle = sekas_runtime::spawn(
                async move {
                    let result = ctrl.forward(part.forward_ctx, &part.request).await;
                    (part.indexes, result)
                }
                .in_trace(span_name::NODE_FORWARD_REQUEST),
            );
            handles.push(handle);
        }

        let mut stale_shard = None;
        for handle in handles {
            let (indexes, result) = handle.await?;
            match result {
                Ok(resp) => merge_partial_forward_response(&mut partial.response, indexes, resp)?,
                Err(err) => {
                    // All forwarded parts originate from the same moving shard.
                    if let Error::ShardRouteChanged(shard_id) = err {
                        stale_shard = Some(shard_id);
                    }
                    fill_partial_forward_error(&mut partial.response, indexes, err.into())?;
                }
            }
        }
        Ok(match stale_shard {
            Some(shard_id) => GroupResponse::with_routing_hint(
                partial.response,
                group_response::RoutingHint::StaleForwardedShard(ShardRouteChanged { shard_id }),
            ),
            None => GroupResponse::new(partial.response),
        })
    }

    pub async fn forward(&self, request: ForwardRequest) -> Result<ForwardResponse> {
        use crate::replica::retry::execute;

        let replica = match self.replica_route_table.find(request.group_id) {
            Some(replica) => replica,
            None => {
                return Err(Error::GroupNotFound(request.group_id));
            }
        };

        let shard_id = request.shard_id;
        let dest_group_epoch = request.dest_group_epoch;
        let mut ingest_handles = Vec::with_capacity(request.forward_data.len());
        for value_set in request.forward_data {
            let replica = replica.clone();
            let handle = sekas_runtime::spawn(async move {
                replica.ingest_forwarded_value_set(shard_id, dest_group_epoch, value_set).await
            });
            ingest_handles.push(handle);
        }
        for handle in ingest_handles {
            handle.await??;
        }

        let inner = request
            .request
            .as_ref()
            .and_then(|request| request.request.as_ref())
            .ok_or_else(|| Error::InvalidArgument("GroupRequest::request is None".into()))?;
        let mut exec_ctx = ExecCtx::forward(shard_id, dest_group_epoch);
        exec_ctx.scan_with_tombstones =
            request.scan_with_tombstones && matches!(inner, Request::Scan(_));
        let resp = match execute(&replica, &mut exec_ctx, inner).await {
            Err(Error::Forward(_)) => unreachable!(),
            Err(Error::EpochNotMatch(_)) => return Err(Error::ShardRouteChanged(shard_id)),
            Err(err) => return Err(err),
            Ok((resp, _)) => resp,
        };
        Ok(ForwardResponse {
            response: Some(GroupResponseUnion { response: Some(resp) }),
            scan_with_tombstones: exec_ctx.scan_with_tombstones,
            scan_through_key: exec_ctx.scan_through_key,
        })
    }

    // This request is issued by dest group.
    pub async fn move_shard(&self, event: MoveShardEvent, desc: MoveShardDesc) -> Result<()> {
        use crate::replica::retry::move_shard_with_retry;

        if desc.shard_desc.is_none() {
            return Err(Error::InvalidArgument("MoveShardDesc::shard_desc".to_owned()));
        }

        let group_id = desc.src_group_id;
        let replica = match self.replica_route_table.find(group_id) {
            Some(replica) => replica,
            None => {
                return Err(Error::GroupNotFound(group_id));
            }
        };

        move_shard_with_retry(&replica, event, &desc).await?;
        Ok(())
    }

    #[inline]
    pub fn replica_table(&self) -> &ReplicaRouteTable {
        &self.replica_route_table
    }

    #[inline]
    pub fn raft_route_table(&self) -> &RaftRouteTable {
        &self.raft_route_table
    }

    #[inline]
    pub fn state_engine(&self) -> &StateEngine {
        &self.state_engine
    }

    #[inline]
    pub fn raft_manager(&self) -> &RaftManager {
        &self.raft_mgr
    }

    pub(crate) async fn replica_progress(
        &self,
        req: GetReplicaProgressRequest,
    ) -> Option<ReplicaProgress> {
        let replica = self.replica_route_table.find(req.group_id)?;
        let info = replica.replica_info();
        if info.replica_id != req.replica_id || info.is_terminated() {
            return None;
        }
        let state = replica.raft_node().raft_group_state().await?;
        Some(ReplicaProgress {
            wal_index: state.last_index,
            committed_index: state.committed,
            applied_index: state.applied,
        })
    }

    pub async fn collect_stats(
        self: &Arc<Self>,
        _req: &CollectStatsRequest,
    ) -> Result<CollectStatsResponse> {
        let mut ns = NodeStats::default();
        let node = self.clone();
        let resources = sekas_runtime::spawn_blocking(move || {
            node.resources.lock().unwrap().sample(node.engines.db_path())
        })
        .await?;
        ns.available_space = resources.disk_capacity.saturating_sub(resources.disk_used);
        ns.resources = Some(resources);
        let mut group_stats = vec![];
        let mut replica_stats = vec![];
        let group_id_list = self.serving_group_id_list().await;
        for group_id in group_id_list {
            if let Some(replica) = self.replica_route_table.find(group_id) {
                let info = replica.replica_info();
                if info.is_terminated() {
                    continue;
                }
                let descriptor = replica.group_desc();
                if descriptor.replicas.is_empty() {
                    ns.orphan_replica_count += 1;
                }
                if descriptor.replicas.iter().any(|r| r.id == info.replica_id) {
                    // filter out the replica be removed by change_replica.
                    ns.group_count += 1;
                }
                let replica_state = replica.replica_state();
                if replica_state.role == RaftRole::Leader as i32 {
                    ns.leader_count += 1;
                    if let Some(stats) = replica.collect_group_stats().await {
                        group_stats.push(stats);
                    }
                }
                let rs = ReplicaStats {
                    replica_id: info.replica_id,
                    group_id: info.group_id,
                    read_qps: 0.,
                    write_qps: 0.,
                };
                replica_stats.push(rs);
            }
        }

        Ok(CollectStatsResponse { node_stats: Some(ns), group_stats, replica_stats })
    }

    pub(crate) async fn collect_engine_metrics(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.engines.collect_metrics().await
    }

    pub async fn collect_group_detail(
        &self,
        req: &CollectGroupDetailRequest,
    ) -> CollectGroupDetailResponse {
        let mut group_id_list = req.groups.clone();
        if group_id_list.is_empty() {
            group_id_list = self.serving_group_id_list().await;
        }

        let mut states = vec![];
        let mut descriptors = vec![];
        for group_id in group_id_list {
            if let Some(replica) = self.replica_route_table.find(group_id) {
                if replica.replica_info().is_terminated() {
                    continue;
                }

                let state = replica.replica_state();
                if state.role == RaftRole::Leader as i32 {
                    descriptors.push(replica.topology());
                }
                states.push(state);
            }
        }

        CollectGroupDetailResponse { replica_states: states, group_descs: descriptors }
    }

    pub async fn collect_schedule_state(
        &self,
        _req: &CollectScheduleStateRequest,
    ) -> CollectScheduleStateResponse {
        let mut resp = CollectScheduleStateResponse { schedule_states: vec![] };

        for group_id in self.serving_group_id_list().await {
            if let Some(replica) = self.replica_route_table.find(group_id) {
                if !replica.replica_info().is_terminated()
                    && replica.replica_state().role == RaftRole::Leader as i32
                {
                    resp.schedule_states.push(replica.schedule_state());
                }
            }
        }

        resp
    }

    pub async fn sync_group_gc_version(
        &self,
        req: &SyncGroupGcVersionRequest,
    ) -> SyncGroupGcVersionResponse {
        let mut proposed = 0;
        let mut skipped = 0;
        for version in &req.versions {
            let Some(replica) = self.replica_route_table.find(version.group_id) else {
                skipped += 1;
                continue;
            };
            match replica.advance_gc_version(version.gc_version).await {
                Ok(true) => proposed += 1,
                Ok(false) => skipped += 1,
                Err(err) => {
                    skipped += 1;
                    warn!(
                        "group {} replica {} sync gc version {}: {err}",
                        replica.replica_info().group_id,
                        replica.replica_info().replica_id,
                        version.gc_version
                    );
                }
            }
        }
        SyncGroupGcVersionResponse { proposed, skipped }
    }

    /// Forward scan request to dest group.
    ///
    /// Unlike other requests, scan request needs to scan both source and target
    /// group, then merge the two response into one.
    async fn forward_scan_request(
        &self,
        replica: Arc<Replica>,
        forward_ctx: ForwardCtx,
        scan_request: &ShardScanRequest,
    ) -> Result<ShardScanResponse> {
        use crate::replica::merge_scan_response;

        let mut req = scan_request.clone();
        req.allow_scan_moving_shard = true;
        // Use an explicit range so that a fully deleted page can resume within a
        // prefix.
        if let Some(prefix) = req.prefix.take() {
            let prefix_end = lexical_next_boundary(&prefix);
            req.start_key = Some(prefix);
            req.exclude_start_key = false;
            req.exclude_end_key = false;
            if !prefix_end.is_empty() && req.end_key.as_ref().is_none_or(|end| &prefix_end <= end) {
                req.end_key = Some(prefix_end);
                req.exclude_end_key = true;
            }
        }
        loop {
            let source_replica = replica.clone();
            let source_req = req.clone();
            let execute_handle = sekas_runtime::spawn(
                async move {
                    let mut exec_ctx = ExecCtx::with_epoch(source_replica.epoch());
                    exec_ctx.scan_with_tombstones = true;
                    let response =
                        source_replica.execute(&mut exec_ctx, &Request::Scan(source_req)).await?;
                    Ok::<_, Error>((response, exec_ctx.scan_through_key))
                }
                .in_trace(span_name::NODE_FORWARD_SCAN_SOURCE),
            );
            let (target_resp, target_through) =
                self.move_shard_ctrl.forward_scan(forward_ctx.clone(), req.clone()).await?;
            let (source_resp, source_through) = execute_handle.await??;
            let Response::Scan(source_resp) = source_resp else {
                return Err(Error::InvalidData("ShardScanResponse is required".into()));
            };
            let (response, scanned_through) = {
                let _span = local_span(span_name::NODE_FORWARD_SCAN_MERGE);
                merge_scan_response(
                    scan_request,
                    target_resp,
                    source_resp,
                    target_through.as_deref(),
                    source_through.as_deref(),
                )?
            };
            if !response.data.is_empty() || !response.has_more {
                return Ok(response);
            }
            req.start_key = Some(scanned_through.ok_or_else(|| {
                Error::InvalidData("an empty moving shard page must have a continuation key".into())
            })?);
            req.exclude_start_key = true;
        }
    }

    #[inline]
    async fn serving_group_id_list(&self) -> Vec<u64> {
        let node_state = self.node_state.lock().await;
        node_state.serving_groups.iter().cloned().collect()
    }
}

fn merge_partial_forward_response(
    response: &mut Response,
    indexes: Vec<usize>,
    forward_response: Response,
) -> Result<()> {
    match (response, forward_response) {
        (Response::WriteIntent(response), Response::WriteIntent(forward_response)) => {
            if indexes.len() != forward_response.writes.len() {
                return Err(Error::InvalidData("invalid WriteIntent forward response".into()));
            }
            for (index, result) in indexes.into_iter().zip(forward_response.writes) {
                response.writes[index] = result;
            }
        }
        (Response::CommitIntent(response), Response::CommitIntent(forward_response)) => {
            if indexes.len() != forward_response.shard_keys.len() {
                return Err(Error::InvalidData("invalid CommitIntent forward response".into()));
            }
            for (index, result) in indexes.into_iter().zip(forward_response.shard_keys) {
                response.shard_keys[index] = result;
            }
        }
        (Response::ClearIntent(response), Response::ClearIntent(forward_response)) => {
            if indexes.len() != forward_response.shard_keys.len() {
                return Err(Error::InvalidData("invalid ClearIntent forward response".into()));
            }
            for (index, result) in indexes.into_iter().zip(forward_response.shard_keys) {
                response.shard_keys[index] = result;
            }
        }
        (Response::QueryIntent(response), Response::QueryIntent(forward_response)) => {
            if indexes.len() != forward_response.shard_keys.len() {
                return Err(Error::InvalidData("invalid QueryIntent forward response".into()));
            }
            for (index, result) in indexes.into_iter().zip(forward_response.shard_keys) {
                response.shard_keys[index] = result;
            }
        }
        (_, other) => {
            return Err(Error::InvalidData(format!(
                "unexpected partial forward response {other:?}"
            )));
        }
    }
    Ok(())
}

fn fill_partial_forward_error(
    response: &mut Response,
    indexes: Vec<usize>,
    error: sekas_api::server::v1::Error,
) -> Result<()> {
    match response {
        Response::WriteIntent(response) => {
            for index in indexes {
                response.writes[index] = WriteResult::err(error.clone());
            }
        }
        Response::CommitIntent(response) => {
            for index in indexes {
                response.shard_keys[index] = IntentResult::err(error.clone());
            }
        }
        Response::ClearIntent(response) => {
            for index in indexes {
                response.shard_keys[index] = IntentResult::err(error.clone());
            }
        }
        Response::QueryIntent(response) => {
            for index in indexes {
                response.shard_keys[index] = QueryIntentResult::err(error.clone());
            }
        }
        other => {
            return Err(Error::InvalidData(format!(
                "unexpected partial forward base response {other:?}"
            )));
        }
    }
    Ok(())
}

fn root_routing_changed(previous: &RootDesc, current: &RootDesc) -> bool {
    let previous_nodes = &previous.root_nodes;
    let current_nodes = &current.root_nodes;
    previous.epoch != current.epoch
        || previous_nodes.first().map(|node| node.id) != current_nodes.first().map(|node| node.id)
        || previous_nodes.len() != current_nodes.len()
        || current_nodes.iter().any(|node| {
            !previous_nodes.iter().any(|old| old.id == node.id && old.addr == node.addr)
        })
}

impl NodeState {
    #[inline]
    fn is_bootstrapped(&self) -> bool {
        self.ident.is_some()
    }
}

#[allow(clippy::too_many_arguments)]
fn recover_column_families(
    db: &crate::engine::RawDb,
    replicas: &[(u64, u64, ReplicaLocalState)],
) -> Result<()> {
    let mut active_cfs = HashSet::new();
    for &(group, replica, state) in replicas {
        let name = db.active_cf(replica)?;
        if state == ReplicaLocalState::Tombstone {
            if name.is_some() {
                db.clear_active_cf(replica)?;
            }
        } else if let Some(name) = name {
            active_cfs.insert(name);
        } else if state != ReplicaLocalState::Terminated {
            return Err(Error::InvalidData(format!(
                "group {group} replica {replica} has no column family mapping"
            )));
        }
    }
    for name in db.list_cfs()? {
        if GroupEngine::is_group_cf(&name) && !active_cfs.contains(&name) {
            db.drop_cf(&name)?;
        }
    }

    Ok(())
}

async fn start_raft_group(
    cfg: &NodeConfig,
    raft_mgr: &RaftManager,
    info: Arc<ReplicaInfo>,
    lease_state: Arc<std::sync::Mutex<LeaseState>>,
    channel: Arc<StateChannel>,
    group_engine: GroupEngine,
    task_group: &TaskGroup,
    watch_hub: WatchHub,
) -> Result<RaftGroup> {
    let group_id = info.group_id;
    let state_observer = Box::new(LeaseStateObserver::new(
        info.clone(),
        lease_state.clone(),
        channel,
        group_engine.clone(),
    ));

    let fsm = GroupStateMachine::new(
        cfg.replica.clone(),
        info.clone(),
        group_engine.clone(),
        state_observer.clone(),
        watch_hub,
    );
    raft_mgr
        .start_raft_group(group_id, info.replica_id, info.node_id, fsm, state_observer, task_group)
        .await
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use sekas_api::server::v1::report_request::GroupUpdates;
    use sekas_rock::fn_name;
    use sekas_schema::system::txn::TXN_MAX_VERSION;

    use super::*;
    use crate::RaftConfig;
    use crate::constants::INITIAL_EPOCH;
    use crate::testutil::TempDir;

    const TABLE_ID: u64 = 1;
    const NODE_ID: u64 = 2;
    const GROUP_ID: u64 = 3;
    const SHARD_ID: u64 = 4;
    const REPLICA_ID: u64 = 5;

    async fn create_node<P: AsRef<Path>>(root_dir: P) -> Node {
        let root_dir = root_dir.as_ref().to_owned();
        let config = Config {
            root_dir,
            raft: RaftConfig { tick_interval_ms: 10, ..Default::default() },
            ..Default::default()
        };

        let engines = Engines::open(&config.root_dir, &config.db).unwrap();
        let transport_manager = TransportManager::new(vec![], engines.state()).await;
        Node::new(config, engines, transport_manager).await.unwrap()
    }

    async fn bootstrap_node<P: AsRef<Path>>(root_dir: P) -> Node {
        let node = create_node(root_dir).await;
        let node_ident = NodeIdent { cluster_id: vec![], node_id: NODE_ID };
        node.bootstrap(&node_ident).await.unwrap();
        node
    }

    async fn create_first_replica(node: &Node) -> Arc<Replica> {
        let group_desc = group_descriptor();
        node.create_replica(REPLICA_ID, group_desc).await.unwrap();
        node.replica_table().find(GROUP_ID).unwrap()
    }

    async fn create_first_replica_with_desc(
        node: &Node,
        group_desc: GroupTopology,
    ) -> Arc<Replica> {
        node.create_replica(REPLICA_ID, group_desc).await.unwrap();
        node.replica_table().find(GROUP_ID).unwrap()
    }

    async fn get_replica_state(node: Node, replica_id: u64) -> Option<ReplicaLocalState> {
        node.state_engine()
            .replica_states()
            .await
            .unwrap()
            .into_iter()
            .filter(|(_, id, _)| *id == replica_id)
            .map(|(_, _, state)| state)
            .next()
    }

    fn group_descriptor() -> GroupTopology {
        GroupTopology {
            id: GROUP_ID,
            epoch: INITIAL_EPOCH,
            shards: vec![ShardDesc::whole(SHARD_ID, TABLE_ID)],
            replicas: vec![ReplicaDesc {
                id: REPLICA_ID,
                node_id: NODE_ID,
                role: ReplicaRole::Voter.into(),
            }],
            ..Default::default()
        }
    }

    #[sekas_macro::test]
    async fn create_replica_set_initial_state() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = create_node(dir.path()).await;

        let group_desc = group_descriptor();
        node.create_replica(REPLICA_ID, group_desc).await.unwrap();

        assert!(matches!(
            get_replica_state(node, REPLICA_ID).await,
            Some(ReplicaLocalState::Initial),
        ));
    }

    #[sekas_macro::test]
    async fn create_then_bootstrap_replica() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let (active, orphan) = {
            // Create new replica.
            let node = create_node(dir.path()).await;

            let group_desc = group_descriptor();
            node.create_replica(REPLICA_ID, group_desc).await.unwrap();
            let active = node.engines.db().active_cf(REPLICA_ID).unwrap().unwrap();
            let orphan =
                GroupEngine::create(&node.cfg.engine, node.engines.db(), GROUP_ID, REPLICA_ID)
                    .unwrap()
                    .column_family();
            (active, orphan)
        };

        {
            // Bootstrap replica after restart node.
            let node = create_node(dir.path()).await;
            let ident = NodeIdent { cluster_id: vec![], node_id: NODE_ID };
            node.bootstrap(&ident).await.unwrap();
            assert!(node.replica_table().find(GROUP_ID).is_some());
            assert!(node.engines.db().cf_handle(&active).is_some());
            assert!(node.engines.db().cf_handle(&orphan).is_none());
        }
    }

    #[sekas_macro::test]
    async fn cluster_init_retry_reuses_persisted_replica() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let group = sekas_schema::system::root_group();
        let root_replica = group.replicas[0].id;
        let root_group = group.id;
        let name = {
            let node = create_node(dir.path()).await;
            node.create_replica(root_replica, group).await.unwrap();
            assert!(node.state_engine.read_ident().await.unwrap().is_none());
            assert!(node.replica_table().find(root_group).is_none());
            node.engines.db().active_cf(root_replica).unwrap().unwrap()
        };

        let node = create_node(dir.path()).await;
        assert!(!node.check_replica_existence(root_group, root_replica).await.unwrap());
        let ident = crate::bootstrap::bootstrap_cluster(&node, "127.0.0.1:20001").await.unwrap();
        assert_eq!(node.engines.db().active_cf(root_replica).unwrap().unwrap(), name);
        assert_eq!(
            node.engines
                .db()
                .list_cfs()
                .unwrap()
                .iter()
                .filter(|cf| cf.starts_with(&format!("{root_group}-{root_replica}-")))
                .count(),
            1
        );
        node.bootstrap(&ident).await.unwrap();
        assert!(node.replica_table().find(root_group).is_some());
    }

    #[sekas_macro::test]
    async fn remove_replica() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = create_node(dir.path()).await;

        let group = group_descriptor();
        node.create_replica(REPLICA_ID, group.clone()).await.unwrap();
        let ident = NodeIdent { cluster_id: vec![], node_id: NODE_ID };
        node.bootstrap(&ident).await.unwrap();

        sekas_runtime::time::sleep(Duration::from_millis(10)).await;

        node.remove_replica(REPLICA_ID, &group).await.unwrap();
    }

    /// After removing a replica, rejoin a new replica of the same group.
    #[sekas_macro::test]
    async fn remove_and_add_new_replicas() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = create_node(dir.path()).await;

        let group = GroupTopology { id: GROUP_ID, epoch: INITIAL_EPOCH, ..Default::default() };
        node.create_replica(REPLICA_ID, group.clone()).await.unwrap();
        let ident = NodeIdent { cluster_id: vec![], node_id: NODE_ID };
        node.bootstrap(&ident).await.unwrap();

        sekas_runtime::time::sleep(Duration::from_millis(10)).await;

        node.remove_replica(REPLICA_ID, &group).await.unwrap();

        sekas_runtime::time::sleep(Duration::from_millis(10)).await;

        let new_replica_id = REPLICA_ID + 1;
        node.create_replica(new_replica_id, group.clone()).await.unwrap();
    }

    #[sekas_macro::test]
    async fn reject_add_two_replica_on_same_location() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = create_node(dir.path()).await;

        let group = GroupTopology { id: GROUP_ID, epoch: INITIAL_EPOCH, ..Default::default() };
        node.create_replica(REPLICA_ID, group.clone()).await.unwrap();
        let ident = NodeIdent { cluster_id: vec![], node_id: NODE_ID };
        node.bootstrap(&ident).await.unwrap();

        let new_replica_id = REPLICA_ID + 1;
        let result = node.create_replica(new_replica_id, group.clone()).await;
        assert!(matches!(result, Err(Error::AlreadyExists(msg)) if msg.contains("group")));
    }

    #[sekas_macro::test]
    async fn report_replica_state_after_creating_replica() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = create_node(dir.path()).await;

        let group = GroupTopology { id: GROUP_ID, epoch: INITIAL_EPOCH, ..Default::default() };
        node.create_replica(REPLICA_ID, group.clone()).await.unwrap();

        let (sender, mut receiver) = mpsc::unbounded();
        let replica_desc = ReplicaDesc { id: REPLICA_ID, ..Default::default() };
        let state_channel = Arc::new(StateChannel::without_handle(sender));
        node.serve_replica(GROUP_ID, replica_desc, ReplicaLocalState::Initial, state_channel)
            .await
            .unwrap();

        use futures::stream::StreamExt;

        let result = receiver.next().await.map(|update| update.into_report());
        assert!(
            matches!(result, Some(GroupUpdates{ replica_state: Some(v), .. }) if v.replica_id == REPLICA_ID)
        );
    }

    fn build_put_request(key: &[u8], value: &[u8]) -> Request {
        Request::Write(ShardWriteRequest {
            shard_id: SHARD_ID,
            puts: vec![PutRequest {
                put_type: PutType::None.into(),
                key: key.to_vec(),
                value: value.to_vec(),
                take_prev_value: true,
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    fn build_delete_request(key: &[u8]) -> Request {
        Request::Write(ShardWriteRequest {
            shard_id: SHARD_ID,
            deletes: vec![DeleteRequest {
                key: key.to_vec(),
                take_prev_value: true,
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    fn build_read_request(key: &[u8], version: u64) -> Request {
        Request::Get(ShardGetRequest {
            shard_id: SHARD_ID,
            start_version: version,
            user_key: key.to_vec(),
        })
    }

    async fn execute_on_leader(replica: &Replica, request: Request) -> Response {
        execute_on_leader_with_result(replica, request).await.unwrap()
    }

    async fn execute_on_leader_with_result(
        replica: &Replica,
        request: Request,
    ) -> Result<Response> {
        assert!(replica.on_leader(fn_name!(), false).await.unwrap().is_some());
        let mut exec_ctx = ExecCtx::with_epoch(replica.epoch());
        replica.execute(&mut exec_ctx, &request).await
    }

    #[sekas_macro::test]
    async fn root_shard_admission_preserves_catalog_and_allows_legacy_move_out() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = bootstrap_node(dir.path()).await;
        let mut root_group = sekas_schema::system::root_group();
        root_group.replicas[0].node_id = NODE_ID;
        let root_replica = root_group.replicas[0].id;
        let foreign =
            ShardDesc::whole(sekas_schema::FIRST_USER_SHARD_ID, sekas_schema::FIRST_USER_TABLE_ID);
        let mut invalid = root_group.clone();
        invalid.shards.push(foreign.clone());
        assert!(matches!(
            node.create_replica(root_replica, invalid).await,
            Err(Error::InvalidArgument(_))
        ));

        let catalog = root_group.shards[0].clone();
        node.create_replica(root_replica, root_group.clone()).await.unwrap();
        let root = node.replica_table().find(root_group.id).unwrap();
        for request in [
            Request::CreateShard(CreateShardRequest { shard: Some(foreign.clone()) }),
            Request::AcceptShard(AcceptShardRequest {
                src_group_id: GROUP_ID,
                src_group_epoch: INITIAL_EPOCH,
                shard_desc: Some(foreign.clone()),
            }),
            Request::DeleteShard(DeleteShardRequest { shard_id: catalog.id }),
            Request::SplitShard(SplitShardRequest {
                old_shard_id: catalog.id,
                new_shard_id: foreign.id,
                split_key: Some(vec![1]),
            }),
            Request::MergeShard(MergeShardRequest {
                left_shard_id: catalog.id,
                right_shard_id: root_group.shards[1].id,
            }),
        ] {
            assert!(matches!(
                execute_on_leader_with_result(&root, request).await,
                Err(Error::InvalidArgument(message)) if message.contains("Root Group")
            ));
        }
        assert_eq!(root.topology().shards, root_group.shards);

        let data = create_first_replica(&node).await;
        assert!(matches!(
            execute_on_leader_with_result(
                &data,
                Request::AcceptShard(AcceptShardRequest {
                    src_group_id: root_group.id,
                    src_group_epoch: root.epoch(),
                    shard_desc: Some(catalog),
                }),
            )
            .await,
            Err(Error::InvalidArgument(message)) if message.contains("Root Group")
        ));

        // Reproduce a shard already committed by an older binary.
        let term = root.on_leader(fn_name!(), true).await.unwrap().unwrap();
        root.raft_node()
            .propose(
                EvalResult { op: Some(SyncOp::add_shard(foreign.clone())), ..Default::default() },
                term,
            )
            .unwrap()
            .wait_result()
            .await
            .unwrap();
        assert!(matches!(
            execute_on_leader_with_result(
                &root,
                Request::SplitShard(SplitShardRequest {
                    old_shard_id: foreign.id,
                    new_shard_id: foreign.id + 1,
                    split_key: Some(vec![1]),
                }),
            )
            .await,
            Err(Error::InvalidArgument(message)) if message.contains("Root Group")
        ));
        let accept = AcceptShardRequest {
            src_group_id: root_group.id,
            src_group_epoch: root.epoch(),
            shard_desc: Some(foreign),
        };
        let movement = accept.move_shard_desc(GROUP_ID, data.epoch());
        execute_on_leader(&data, Request::AcceptShard(accept)).await;
        node.move_shard(MoveShardEvent::Setup, movement).await.unwrap();
    }

    #[sekas_macro::test]
    async fn forwarded_shard_history_preserves_pull_checkpoint() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = bootstrap_node(dir.path()).await;
        let mut destination = group_descriptor();
        let shard = destination.shards.pop().unwrap();
        let replica = create_first_replica_with_desc(&node, destination).await;
        let accept = AcceptShardRequest {
            src_group_id: GROUP_ID + 1,
            src_group_epoch: INITIAL_EPOCH,
            shard_desc: Some(shard),
        };
        execute_on_leader(&replica, Request::AcceptShard(accept)).await;
        let movement = replica.move_shard_state().unwrap().move_shard.unwrap();
        replica.enter_pulling_step(&movement).await.unwrap();

        let value = Value::with_value(b"history".to_vec(), 1);
        let pulled = ValueSet { user_key: b"a".to_vec(), values: vec![value.clone()] };
        replica.ingest_shard_chunk(&movement, vec![pulled]).await.unwrap();

        let forwarded = ValueSet { user_key: b"z".to_vec(), values: vec![value.clone()] };
        node.forward(ForwardRequest {
            group_id: GROUP_ID,
            shard_id: SHARD_ID,
            forward_data: vec![forwarded],
            dest_group_epoch: movement.dest_group_epoch,
            request: Some(GroupRequestUnion { request: Some(build_read_request(b"z", 1)) }),
            scan_with_tombstones: false,
        })
        .await
        .unwrap();

        let engine = replica.group_engine();
        assert_eq!(engine.get(SHARD_ID, b"z").await.unwrap(), Some(value));
        assert_eq!(engine.move_shard_state().unwrap().last_moved_key.as_deref(), Some(&b"a"[..]));
    }

    #[sekas_macro::test]
    async fn shard_migration_does_not_restore_cleared_intent() {
        use prost::Message;
        use sekas_schema::system::txn::TXN_INTENT_VERSION;

        let dir = TempDir::new(fn_name!()).unwrap();
        let node = bootstrap_node(dir.path()).await;
        let mut destination = group_descriptor();
        let shard = destination.shards.pop().unwrap();
        let replica = create_first_replica_with_desc(&node, destination).await;
        execute_on_leader(
            &replica,
            Request::AcceptShard(AcceptShardRequest {
                src_group_id: GROUP_ID + 1,
                src_group_epoch: INITIAL_EPOCH,
                shard_desc: Some(shard),
            }),
        )
        .await;
        let movement = replica.move_shard_state().unwrap().move_shard.unwrap();
        replica.enter_pulling_step(&movement).await.unwrap();

        let start_version = 42;
        let key = b"a";
        let intent = TxnIntent::with_put(start_version, Some(b"value".to_vec()));
        let old_history = ValueSet {
            user_key: key.to_vec(),
            values: vec![Value::with_value(intent.encode_to_vec(), TXN_INTENT_VERSION)],
        };
        let next_key = ValueSet { user_key: b"b".to_vec(), values: old_history.values.clone() };
        let forward = |dest_group_epoch, history, request| ForwardRequest {
            group_id: GROUP_ID,
            shard_id: SHARD_ID,
            dest_group_epoch,
            forward_data: vec![history],
            request: Some(GroupRequestUnion { request: Some(request) }),
            scan_with_tombstones: false,
        };
        let epoch = movement.dest_group_epoch;
        let query = || {
            Request::QueryIntent(QueryIntentRequest {
                start_version,
                shard_keys: vec![ShardKey { shard_id: SHARD_ID, user_key: key.to_vec() }],
            })
        };

        let engine = replica.group_engine();
        let stale = forward(epoch + 1, old_history.clone(), query());
        assert!(matches!(node.forward(stale).await, Err(Error::ShardRouteChanged(SHARD_ID))));
        assert!(engine.get(SHARD_ID, key).await.unwrap().is_none());

        node.forward(forward(epoch, old_history.clone(), build_abort_request(start_version, key)))
            .await
            .unwrap();
        assert!(engine.get(SHARD_ID, key).await.unwrap().is_none());
        assert!(engine.is_migrated_key(epoch, key).unwrap());

        node.forward(forward(epoch, old_history.clone(), query())).await.unwrap();
        assert!(engine.get(SHARD_ID, key).await.unwrap().is_none());

        let chunk = vec![old_history.clone(), next_key.clone()];
        replica.ingest_shard_chunk(&movement, chunk).await.unwrap();
        assert!(engine.get(SHARD_ID, key).await.unwrap().is_none());
        assert_eq!(engine.get_all_versions(SHARD_ID, b"b").unwrap(), next_key);

        // Pull advances the cursor without writing a per-key marker.
        node.forward(forward(epoch, next_key.clone(), build_abort_request(start_version, b"b")))
            .await
            .unwrap();
        assert!(!engine.is_migrated_key(epoch, b"b").unwrap());
        replica.ingest_shard_chunk(&movement, vec![next_key]).await.unwrap();
        assert!(engine.get(SHARD_ID, b"b").await.unwrap().is_none());

        replica.commit_shard_moving(&movement).await.unwrap();
        assert!(!engine.is_migrated_key(epoch, key).unwrap());
        node.forward(forward(epoch, old_history, query())).await.unwrap();
        assert!(engine.get(SHARD_ID, key).await.unwrap().is_none());
    }

    async fn execute_read_request(replica: &Replica, key: &[u8]) -> Option<Value> {
        execute_read_request_with_version(replica, key, TXN_MAX_VERSION).await
    }

    async fn execute_read_request_with_version(
        replica: &Replica,
        key: &[u8],
        version: u64,
    ) -> Option<Value> {
        let read_req = build_read_request(key, version);
        let response = execute_on_leader(replica, read_req).await;
        assert!(matches!(response, Response::Get(_)));
        let Response::Get(response) = response else { unreachable!() };
        response.value
    }

    // execute put request and return prev values.
    async fn execute_put_request(replica: &Replica, key: &[u8], value: &[u8]) -> Option<Value> {
        let write_req = build_put_request(key, value);
        let response = execute_on_leader(replica, write_req).await;
        assert!(matches!(response, Response::Write(_)));
        let Response::Write(response) = response else { unreachable!() };
        assert_eq!(response.puts.len(), 1);
        response.puts.into_iter().next().unwrap().into_result().unwrap().prev_value
    }

    // execute delete request and return prev values.
    async fn execute_delete_request(replica: &Replica, key: &[u8]) -> Option<Value> {
        let write_req = build_delete_request(key);
        let response = execute_on_leader(replica, write_req).await;
        assert!(matches!(response, Response::Write(_)));
        let Response::Write(response) = response else { unreachable!() };
        assert_eq!(response.deletes.len(), 1);
        response.deletes.into_iter().next().unwrap().into_result().unwrap().prev_value
    }

    #[sekas_macro::test]
    async fn create_replica_after_node_bootstraped() {
        // If node is bootstraped, create replica will start in auto.
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = bootstrap_node(dir.path()).await;
        let replica = create_first_replica(&node).await;
        let term = replica.on_leader(fn_name!(), false).await.unwrap();
        assert!(term.is_some());
    }

    #[sekas_macro::test]
    async fn replica_read_and_write() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = bootstrap_node(dir.path()).await;
        let replica = create_first_replica(&node).await;

        // Key not found
        let value = execute_read_request(&replica, b"123").await;
        assert!(value.is_none());

        execute_put_request(&replica, b"123", b"456").await;

        // read again.
        let value = execute_read_request(&replica, b"123").await;
        assert!(matches!(value, Some(v) if v.content.as_ref().unwrap() == b"456"));
    }

    #[sekas_macro::test]
    async fn replica_put_with_prev_value_and_read_tombstone() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = bootstrap_node(dir.path()).await;
        let replica = create_first_replica(&node).await;

        let prev_value = execute_put_request(&replica, b"123", b"456").await;
        assert!(prev_value.is_none());

        let prev_value = execute_delete_request(&replica, b"123").await;
        assert!(matches!(prev_value, Some(v) if v.content.as_ref().unwrap() == b"456"));

        // Read a tombstone.
        let value = execute_read_request(&replica, b"123").await;
        assert!(matches!(&value, Some(v) if v.content.is_none()), "value: {value:?}");
    }

    #[sekas_macro::test]
    async fn create_after_removing_replica_with_same_group() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = bootstrap_node(dir.path()).await;
        let group_desc = GroupTopology { id: GROUP_ID, epoch: INITIAL_EPOCH, ..Default::default() };
        let removed_replica_id = REPLICA_ID + 1;
        info!("create replica {removed_replica_id} and remove it immediately");
        node.create_replica(removed_replica_id, group_desc.clone()).await.unwrap();
        node.remove_replica(removed_replica_id, &group_desc).await.unwrap();

        info!("create first replica {REPLICA_ID}");
        let replica = create_first_replica(&node).await;
        execute_put_request(&replica, b"123", b"456").await;
    }

    #[sekas_macro::test]
    async fn bootstrap_and_create_after_removing_replica_with_same_group() {
        let dir = TempDir::new(fn_name!()).unwrap();
        {
            let node = bootstrap_node(dir.path()).await;
            let replica_id = REPLICA_ID + 1;
            let group_desc =
                GroupTopology { id: GROUP_ID, epoch: INITIAL_EPOCH, ..Default::default() };
            node.create_replica(replica_id, group_desc).await.unwrap();

            // Mark it as terminated.
            node.state_engine
                .save_replica_state(GROUP_ID, replica_id, ReplicaLocalState::Terminated)
                .unwrap();
        }

        {
            // Mock reboot.
            let node = bootstrap_node(dir.path()).await;
            let replica = create_first_replica(&node).await;
            execute_put_request(&replica, b"123", b"456").await;
        }
    }

    fn build_prepare_request(start_version: u64, key: &[u8], value: &[u8]) -> Request {
        Request::WriteIntent(WriteIntentRequest {
            start_version,
            writes: vec![ShardWriteRequest {
                shard_id: SHARD_ID,
                puts: vec![PutRequest {
                    put_type: PutType::None.into(),
                    key: key.to_vec(),
                    value: value.to_vec(),
                    take_prev_value: true,
                    ..Default::default()
                }],
                deletes: Vec::new(),
            }],
            check_write_conflict: false,
            async_commit: false,
            deadline_ms: 0,
        })
    }

    // execute prepare request and return prev values.
    async fn execute_prepare_request(
        replica: &Replica,
        start_version: u64,
        key: &[u8],
        value: &[u8],
    ) -> Option<Value> {
        let write_req = build_prepare_request(start_version, key, value);
        let response = execute_on_leader(replica, write_req).await;
        assert!(matches!(response, Response::WriteIntent(_)));
        let Response::WriteIntent(response) = response else { unreachable!() };
        assert_eq!(response.writes.len(), 1);
        let write = response.writes.into_iter().next().unwrap().into_result().unwrap();
        write.prev_value.clone()
    }

    fn build_commit_request(start_version: u64, commit_version: u64, key: &[u8]) -> Request {
        Request::CommitIntent(CommitIntentRequest {
            start_version,
            commit_version,
            shard_keys: vec![ShardKey { shard_id: SHARD_ID, user_key: key.to_vec() }],
        })
    }

    async fn execute_commit_request(
        replica: &Replica,
        start_version: u64,
        commit_version: u64,
        key: &[u8],
    ) {
        let write_req = build_commit_request(start_version, commit_version, key);
        let response = execute_on_leader(replica, write_req).await;
        assert!(matches!(response, Response::CommitIntent(_)));
    }

    fn build_abort_request(start_version: u64, key: &[u8]) -> Request {
        Request::ClearIntent(ClearIntentRequest {
            start_version,
            shard_keys: vec![ShardKey { shard_id: SHARD_ID, user_key: key.to_vec() }],
        })
    }

    async fn execute_abort_request(replica: &Replica, start_version: u64, key: &[u8]) {
        let write_req = build_abort_request(start_version, key);
        let response = execute_on_leader(replica, write_req).await;
        assert!(matches!(response, Response::ClearIntent(_)));
    }

    #[sekas_macro::test]
    async fn read_commit_value() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = bootstrap_node(dir.path()).await;
        let replica = create_first_replica(&node).await;

        // Key not found
        let value = execute_read_request(&replica, b"123").await;
        assert!(value.is_none());

        let start_version = 123;
        let commit_version = 345;
        execute_prepare_request(&replica, start_version, b"123", b"456").await;
        execute_commit_request(&replica, start_version, commit_version, b"123").await;

        // read again.
        let value = execute_read_request(&replica, b"123").await;
        assert!(
            matches!(value, Some(v) if v.content.as_ref().unwrap() == b"456" && v.version == commit_version)
        );
    }

    #[sekas_macro::test]
    async fn read_abort_value() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = bootstrap_node(dir.path()).await;
        let replica = create_first_replica(&node).await;

        // Key not found
        let value = execute_read_request(&replica, b"123").await;
        assert!(value.is_none());

        let start_version = 123;
        execute_prepare_request(&replica, start_version, b"123", b"456").await;
        execute_abort_request(&replica, start_version, b"123").await;

        // read again.
        let value = execute_read_request(&replica, b"123").await;
        assert!(value.is_none());
    }

    #[sekas_macro::test]
    async fn read_with_visible_version() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let node = bootstrap_node(dir.path()).await;
        let replica = create_first_replica(&node).await;

        let start_version = 123;
        let commit_version = 345;
        execute_prepare_request(&replica, start_version, b"123", b"456").await;
        execute_commit_request(&replica, start_version, commit_version, b"123").await;

        let value = execute_read_request_with_version(&replica, b"123", 500).await;
        assert!(
            matches!(value, Some(v) if v.content.as_ref().unwrap() == b"456" && v.version == commit_version)
        );

        let second_start_version = 600;
        let second_commit_version = 700;
        execute_prepare_request(&replica, second_start_version, b"123", b"456").await;
        execute_commit_request(&replica, second_start_version, second_commit_version, b"123").await;

        let value = execute_read_request_with_version(&replica, b"123", 650).await;
        assert!(
            matches!(value, Some(v) if v.content.as_ref().unwrap() == b"456" && v.version == commit_version)
        );

        // read again with large version.
        let value =
            execute_read_request_with_version(&replica, b"123", second_commit_version + 1).await;
        assert!(
            matches!(value, Some(v) if v.content.as_ref().unwrap() == b"456" && v.version == second_commit_version)
        );
    }

    #[sekas_macro::test]
    async fn execute_split_shard_request() {
        struct Test {
            origin_shards: Vec<ShardDesc>,
            split_shard: SplitShard,
            expect_shards: Option<Vec<ShardDesc>>,
        }

        let table_id = 1;
        let tests = vec![
            // No such left shard exists.
            Test {
                origin_shards: vec![],
                split_shard: SplitShard { old_shard_id: 0, new_shard_id: 1, split_key: vec![] },
                expect_shards: None,
            },
            // split key out of range.
            Test {
                origin_shards: vec![ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b'])],
                split_shard: SplitShard { old_shard_id: 0, new_shard_id: 1, split_key: vec![b'c'] },
                expect_shards: None,
            },
            Test {
                origin_shards: vec![ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b'])],
                split_shard: SplitShard { old_shard_id: 0, new_shard_id: 1, split_key: vec![b'b'] },
                expect_shards: None,
            },
            // Split into two shards
            Test {
                origin_shards: vec![ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'c'])],
                split_shard: SplitShard { old_shard_id: 0, new_shard_id: 1, split_key: vec![b'b'] },
                expect_shards: Some(vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b']),
                    ShardDesc::with_range(1, table_id, vec![b'b'], vec![b'c']),
                ]),
            },
            Test {
                origin_shards: vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'c']),
                    ShardDesc::with_range(2, table_id, vec![b'c'], vec![b'd']),
                ],
                split_shard: SplitShard { old_shard_id: 0, new_shard_id: 1, split_key: vec![b'b'] },
                expect_shards: Some(vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b']),
                    ShardDesc::with_range(1, table_id, vec![b'b'], vec![b'c']),
                    ShardDesc::with_range(2, table_id, vec![b'c'], vec![b'd']),
                ]),
            },
        ];
        for (i, test) in tests.into_iter().enumerate() {
            let dir = TempDir::new(fn_name!()).unwrap();
            let node = bootstrap_node(dir.path()).await;
            info!("origin shards: {:?}", test.origin_shards);
            let desc = GroupTopology { shards: test.origin_shards, ..group_descriptor() };
            info!("desc: {desc:?}");
            let replica = create_first_replica_with_desc(&node, desc.clone()).await;

            let request = Request::SplitShard(SplitShardRequest {
                old_shard_id: test.split_shard.old_shard_id,
                new_shard_id: test.split_shard.new_shard_id,
                split_key: Some(test.split_shard.split_key),
            });
            info!("before execute, descriptor: {:?}", replica.topology());
            let result = execute_on_leader_with_result(&replica, request).await;
            if let Some(expect_shards) = test.expect_shards {
                assert!(
                    matches!(result, Ok(Response::SplitShard(_))),
                    "{i} got result: {result:?}, desc: {:?}",
                    replica.topology()
                );
                let desc = replica.topology();
                for mut expect_shard in expect_shards {
                    expect_shard.group_id = desc.id;
                    let got_shard =
                        desc.shard(expect_shard.id).expect("The expect shard not exists");
                    assert_eq!(*got_shard, expect_shard);
                }
            } else {
                assert!(result.is_err());
            }
        }
    }

    #[sekas_macro::test]
    async fn execute_merge_shard_request() {
        struct Test {
            origin_shards: Vec<ShardDesc>,
            merge_shard: MergeShard,
            expect_shards: Option<Vec<ShardDesc>>,
        }

        let table_id = 1;
        let tests = vec![
            // Shard not found.
            Test {
                origin_shards: vec![ShardDesc::with_range(0, table_id, vec![], vec![])],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: None,
            },
            Test {
                origin_shards: vec![ShardDesc::with_range(1, table_id, vec![], vec![])],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: None,
            },
            // Table is not equals.
            Test {
                origin_shards: vec![
                    ShardDesc::with_range(0, table_id, vec![], vec![]),
                    ShardDesc::with_range(1, table_id + 1, vec![], vec![]),
                ],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: None,
            },
            // Range is not close to.
            Test {
                origin_shards: vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b']),
                    ShardDesc::with_range(1, table_id, vec![b'c'], vec![b'd']),
                ],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: None,
            },
            // Merge two shards.
            Test {
                origin_shards: vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b']),
                    ShardDesc::with_range(1, table_id, vec![b'b'], vec![b'c']),
                ],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: Some(vec![ShardDesc::with_range(
                    0,
                    table_id,
                    vec![b'a'],
                    vec![b'c'],
                )]),
            },
            Test {
                origin_shards: vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'b']),
                    ShardDesc::with_range(1, table_id, vec![b'b'], vec![b'c']),
                    ShardDesc::with_range(2, table_id, vec![b'c'], vec![b'd']),
                ],
                merge_shard: MergeShard { left_shard_id: 0, right_shard_id: 1 },
                expect_shards: Some(vec![
                    ShardDesc::with_range(0, table_id, vec![b'a'], vec![b'c']),
                    ShardDesc::with_range(2, table_id, vec![b'c'], vec![b'd']),
                ]),
            },
        ];
        for test in tests {
            let dir = TempDir::new(fn_name!()).unwrap();
            let node = bootstrap_node(dir.path()).await;
            let desc = GroupTopology { shards: test.origin_shards, ..group_descriptor() };
            let replica = create_first_replica_with_desc(&node, desc.clone()).await;

            let request = Request::MergeShard(MergeShardRequest {
                left_shard_id: test.merge_shard.left_shard_id,
                right_shard_id: test.merge_shard.right_shard_id,
            });
            let result = execute_on_leader_with_result(&replica, request).await;
            if let Some(expect_shards) = test.expect_shards {
                assert!(matches!(result, Ok(Response::MergeShard(_))), "got result: {result:?}");
                let desc = replica.topology();
                for mut expect_shard in expect_shards {
                    expect_shard.group_id = desc.id;
                    let got_shard =
                        desc.shard(expect_shard.id).expect("The expect shard not exists");
                    assert_eq!(*got_shard, expect_shard);
                }
            } else {
                assert!(result.is_err());
            }
        }
    }
}
