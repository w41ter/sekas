// Copyright 2024-present The Sekas Authors.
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

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use log::trace;
use prost::Message;
use sekas_api::server::v1::admin_request::Request;
use sekas_api::server::v1::admin_response::Response;
use sekas_api::server::v1::root_client::RootClient;
use sekas_api::server::v1::*;
use sekas_runtime::sync::AsyncMutex;
use vaelo::{Status, StatusCode as Code};

use crate::discovery::ServiceDiscovery;
use crate::error::{retryable_rpc_err, rpc_status};
use crate::metrics::{
    ROOT_ALLOCATE_RPC, ROOT_CLIENT_ALLOC_TXN_ID_DURATION_SECONDS,
    ROOT_CLIENT_CORE_LOCK_DURATION_SECONDS, ROOT_CLIENT_GET_CLIENT_DURATION_SECONDS,
    ROOT_CLIENT_REDIRECTS, ROOT_CLIENT_RPC_DURATION_SECONDS, ROOT_LOCATE_RPC,
};
use crate::rpc::{ConnManager, NodeClient};
use crate::trace::inject_trace_context;
use crate::trace::rpc::{receive_trace, request_trace};
use crate::{Error as ClientError, Result};

mod versions;

use self::versions::VersionBatches;

macro_rules! extract_admin_response {
    ($resp:expr, $cond:path) => {
        match $resp {
            Some($cond(resp)) => resp,
            _ => {
                return Err(ClientError::Internal(
                    format!("Invalid response, `{}` is required", stringify!($cond)).into(),
                ));
            }
        }
    };
}

#[derive(thiserror::Error, Debug)]
enum RootError {
    #[error("not root")]
    NotRoot(RootDesc, u64, Option<ReplicaDesc>),
    #[error("not available")]
    NotAvailable,
    #[error("rpc")]
    Rpc(#[from] Status),
}

struct AdminRequestBuilder;

#[derive(Debug, Clone)]
pub struct Client {
    shared: Arc<ClientShared>,
}

struct ClientShared {
    discovery: Arc<dyn ServiceDiscovery>,
    conn_manager: ConnManager,
    core: AsyncMutex<ClientCore>,
    versions: VersionBatches,

    // Only one task discovers a new Root descriptor at a time.
    refresh_descriptor_lock: AsyncMutex<()>,
}

impl std::fmt::Debug for ClientShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientShared")
            .field("conn_manager", &self.conn_manager)
            .field("core", &self.core)
            .field("refresh_descriptor_lock", &self.refresh_descriptor_lock)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
struct ClientCore {
    /// The id of node which serve leader replica.
    leader: Option<usize>,
    term: u64,
    root: Arc<RootDesc>,
}

impl Client {
    pub fn new(discovery: Arc<dyn ServiceDiscovery>, conn_manager: ConnManager) -> Self {
        Client {
            shared: Arc::new(ClientShared {
                discovery,
                conn_manager,
                core: AsyncMutex::new(ClientCore { leader: None, term: 0, root: Arc::default() }),
                versions: VersionBatches::default(),
                refresh_descriptor_lock: AsyncMutex::new(()),
            }),
        }
    }

    pub async fn report(&self, req: &ReportRequest) -> Result<ReportResponse> {
        let res = self
            .invoke(|client| {
                let req = req.clone();
                async move { client.report(inject_trace_context(req)).await.map_err(rpc_status) }
            })
            .await?;
        Ok(res.into_inner())
    }

    pub async fn admin(&self, req: AdminRequest) -> Result<AdminResponse> {
        let res = self
            .invoke(|client| {
                let req = req.clone();
                async move {
                    receive_trace(client.admin(request_trace(req)).await.map_err(rpc_status))
                }
            })
            .await?;
        Ok(res.into_inner())
    }

    pub async fn create_database(&self, name: String) -> Result<DatabaseDesc> {
        let resp = self.admin(AdminRequestBuilder::create_database(name)).await?;
        let resp = extract_admin_response!(resp.response, Response::CreateDatabase);
        resp.database
            .ok_or_else(|| ClientError::Internal("The database is not set".to_owned().into()))
    }

    pub async fn update_database(&self, database: DatabaseDesc) -> Result<DatabaseDesc> {
        let resp = self.admin(AdminRequestBuilder::update_database(database)).await?;
        let resp = extract_admin_response!(resp.response, Response::UpdateDatabase);
        resp.database
            .ok_or_else(|| ClientError::Internal("The database is not set".to_owned().into()))
    }

    pub async fn delete_database(&self, name: String) -> Result<()> {
        let resp = self.admin(AdminRequestBuilder::delete_database(name)).await?;
        extract_admin_response!(resp.response, Response::DeleteDatabase);
        Ok(())
    }

    pub async fn list_database(&self) -> Result<Vec<DatabaseDesc>> {
        let resp = self.admin(AdminRequestBuilder::list_database()).await?;
        let resp = extract_admin_response!(resp.response, Response::ListDatabases);
        Ok(resp.databases)
    }

    pub async fn get_database(&self, name: String) -> Result<Option<DatabaseDesc>> {
        let resp = self.admin(AdminRequestBuilder::get_database(name.clone())).await?;
        let resp = extract_admin_response!(resp.response, Response::GetDatabase);
        Ok(resp.database)
    }

    pub async fn create_table(&self, db_desc: DatabaseDesc, name: String) -> Result<TableDesc> {
        let resp = self.admin(AdminRequestBuilder::create_table(db_desc, name)).await?;
        let resp = extract_admin_response!(resp.response, Response::CreateTable);
        resp.table.ok_or_else(|| ClientError::Internal("The table is not set".to_owned().into()))
    }

    pub async fn update_table(&self, table: TableDesc) -> Result<TableDesc> {
        let resp = self.admin(AdminRequestBuilder::update_table(table)).await?;
        let resp = extract_admin_response!(resp.response, Response::UpdateTable);
        resp.table.ok_or_else(|| ClientError::Internal("The table is not set".to_owned().into()))
    }

    pub async fn delete_table(&self, db_desc: DatabaseDesc, name: String) -> Result<()> {
        let resp = self.admin(AdminRequestBuilder::delete_table(db_desc.clone(), name)).await?;
        extract_admin_response!(resp.response, Response::DeleteTable);
        Ok(())
    }

    pub async fn list_table(&self, db_desc: DatabaseDesc) -> Result<Vec<TableDesc>> {
        let resp = self.admin(AdminRequestBuilder::list_table(db_desc)).await?;
        let resp = extract_admin_response!(resp.response, Response::ListTables);
        Ok(resp.tables)
    }

    pub async fn get_table(
        &self,
        db_desc: DatabaseDesc,
        name: String,
    ) -> Result<Option<TableDesc>> {
        let resp = self.admin(AdminRequestBuilder::get_table(db_desc, name)).await?;
        let resp = extract_admin_response!(resp.response, Response::GetTable);
        Ok(resp.table)
    }

    pub async fn join_node(&self, req: JoinNodeRequest) -> Result<JoinNodeResponse> {
        let res = self
            .invoke(|client| {
                let req = req.clone();
                async move { client.join(inject_trace_context(req)).await.map_err(rpc_status) }
            })
            .await?;
        Ok(res.into_inner())
    }

    pub async fn alloc_txn_id(&self, num_required: u64, timeout: Option<Duration>) -> Result<u64> {
        let total_start = Instant::now();
        let client = self.clone();
        let version = self
            .shared
            .versions
            .allocate(num_required, timeout, move |count, rpc_timeout| async move {
                client.alloc_version_batch(count, rpc_timeout).await
            })
            .await?;
        ROOT_CLIENT_ALLOC_TXN_ID_DURATION_SECONDS.observe(total_start.elapsed().as_secs_f64());
        Ok(version)
    }

    async fn alloc_version_batch(
        &self,
        num_required: u64,
        timeout: Option<Duration>,
    ) -> Result<u64> {
        crate::metrics::ROOT_CLIENT_TXN_IDS_PER_RPC.observe(num_required as f64);
        let req = AllocTxnIdRequest { num_required };
        let res = self
            .invoke(|client| {
                let req = request_trace(req);
                async move {
                    let bytes = req.get_ref().encoded_len();
                    let call = client.alloc_txn_id(req);
                    receive_trace(
                        ROOT_ALLOCATE_RPC
                            .observe(bytes, async {
                                match timeout {
                                    Some(timeout) => call.timeout(timeout).await,
                                    None => call.await,
                                }
                                .map_err(rpc_status)
                            })
                            .await,
                    )
                }
            })
            .await?;
        let res = res.into_inner();
        if res.num != num_required
            || res.base_txn_id.checked_add(num_required.saturating_sub(1)).is_none()
        {
            return Err(ClientError::Internal(
                "Root returned an invalid transaction version range".into(),
            ));
        }
        Ok(res.base_txn_id)
    }

    pub async fn known_leader(&self) -> Option<NodeDesc> {
        let core = self.shared.core.lock().await;
        core.leader.map(|index| core.root.root_nodes[index].clone())
    }

    pub async fn list_nodes(&self, timeout: Duration) -> Result<Vec<NodeDesc>> {
        let response = self
            .invoke_with_timeout(Some(timeout), |client| async move {
                client
                    .list_nodes(inject_trace_context(ListNodesRequest {}))
                    .timeout(timeout)
                    .await
                    .map_err(rpc_status)
            })
            .await?;
        Ok(response.into_inner().nodes)
    }

    /// The batch budget covers Root discovery, redirects, and the RPC.
    pub(super) async fn locate(
        &self,
        request: &LocateRequest,
        deadline: Instant,
    ) -> Result<LocateResponse> {
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(ClientError::DeadlineExceeded("Root Locate deadline".into()));
        }
        let response = self
            .invoke_with_timeout(Some(timeout), |client| {
                let request = request.clone();
                async move {
                    let timeout = deadline.saturating_duration_since(Instant::now());
                    let bytes = request.encoded_len();
                    ROOT_LOCATE_RPC
                        .observe(bytes, async {
                            client
                                .locate(inject_trace_context(request))
                                .timeout(timeout)
                                .await
                                .map_err(rpc_status)
                        })
                        .await
                }
            })
            .await?;
        Ok(response.into_inner())
    }

    pub async fn alloc_replica(&self, req: AllocReplicaRequest) -> Result<AllocReplicaResponse> {
        let resp = self
            .invoke(|client| async move {
                client.alloc_replica(inject_trace_context(req)).await.map_err(rpc_status)
            })
            .await?;
        Ok(resp.into_inner())
    }

    async fn invoke_with_timeout<F, O, V>(&self, timeout: Option<Duration>, op: F) -> Result<V>
    where
        F: Fn(root_client::RootClient) -> O,
        O: Future<Output = Result<V, Status>>,
    {
        let call = self.invoke(op);
        match timeout {
            Some(timeout) => sekas_runtime::time::timeout(timeout, call)
                .await
                .map_err(|_| ClientError::DeadlineExceeded("root RPC retry budget".into()))?,
            None => call.await,
        }
    }

    async fn invoke<F, O, V>(&self, op: F) -> Result<V>
    where
        F: Fn(root_client::RootClient) -> O,
        O: Future<Output = Result<V, Status>>,
    {
        let mut interval = 1;
        let mut save_core = false;
        let core_start = Instant::now();
        let mut core = self.core().await;
        ROOT_CLIENT_CORE_LOCK_DURATION_SECONDS.observe(core_start.elapsed().as_secs_f64());

        'OUTER: loop {
            if let Some(leader) = core.leader {
                // Fast path of invoking.
                let leader_node = &core.root.root_nodes[leader];
                let get_client_start = Instant::now();
                let client = self.get_root_client(leader_node.addr.clone())?;
                ROOT_CLIENT_GET_CLIENT_DURATION_SECONDS
                    .observe(get_client_start.elapsed().as_secs_f64());
                let rpc_start = Instant::now();
                match invoke(client, &op).await {
                    Ok(res) => {
                        ROOT_CLIENT_RPC_DURATION_SECONDS.observe(rpc_start.elapsed().as_secs_f64());
                        if save_core {
                            self.apply_core(core).await;
                        }
                        return Ok(res);
                    }
                    Err(RootError::Rpc(status)) => {
                        ROOT_CLIENT_RPC_DURATION_SECONDS.observe(rpc_start.elapsed().as_secs_f64());
                        return Err(status.into());
                    }
                    Err(RootError::NotAvailable) => {
                        ROOT_CLIENT_RPC_DURATION_SECONDS.observe(rpc_start.elapsed().as_secs_f64());
                        trace!("send rpc to root {}: remote is not available", leader_node.addr);
                    }
                    Err(RootError::NotRoot(root, term, leader_opt)) => {
                        ROOT_CLIENT_RPC_DURATION_SECONDS.observe(rpc_start.elapsed().as_secs_f64());
                        if core.redirect(root, term, leader_opt) {
                            save_core = true;
                            continue 'OUTER;
                        }
                    }
                };
            }

            // Slow path of invoking.
            for i in 0..core.root.root_nodes.len() {
                if matches!(core.leader, Some(x) if x == i) {
                    continue;
                }

                let node = &core.root.root_nodes[i];
                let get_client_start = Instant::now();
                let client = self.get_root_client(node.addr.clone())?;
                ROOT_CLIENT_GET_CLIENT_DURATION_SECONDS
                    .observe(get_client_start.elapsed().as_secs_f64());
                let rpc_start = Instant::now();
                match invoke(client, &op).await {
                    Ok(res) => {
                        ROOT_CLIENT_RPC_DURATION_SECONDS.observe(rpc_start.elapsed().as_secs_f64());
                        // Save new leader of root.
                        core.leader = Some(i);
                        self.apply_core(core).await;
                        return Ok(res);
                    }
                    Err(RootError::Rpc(status)) => {
                        ROOT_CLIENT_RPC_DURATION_SECONDS.observe(rpc_start.elapsed().as_secs_f64());
                        return Err(status.into());
                    }
                    Err(RootError::NotAvailable) => {
                        ROOT_CLIENT_RPC_DURATION_SECONDS.observe(rpc_start.elapsed().as_secs_f64());
                        // Connect timeout or refused, try next address.
                    }
                    Err(RootError::NotRoot(root, term, leader_opt)) => {
                        ROOT_CLIENT_RPC_DURATION_SECONDS.observe(rpc_start.elapsed().as_secs_f64());
                        if core.redirect(root, term, leader_opt) {
                            save_core = true;
                            continue 'OUTER;
                        }
                    }
                }
            }

            // All known nodes failed. Refresh the Root descriptor through discovery.
            core = self.refresh_client_core(core).await?;

            sekas_runtime::time::sleep(Duration::from_millis(interval)).await;
            interval = std::cmp::min(interval * 2, 1000);
        }
    }

    #[inline]
    async fn core(&self) -> ClientCore {
        self.shared.core.lock().await.clone()
    }

    async fn apply_core(&self, core: ClientCore) {
        let mut core_guard = self.shared.core.lock().await;
        if core_guard.version() < core.version()
            || (core_guard.version() == core.version() && core.leader.is_some())
        {
            *core_guard = core;
        }
    }

    async fn refresh_root_descriptor(&self, local_epoch: u64) -> Result<Option<RootDesc>> {
        let nodes = self.shared.discovery.list_nodes().await;
        for node in nodes {
            let node_client = self.get_node_client(node)?;
            if let Ok(root) = node_client.get_root().await {
                if root.epoch > local_epoch {
                    return Ok(Some(root));
                }
            }
        }
        Ok(None)
    }

    async fn refresh_client_core(&self, mut core: ClientCore) -> Result<ClientCore> {
        let _refresh_guard = self.shared.refresh_descriptor_lock.lock().await;
        {
            let core_guard = self.shared.core.lock().await;
            if core_guard.version() > core.version() {
                return Ok(core_guard.clone());
            }
        }

        if let Some(root) = self.refresh_root_descriptor(core.root.epoch).await? {
            core.leader = None;
            core.root = Arc::new(root);
            self.apply_core(core.clone()).await;
        }
        Ok(core)
    }

    #[inline]
    fn get_root_client(&self, addr: String) -> Result<RootClient> {
        let root_client = self.shared.conn_manager.get_root_client(addr)?;
        Ok(root_client)
    }

    #[inline]
    fn get_node_client(&self, addr: String) -> Result<NodeClient> {
        let node_client = self.shared.conn_manager.get_node_client(addr)?;
        Ok(node_client)
    }
}

impl ClientCore {
    fn version(&self) -> (u64, u64) {
        (self.root.epoch, self.term)
    }

    fn redirect(&mut self, root: RootDesc, term: u64, leader: Option<ReplicaDesc>) -> bool {
        if root.epoch < self.root.epoch {
            return false;
        }
        let newer_descriptor = root.epoch > self.root.epoch;
        if newer_descriptor {
            self.root = Arc::new(root);
        }
        let leader = leader.filter(|_| term >= self.term).and_then(|leader| {
            self.root.root_nodes.iter().position(|node| node.id == leader.node_id)
        });
        if !newer_descriptor && (leader.is_none() || (self.leader.is_some() && term == self.term)) {
            return false;
        }
        self.leader = leader;
        self.term = self.term.max(term);
        true
    }
}

impl AdminRequestBuilder {
    pub fn create_database(name: String) -> AdminRequest {
        AdminRequest { request: Some(Request::CreateDatabase(CreateDatabaseRequest { name })) }
    }

    pub fn update_database(database: DatabaseDesc) -> AdminRequest {
        AdminRequest {
            request: Some(Request::UpdateDatabase(UpdateDatabaseRequest {
                database: Some(database),
            })),
        }
    }

    pub fn delete_database(name: String) -> AdminRequest {
        AdminRequest { request: Some(Request::DeleteDatabase(DeleteDatabaseRequest { name })) }
    }

    pub fn list_database() -> AdminRequest {
        AdminRequest { request: Some(Request::ListDatabases(ListDatabasesRequest {})) }
    }

    pub fn get_database(name: String) -> AdminRequest {
        AdminRequest { request: Some(Request::GetDatabase(GetDatabaseRequest { name })) }
    }

    pub fn create_table(database: DatabaseDesc, co_name: String) -> AdminRequest {
        AdminRequest {
            request: Some(Request::CreateTable(CreateTableRequest {
                name: co_name,
                database: Some(database),
            })),
        }
    }

    pub fn update_table(table: TableDesc) -> AdminRequest {
        AdminRequest {
            request: Some(Request::UpdateTable(UpdateTableRequest { table: Some(table) })),
        }
    }

    pub fn delete_table(database: DatabaseDesc, co_name: String) -> AdminRequest {
        AdminRequest {
            request: Some(Request::DeleteTable(DeleteTableRequest {
                name: co_name,
                database: Some(database),
            })),
        }
    }

    pub fn list_table(database: DatabaseDesc) -> AdminRequest {
        AdminRequest {
            request: Some(Request::ListTables(ListTablesRequest { database: Some(database) })),
        }
    }

    pub fn get_table(database: DatabaseDesc, co_name: String) -> AdminRequest {
        AdminRequest {
            request: Some(Request::GetTable(GetTableRequest {
                name: co_name,
                database: Some(database),
            })),
        }
    }
}

fn extract_root_descriptor(status: &Status) -> Option<(RootDesc, u64, Option<ReplicaDesc>)> {
    use error_detail_union::Value;
    if status.code() == Code::Unknown && !status.details().is_empty() {
        if let Ok(err) = Error::decode(status.details()) {
            if !err.details.is_empty() {
                // Only convert first error detail.
                let detail = &err.details[0];
                if let Some(Value::NotRoot(not_root)) =
                    detail.detail.as_ref().and_then(|u| u.value.clone())
                {
                    return Some((
                        not_root.root.unwrap_or_default(),
                        not_root.term,
                        not_root.leader,
                    ));
                }
            }
        }
    }

    None
}

async fn invoke<F, O, V>(client: root_client::RootClient, op: &F) -> Result<V, RootError>
where
    F: Fn(root_client::RootClient) -> O,
    O: Future<Output = Result<V, Status>>,
{
    trace!("invoke root RPC over vaelo");
    match op(client).await {
        Ok(res) => Ok(res),
        Err(status) => {
            trace!("root RPC over vaelo failed: {status:?}");
            match status.code() {
                Code::Ok => unreachable!(),
                Code::DeadlineExceeded => Err(RootError::NotAvailable),
                Code::Canceled if status.message().contains("Timeout expired") => {
                    Err(RootError::NotAvailable)
                }
                Code::Unavailable if retryable_rpc_err(&status) => Err(RootError::NotAvailable),
                Code::Unknown if !status.details().is_empty() => {
                    let (root, term, leader_opt) = extract_root_descriptor(&status)
                        .ok_or_else(|| <Status as Into<RootError>>::into(status))?;
                    ROOT_CLIENT_REDIRECTS.inc();
                    Err(RootError::NotRoot(root, term, leader_opt))
                }
                _ => Err(status.into()),
            }
        }
    }
}
