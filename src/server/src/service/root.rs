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

use log::debug;
use sekas_api::RootResponse;
use sekas_api::server::v1::*;
use sekas_client::trace::rpc::RpcTrace;
use sekas_client::trace::span_name;
use vaelo::{Request, Response, Status};

use super::metrics::*;
use crate::{Error, Result, Server, record_latency};

impl root_server::Root for Server {
    async fn admin(&self, req: Request<AdminRequest>) -> Result<Response<AdminResponse>, Status> {
        let trace = RpcTrace::new(&req, span_name::GRPC_ROOT_ADMIN);
        trace
            .run(async move {
                record_latency!(take_admin_request_metrics());
                Ok(Response::new(root_result(self.handle_admin(req.into_inner()).await)?))
            })
            .await
    }

    async fn list_nodes(
        &self,
        _request: Request<ListNodesRequest>,
    ) -> Result<Response<ListNodesResponse>, Status> {
        record_latency!(take_list_nodes_request_metrics());
        let result = self.wrap(self.root.list_node().await).await;
        Ok(Response::new(root_result(
            result.map(|nodes| ListNodesResponse { nodes, error: None }),
        )?))
    }

    async fn locate(
        &self,
        req: Request<LocateRequest>,
    ) -> Result<Response<LocateResponse>, Status> {
        let timer = take_locate_request_metrics().start_timer();
        let req = req.into_inner();
        root_rpc_request("locate", &req);
        ROOT_SERVICE_LOCATE_QUERIES.observe(req.queries.len() as f64);
        let response = root_result(self.wrap(self.root.locate(req).await).await);
        let response = root_rpc_response("locate", response);
        drop(timer);
        response
    }

    async fn join(
        &self,
        request: Request<JoinNodeRequest>,
    ) -> Result<Response<JoinNodeResponse>, Status> {
        debug!("receive root join request over vaelo");
        record_latency!(take_join_request_metrics());
        let request = request.into_inner();
        let Some(capacity) = request.capacity else {
            return Err(Status::invalid_argument("capacity is required"));
        };
        let result = self.wrap(self.root.join(request.addr, capacity).await).await;
        Ok(Response::new(root_result(result.map(|(cluster_id, node, root)| JoinNodeResponse {
            cluster_id,
            node_id: node.id,
            root: Some(root),
            error: None,
        }))?))
    }

    async fn report(
        &self,
        request: Request<ReportRequest>,
    ) -> Result<Response<ReportResponse>, Status> {
        record_latency!(take_report_request_metrics());
        let request = request.into_inner();
        let result = self.wrap(self.root.report(request.updates).await).await;
        Ok(Response::new(root_result(result.map(|()| ReportResponse::default()))?))
    }

    async fn alloc_replica(
        &self,
        request: Request<AllocReplicaRequest>,
    ) -> Result<Response<AllocReplicaResponse>, Status> {
        record_latency!(take_alloc_replica_request_metrics());
        let req = request.into_inner();
        let replicas = self
            .wrap(self.root.alloc_replica(req.group_id, req.epoch, req.num_required).await)
            .await;
        Ok(Response::new(root_result(
            replicas.map(|replicas| AllocReplicaResponse { replicas, error: None }),
        )?))
    }

    async fn alloc_txn_id(
        &self,
        request: Request<AllocTxnIdRequest>,
    ) -> Result<Response<AllocTxnIdResponse>, Status> {
        let trace = RpcTrace::new(&request, span_name::GRPC_ROOT_ALLOC_TXN_ID);
        trace
            .run(async move {
                let _timer = take_alloc_txn_id_request_metrics().start_timer();
                let req = request.into_inner();
                root_rpc_request("alloc_txn_id", &req);

                let result = self.wrap(self.root.alloc_txn_id(req.num_required).await).await.map(
                    |base_txn_id| {
                        ROOT_SERVICE_ALLOCATED_VERSIONS.inc_by(req.num_required);
                        AllocTxnIdResponse { base_txn_id, num: req.num_required, error: None }
                    },
                );
                root_rpc_response("alloc_txn_id", root_result(result))
            })
            .await
    }
}

impl Server {
    async fn handle_admin(&self, req: AdminRequest) -> Result<AdminResponse> {
        let mut res = AdminResponse::default();
        let req = req.request.ok_or_else(|| Error::InvalidArgument("AdminRequest".into()))?;
        res.response = Some(self.wrap(self.handle_admin_request(req).await).await?);
        Ok(res)
    }

    async fn handle_admin_request(
        &self,
        req: admin_request::Request,
    ) -> Result<admin_response::Response> {
        use admin_request::Request;
        use admin_response::Response;

        let res = match req {
            Request::CreateDatabase(req) => {
                let res = self.handle_create_database(req).await?;
                Response::CreateDatabase(res)
            }
            Request::UpdateDatabase(req) => {
                let res = self.handle_update_database(req).await?;
                Response::UpdateDatabase(res)
            }
            Request::DeleteDatabase(req) => {
                let res = self.handle_delete_database(req).await?;
                Response::DeleteDatabase(res)
            }
            Request::GetDatabase(req) => {
                let res = self.handle_get_database(req).await?;
                Response::GetDatabase(res)
            }
            Request::ListDatabases(req) => {
                let res = self.handle_list_database(req).await?;
                Response::ListDatabases(res)
            }
            Request::CreateTable(req) => {
                let res = self.handle_create_table(req).await?;
                Response::CreateTable(res)
            }
            Request::UpdateTable(req) => {
                let res = self.handle_update_table(req).await?;
                Response::UpdateTable(res)
            }
            Request::DeleteTable(req) => {
                let res = self.handle_delete_table(req).await?;
                Response::DeleteTable(res)
            }
            Request::GetTable(req) => {
                let res = self.handle_get_table(req).await?;
                Response::GetTable(res)
            }
            Request::ListTables(req) => {
                let res = self.handle_list_table(req).await?;
                Response::ListTables(res)
            }
        };
        Ok(res)
    }

    async fn handle_create_database(
        &self,
        req: CreateDatabaseRequest,
    ) -> Result<CreateDatabaseResponse> {
        let desc = self.root.create_database(req.name).await?;
        Ok(CreateDatabaseResponse { database: Some(desc) })
    }

    async fn handle_update_database(
        &self,
        req: UpdateDatabaseRequest,
    ) -> Result<UpdateDatabaseResponse> {
        let database = req.database.ok_or_else(|| {
            Error::InvalidArgument("UpdateDatabaseRequest::database is required".to_owned())
        })?;
        let database = self.root.update_database(database).await?;
        Ok(UpdateDatabaseResponse { database: Some(database) })
    }

    async fn handle_delete_database(
        &self,
        req: DeleteDatabaseRequest,
    ) -> Result<DeleteDatabaseResponse> {
        self.root.delete_database(&req.name).await?;
        Ok(DeleteDatabaseResponse {})
    }

    async fn handle_get_database(&self, req: GetDatabaseRequest) -> Result<GetDatabaseResponse> {
        let database = self.root.get_database(&req.name).await?;
        Ok(GetDatabaseResponse { database })
    }

    async fn handle_list_database(
        &self,
        _req: ListDatabasesRequest,
    ) -> Result<ListDatabasesResponse> {
        let databases = self.root.list_database().await?;
        Ok(ListDatabasesResponse { databases })
    }

    async fn handle_create_table(&self, req: CreateTableRequest) -> Result<CreateTableResponse> {
        let database = req
            .database
            .ok_or_else(|| Error::InvalidArgument("CreateTableRequest::database".to_owned()))?;
        let desc = self.root.create_table(req.name, database.name).await?;
        Ok(CreateTableResponse { table: Some(desc) })
    }

    async fn handle_update_table(&self, req: UpdateTableRequest) -> Result<UpdateTableResponse> {
        let table = req.table.ok_or_else(|| {
            Error::InvalidArgument("UpdateTableRequest::table is required".to_owned())
        })?;
        let table = self.root.update_table(table).await?;
        Ok(UpdateTableResponse { table: Some(table) })
    }

    async fn handle_delete_table(&self, req: DeleteTableRequest) -> Result<DeleteTableResponse> {
        let database = req.database.ok_or_else(|| {
            Error::InvalidArgument("DeleteTableRequest::database is required".to_owned())
        })?;
        self.root.delete_table(&req.name, &database).await?;
        Ok(DeleteTableResponse {})
    }

    async fn handle_get_table(&self, req: GetTableRequest) -> Result<GetTableResponse> {
        let database = req.database.ok_or_else(|| {
            Error::InvalidArgument("GetTableRequest::database is required".to_owned())
        })?;
        let table = self.root.get_table(&req.name, &database).await?;
        Ok(GetTableResponse { table })
    }

    async fn handle_list_table(&self, req: ListTablesRequest) -> Result<ListTablesResponse> {
        let database = req.database.ok_or_else(|| {
            Error::InvalidArgument("ListTableRequest::database is required".to_owned())
        })?;
        let tables = self.root.list_table(&database).await?;
        Ok(ListTablesResponse { tables })
    }

    async fn wrap<T>(&self, result: Result<T>) -> Result<T> {
        match result {
            Err(Error::NotRootLeader(..) | Error::GroupNotFound(_)) => {
                let roots = self.node.get_root().await;
                Err(Error::NotRootLeader(roots, 0, None))
            }
            Err(Error::NotLeader(_, term, leader)) => {
                let roots = self.node.get_root().await;
                Err(Error::NotRootLeader(roots, term, leader))
            }
            Err(e @ (Error::Forward(_) | Error::ServiceIsBusy(_) | Error::GroupNotReady(_))) => {
                panic!("root should not returns {e:?}");
            }
            _ => result,
        }
    }
}

fn root_result<T: RootResponse>(result: Result<T>) -> Result<T, Status> {
    match result {
        Ok(response) => Ok(response),
        Err(error) => Ok(T::from_error(error.into_rpc_error()?)),
    }
}
