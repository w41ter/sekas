// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

use std::collections::HashMap;

use sekas_api::server::v1::DatabaseDesc;
use serde::Serialize;
use serde::de::DeserializeOwned;
use vaelo::http::{self, BodyExt, Method, StatusCode};

use super::model::*;
use super::service::response;
use crate::{Error, Server};

#[derive(Clone, Copy)]
pub(super) enum Operation {
    Databases,
    Tables,
    Groups,
    Nodes,
    NodeReplicas,
    NodeMaintenance,
    RestartCheck,
    SetNodeState,
    Placement,
    Jobs,
    CancelJob,
    RetryPlacement,
    LocalReplicas,
    LocalSnapshot,
    ReplicaLocation,
    KeyInspection,
    Shards,
    Replicas,
    BadReplicas,
    Balancer,
    Scheduler,
    SchedulerTasks,
    Configure,
    Configuration,
    SetConfiguration,
    CreateDatabase,
    CreateTable,
}

pub(super) const ROUTES: &[(Method, &str, Operation)] = &[
    (Method::GET, path::DATABASES, Operation::Databases),
    (Method::GET, path::TABLES, Operation::Tables),
    (Method::GET, path::GROUPS, Operation::Groups),
    (Method::GET, path::NODES, Operation::Nodes),
    (Method::GET, path::NODE_REPLICAS, Operation::NodeReplicas),
    (Method::GET, path::NODE_MAINTENANCE, Operation::NodeMaintenance),
    (Method::POST, path::NODE_MAINTENANCE, Operation::SetNodeState),
    (Method::POST, path::RESTART_CHECK, Operation::RestartCheck),
    (Method::GET, path::SHARDS, Operation::Shards),
    (Method::GET, path::REPLICAS, Operation::Replicas),
    (Method::GET, path::BAD_REPLICAS, Operation::BadReplicas),
    (Method::GET, path::BALANCER, Operation::Balancer),
    (Method::GET, path::SCHEDULER, Operation::Scheduler),
    (Method::GET, path::SCHEDULER_TASKS, Operation::SchedulerTasks),
    (Method::GET, path::JOBS, Operation::Jobs),
    (Method::POST, path::JOBS, Operation::CancelJob),
    (Method::POST, path::PLACEMENT, Operation::Placement),
    (Method::POST, path::RETRY_PLACEMENT, Operation::RetryPlacement),
    (Method::GET, path::LOCAL_REPLICAS, Operation::LocalReplicas),
    (Method::POST, path::LOCAL_SNAPSHOT, Operation::LocalSnapshot),
    (Method::GET, path::REPLICA_LOCATION, Operation::ReplicaLocation),
    (Method::POST, path::KEY_INSPECTION, Operation::KeyInspection),
    (Method::POST, path::BALANCER, Operation::Configure),
    (Method::GET, path::CONFIGURATION, Operation::Configuration),
    (Method::POST, path::CONFIGURATION, Operation::SetConfiguration),
    (Method::POST, path::DATABASES, Operation::CreateDatabase),
    (Method::POST, path::TABLES, Operation::CreateTable),
];

pub(super) struct Operations {
    server: Server,
}

impl Operations {
    pub fn new(server: Server) -> Self {
        Self { server }
    }

    pub async fn call(
        &self,
        operation: Operation,
        request: http::Request<http::Incoming>,
        params: &HashMap<String, String>,
    ) -> http::Response<String> {
        let local = match operation {
            Operation::LocalReplicas => Some(super::local::replicas(&self.server, params).await),
            Operation::LocalSnapshot => {
                return super::local::snapshot(&self.server, request.into_body())
                    .await
                    .unwrap_or_else(|error| response(error.status, error.message));
            }
            _ => None,
        };
        if let Some(local) = local {
            return local.unwrap_or_else(|error| response(error.status, error.message));
        }
        // Redirect before entering an operation so a POST may safely be resent.
        match self.server.root.ensure_leader().await {
            Ok(()) => {}
            Err(Error::NotRootLeader(..) | Error::NotLeader(..)) => {
                return self.redirect_to_root(request.uri()).await;
            }
            Err(error) => {
                let error = HttpError::from(error);
                return response(error.status, error.message);
            }
        }
        match self.root_call(operation, request.into_body(), params).await {
            Ok(response) => response,
            Err(error) => response(error.status, error.message),
        }
    }

    async fn redirect_to_root(&self, uri: &http::Uri) -> http::Response<String> {
        let addr = match self.server.root.leader_addr_for_admin().await {
            Some(addr) => Some(addr),
            None => self
                .server
                .node
                .get_root()
                .await
                .root_nodes
                .into_iter()
                .find(|node| node.id != self.server.root.current_node_id() && !node.addr.is_empty())
                .map(|node| node.addr),
        };
        if let Some(addr) = addr {
            let path = uri.path_and_query().map_or(uri.path(), |path| path.as_str());
            let location = format!("http://{addr}{path}");
            if let Ok(response) = http::Response::builder()
                .status(StatusCode::TEMPORARY_REDIRECT)
                .header("location", location)
                .body(String::new())
            {
                return response;
            }
        }
        http::Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .header("retry-after", "0")
            .body("Root leader is unavailable".into())
            .unwrap()
    }

    async fn root_call(
        &self,
        operation: Operation,
        body: http::Incoming,
        params: &HashMap<String, String>,
    ) -> Result<http::Response<String>, HttpError> {
        let root = &self.server.root;
        Ok(match operation {
            Operation::Databases => {
                let databases = root.list_database().await?;
                let stats = if include_stats(params)? {
                    root.database_stats(&databases).await?
                } else {
                    Default::default()
                };
                let entries = databases
                    .into_iter()
                    .map(|db| DatabaseInfo { id: db.id, name: db.name })
                    .collect();
                ok(&Catalog { entries, stats })
            }
            Operation::Tables => {
                let name = require(params, "database")?;
                let tables = root
                    .list_table(&DatabaseDesc { name: name.into(), ..Default::default() })
                    .await?;
                let stats = if include_stats(params)? {
                    root.table_stats(&tables).await?
                } else {
                    Default::default()
                };
                let entries = tables
                    .into_iter()
                    .map(|table| TableInfo {
                        id: table.id,
                        name: table.name,
                        properties: table.properties,
                    })
                    .collect();
                ok(&Catalog { entries, stats })
            }
            Operation::Groups => ok(&root.list_groups().await?),
            Operation::Nodes => ok(&root.list_nodes().await?),
            Operation::NodeReplicas => {
                let id = require(params, "node_id")?.parse().map_err(|_| {
                    HttpError::bad_request("node_id must be an unsigned integer".into())
                })?;
                ok(&root.node_replicas(id).await?)
            }
            Operation::RestartCheck => {
                let req: RestartCheck = parse(body).await?;
                ok(&root.check_restart(req.offline_nodes).await?)
            }
            Operation::NodeMaintenance => {
                let id = require(params, "node_id")?.parse().map_err(|_| {
                    HttpError::bad_request("node_id must be an unsigned integer".into())
                })?;
                ok(&root.node_maintenance(id, None, true).await?)
            }
            Operation::SetNodeState => {
                let SetNodeState { id, state, preview } = parse(body).await?;
                ok(&root.node_maintenance(id, Some(state), preview).await?)
            }
            Operation::Shards => ok(&root.list_shards(group_id(params)?).await?),
            Operation::LocalReplicas | Operation::LocalSnapshot => {
                unreachable!("node-local operation")
            }
            Operation::KeyInspection => {
                let request: KeyInspection = parse(body).await?;
                ok(&root.inspect_key(request).await?)
            }
            Operation::ReplicaLocation => {
                let id = require(params, "replica_id")?.parse().map_err(|_| {
                    HttpError::bad_request("replica_id must be an unsigned integer".into())
                })?;
                ok(&root.replica_location(id).await?)
            }
            Operation::Replicas => ok(&root.list_replicas(group_id(params)?).await?),
            Operation::BadReplicas => ok(&root.list_bad_replicas().await?),
            Operation::Balancer => ok(&root.list_balancer_policies().await?),
            Operation::Scheduler => ok(&root.get_scheduler_status().await?),
            Operation::SchedulerTasks => ok(&root.list_scheduler_tasks().await?),
            Operation::RetryPlacement => {
                let request: RetryPlacement = parse(body).await?;
                ok(&root.retry_placement(request).await?)
            }
            Operation::Placement => {
                let request: ManualPlacement = parse(body).await?;
                ok(&root.submit_manual_placement(request).await?)
            }
            Operation::Jobs => {
                let id =
                    params.get("id").map(|value| value.parse::<u64>()).transpose().map_err(
                        |_| HttpError::bad_request("id must be an unsigned integer".into()),
                    )?;
                ok(&root.placement_jobs(id).await?)
            }
            Operation::CancelJob => {
                #[derive(serde::Deserialize)]
                struct CancelJob {
                    id: u64,
                }
                let request: CancelJob = parse(body).await?;
                ok(&root.cancel_placement(request.id).await?)
            }
            Operation::Configuration => ok(&root.configuration().await?),
            Operation::SetConfiguration => {
                let settings: SetConfiguration = parse(body).await?;
                ok(&root.set_configuration(settings).await?)
            }
            Operation::Configure => {
                let config: BalanceConfig = parse(body).await?;
                root.update_balance_config(&config.key, &config.value).await?;
                ok(&())
            }
            Operation::CreateDatabase => {
                let req: CreateDatabase = parse(body).await?;
                let created = match root.create_database(req.name).await {
                    Ok(_) => true,
                    Err(Error::AlreadyExists(_)) if req.if_not_exists => false,
                    Err(error) => return Err(error.into()),
                };
                ok(&CreateResult { created })
            }
            Operation::CreateTable => {
                let req: CreateTable = parse(body).await?;
                let created = match root.create_table(req.name.clone(), req.database.clone()).await
                {
                    Ok(_) => true,
                    Err(error @ Error::AlreadyExists(_)) if req.if_not_exists => {
                        let db = DatabaseDesc { name: req.database, ..Default::default() };
                        if root.get_table(&req.name, &db).await?.is_none() {
                            return Err(error.into());
                        }
                        false
                    }
                    Err(error) => return Err(error.into()),
                };
                ok(&CreateResult { created })
            }
        })
    }
}

fn require<'a>(params: &'a HashMap<String, String>, name: &str) -> Result<&'a str, HttpError> {
    params
        .get(name)
        .map(String::as_str)
        .ok_or_else(|| HttpError::bad_request(format!("{name} is required")))
}

fn group_id(params: &HashMap<String, String>) -> Result<u64, HttpError> {
    require(params, "group_id")?
        .parse()
        .map_err(|_| HttpError::bad_request("group_id must be an unsigned integer".into()))
}

fn include_stats(params: &HashMap<String, String>) -> Result<bool, HttpError> {
    params.get("include_stats").map_or(Ok(true), |value| {
        value
            .parse()
            .map_err(|_| HttpError::bad_request("include_stats must be true or false".into()))
    })
}

pub(super) async fn parse<T: DeserializeOwned>(body: http::Incoming) -> Result<T, HttpError> {
    let content = body
        .collect()
        .limit(sekas_api::MAX_RPC_MESSAGE_SIZE)
        .await
        .map_err(|err| HttpError::bad_request(err.to_string()))?;
    let bytes: Vec<_> = content.chunks().flatten().copied().collect();
    serde_json::from_slice(&bytes).map_err(|err| HttpError::bad_request(err.to_string()))
}

pub(super) fn ok(value: &impl Serialize) -> http::Response<String> {
    json(StatusCode::OK, value)
}

fn json(status: StatusCode, value: &impl Serialize) -> http::Response<String> {
    match serde_json::to_string(value) {
        Ok(body) => http::Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(body)
            .unwrap(),
        Err(err) => response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

pub(super) struct HttpError {
    status: StatusCode,
    message: String,
}

impl HttpError {
    pub(super) fn bad_request(message: String) -> Self {
        Self { status: StatusCode::BAD_REQUEST, message }
    }
}

impl From<Error> for HttpError {
    fn from(error: Error) -> Self {
        let status = match &error {
            Error::InvalidArgument(_) => StatusCode::BAD_REQUEST,
            Error::DatabaseNotFound(_) | Error::GroupNotFound(_) => StatusCode::NOT_FOUND,
            Error::AlreadyExists(_) => StatusCode::CONFLICT,
            Error::DeadlineExceeded(_) => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self { status, message: error.to_string() }
    }
}
