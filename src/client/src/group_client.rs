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

use std::collections::HashMap;
use std::future::Future;
use std::time::{Duration, Instant};

use fastrace::future::FutureExt;
use fastrace::prelude::Span;
use futures::StreamExt;
use log::{debug, trace, warn};
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::*;
use sekas_schema::shard;
use vaelo::{Status, StatusCode as Code};

use crate::metrics::*;
use crate::rpc::{NodeClient, RouterGroupState, RpcTimeout};
use crate::trace::span_name;
use crate::{Error, Result, SekasClient};

#[derive(Clone, Debug, Default)]
struct InvokeOpt<'a> {
    request: Option<&'a Request>,

    /// It indicates that the value of epoch is accurate. If `EpochNotMatch` is
    /// encountered, it means that the precondition is not satisfied, and
    /// there is no need to retry.
    accurate_epoch: bool,

    /// It points out that the associated request is idempotent, and if a
    /// transport error (connection reset, broken pipe) is encountered, it
    /// can be retried safety.
    ignore_transport_error: bool,
}

#[derive(Clone, Debug, Default)]
struct InvokeContext {
    group_id: u64,
    epoch: u64,
    timeout: Option<Duration>,
}

/// GroupClient is an abstraction for submitting requests to the leader of a
/// group of replicas.
///
/// It provides leader positioning, automatic error retry (for retryable errors)
/// and requests timeout.
///
/// Of course, if it has traversed all the replicas and has not successfully
/// submitted the request, it will return `GroupNotAccessable`.
#[derive(Clone)]
pub struct GroupClient {
    group_id: u64,
    client: SekasClient,
    timeout: Option<Duration>,

    epoch: u64,
    leader_state: Option<(u64, u64)>,
    replicas: Vec<ReplicaDesc>,

    // Cache the access node id to avoid polling again.
    access_node_id: Option<u64>,
    next_access_index: usize,

    /// Node id to node client.
    node_clients: HashMap<u64, NodeClient>,
}

impl GroupClient {
    pub fn lazy(group_id: u64, client: SekasClient) -> Self {
        GroupClient {
            group_id,
            client,
            timeout: None,

            node_clients: HashMap::default(),
            epoch: 0,
            leader_state: None,
            access_node_id: None,
            replicas: Vec::default(),
            next_access_index: 0,
        }
    }

    pub fn new(group_state: RouterGroupState, client: SekasClient) -> Self {
        debug_assert!(!group_state.replicas.is_empty());
        let mut c = GroupClient::lazy(group_state.id, client);
        c.apply_group_state(group_state);
        c
    }

    pub(crate) fn routed(group: &RouterGroupState, client: SekasClient) -> Self {
        let mut client = Self::lazy(group.id, client);
        client.set_group_state(
            group.epoch,
            group.leader_state,
            group.replicas.values().copied().collect(),
        );
        client
    }

    /// Apply a timeout to next request issued via this client.
    ///
    /// NOTES: it depends the underlying request metadata (grpc-timeout header).
    pub fn set_timeout(&mut self, timeout: Duration) {
        self.timeout = Some(timeout);
    }

    /// Apply a timeout to next request issued via this client.
    ///
    /// NOTES: it depends the underlying request metadata (grpc-timeout header).
    pub fn set_timeout_opt(&mut self, timeout: Option<Duration>) {
        self.timeout = timeout;
    }

    async fn invoke<F, O, V>(&mut self, op: F) -> Result<V>
    where
        F: Fn(InvokeContext, NodeClient) -> O,
        O: Future<Output = Result<V>>,
    {
        self.invoke_with_opt(op, InvokeOpt::default()).await
    }

    async fn invoke_with_opt<F, O, V>(&mut self, op: F, opt: InvokeOpt<'_>) -> Result<V>
    where
        F: Fn(InvokeContext, NodeClient) -> O,
        O: Future<Output = Result<V>>,
    {
        let invoke_start = Instant::now();
        let deadline = self.timeout.take().map(|timeout| invoke_start + timeout);
        // Initial lazy connection
        if self.epoch == 0 {
            let state = self.client.router().locate_group(self.group_id, deadline).await?;
            self.apply_group_state(state);
        }
        self.next_access_index = 0;

        let mut index = 0;
        let group_id = self.group_id;
        while let Some((node_id, client)) = self.recommend_client() {
            let timeout =
                deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
            if timeout == Some(Duration::ZERO) {
                return Err(Error::DeadlineExceeded(format!("group {group_id} retry budget")));
            }
            trace!("group {group_id} issue rpc request with index {index} to node {node_id}");
            index += 1;
            let ctx = InvokeContext { group_id, epoch: self.epoch, timeout };
            let span = Span::enter_with_local_parent(span_name::CLIENT_GROUP_RPC_ATTEMPT)
                .with_property(|| ("group_id", group_id.to_string()))
                .with_property(|| ("node_id", node_id.to_string()));
            let call = op(ctx, client).in_span(span);
            let resp = if let Some(timeout) = timeout {
                match tokio::time::timeout(timeout, call).await {
                    Ok(result) => result,
                    Err(_) => Err(Error::DeadlineExceeded(format!(
                        "group {group_id} node {node_id} RPC future"
                    ))),
                }
            } else {
                call.await
            };
            match resp {
                Err(error) => self.apply_error(error, &opt)?,
                Ok(s) => {
                    if opt.request.is_some()
                        && let Some(replica) = self.replicas.iter().find(|r| r.node_id == node_id)
                    {
                        self.client.router().observe_leader(group_id, replica.id, 0);
                    }
                    GROUP_CLIENT_INVOKE_DURATION_SECONDS
                        .observe(invoke_start.elapsed().as_secs_f64());
                    return Ok(s);
                }
            };
            if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
                return Err(Error::DeadlineExceeded(format!("group {group_id} retry budget")));
            }
            GROUP_CLIENT_RETRY_TOTAL.inc();
        }

        trace!("group {group_id} issue rpc failed, group is not accessable");
        self.client.router().schedule_group_refresh(group_id, self.epoch);
        Err(Error::GroupNotAccessable(group_id))
    }

    fn recommend_client(&mut self) -> Option<(u64, NodeClient)> {
        let start = Instant::now();
        while let Some(node_id) = self.access_node_id.or_else(|| self.next_access_node_id()) {
            if let Some(client) = self.fetch_client(node_id) {
                self.access_node_id = Some(node_id);
                GROUP_CLIENT_RECOMMEND_CLIENT_DURATION_SECONDS
                    .observe(start.elapsed().as_secs_f64());
                return Some((node_id, client));
            }
            self.access_node_id = None;
        }
        GROUP_CLIENT_RECOMMEND_CLIENT_DURATION_SECONDS.observe(start.elapsed().as_secs_f64());
        None
    }

    fn initial_group_state(&mut self) -> Result<()> {
        debug_assert_eq!(self.epoch, 0);
        debug_assert!(self.replicas.is_empty());
        let group_state = self
            .client
            .router()
            .cached_group(self.group_id)
            .ok_or(Error::GroupNotAccessable(self.group_id))?;
        self.apply_group_state((*group_state).clone());
        Ok(())
    }

    pub fn apply_group_state(&mut self, group: RouterGroupState) {
        self.set_group_state(
            group.epoch,
            group.leader_state,
            group.replicas.into_values().collect(),
        );
    }

    fn set_group_state(
        &mut self,
        epoch: u64,
        leader: Option<(u64, u64)>,
        replicas: Vec<ReplicaDesc>,
    ) {
        let leader_node_id = leader
            .and_then(|(id, _)| replicas.iter().find(|replica| replica.id == id))
            .map(|desc| desc.node_id);

        self.leader_state = leader;
        self.epoch = epoch;
        self.replicas = replicas;
        if let Some(node_id) = leader_node_id {
            trace!(
                "group client refresh group {} state with leader node id {}",
                self.group_id, node_id
            );
            move_node_to_first_element(&mut self.replicas, node_id);
        }
    }

    /// Return the next node id, skip the leader node.
    fn next_access_node_id(&mut self) -> Option<u64> {
        // The first node is the current leader in most cases, making sure it retries
        // more than other nodes.
        if !self.replicas.is_empty() && self.next_access_index <= self.replicas.len() {
            let replica_desc = &self.replicas[self.next_access_index % self.replicas.len()];
            self.next_access_index += 1;
            Some(replica_desc.node_id)
        } else {
            None
        }
    }

    fn fetch_client(&mut self, node_id: u64) -> Option<NodeClient> {
        if let Some(client) = self.node_clients.get(&node_id) {
            return Some(client.clone());
        }

        if let Ok(addr) = self.client.router().find_node_addr(node_id) {
            match self.client.conn_mgr().get_node_client(addr.clone()) {
                Ok(client) => {
                    trace!("connect node {node_id} with addr {addr}");
                    self.node_clients.insert(node_id, client.clone());
                    return Some(client);
                }
                Err(err) => {
                    warn!("connect to node {node_id} address {addr}: {err:?}");
                }
            }
        } else {
            warn!("not found the address of node {node_id}");
        }

        None
    }

    fn apply_error(&mut self, error: Error, opt: &InvokeOpt<'_>) -> Result<()> {
        match error {
            Error::GroupNotFound(_) => {
                debug!(
                    "group {} issue rpc to {}: group not found",
                    self.group_id,
                    self.access_node_id.unwrap_or_default(),
                );
                self.access_node_id = None;
                Ok(())
            }
            Error::NotLeader(group, term, leader_desc) => {
                trace!(
                    "group {} not leader, new leader {leader_desc:?}, term {term}",
                    self.group_id
                );
                if let Some(leader) = &leader_desc {
                    self.client.router().observe_leader(group, leader.id, term);
                }
                if group == self.group_id {
                    self.apply_not_leader_status(term, leader_desc);
                } else {
                    self.access_node_id = None;
                }
                Ok(())
            }
            // A closed connection does not tell us whether the transfer was accepted.
            Error::Connect(status) if !matches!(opt.request, Some(Request::Transfer(_))) => {
                debug!(
                    "group {} issue rpc to {}: with retryable status: {}",
                    self.group_id,
                    self.access_node_id.unwrap_or_default(),
                    status,
                );
                self.access_node_id = None;
                Ok(())
            }
            Error::Transport(status)
                if opt.ignore_transport_error
                    || opt.request.map(is_read_only_request).unwrap_or_default() =>
            {
                debug!(
                    "group {} issue rpc to {}: with transport status: {}",
                    self.group_id,
                    self.access_node_id.unwrap_or_default(),
                    status,
                );
                self.access_node_id = None;
                Ok(())
            }
            Error::EpochNotMatch(group_desc) => self.apply_epoch_not_match_status(group_desc, opt),
            Error::ShardRouteChanged(shard_id) => {
                if opt.request.is_some() {
                    self.client.router().reject_shard_route(shard_id, self.group_id, self.epoch);
                }
                Err(Error::ShardRouteChanged(shard_id))
            }
            Error::DeadlineExceeded(message) => {
                warn!(
                    "group {} RPC to node {} timed out (epoch {}): {message}",
                    self.group_id,
                    self.access_node_id.unwrap_or_default(),
                    self.epoch,
                );
                Err(Error::DeadlineExceeded(message))
            }
            e => {
                if !matches!(
                    e,
                    Error::CasFailed(_, _, _)
                        | Error::InvalidArgument(_)
                        | Error::TxnConflict
                        | Error::LocalTxnNotAllowed
                ) {
                    warn!(
                        "group {} issue rpc to {}: epoch {} with unknown error {e:?}",
                        self.group_id,
                        self.access_node_id.unwrap_or_default(),
                        self.epoch,
                    );
                }
                Err(e)
            }
        }
    }

    fn apply_not_leader_status(&mut self, term: u64, leader_desc: Option<ReplicaDesc>) {
        debug!(
            "group {} issue rpc to {}: not leader, new leader {:?} term {term}, local state {:?}",
            self.group_id,
            self.access_node_id.unwrap_or_default(),
            leader_desc,
            self.leader_state,
        );
        self.access_node_id = None;
        if let Some(leader) = leader_desc {
            // Ignore staled `NotLeader` response.
            if !self.leader_state.map(|(_, local_term)| local_term >= term).unwrap_or_default() {
                self.access_node_id = Some(leader.node_id);
                self.leader_state = Some((leader.id, term));

                // It is possible that the leader is not in the replica descs (because a staled
                // group descriptor is used). In order to ensure that the leader can be retried
                // later, the leader needs to be saved to the replicas.
                move_replica_to_first_element(&mut self.replicas, leader);
            }
        }
    }

    fn apply_epoch_not_match_status(
        &mut self,
        group_desc: GroupTopology,
        opt: &InvokeOpt<'_>,
    ) -> Result<()> {
        let router = self.client.router();
        router.observe_group(&group_desc);
        // A forwarded request can report the destination's epoch. Only refresh
        // this client's routing from a descriptor for the group it addresses.
        if opt.accurate_epoch {
            return Err(Error::EpochNotMatch(group_desc));
        }
        if group_desc.id != self.group_id || group_desc.epoch <= self.epoch {
            if let Some(request) = opt.request {
                visit_shards(request, |shard| {
                    router.reject_shard_route(shard, self.group_id, self.epoch)
                });
            }
            return Err(Error::EpochNotMatch(group_desc));
        }

        debug!(
            "group {} issue rpc to {}: epoch {} not match target epoch {}",
            self.group_id,
            self.access_node_id.unwrap_or_default(),
            self.epoch,
            group_desc.epoch,
        );

        if opt.request.map(|r| !is_executable(&group_desc, r)).unwrap_or_default() {
            // The target group would not execute the specified request.
            Err(Error::EpochNotMatch(group_desc))
        } else {
            self.replicas = group_desc.replicas;
            self.epoch = group_desc.epoch;
            self.next_access_index = 1;
            move_node_to_first_element(&mut self.replicas, self.access_node_id.unwrap_or_default());
            Ok(())
        }
    }
}

impl GroupClient {
    /// Read the current leader's committed topology without pinning the epoch.
    pub async fn inspect_group(&mut self) -> Result<InspectGroupResponse> {
        self.inspect_group_with_learner(None).await
    }

    pub async fn inspect_group_with_learner(
        &mut self,
        learner_id: Option<u64>,
    ) -> Result<InspectGroupResponse> {
        match self.request(&Request::InspectGroup(InspectGroupRequest { learner_id })).await? {
            Response::InspectGroup(state) => Ok(state),
            _ => Err(Error::Internal("expected group inspection".into())),
        }
    }

    /// Route a scheduling step while keeping its original admission versions.
    pub async fn execute_scheduled(
        &mut self,
        mut request: GroupRequest,
        term: u64,
    ) -> Result<Response> {
        request.expected_term = Some(term);
        let op = |ctx: InvokeContext, client: NodeClient| {
            let request = request.clone();
            async move {
                client
                    .unary_group_request(RpcTimeout::new(ctx.timeout, request))
                    .await
                    .map_err(Error::from)
                    .and_then(Self::group_response)
            }
        };
        let opt = InvokeOpt { accurate_epoch: true, ..Default::default() };
        self.invoke_with_opt(op, opt).await
    }

    pub async fn request(&mut self, request: &Request) -> Result<Response> {
        let router = self.client.router().clone();
        let op = |ctx: InvokeContext, client: NodeClient| {
            let build_start = Instant::now();
            let req = GroupRequest {
                group_id: ctx.group_id,
                epoch: ctx.epoch,
                expected_term: None,
                request: Some(GroupRequestUnion { request: Some(request.clone()) }),
            };
            GROUP_CLIENT_RPC_BUILD_DURATION_SECONDS.observe(build_start.elapsed().as_secs_f64());
            let router = &router;
            async move {
                let response =
                    client.unary_group_request(RpcTimeout::new(ctx.timeout, req)).await?;
                match &response.routing_hint {
                    Some(group_response::RoutingHint::RefreshedTopology(topology)) => {
                        router.observe_group(topology);
                    }
                    Some(group_response::RoutingHint::StaleForwardedShard(route)) => {
                        router.reject_shard_route(route.shard_id, ctx.group_id, ctx.epoch);
                    }
                    None => {}
                }
                Self::group_response(response)
            }
        };

        let opt = InvokeOpt {
            request: Some(request),
            accurate_epoch: matches!(request, Request::Transfer(_)),
            ignore_transport_error: false,
        };
        self.invoke_with_opt(op, opt).await
    }

    /// Best-effort submission to the currently known group leader.
    ///
    /// This path deliberately does not observe the response or retry. It is
    /// intended for idempotent maintenance work whose durable state already
    /// allows later requests to repair any missed cleanup.
    pub fn detach_request(&mut self, request: &Request) -> Result<()> {
        if self.epoch == 0 {
            self.initial_group_state()?;
        }
        self.next_access_index = 0;
        let Some((_node_id, client)) = self.recommend_client() else {
            return Err(Error::GroupNotAccessable(self.group_id));
        };
        let req = GroupRequest {
            group_id: self.group_id,
            epoch: self.epoch,
            expected_term: None,
            request: Some(GroupRequestUnion { request: Some(request.clone()) }),
        };
        client.detach_unary_group_request(RpcTimeout::new(self.timeout.take(), req));
        Ok(())
    }

    pub async fn watch_key(
        &mut self,
        shard_id: u64,
        user_key: &[u8],
        version: u64,
    ) -> Result<impl futures::Stream<Item = Result<WatchKeyResponse>>> {
        let op = |ctx: InvokeContext, client: NodeClient| {
            let watch_key_req = WatchKeyRequest {
                group_id: ctx.group_id,
                shard_id,
                key: user_key.to_vec(),
                version,
            };
            let req = GroupRequest {
                group_id: ctx.group_id,
                epoch: ctx.epoch,
                expected_term: None,
                request: Some(GroupRequestUnion {
                    request: Some(Request::WatchKey(watch_key_req)),
                }),
            };
            async move {
                Ok(client.group_request(RpcTimeout::new(ctx.timeout, req)).await?.map(|stream| {
                    stream.map_err(Error::from).and_then(Self::group_response).and_then(|resp| {
                        match resp {
                            Response::WatchKey(resp) => Ok(resp),
                            _ => Err(Error::Internal("WatchKeyResponse is required".into())),
                        }
                    })
                }))
            }
        };

        let opt = InvokeOpt { request: None, accurate_epoch: false, ignore_transport_error: false };
        self.invoke_with_opt(op, opt).await
    }

    fn group_response(resp: GroupResponse) -> Result<Response> {
        if let Some(resp) = resp.response.and_then(|resp| resp.response) {
            Ok(resp)
        } else if let Some(err) = resp.error {
            Err(err.into())
        } else {
            Err(Error::Internal("Both response and error are None in GroupResponse".into()))
        }
    }
}

fn visit_shards(request: &Request, mut visit: impl FnMut(u64)) {
    match request {
        Request::Get(r) => visit(r.shard_id),
        Request::Scan(r) => visit(r.shard_id),
        Request::Write(r) => visit(r.shard_id),
        Request::WatchKey(r) => visit(r.shard_id),
        Request::LocalTxnWrite(r) => r.writes.iter().for_each(|write| visit(write.shard_id)),
        Request::WriteIntent(r) => r.writes.iter().for_each(|write| visit(write.shard_id)),
        Request::CommitIntent(r) => r.shard_keys.iter().for_each(|key| visit(key.shard_id)),
        Request::ClearIntent(r) => r.shard_keys.iter().for_each(|key| visit(key.shard_id)),
        Request::QueryIntent(r) => r.shard_keys.iter().for_each(|key| visit(key.shard_id)),
        _ => {}
    }
}

// Scheduling related functions that return GroupNotAccessable will be retried
// safely.
impl GroupClient {
    pub async fn create_shard(&mut self, desc: &ShardDesc) -> Result<()> {
        let op = |ctx: InvokeContext, client: NodeClient| {
            let desc = desc.to_owned();
            let req = GroupRequest::create_shard(ctx.group_id, ctx.epoch, desc);
            async move {
                let resp = client
                    .unary_group_request(req)
                    .await
                    .map_err(Error::from)
                    .and_then(Self::group_response)?;
                match resp {
                    Response::CreateShard(_) => Ok(()),
                    _ => Err(Error::Internal(
                        "invalid response type, CreateShard is required".into(),
                    )),
                }
            }
        };
        self.invoke(op).await
    }

    pub async fn delete_shard(&mut self, shard_id: u64) -> Result<()> {
        let op = |ctx: InvokeContext, client: NodeClient| {
            let req = GroupRequest::delete_shard(ctx.group_id, ctx.epoch, shard_id);
            async move {
                let resp = client
                    .unary_group_request(req)
                    .await
                    .map_err(Error::from)
                    .and_then(Self::group_response)?;
                match resp {
                    Response::DeleteShard(_) => Ok(()),
                    _ => Err(Error::Internal(
                        "invalid response type, DeleteShard is required".into(),
                    )),
                }
            }
        };
        let req = Request::DeleteShard(DeleteShardRequest { shard_id });
        let opt =
            InvokeOpt { request: Some(&req), ignore_transport_error: true, ..Default::default() };
        self.invoke_with_opt(op, opt).await
    }

    pub async fn transfer_leader(&mut self, dest_replica: u64) -> Result<()> {
        let request =
            Request::Transfer(TransferRequest { transferee: dest_replica, ..Default::default() });
        match self.request(&request).await? {
            Response::Transfer(TransferResponse { rejected: false }) => Ok(()),
            Response::Transfer(_) => {
                Err(Status::new(Code::FailedPrecondition, "leader transfer rejected").into())
            }
            _ => Err(Status::internal("invalid response type, Transfer is required").into()),
        }
    }

    pub async fn remove_group_replica(&mut self, remove_replica: u64) -> Result<()> {
        let op = |ctx: InvokeContext, client: NodeClient| {
            let remove_replica = remove_replica.to_owned();
            let req = GroupRequest::remove_replica(ctx.group_id, ctx.epoch, remove_replica);
            async move {
                let resp = client
                    .unary_group_request(req)
                    .await
                    .map_err(Error::from)
                    .and_then(Self::group_response)?;
                match resp {
                    Response::ChangeReplicas(_) => Ok(()),
                    _ => Err(Error::Internal(
                        "invalid response type, ChangeReplicas is required".into(),
                    )),
                }
            }
        };
        self.invoke(op).await
    }

    pub async fn add_replica(&mut self, replica: u64, node: u64) -> Result<()> {
        let op = |ctx: InvokeContext, client: NodeClient| {
            let req = GroupRequest::add_replica(ctx.group_id, ctx.epoch, replica, node);
            async move {
                let resp = client
                    .unary_group_request(req)
                    .await
                    .map_err(Error::from)
                    .and_then(Self::group_response)?;
                match resp {
                    Response::ChangeReplicas(_) => Ok(()),
                    _ => Err(Error::Internal(
                        "invalid response type, ChangeReplicas is required".into(),
                    )),
                }
            }
        };
        self.invoke(op).await
    }

    /// Submit a replica move to the local scheduler and observe membership
    /// separately.
    pub async fn move_replicas(
        &mut self,
        incoming_voters: Vec<ReplicaDesc>,
        outgoing_voters: Vec<ReplicaDesc>,
    ) -> Result<()> {
        let req = Request::MoveReplicas(MoveReplicasRequest {
            incoming_voters,
            outgoing_voters,
            ..Default::default()
        });
        match self.request(&req).await? {
            Response::MoveReplicas(_) => Ok(()),
            _ => Err(Error::Internal("expected replica move submission response".into())),
        }
    }

    pub async fn add_learner(&mut self, replica: u64, node: u64) -> Result<()> {
        let op = |ctx: InvokeContext, client: NodeClient| {
            let req = GroupRequest::add_learner(ctx.group_id, ctx.epoch, replica, node);
            async move {
                let resp = client
                    .unary_group_request(req)
                    .await
                    .map_err(Error::from)
                    .and_then(Self::group_response)?;
                match resp {
                    Response::ChangeReplicas(_) => Ok(()),
                    _ => Err(Error::Internal(
                        "invalid response type, ChangeReplicas is required".into(),
                    )),
                }
            }
        };
        self.invoke(op).await
    }

    pub async fn accept_shard(
        &mut self,
        src_group: u64,
        src_epoch: u64,
        shard: &ShardDesc,
    ) -> Result<()> {
        let op = |ctx: InvokeContext, client: NodeClient| {
            let req =
                GroupRequest::accept_shard(ctx.group_id, ctx.epoch, src_group, src_epoch, shard);
            async move {
                let resp = client
                    .unary_group_request(req)
                    .await
                    .map_err(Error::from)
                    .and_then(Self::group_response)?;
                match resp {
                    Response::AcceptShard(_) => Ok(()),
                    _ => Err(Error::Internal(
                        "invalid response type, AcceptShard is required".into(),
                    )),
                }
            }
        };
        let opt =
            InvokeOpt { accurate_epoch: true, ignore_transport_error: true, ..Default::default() };
        self.invoke_with_opt(op, opt).await
    }

    pub async fn split_shard(
        &mut self,
        old_shard_id: u64,
        new_shard_id: u64,
        split_key: Option<Vec<u8>>,
    ) -> Result<()> {
        let op = |ctx: InvokeContext, client: NodeClient| {
            let req = GroupRequest::split_shard(
                ctx.group_id,
                ctx.epoch,
                old_shard_id,
                new_shard_id,
                split_key.clone(),
            );
            async move {
                let resp = client
                    .unary_group_request(req)
                    .await
                    .map_err(Error::from)
                    .and_then(Self::group_response)?;
                match resp {
                    Response::SplitShard(_) => Ok(()),
                    _ => {
                        Err(Error::Internal("invalid response type, SplitShard is required".into()))
                    }
                }
            }
        };
        let opt =
            InvokeOpt { accurate_epoch: true, ignore_transport_error: true, ..Default::default() };
        self.invoke_with_opt(op, opt).await
    }

    pub async fn get_split_key(
        &mut self,
        shard_id: u64,
        split_start_key: Option<Vec<u8>>,
        split_target_size: Option<u64>,
    ) -> Result<Option<Vec<u8>>> {
        let op = |ctx: InvokeContext, client: NodeClient| {
            let req = GroupRequest::get_split_key(
                ctx.group_id,
                ctx.epoch,
                shard_id,
                split_start_key.clone(),
                split_target_size,
            );
            async move {
                let resp = client
                    .unary_group_request(req)
                    .await
                    .map_err(Error::from)
                    .and_then(Self::group_response)?;
                match resp {
                    Response::GetSplitKey(resp) => Ok(resp.split_key),
                    _ => Err(Error::Internal(
                        "invalid response type, GetSplitKey is required".into(),
                    )),
                }
            }
        };
        let opt =
            InvokeOpt { accurate_epoch: true, ignore_transport_error: true, ..Default::default() };
        self.invoke_with_opt(op, opt).await
    }

    pub async fn merge_shard(&mut self, left_shard_id: u64, right_shard_id: u64) -> Result<()> {
        let op = |ctx: InvokeContext, client: NodeClient| {
            let req =
                GroupRequest::merge_shard(ctx.group_id, ctx.epoch, left_shard_id, right_shard_id);
            async move {
                let resp = client
                    .unary_group_request(req)
                    .await
                    .map_err(Error::from)
                    .and_then(Self::group_response)?;
                match resp {
                    Response::MergeShard(_) => Ok(()),
                    _ => {
                        Err(Error::Internal("invalid response type, MergeShard is required".into()))
                    }
                }
            }
        };
        let opt =
            InvokeOpt { accurate_epoch: true, ignore_transport_error: true, ..Default::default() };
        self.invoke_with_opt(op, opt).await
    }
}

// Moving shard related functions, which will be retried at:
// `sekas-client::migrate_client::MigrateClient`.
impl GroupClient {
    pub async fn acquire_shard(
        &mut self,
        desc: &MoveShardDesc,
    ) -> Result<acquire_shard_response::Outcome> {
        let op = |_: InvokeContext, client: NodeClient| async move {
            client.acquire_shard(desc.clone()).await
        };
        let opt =
            InvokeOpt { accurate_epoch: true, ignore_transport_error: true, ..Default::default() };
        self.invoke_with_opt(op, opt).await
    }

    pub async fn move_out(&mut self, desc: &MoveShardDesc) -> Result<()> {
        let op = |_: InvokeContext, client: NodeClient| async move {
            client.move_out(desc.clone()).await
        };
        let opt = InvokeOpt { ignore_transport_error: true, ..Default::default() };
        self.invoke_with_opt(op, opt).await
    }

    pub async fn forward(&mut self, req: &ForwardRequest) -> Result<ForwardResponse> {
        let op = |_: InvokeContext, client: NodeClient| {
            let cloned_req = req.clone();
            async move { client.forward(cloned_req).await }
        };
        let opt = InvokeOpt { accurate_epoch: true, ..Default::default() };
        self.invoke_with_opt(op, opt).await
    }
}

#[inline]
fn is_read_only_request(request: &Request) -> bool {
    matches!(request, Request::Get(_) | Request::Scan(_) | Request::QueryIntent(_))
}

fn is_executable(topology: &GroupTopology, request: &Request) -> bool {
    let shards: HashMap<_, _> = topology.shards.iter().map(|shard| (shard.id, shard)).collect();
    match request {
        Request::Get(req) => is_target_shard_exists(&shards, req.shard_id, &req.user_key),
        Request::Write(req) => {
            is_all_target_shard_exists(&shards, req.shard_id, &req.deletes, &req.puts)
        }
        Request::WriteIntent(req) => req.writes.iter().all(|write| {
            is_all_target_shard_exists(&shards, write.shard_id, &write.deletes, &write.puts)
        }),
        Request::LocalTxnWrite(req) => req.writes.iter().all(|write| {
            is_all_target_shard_exists(&shards, write.shard_id, &write.deletes, &write.puts)
        }),
        Request::CommitIntent(req) => req
            .shard_keys
            .iter()
            .all(|key| is_target_shard_exists(&shards, key.shard_id, &key.user_key)),
        Request::ClearIntent(req) => req
            .shard_keys
            .iter()
            .all(|key| is_target_shard_exists(&shards, key.shard_id, &key.user_key)),
        Request::QueryIntent(req) => req
            .shard_keys
            .iter()
            .all(|key| is_target_shard_exists(&shards, key.shard_id, &key.user_key)),
        Request::DeleteShard(req) => shards.contains_key(&req.shard_id),
        _ => false,
    }
}

fn is_target_shard_exists(shards: &HashMap<u64, &ShardDesc>, shard_id: u64, key: &[u8]) -> bool {
    // TODO(walter) support migrate meta.
    shards.get(&shard_id).is_some_and(|desc| shard::belong_to(desc, key))
}

fn is_all_target_shard_exists(
    shards: &HashMap<u64, &ShardDesc>,
    shard_id: u64,
    deletes: &[DeleteRequest],
    puts: &[PutRequest],
) -> bool {
    if !deletes.iter().all(|delete| is_target_shard_exists(shards, shard_id, &delete.key)) {
        return false;
    }

    if !puts.iter().all(|put| is_target_shard_exists(shards, shard_id, &put.key)) {
        return false;
    }
    true
}

fn move_node_to_first_element(replicas: &mut [ReplicaDesc], node_id: u64) {
    if let Some(idx) = replicas.iter().position(|replica| replica.node_id == node_id) {
        if idx != 0 {
            replicas.swap(0, idx)
        }
    }
}

fn move_replica_to_first_element(replicas: &mut Vec<ReplicaDesc>, replica: ReplicaDesc) {
    let idx = if let Some(idx) = replicas.iter().position(|r| r.node_id == replica.node_id) {
        idx
    } else {
        replicas.push(replica);
        replicas.len() - 1
    };
    if idx != 0 {
        replicas.swap(0, idx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_outcome_unknown_is_not_retried() {
        let owner = sekas_runtime::ExecutorOwner::new(1);
        owner.executor().block_on(async {
            let client = SekasClient::new(crate::ClientOptions::default(), vec![]).await.unwrap();
            let mut group = GroupClient::lazy(1, client);
            let message = "group 1 proposal at index 10 in term 3: commit outcome unknown";
            let result = group.apply_error(Status::internal(message).into(), &InvokeOpt::default());
            assert!(matches!(result, Err(Error::Internal(err)) if err.to_string() == message));
        });
    }
}
