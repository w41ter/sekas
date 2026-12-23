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
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use futures::channel::mpsc;
use log::{debug, warn};
use sekas_api::server::v1::{NodeDesc, ReplicaDesc};
use sekas_runtime::{JoinHandle, TaskGroup};
use vaelo::{ConnectionTag, GrpcOptions, RpcChannel, StatusCode};

use super::super::metrics::{
    QueuedRequest, RAFT_TRANSPORT_FAILURES, RAFT_TRANSPORT_QUEUE_DURATION, RAFT_TRANSPORT_QUEUED,
    RAFT_TRANSPORT_SEND_DURATION, RAFT_TRANSPORT_SENT, elapsed_seconds,
};
use crate::node::route_table::RaftRouteTable;
use crate::raftgroup::RaftGroup;
use crate::serverpb::v1::raft_client::RaftClient;
use crate::serverpb::v1::{RaftMessage, SnapshotChunk, SnapshotRequest};
use crate::{Error, Result};

const STREAM_FAILURE_WARN_INTERVAL: Duration = Duration::from_secs(30);

type QueuedMessage = (RaftMessage, usize, QueuedRequest);

struct StreamingRequest {
    group_id: u64,
    from: ReplicaDesc,
    to: ReplicaDesc,
    receiver: mpsc::UnboundedReceiver<QueuedMessage>,
    failure_log: Arc<Mutex<StreamFailureLog>>,
}

#[derive(Default)]
struct StreamFailureLog {
    last_failure: Option<Instant>,
    last_warning: Option<Instant>,
    pending_failures: u64,
}

struct StreamingTask {
    resolver: Arc<dyn AddressResolver>,
    raft_node: RaftGroup,
    request: StreamingRequest,
}

/// An abstraction for resolving address by node id.
#[crate::async_trait]
pub trait AddressResolver: Send + Sync {
    async fn resolve(&self, node_id: u64) -> Result<NodeDesc>;
}

/// A logic connection between two nodes. A [`Channel`] is bind to a specific
/// target, the name lookup are finished by internal machenism.
pub struct Channel {
    transport_mgr: Arc<ChannelManager>,
    sender: Option<mpsc::UnboundedSender<QueuedMessage>>,
    failure_log: Arc<Mutex<StreamFailureLog>>,
}

/// Manage transports. This structure is used by all groups.
///
/// A transport is recycled by manager, if it exceeds the idle intervals.
pub struct ChannelManager
where
    Self: Send + Sync,
{
    resolver: Arc<dyn AddressResolver>,
    sender: mpsc::UnboundedSender<StreamingRequest>,
    _handle: JoinHandle<()>,
}

impl Channel {
    pub fn new(mgr: Arc<ChannelManager>) -> Self {
        Channel { transport_mgr: mgr, sender: None, failure_log: Arc::default() }
    }

    pub fn send_message(&mut self, msg: RaftMessage, bytes: usize) {
        let group_id = msg.group_id;
        let from = msg.from_replica.unwrap();
        let to = msg.to_replica.unwrap();
        let mut queued = (msg, bytes, QueuedRequest::new(&RAFT_TRANSPORT_QUEUED));
        loop {
            match self.stream(group_id, from, to).unbounded_send(queued) {
                Ok(()) => return,
                Err(err) => {
                    queued = err.into_inner();
                    self.sender = None;
                }
            }
        }
    }

    /// Share the peer's current stream with an async send. A closed stream
    /// reports failure so the Raft worker can retry on the next stream.
    pub(in crate::raftgroup) fn async_sender(
        &mut self,
        group_id: u64,
        from: ReplicaDesc,
        to: ReplicaDesc,
    ) -> impl Fn(RaftMessage, usize) -> bool + Send + 'static + use<> {
        let sender = self.stream(group_id, from, to).clone();
        move |msg, bytes| {
            sender.unbounded_send((msg, bytes, QueuedRequest::new(&RAFT_TRANSPORT_QUEUED))).is_ok()
        }
    }

    fn stream(
        &mut self,
        group_id: u64,
        from: ReplicaDesc,
        to: ReplicaDesc,
    ) -> &mpsc::UnboundedSender<QueuedMessage> {
        if self.sender.as_ref().is_none_or(|sender| sender.is_closed()) {
            let (sender, receiver) = mpsc::unbounded();
            self.transport_mgr.issue_streaming_request(StreamingRequest {
                group_id,
                from,
                to,
                receiver,
                failure_log: self.failure_log.clone(),
            });
            self.sender = Some(sender);
        }
        self.sender.as_ref().unwrap()
    }
}

impl ChannelManager {
    pub fn new(resolver: Arc<dyn AddressResolver>, route_table: RaftRouteTable) -> Self {
        let (sender, receiver) = mpsc::unbounded();
        let resolver_clone = resolver.clone();
        let handle = sekas_runtime::spawn(async move {
            Self::run(resolver_clone, route_table, receiver).await;
        });
        ChannelManager { resolver, sender, _handle: handle }
    }

    #[inline]
    fn issue_streaming_request(&self, stream_request: StreamingRequest) {
        self.sender
            .unbounded_send(stream_request)
            .expect("transport worker lifetime should large that replicas");
    }

    async fn run(
        resolver: Arc<dyn AddressResolver>,
        route_table: RaftRouteTable,
        mut receiver: mpsc::UnboundedReceiver<StreamingRequest>,
    ) {
        let task_group = TaskGroup::default();
        while let Some(request) = receiver.next().await {
            let raft_node = match route_table.find(request.from.id) {
                Some(raft_node) => raft_node,
                None => {
                    debug!(
                        "receive streaming request but no such raft node exists, replica id {}",
                        request.from.id
                    );
                    continue;
                }
            };

            let task = StreamingTask { resolver: resolver.clone(), raft_node, request };
            let handle = sekas_runtime::spawn(async move {
                task.run().await;
            });
            task_group.add_task(handle);
        }
    }
}

impl StreamFailureLog {
    fn record_failure(&mut self, now: Instant) -> Option<u64> {
        if self
            .last_failure
            .is_some_and(|last| now.duration_since(last) >= STREAM_FAILURE_WARN_INTERVAL)
        {
            *self = Self::default();
        }
        self.last_failure = Some(now);
        self.pending_failures += 1;
        if self
            .last_warning
            .is_some_and(|last| now.duration_since(last) < STREAM_FAILURE_WARN_INTERVAL)
        {
            return None;
        }
        self.last_warning = Some(now);
        Some(std::mem::take(&mut self.pending_failures))
    }
}

impl StreamingTask {
    async fn run(self) {
        let StreamingRequest { group_id, from, to, receiver, failure_log } = self.request;
        if let Err(error) = Self::serve_streaming_request(&*self.resolver, from, to, receiver).await
        {
            RAFT_TRANSPORT_FAILURES.inc();
            self.raft_node.report_unreachable(to.id);
            let failures = failure_log.lock().unwrap().record_failure(Instant::now());
            if let Some(failures) = failures {
                warn!(
                    "raft stream to peer failed. group={group_id}, from_replica={}, from_node={}, to_replica={}, to_node={}, failures={failures}, error={error}",
                    from.id, from.node_id, to.id, to.node_id,
                );
            }
        }
    }

    async fn serve_streaming_request(
        resolver: &dyn AddressResolver,
        from: ReplicaDesc,
        to: ReplicaDesc,
        mut receiver: mpsc::UnboundedReceiver<QueuedMessage>,
    ) -> Result<()> {
        let target_id = to.id;
        let from_id = from.id;
        let node_id = to.node_id;
        let node_desc = resolve_address(resolver, node_id).await?;
        let tag = raft_connection_tag(from_id, target_id);
        let remote = node_desc
            .addr
            .parse::<SocketAddr>()
            .map_err(|error| crate::Error::InvalidArgument(error.to_string()))?;
        let channel =
            RpcChannel::grpc(remote).connection_tag(tag).grpc_options(grpc_options()).build()?;
        let client = RaftClient::new(channel);
        let (mut sender, response) = client.send_message().start().await?.into_parts();
        tokio::pin!(response);
        loop {
            let (message, bytes, queued) = tokio::select! {
                result = &mut response => {
                    result?;
                    return Ok(());
                }
                message = receiver.next() => match message {
                    Some(message) => message,
                    None => break,
                },
            };
            queued.dequeue(&RAFT_TRANSPORT_QUEUE_DURATION);

            // Submit everything already waiting as one batch. Push only fails
            // when the stream queue is full, in which case flush and retry.
            let mut started = Instant::now();
            let mut batch_bytes = 0usize;
            let mut batch_messages = 0u64;
            let mut pending = Some((message, bytes));
            loop {
                let Some((message, bytes)) = pending.take() else {
                    tokio::select! {
                        result = &mut response => {
                            result?;
                            return Ok(());
                        }
                        result = sender.flush() => result?,
                    }
                    observe_sent_batch(started, batch_messages, batch_bytes);
                    break;
                };
                match sender.push(&message) {
                    Ok(()) => {
                        batch_bytes += bytes;
                        batch_messages += 1;
                        if let Ok((message, bytes, queued)) = receiver.try_recv() {
                            queued.dequeue(&RAFT_TRANSPORT_QUEUE_DURATION);
                            pending = Some((message, bytes));
                        }
                    }
                    Err(error)
                        if error.remote_status().is_some_and(|status| {
                            status.code() == StatusCode::ResourceExhausted
                        }) =>
                    {
                        tokio::select! {
                            result = &mut response => {
                                result?;
                                return Ok(());
                            }
                            result = sender.flush() => result?,
                        }
                        observe_sent_batch(started, batch_messages, batch_bytes);
                        started = Instant::now();
                        batch_bytes = 0;
                        batch_messages = 0;
                        pending = Some((message, bytes));
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
        sender.finish().await?;
        if let Err(e) = response.await {
            RAFT_TRANSPORT_FAILURES.inc();
            warn!("serve request to node {node_id} replica {target_id} from {from_id}: {e:?}");
        }
        Ok(())
    }
}

fn observe_sent_batch(started: Instant, messages: u64, bytes: usize) {
    let elapsed = elapsed_seconds(started);
    for _ in 0..messages {
        RAFT_TRANSPORT_SEND_DURATION.observe(elapsed);
    }
    RAFT_TRANSPORT_SENT.inc_by(bytes as u64);
}

pub async fn retrive_snapshot(
    trans_mgr: &ChannelManager,
    target_replica: ReplicaDesc,
    snapshot_id: Vec<u8>,
) -> Result<impl futures::Stream<Item = Result<SnapshotChunk, vaelo::Error>>> {
    let node_desc = resolve_address(&*trans_mgr.resolver, target_replica.node_id).await?;
    let tag = ConnectionTag::new(0x4000_0000_0000_0000 | target_replica.id);
    let remote = node_desc
        .addr
        .parse::<SocketAddr>()
        .map_err(|error| Error::InvalidArgument(error.to_string()))?;
    let channel =
        RpcChannel::grpc(remote).connection_tag(tag).grpc_options(grpc_options()).build()?;
    let client = RaftClient::new(channel);
    let request = SnapshotRequest { replica_id: target_replica.id, snapshot_id };
    let resp = client.retrieve_snapshot(request).await.map_err(|err| match err {
        vaelo::Error::Remote(status) if status.code() == vaelo::StatusCode::NotFound => {
            Error::SnapshotRejected(status.to_string())
        }
        err => err.into(),
    })?;
    Ok(resp.into_inner())
}

fn raft_connection_tag(from_replica: u64, to_replica: u64) -> ConnectionTag {
    ConnectionTag::new(
        0x8000_0000_0000_0000
            | ((from_replica.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(17) ^ to_replica)
                & 0x3fff_ffff_ffff_ffff),
    )
}

fn grpc_options() -> GrpcOptions {
    GrpcOptions::default()
        .max_decoding_message_size(sekas_api::MAX_RPC_MESSAGE_SIZE)
        .max_encoding_message_size(sekas_api::MAX_RPC_MESSAGE_SIZE)
}

async fn resolve_address(resolver: &dyn AddressResolver, node_id: u64) -> Result<NodeDesc> {
    let mut count = 0;
    loop {
        match resolver.resolve(node_id).await {
            Ok(node_desc) => return Ok(node_desc),
            Err(err) => {
                debug!("resolve address of node {node_id}: {err:?}");
                count += 1;
                if count == 3 {
                    return Err(err);
                }
            }
        }
    }
}
