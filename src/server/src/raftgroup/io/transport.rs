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
use std::pin::pin;
use std::sync::{Arc, Mutex, Weak};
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
    peer: Weak<Mutex<PeerState>>,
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

/// A stable sending handle for one directed pair of Raft replicas. Each RPC
/// stream has its own queue, which is replaced when the stream fails.
#[derive(Clone)]
pub(in crate::raftgroup) struct PeerSender {
    transport_mgr: Arc<ChannelManager>,
    state: Arc<Mutex<PeerState>>,
}

#[derive(Default)]
struct PeerState {
    sender: Option<mpsc::UnboundedSender<QueuedMessage>>,
    failure_log: StreamFailureLog,
}

/// Starts outbound Raft streams for all local replicas.
pub struct ChannelManager
where
    Self: Send + Sync,
{
    resolver: Arc<dyn AddressResolver>,
    sender: mpsc::UnboundedSender<StreamingRequest>,
    _handle: JoinHandle<()>,
}

impl PeerSender {
    pub fn new(mgr: Arc<ChannelManager>) -> Self {
        Self { transport_mgr: mgr, state: Arc::default() }
    }

    /// The callback only reports queue admission. Run it under the same lock
    /// as stream retirement so Raft observes successful admissions before it
    /// receives the failure of the stream that accepted them.
    pub fn send_messages(&self, messages: Vec<(RaftMessage, usize)>, on_queued: impl FnOnce(bool)) {
        let mut state = self.state.lock().unwrap();
        let queued = messages.into_iter().all(|(message, bytes)| {
            let queued = QueuedRequest::new(&RAFT_TRANSPORT_QUEUED);
            self.stream(&mut state, &message).unbounded_send((message, bytes, queued)).is_ok()
        });
        on_queued(queued);
    }

    fn stream<'a>(
        &self,
        state: &'a mut PeerState,
        message: &RaftMessage,
    ) -> &'a mpsc::UnboundedSender<QueuedMessage> {
        if state.sender.as_ref().is_some_and(|sender| sender.is_closed()) {
            state.sender = None;
        }
        state.sender.get_or_insert_with(|| {
            let (sender, receiver) = mpsc::unbounded();
            self.transport_mgr.issue_streaming_request(StreamingRequest {
                group_id: message.group_id,
                from: message.from_replica.unwrap(),
                to: message.to_replica.unwrap(),
                receiver,
                peer: Arc::downgrade(&self.state),
            });
            sender
        })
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
        let StreamingRequest { group_id, from, to, mut receiver, peer } = self.request;
        if let Err(error) =
            Self::serve_streaming_request(&*self.resolver, from, to, &mut receiver).await
        {
            RAFT_TRANSPORT_FAILURES.inc();
            let failures = peer.upgrade().and_then(|peer| {
                let mut state = peer.lock().unwrap();
                // Keep the receiver alive until retirement so the next sender
                // cannot open a new stream before Raft observes this failure.
                self.raft_node.report_unreachable(to.id);
                state.sender = None;
                state.failure_log.record_failure(Instant::now())
            });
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
        receiver: &mut mpsc::UnboundedReceiver<QueuedMessage>,
    ) -> Result<()> {
        let target_id = to.id;
        let from_id = from.id;
        let node_id = to.node_id;
        let node_desc = resolve_address(resolver, node_id).await?;
        // The RPC stream is per replica pair. Vaelo pools the underlying
        // HTTP/2 connection by endpoint and tag, so all Raft streams to this
        // node share a connection while snapshot traffic uses its own tag.
        let tag = ConnectionTag::new(0x8000_0000_0000_0000 | (node_id & 0x3fff_ffff_ffff_ffff));
        let remote = node_desc
            .addr
            .parse::<SocketAddr>()
            .map_err(|error| crate::Error::InvalidArgument(error.to_string()))?;
        let channel =
            RpcChannel::grpc(remote).connection_tag(tag).grpc_options(grpc_options()).build()?;
        let client = RaftClient::new(channel);
        let (mut sender, response) = client.send_message().start().await?.into_parts();
        let mut response = pin!(response);
        loop {
            let (message, bytes, queued) = sekas_runtime::select! {
                result = &mut response => {
                    return Err(early_stream_end(result));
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
                    sekas_runtime::select! {
                        result = &mut response => {
                            return Err(early_stream_end(result));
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
                        sekas_runtime::select! {
                            result = &mut response => {
                                return Err(early_stream_end(result));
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

fn early_stream_end<T>(response: std::result::Result<T, vaelo::Error>) -> Error {
    match response {
        Ok(_) => Error::Rpc(vaelo::Status::new(
            StatusCode::Unavailable,
            "peer ended the Raft stream before the sender closed it",
        )),
        Err(error) => error.into(),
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

#[cfg(test)]
mod tests {
    use std::pin::Pin;

    use futures::channel::oneshot;
    use sekas_runtime::time::timeout;
    use vaelo::{Request, Response, Status, Streaming};

    use super::*;
    use crate::raftgroup::worker;
    use crate::serverpb::v1::RaftDone;
    use crate::serverpb::v1::raft_server::{Raft, RaftServer};

    struct TestResolver(SocketAddr);

    #[crate::async_trait]
    impl AddressResolver for TestResolver {
        async fn resolve(&self, node_id: u64) -> Result<NodeDesc> {
            Ok(NodeDesc { id: node_id, addr: self.0.to_string(), ..Default::default() })
        }
    }

    struct TestRaft(mpsc::UnboundedSender<(RaftMessage, SocketAddr)>);

    impl Raft for TestRaft {
        type RetrieveSnapshotStream =
            Pin<Box<dyn futures::Stream<Item = std::result::Result<SnapshotChunk, Status>> + Send>>;

        async fn send_message(
            &self,
            request: Request<Streaming<RaftMessage, Status>>,
        ) -> std::result::Result<Response<RaftDone>, Status> {
            let remote = request.remote_addr().unwrap();
            let mut stream = request.into_inner();
            while let Some(message) = stream.next().await {
                let message = message?;
                let finish = message.messages[0].index == 1;
                self.0.unbounded_send((message, remote)).unwrap();
                if finish {
                    break;
                }
            }
            Ok(Response::new(RaftDone {}))
        }

        async fn retrieve_snapshot(
            &self,
            _: Request<SnapshotRequest>,
        ) -> std::result::Result<Response<Self::RetrieveSnapshotStream>, Status> {
            Err(Status::new(StatusCode::Unimplemented, "snapshots are unused by this test"))
        }
    }

    fn send_append(sender: &PeerSender, from: u64, to: u64, index: u64) {
        use prost::Message as _;

        let message = RaftMessage {
            group_id: from,
            from_replica: Some(ReplicaDesc { id: from, node_id: 1, ..Default::default() }),
            to_replica: Some(ReplicaDesc { id: to, node_id: 2, ..Default::default() }),
            messages: vec![raft::prelude::Message {
                from,
                to,
                index,
                msg_type: raft::prelude::MessageType::MsgAppend as i32,
                ..Default::default()
            }],
        };
        let bytes = message.encoded_len();
        sender.send_messages(vec![(message, bytes)], |queued| assert!(queued));
    }

    #[sekas_macro::test]
    async fn peer_streams_share_a_connection_and_reopen_independently() {
        let (received, mut messages) = mpsc::unbounded();
        let server = vaelo::ServerBuilder::new()
            .rpc_protocols([vaelo::RpcProtocol::Grpc])
            .add_service(RaftServer::new(TestRaft(received)))
            .bind("127.0.0.1:0")
            .await
            .unwrap();
        let resolver = Arc::new(TestResolver(server.local_addr()));
        let _server = sekas_runtime::spawn(server.serve());
        let routes = RaftRouteTable::new();
        let (feedback, mut requests) = mpsc::channel(1);
        routes.update(1, RaftGroup::open(feedback, oneshot::channel().1));
        let (other_feedback, _other_requests) = mpsc::channel(1);
        routes.update(3, RaftGroup::open(other_feedback, oneshot::channel().1));
        let manager = Arc::new(ChannelManager::new(resolver, routes));
        let sender = PeerSender::new(manager.clone());
        let other_sender = PeerSender::new(manager);
        let read_callback_sender = sender.clone();

        timeout(Duration::from_secs(5), async {
            send_append(&other_sender, 3, 4, 2);
            let (other_message, other_remote) = messages.next().await.unwrap();
            assert_eq!(other_message.from_replica.unwrap().id, 3);

            send_append(&sender, 1, 2, 1);
            let (initial, remote) = messages.next().await.unwrap();
            assert_eq!(initial.messages[0].index, 1);
            assert_eq!(remote, other_remote);
            assert!(matches!(
                requests.next().await,
                Some(worker::Request::Unreachable { target_id: 2 })
            ));

            send_append(&read_callback_sender, 1, 2, 2);
            let (reopened, remote) = messages.next().await.unwrap();
            assert_eq!(reopened.messages[0].index, 2);
            assert_eq!(remote, other_remote);

            send_append(&other_sender, 3, 4, 3);
            let (other_message, remote) = messages.next().await.unwrap();
            assert_eq!(other_message.messages[0].index, 3);
            assert_eq!(remote, other_remote);
        })
        .await
        .unwrap();
    }
}
