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
use std::sync::Arc;

use sekas_api::server::v1::{GroupTopology, ReplicaDesc, RootDesc, Value};

#[derive(thiserror::Error, Debug)]
pub enum Error {
    // business errors
    #[error("{0} already exists")]
    AlreadyExists(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("deadline exceeded {0}")]
    DeadlineExceeded(String),

    #[error("database {0} not found")]
    DatabaseNotFound(String),

    #[error("no available group")]
    NoAvaliableGroup,

    #[error("{0} is exhausted")]
    ResourceExhausted(String),

    #[error("condition {1} not satisfied, operation index {0}")]
    CasFailed(/* index */ u64, /* cond_index */ u64, Option<Value>),

    // internal errors
    #[error("shard {0} not found")]
    ShardNotFound(u64),

    #[error("invalid {0} data")]
    InvalidData(String),

    #[error("snapshot rejected: {0}")]
    SnapshotRejected(String),

    #[error("group {group_id} proposal at index {index} in term {term}: commit outcome unknown")]
    ProposalOutcomeUnknown { group_id: u64, index: u64, term: u64 },

    #[error("request canceled")]
    Canceled,

    #[error("cluster not match")]
    ClusterNotMatch,

    #[error("raft {0}")]
    Raft(#[from] raft::Error),

    #[error("raft engine {0}")]
    RaftEngine(#[from] raft_engine::Error),

    #[error("io {0}")]
    Io(#[from] std::io::Error),

    #[error("rocksdb {0}")]
    RocksDb(#[from] rocksdb::Error),

    #[error("rpc {0}")]
    Rpc(vaelo::Status),

    #[error("vaelo rpc {0}")]
    Vaelo(#[from] vaelo::Error),

    #[error(transparent)]
    Shared(Arc<Error>),

    // retryable errors
    #[error("group {0} not ready")]
    GroupNotReady(u64),

    #[error("service is busy: {0}")]
    ServiceIsBusy(BusyReason),

    #[error("forward request to dest group")]
    Forward(crate::node::move_shard::ForwardCtx),

    #[error("forward parts of request to dest group")]
    PartialForward(crate::replica::PartialForward),

    #[error("group epoch not match")]
    EpochNotMatch(GroupTopology),

    #[error("acquire shard epoch mismatch, applied epoch {0}")]
    AcquireShardEpochMismatch(u64),

    #[error("shard {0} route changed during forwarding")]
    ShardRouteChanged(u64),

    #[error("replica allocation epoch mismatch, applied epoch {0}")]
    AllocReplicaEpochMismatch(u64),

    #[error("group {0} not found")]
    GroupNotFound(u64),

    #[error("not root leader")]
    NotRootLeader(RootDesc, u64, Option<ReplicaDesc>),

    #[error("not leader of group {0}")]
    NotLeader(
        // group_id
        u64,
        // term
        u64,
        Option<ReplicaDesc>,
    ),

    #[error("the txn is conflict with others")]
    TxnConflict,

    #[error("the local txn is not allowed")]
    LocalTxnNotAllowed,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Copy, Debug)]
pub enum BusyReason {
    Transfering,
    Moving,
    AclGuard,
    PendingConfigChange,
    RequestChannelFulled,
    ProposalDropped,
}

impl std::fmt::Display for BusyReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let reason = match self {
            BusyReason::AclGuard => "take acl guard",
            BusyReason::Moving => "in shard migrating",
            BusyReason::PendingConfigChange => "has pending config change",
            BusyReason::Transfering => "leader transfering",
            BusyReason::RequestChannelFulled => "request channel fulled",
            BusyReason::ProposalDropped => "proposal dropped by raft",
        };
        f.write_str(reason)
    }
}

impl From<sekas_runtime::JoinError> for Error {
    fn from(err: sekas_runtime::JoinError) -> Self {
        if err.is_cancelled() {
            Error::Canceled
        } else {
            std::panic::resume_unwind(err.into_panic());
        }
    }
}

impl From<Error> for vaelo::Status {
    fn from(e: Error) -> Self {
        use vaelo::Status;

        match e {
            Error::InvalidArgument(msg) => Status::invalid_argument(msg),
            Error::DeadlineExceeded(msg) => Status::deadline_exceeded(msg),
            Error::Canceled => Status::canceled("request canceled"),
            err => {
                log::warn!("RPC failed: {err}");
                Status::internal("Sekas could not complete the RPC")
            }
        }
    }
}

impl Error {
    pub(crate) fn into_rpc_error(self) -> Result<sekas_api::server::v1::Error, vaelo::Status> {
        match self {
            Self::InvalidArgument(_)
            | Self::DatabaseNotFound(_)
            | Self::NoAvaliableGroup
            | Self::ResourceExhausted(_)
            | Self::CasFailed(..)
            | Self::EpochNotMatch(_)
            | Self::ShardRouteChanged(_)
            | Self::AllocReplicaEpochMismatch(_)
            | Self::GroupNotFound(_)
            | Self::NotRootLeader(..)
            | Self::NotLeader(..)
            | Self::TxnConflict
            | Self::LocalTxnNotAllowed
            | Self::AlreadyExists(_) => Ok(self.into()),
            err => Err(err.into()),
        }
    }
}

impl From<futures::channel::oneshot::Canceled> for Error {
    fn from(_: futures::channel::oneshot::Canceled) -> Self {
        Error::Canceled
    }
}

impl From<prost::DecodeError> for Error {
    fn from(err: prost::DecodeError) -> Self {
        Error::InvalidData(err.to_string())
    }
}

impl From<vaelo::Status> for Error {
    fn from(status: vaelo::Status) -> Self {
        sekas_client::Error::from(status).into()
    }
}

impl From<Error> for sekas_api::server::v1::Error {
    fn from(err: Error) -> Self {
        use sekas_api::server::v1;
        use vaelo::StatusCode as Code;

        match err {
            Error::GroupNotFound(group_id) => v1::Error::group_not_found(group_id),
            Error::NotLeader(group_id, term, leader) => {
                v1::Error::not_leader(group_id, term, leader)
            }
            Error::NotRootLeader(root, term, leader) => {
                v1::Error::not_root_leader(root, term, leader)
            }
            Error::EpochNotMatch(desc) => v1::Error::not_match(desc),
            Error::ShardRouteChanged(shard_id) => v1::Error::shard_route_changed(shard_id),
            Error::AllocReplicaEpochMismatch(epoch) => {
                v1::Error::alloc_replica_epoch_mismatch(epoch)
            }

            Error::InvalidArgument(msg) => v1::Error::status(Code::InvalidArgument.as_i32(), msg),
            Error::DeadlineExceeded(msg) => v1::Error::status(Code::DeadlineExceeded.as_i32(), msg),
            err @ Error::DatabaseNotFound(_) => {
                v1::Error::status(Code::NotFound.as_i32(), err.to_string())
            }
            Error::ResourceExhausted(msg) => {
                v1::Error::status(Code::ResourceExhausted.as_i32(), msg)
            }
            Error::CasFailed(index, cond_index, prev_value) => {
                v1::Error::cas_failed(index, cond_index, prev_value)
            }
            Error::TxnConflict => v1::Error::txn_conflict(),
            Error::LocalTxnNotAllowed => v1::Error::local_txn_not_allowed(),

            Error::Forward(_) => panic!("Forward only used inside node"),
            Error::PartialForward(_) => panic!("PartialForward only used inside node"),
            Error::ServiceIsBusy(_) => panic!("ServiceIsBusy only used inside node"),
            Error::GroupNotReady(_) => panic!("GroupNotReady only used inside node"),
            Error::AcquireShardEpochMismatch(_) => panic!("AcquireShard uses its own response"),
            Error::AlreadyExists(msg) => v1::Error::status(Code::AlreadyExists.as_i32(), msg),

            err @ (Error::Raft(_)
            | Error::RaftEngine(_)
            | Error::RocksDb(_)
            | Error::Io(_)
            | Error::InvalidData(_)
            | Error::SnapshotRejected(_)
            | Error::ProposalOutcomeUnknown { .. }
            | Error::ShardNotFound(_)
            | Error::ClusterNotMatch
            | Error::NoAvaliableGroup
            | Error::Canceled
            | Error::Rpc(_)
            | Error::Shared(_)
            | Error::Vaelo(_)) => v1::Error::status(Code::Internal.as_i32(), err.to_string()),
        }
    }
}

impl From<sekas_api::server::v1::Error> for Error {
    fn from(err: sekas_api::server::v1::Error) -> Self {
        sekas_client::Error::from(err).into()
    }
}

impl From<sekas_client::Error> for Error {
    fn from(err: sekas_client::Error) -> Self {
        match err {
            sekas_client::Error::InvalidArgument(v) => Error::InvalidArgument(v),
            sekas_client::Error::DeadlineExceeded(v) => Error::DeadlineExceeded(v),
            sekas_client::Error::AlreadyExists(v) => Error::AlreadyExists(v),
            sekas_client::Error::ResourceExhausted(v) => Error::ResourceExhausted(v),
            sekas_client::Error::CasFailed(index, cond_index, prev_value) => {
                Error::CasFailed(index, cond_index, prev_value)
            }
            sekas_client::Error::TxnConflict => Error::TxnConflict,
            sekas_client::Error::LocalTxnNotAllowed => Error::LocalTxnNotAllowed,
            sekas_client::Error::Rpc(err) => Error::Rpc(err),
            sekas_client::Error::Connect(err) => Error::Rpc(err),
            sekas_client::Error::Transport(err) => Error::Rpc(err),

            sekas_client::Error::GroupNotFound(v) => Error::GroupNotFound(v),
            sekas_client::Error::NotRootLeader(desc, term, leader) => {
                Error::NotRootLeader(desc, term, leader)
            }
            sekas_client::Error::NotLeader(group, term, leader) => {
                Error::NotLeader(group, term, leader)
            }
            sekas_client::Error::EpochNotMatch(v) => Error::EpochNotMatch(v),
            sekas_client::Error::ShardRouteChanged(id) => Error::ShardRouteChanged(id),
            sekas_client::Error::AllocReplicaEpochMismatch(epoch) => {
                Error::AllocReplicaEpochMismatch(epoch)
            }

            // NOTE: This is a fallback, for some scenarios where you don't need to deal with
            // `GroupNotAccessable` raised by `GroupClient`. (`GroupNotReady` only used inside
            // nodes)
            sekas_client::Error::GroupNotAccessable(id) => Error::GroupNotReady(id),

            sekas_client::Error::NotFound(v) => Error::Rpc(vaelo::Status::not_found(v)),
            sekas_client::Error::TableNotFound(id) => {
                Error::Rpc(vaelo::Status::not_found(format!("table {id}")))
            }
            sekas_client::Error::Internal(v) => Error::Rpc(vaelo::Status::internal(v.to_string())),
        }
    }
}
