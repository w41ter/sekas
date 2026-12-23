// Copyright 2023-present The Engula Authors.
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

mod desc;
mod error;
mod group_metadata;
mod move_shard;
mod request;
mod txn;
mod value;
mod write;

pub use group_metadata::GroupMetadata;

/// Keyword carried by an `AllocReplica` invalid-argument error when the
/// request's group epoch no longer matches the authoritative root metadata.
pub const ALLOC_REPLICA_EPOCH_NOT_MATCH_KEYWORD: &str = "epoch not match";

/// Maximum encoded size of one RPC message. 64MiB.
pub const MAX_RPC_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

/// Maximum size of one user value.
pub const MAX_VALUE_SIZE: usize = 10 * 1024;

/// Maximum aggregate key, value and condition payload buffered by one
/// transaction.
pub const MAX_TXN_SIZE: usize = 10 * 1024 * 1024;

pub mod server {
    pub mod v1 {
        #![allow(clippy::all)]
        include!(concat!(env!("OUT_DIR"), "/sekas.server.v1.rs"));

        /// A helper enum to hold both [`PutRequest`] and [`DeleteRequest`].
        #[derive(Clone, Debug)]
        pub enum WriteRequest {
            Put(PutRequest),
            Delete(DeleteRequest),
        }
    }
}

impl server::v1::WriteResult {
    #[inline]
    pub fn ok(response: server::v1::WriteResponse) -> Self {
        use server::v1::write_result::Result;

        Self { result: Some(Result::Response(response)) }
    }

    #[inline]
    pub fn err(error: server::v1::Error) -> Self {
        use server::v1::write_result::Result;

        Self { result: Some(Result::Error(error)) }
    }

    #[inline]
    pub fn into_result(self) -> std::result::Result<server::v1::WriteResponse, server::v1::Error> {
        use server::v1::write_result::Result;

        match self.result {
            Some(Result::Response(response)) => Ok(response),
            Some(Result::Error(error)) => Err(error),
            None => Err(server::v1::Error::status(
                vaelo::StatusCode::Internal.as_i32(),
                "WriteResult::result is None",
            )),
        }
    }
}

impl server::v1::LocateRefresh {
    /// A negative observation fences the rejected route and older versions in
    /// its group. A move can change the group while preserving the shard ID.
    pub fn accepts(&self, shard_id: u64, group_id: u64, epoch: u64) -> bool {
        let Some(rejected) = &self.rejected_group else { return false };
        if group_id == rejected.group_id {
            epoch >= self.min_group_epoch.unwrap_or(rejected.epoch).max(rejected.epoch)
                && (shard_id != self.rejected_shard_id || epoch > rejected.epoch)
        } else {
            shard_id != self.rejected_shard_id || epoch > rejected.epoch
        }
    }
}

impl server::v1::IntentResult {
    #[inline]
    pub fn ok() -> Self {
        use server::v1::intent_result::Result;

        Self { result: Some(Result::Success(server::v1::IntentSuccess {})) }
    }

    #[inline]
    pub fn err(error: server::v1::Error) -> Self {
        use server::v1::intent_result::Result;

        Self { result: Some(Result::Error(error)) }
    }

    #[inline]
    pub fn into_result(self) -> std::result::Result<(), server::v1::Error> {
        use server::v1::intent_result::Result;

        match self.result {
            Some(Result::Success(_)) => Ok(()),
            Some(Result::Error(error)) => Err(error),
            None => Err(server::v1::Error::status(
                vaelo::StatusCode::Internal.as_i32(),
                "IntentResult::result is None",
            )),
        }
    }
}

impl server::v1::QueryIntentResult {
    #[inline]
    pub fn found(found: server::v1::QueryIntentFound) -> Self {
        use server::v1::query_intent_result::Result;

        Self { result: Some(Result::Found(found)) }
    }

    #[inline]
    pub fn missing() -> Self {
        use server::v1::query_intent_result::Result;

        Self { result: Some(Result::Missing(server::v1::QueryIntentMissing {})) }
    }

    #[inline]
    pub fn err(error: server::v1::Error) -> Self {
        use server::v1::query_intent_result::Result;

        Self { result: Some(Result::Error(error)) }
    }

    #[inline]
    pub fn into_result(
        self,
    ) -> std::result::Result<Option<server::v1::QueryIntentFound>, server::v1::Error> {
        use server::v1::query_intent_result::Result;

        match self.result {
            Some(Result::Found(found)) => Ok(Some(found)),
            Some(Result::Missing(_)) => Ok(None),
            Some(Result::Error(error)) => Err(error),
            None => Err(server::v1::Error::status(
                vaelo::StatusCode::Internal.as_i32(),
                "QueryIntentResult::result is None",
            )),
        }
    }
}

const SHARD_UPDATE_DELTA: u64 = 1 << 32;
const CONFIG_CHANGE_DELTA: u64 = 1;

/// A type to present epoch.
pub struct Epoch(pub u64);

impl Epoch {
    #[inline]
    pub fn shard_epoch(&self) -> u32 {
        (self.0 >> 32) as u32
    }

    #[inline]
    pub fn config_epoch(&self) -> u32 {
        self.0 as u32
    }

    #[inline]
    pub fn apply_shard_delta(&self) -> Self {
        Epoch(self.0 + SHARD_UPDATE_DELTA)
    }

    #[inline]
    pub fn apply_config_delta(&self) -> Self {
        Epoch(self.0 + CONFIG_CHANGE_DELTA)
    }
}

impl std::fmt::Display for Epoch {
    #[inline]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.shard_epoch(), self.config_epoch())
    }
}

#[inline]
pub fn apply_config_delta(epoch: u64) -> u64 {
    Epoch(epoch).apply_config_delta().0
}

#[inline]
pub fn apply_shard_delta(epoch: u64) -> u64 {
    Epoch(epoch).apply_shard_delta().0
}
