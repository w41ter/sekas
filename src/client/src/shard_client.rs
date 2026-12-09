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

use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::*;
use sekas_schema::system::txn::TXN_MAX_VERSION;

use crate::group_client::GroupClient;
use crate::retry::RetryState;
use crate::{Error, Result, SekasClient, WriteBuilder};

/// FIXME(walter) refactor it!
/// `ShardClient` wraps `GroupClient` and provides retry for shard-related
/// functions.
///
/// Since it will retry all requests in the current group, the user must ensure
/// that the shard will not be migrated during the request process.
pub struct ShardClient {
    group_id: u64,
    shard_id: u64,
    client: SekasClient,
}

impl ShardClient {
    pub fn new(group_id: u64, shard_id: u64, client: SekasClient) -> Self {
        ShardClient { group_id, shard_id, client }
    }

    pub async fn prefix_list(&self, prefix: &[u8]) -> Result<Vec<Vec<u8>>> {
        let mut retry_state = RetryState::default();

        loop {
            match self.prefix_list_inner(prefix).await {
                Ok(value) => return Ok(value),
                Err(err) => {
                    retry_state.retry_routed(self.client.router(), err).await?;
                }
            }
        }
    }

    pub async fn delete(&self, key: &[u8]) -> Result<()> {
        let mut retry_state = RetryState::default();

        loop {
            match self.delete_inner(key).await {
                Ok(_) => return Ok(()),
                Err(err) => {
                    retry_state.retry_routed(self.client.router(), err).await?;
                }
            }
        }
    }

    pub async fn pull(
        &self,
        last_key: Option<Vec<u8>>,
        limit_bytes: usize,
    ) -> Result<Vec<ValueSet>> {
        let req = Request::Scan(ShardScanRequest {
            shard_id: self.shard_id,
            start_version: sekas_schema::system::txn::TXN_INTENT_VERSION,
            prefix: None,
            limit: 0,
            limit_bytes: limit_bytes as u64,
            exclude_start_key: true,
            exclude_end_key: false,
            // Entering the pulling step persists an empty checkpoint before any
            // key is ingested. None asks the server to start at the shard range
            // boundary; Some(empty) would be outside a nonzero-start shard.
            start_key: initial_pull_cursor(last_key),
            end_key: None,
            include_raw_data: true,
            ignore_txn_intent: true,
            allow_scan_moving_shard: true,
        });
        let mut client = GroupClient::lazy(self.group_id, self.client.clone());
        match client.request(&req).await? {
            Response::Scan(ShardScanResponse { data, .. }) => Ok(data),
            _ => Err(Error::Internal(
                "invalid response type, `ShardScanResponse` is required".into(),
            )),
        }
    }

    async fn prefix_list_inner(&self, prefix: &[u8]) -> Result<Vec<Vec<u8>>> {
        let req = Request::Scan(ShardScanRequest {
            shard_id: self.shard_id,
            prefix: Some(prefix.to_owned()),
            start_version: TXN_MAX_VERSION,
            ..Default::default()
        });
        let mut client = GroupClient::lazy(self.group_id, self.client.clone());
        match client.request(&req).await? {
            Response::Scan(ShardScanResponse { data, .. }) => Ok(data
                .into_iter()
                .flat_map(|v| v.values.into_iter().filter_map(|v| v.content))
                .collect()),
            _ => Err(Error::Internal(
                "invalid response type, `ShardScanResponse` is required".into(),
            )),
        }
    }

    async fn delete_inner(&self, key: &[u8]) -> Result<()> {
        let req = Request::Write(ShardWriteRequest {
            shard_id: self.shard_id,
            deletes: vec![WriteBuilder::new(key.to_owned()).ensure_delete()],
            ..Default::default()
        });
        let mut client = GroupClient::lazy(self.group_id, self.client.clone());
        client.request(&req).await?;
        Ok(())
    }
}

fn initial_pull_cursor(last_key: Option<Vec<u8>>) -> Option<Vec<u8>> {
    last_key.filter(|key| !key.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn initial_migration_checkpoint_uses_shard_boundary() {
        assert_eq!(initial_pull_cursor(Some(vec![])), None);
        assert_eq!(initial_pull_cursor(None), None);
        assert_eq!(
            initial_pull_cursor(Some(b"key-after-boundary".to_vec())),
            Some(b"key-after-boundary".to_vec())
        );
    }
}
