// Copyright 2023 The Sekas Authors.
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
use std::time::Duration;

use futures::future::try_join_all;
use log::{debug, trace, warn};
use prost::Message;
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::*;
use sekas_rock::num::decode_u64;
use sekas_rock::time::timestamp_millis;
use sekas_schema::system::keys::{self, txn_lower_key};
use sekas_schema::system::{self, table};

use crate::metrics::CLIENT_TXN_RECORD_PAYLOAD_BYTES;
use crate::{Error, GroupClient, Result, RetryState, RouterGroupState, SekasClient, WriteBuilder};

const TXN_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default, Debug)]
pub struct TxnRecord {
    /// The txn unique id.
    pub start_version: u64,
    /// The state of txn record, the valid conversation is:
    ///
    /// RUNNING ------> ABORTED
    ///           +---> COMMITTED
    pub state: TxnState,
    /// The heartbeat of txn.
    pub heartbeat: u64,
    /// The commit version of txn, it only used when state is equals to
    /// COMMITTED.
    pub commit_version: Option<u64>,
    /// The async transaction deadline in milliseconds since epoch.
    pub deadline_ms: Option<u64>,
    /// The keys written by an async transaction.
    pub async_keys: Vec<AsyncTxnKey>,
}

#[derive(Default)]
struct TxnWriteRequest {
    hash_tag: u8,
    puts: Vec<PutRequest>,
    deletes: Vec<DeleteRequest>,
    phase: Option<&'static str>,
}

#[derive(Debug)]
pub struct TxnStateTable {
    client: SekasClient,
    timeout: Option<Duration>,
}

impl TxnStateTable {
    pub fn new(client: SekasClient, timeout: Option<Duration>) -> Self {
        TxnStateTable { client, timeout }
    }

    /// Begin a new transaction with the specified txn version.
    ///
    /// [`Error::InvalidArgument`] is returned if the specified txn has been
    /// committed or aborted.
    pub async fn begin_txn(&self, start_version: u64) -> Result<()> {
        let state_value = txn_state_value(TxnState::Running);
        let heartbeat_value = txn_u64_value(timestamp_millis());
        let hash_tag = system::txn::hash_tag(start_version);
        let request = TxnWriteRequest {
            phase: Some("begin"),
            hash_tag,
            puts: vec![
                WriteBuilder::new(keys::txn_state_key(hash_tag, start_version))
                    .expect_not_exists()
                    .take_prev_value()
                    .ensure_put(state_value),
                WriteBuilder::new(keys::txn_heartbeat_key(hash_tag, start_version))
                    .ensure_put(heartbeat_value),
            ],
            ..Default::default()
        };

        let (idx, cond_idx, prev_value) = match self.write(request).await {
            Err(Error::CasFailed(idx, cond_idx, prev_value)) => (idx, cond_idx, prev_value),
            Err(err) => return Err(err),
            Ok(_) => return Ok(()),
        };

        if idx != 0 || cond_idx != 0 {
            return Err(Error::Internal(format!("invalid cas failed response, idx {idx} and cond idx {cond_idx} are not expected").into()));
        }
        let Some(prev_value) = prev_value.as_ref().and_then(|v| v.content.as_ref()) else {
            return Err(Error::NotFound(format!("target txn {start_version}")));
        };

        let prev_state = parse_txn_state(prev_value)?;
        debug!("try begin txn {start_version}, but prev state is {}", prev_state.as_str_name());
        match prev_state {
            TxnState::Running => Ok(()),
            TxnState::Committed | TxnState::Aborted | TxnState::AsyncCommitting => {
                Err(Error::InvalidArgument(format!(
                    "txn {start_version}, txn already {}",
                    prev_state.as_str_name()
                )))
            }
        }
    }

    /// Update the txn heartbeat.
    pub async fn heartbeat(&self, start_version: u64) -> Result<()> {
        let heartbeat_value = txn_u64_value(timestamp_millis());
        let hash_tag = system::txn::hash_tag(start_version);
        let request = TxnWriteRequest {
            hash_tag,
            puts: vec![
                WriteBuilder::new(keys::txn_heartbeat_key(hash_tag, start_version))
                    .expect_exists()
                    .ensure_put(heartbeat_value),
            ],
            ..Default::default()
        };

        match self.write(request).await {
            Err(Error::CasFailed(_, _, _)) => {
                warn!("update txn {start_version} heartbeat, but the target txn is not exists");
                Ok(())
            }
            Err(err) => Err(err),
            Ok(_) => Ok(()),
        }
    }

    pub async fn begin_async_txn(
        &self,
        start_version: u64,
        deadline_ms: u64,
        keys: Vec<AsyncTxnKey>,
        total_size: u64,
    ) -> Result<()> {
        let hash_tag = system::txn::hash_tag(start_version);
        let keys_value =
            AsyncTxnKeys { key_count: keys.len() as u64, total_size, keys }.encode_to_vec();
        let request = TxnWriteRequest {
            phase: Some("begin"),
            hash_tag,
            puts: vec![
                WriteBuilder::new(keys::txn_state_key(hash_tag, start_version))
                    .expect_not_exists()
                    .take_prev_value()
                    .ensure_put(txn_state_value(TxnState::AsyncCommitting)),
                WriteBuilder::new(keys::txn_heartbeat_key(hash_tag, start_version))
                    .ensure_put(txn_u64_value(timestamp_millis())),
                WriteBuilder::new(keys::txn_deadline_key(hash_tag, start_version))
                    .ensure_put(txn_u64_value(deadline_ms)),
                WriteBuilder::new(keys::txn_keys_key(hash_tag, start_version))
                    .ensure_put(keys_value),
            ],
            ..Default::default()
        };

        let (idx, cond_idx, prev_value) = match self.write(request).await {
            Err(Error::CasFailed(idx, cond_idx, prev_value)) => (idx, cond_idx, prev_value),
            Err(err) => return Err(err),
            Ok(_) => return Ok(()),
        };

        if idx != 0 || cond_idx != 0 {
            return Err(Error::Internal(format!("invalid cas failed response, idx {idx} and cond idx {cond_idx} are not expected").into()));
        }
        let Some(prev_value) = prev_value.as_ref().and_then(|v| v.content.as_ref()) else {
            return Err(Error::NotFound(format!("target txn {start_version}")));
        };
        let prev_state = parse_txn_state(prev_value)?;
        if prev_state == TxnState::AsyncCommitting {
            Ok(())
        } else {
            Err(Error::InvalidArgument(format!(
                "txn {start_version}, txn already {}",
                prev_state.as_str_name()
            )))
        }
    }

    /// Commit the transaction specified by `start_version`.
    ///
    /// [`Error::InvalidArgument`] is returned if the specified start version
    /// has been aborted.
    pub async fn commit_txn(&self, start_version: u64, commit_version: u64) -> Result<()> {
        debug_assert!(start_version < commit_version);

        let hash_tag = system::txn::hash_tag(start_version);
        let request = TxnWriteRequest {
            phase: Some("commit"),
            hash_tag,
            puts: vec![
                WriteBuilder::new(keys::txn_state_key(hash_tag, start_version))
                    .expect_value(txn_state_value(TxnState::Running))
                    .take_prev_value()
                    .ensure_put(txn_state_value(TxnState::Committed)),
                WriteBuilder::new(keys::txn_commit_key(hash_tag, start_version))
                    .ensure_put(txn_u64_value(commit_version)),
                WriteBuilder::new(keys::txn_heartbeat_key(hash_tag, start_version))
                    .ensure_put(txn_u64_value(timestamp_millis())),
            ],
            ..Default::default()
        };

        let (idx, cond_idx, prev_value) = match self.write(request).await {
            Err(Error::CasFailed(idx, cond_idx, prev_value)) => (idx, cond_idx, prev_value),
            Err(err) => return Err(err),
            Ok(_) => return Ok(()),
        };

        if idx != 0 || cond_idx != 0 {
            return Err(Error::Internal(format!("invalid cas failed response, idx {idx} and cond idx {cond_idx} are not expected").into()));
        }
        let Some(prev_value) = prev_value.as_ref().and_then(|v| v.content.as_ref()) else {
            return Err(Error::NotFound(format!("target txn {start_version}")));
        };

        let prev_state = parse_txn_state(prev_value)?;
        debug!("try commit txn {start_version}, but prev state is {}", prev_state.as_str_name());
        match prev_state {
            TxnState::Running => Err(Error::Internal(
                "invalid cas failed response, the expect value is TxnState::Running, but failed"
                    .to_string()
                    .into(),
            )),
            TxnState::Committed => {
                // ATTN: here assumes that only one could commit a txn, so the commit version is
                // always equals.
                Ok(())
            }
            TxnState::Aborted => {
                Err(Error::InvalidArgument(format!("txn {start_version}, txn already aborted")))
            }
            TxnState::AsyncCommitting => {
                Err(Error::InvalidArgument(format!("txn {start_version}, txn is async committing")))
            }
        }
    }

    pub async fn commit_async_txn(&self, start_version: u64, commit_version: u64) -> Result<()> {
        self.commit_txn_with_expected_state(
            start_version,
            commit_version,
            TxnState::AsyncCommitting,
        )
        .await
    }

    /// Get the corresponding txn record.
    pub async fn get_txn_record(&self, start_version: u64) -> Result<Option<TxnRecord>> {
        trace!("get txn record, start version: {}", start_version);
        let hash_tag = system::txn::hash_tag(start_version);
        let txn_prefix = keys::txn_prefix(hash_tag, start_version);
        let scan_resp = self.scan_txn_keys(&txn_prefix, start_version).await?;
        parse_txn_record(hash_tag, start_version, scan_resp.data)
    }

    /// Abort the transaction specified by `start_version`.
    ///
    /// [`Error::InvalidArgument`] is returned if the specified txn has been
    /// committed.
    pub async fn abort_txn(&self, start_version: u64) -> Result<()> {
        self.abort_running_txn(start_version, None).await.map(|_| ())
    }

    /// Abort a running transaction only if its heartbeat still matches the
    /// observed record. Returns false if the heartbeat changed.
    pub async fn abort_txn_if_heartbeat_unchanged(
        &self,
        start_version: u64,
        heartbeat: u64,
    ) -> Result<bool> {
        self.abort_running_txn(start_version, Some(heartbeat)).await
    }

    async fn abort_running_txn(
        &self,
        start_version: u64,
        expected_heartbeat: Option<u64>,
    ) -> Result<bool> {
        let expect_state_value = txn_state_value(TxnState::Running);
        let state_value = txn_state_value(TxnState::Aborted);
        let heartbeat_value = txn_u64_value(timestamp_millis());
        let hash_tag = system::txn::hash_tag(start_version);
        let mut heartbeat = WriteBuilder::new(keys::txn_heartbeat_key(hash_tag, start_version));
        if let Some(expected) = expected_heartbeat {
            heartbeat = heartbeat.expect_value(txn_u64_value(expected));
        }
        let request = TxnWriteRequest {
            hash_tag,
            puts: vec![
                WriteBuilder::new(keys::txn_state_key(hash_tag, start_version))
                    .expect_value(expect_state_value)
                    .take_prev_value()
                    .ensure_put(state_value),
                heartbeat.ensure_put(heartbeat_value),
            ],
            ..Default::default()
        };

        let (idx, cond_idx, prev_value) = match self.write(request).await {
            Err(Error::CasFailed(idx, cond_idx, prev_value)) => (idx, cond_idx, prev_value),
            Err(err) => return Err(err),
            Ok(_) => return Ok(true),
        };

        if idx == 1 && cond_idx == 0 && expected_heartbeat.is_some() {
            return Ok(false);
        }
        if idx != 0 || cond_idx != 0 {
            return Err(Error::Internal(format!("invalid cas failed response, idx {idx} and cond idx {cond_idx} are not expected").into()));
        }
        let Some(prev_value) = prev_value.as_ref().and_then(|v| v.content.as_ref()) else {
            return Err(Error::NotFound(format!("target txn {start_version}")));
        };

        let prev_state = parse_txn_state(prev_value)?;
        debug!("try abort txn {start_version}, but prev state is {}", prev_state.as_str_name());
        match prev_state {
            TxnState::Running => Err(Error::Internal(
                "invalid cas failed response, the expect value is TxnState::Running, but failed"
                    .to_string()
                    .into(),
            )),
            TxnState::Committed => {
                Err(Error::InvalidArgument(format!("txn {start_version}, txn already committed")))
            }
            TxnState::Aborted => Ok(true),
            TxnState::AsyncCommitting => {
                Err(Error::InvalidArgument(format!("txn {start_version}, txn is async committing")))
            }
        }
    }

    pub async fn abort_async_txn(&self, start_version: u64) -> Result<()> {
        self.abort_txn_with_expected_state(start_version, TxnState::AsyncCommitting).await
    }

    pub async fn abort_txn_if_absent(&self, start_version: u64) -> Result<TxnState> {
        let hash_tag = system::txn::hash_tag(start_version);
        let request = TxnWriteRequest {
            hash_tag,
            puts: vec![
                WriteBuilder::new(keys::txn_state_key(hash_tag, start_version))
                    .expect_not_exists()
                    .take_prev_value()
                    .ensure_put(txn_state_value(TxnState::Aborted)),
                WriteBuilder::new(keys::txn_heartbeat_key(hash_tag, start_version))
                    .ensure_put(txn_u64_value(timestamp_millis())),
            ],
            ..Default::default()
        };

        match self.write(request).await {
            Ok(_) => Ok(TxnState::Aborted),
            Err(Error::CasFailed(0, 0, Some(prev_value))) => {
                let Some(content) = prev_value.content.as_ref() else {
                    return Err(Error::NotFound(format!("target txn {start_version}")));
                };
                parse_txn_state(content)
            }
            Err(err) => Err(err),
        }
    }

    pub async fn resolve_async_txn(&self, start_version: u64) -> Result<TxnRecord> {
        self.resolve_async_txn_inner(start_version, true).await
    }

    pub async fn try_commit_async_txn(&self, start_version: u64) -> Result<TxnRecord> {
        self.resolve_async_txn_inner(start_version, false).await
    }

    /// Recover an async transaction using a record the caller has already read.
    pub async fn resolve_async_txn_record(&self, record: TxnRecord) -> Result<TxnRecord> {
        self.recover_async_txn(record, true).await
    }

    async fn resolve_async_txn_inner(
        &self,
        start_version: u64,
        abort_after_deadline: bool,
    ) -> Result<TxnRecord> {
        let Some(record) = self.get_txn_record(start_version).await? else {
            return Err(Error::NotFound(format!("target txn {start_version}")));
        };
        self.recover_async_txn(record, abort_after_deadline).await
    }

    async fn recover_async_txn(
        &self,
        record: TxnRecord,
        abort_after_deadline: bool,
    ) -> Result<TxnRecord> {
        if record.state != TxnState::AsyncCommitting {
            return Ok(record);
        }

        let start_version = record.start_version;
        let found = self.query_async_intents(start_version, &record.async_keys).await?;
        if found.len() == record.async_keys.len() {
            let commit_version = found
                .iter()
                .map(|found| found.candidate_version)
                .max()
                .unwrap_or(start_version.saturating_add(1));
            match self.commit_async_txn(start_version, commit_version).await {
                Ok(()) | Err(Error::InvalidArgument(_)) => {}
                Err(err) => return Err(err),
            }
            return self
                .get_txn_record(start_version)
                .await?
                .ok_or_else(|| Error::NotFound(format!("target txn {start_version}")));
        }

        if abort_after_deadline && record.deadline_ms.unwrap_or_default() <= timestamp_millis() {
            match self.abort_async_txn(start_version).await {
                Ok(()) | Err(Error::InvalidArgument(_)) => {}
                Err(err) => return Err(err),
            }
            return self
                .get_txn_record(start_version)
                .await?
                .ok_or_else(|| Error::NotFound(format!("target txn {start_version}")));
        }

        Ok(record)
    }
}

impl TxnStateTable {
    async fn query_async_intents(
        &self,
        start_version: u64,
        keys: &[AsyncTxnKey],
    ) -> Result<Vec<QueryIntentFound>> {
        let mut retry = RetryState::new(self.timeout.unwrap_or(TXN_TIMEOUT));
        loop {
            match self.query_async_intents_once(start_version, keys, &retry).await {
                Ok(found) => return Ok(found),
                Err(err) => retry.retry_routed(self.client.router(), err).await?,
            }
        }
    }

    async fn query_async_intents_once(
        &self,
        start_version: u64,
        keys: &[AsyncTxnKey],
        retry: &RetryState,
    ) -> Result<Vec<QueryIntentFound>> {
        let mut groups: Vec<(Arc<RouterGroupState>, Vec<ShardKey>)> = Vec::new();
        let routes = self
            .client
            .router()
            .locate_keys(
                keys.iter().map(|key| (key.table_id, key.user_key.as_slice())),
                retry.deadline(),
            )
            .await?;
        for (key, route) in keys.iter().zip(routes) {
            let group_state = route.group;
            let shard_key = ShardKey { shard_id: route.shard.id, user_key: key.user_key.clone() };
            if let Some((group, shard_keys)) =
                groups.iter_mut().find(|(group, _)| group.id == group_state.id)
            {
                if group_state.epoch < group.epoch {
                    *group = group_state;
                }
                shard_keys.push(shard_key);
            } else {
                groups.push((group_state, vec![shard_key]));
            }
        }

        let queries = groups.into_iter().map(|(group_state, shard_keys)| {
            let client = self.client.clone();
            let timeout = retry.timeout();
            async move {
                let mut group_client = GroupClient::routed(&group_state, client);
                group_client.set_timeout_opt(timeout);
                let req = QueryIntentRequest { start_version, shard_keys };
                match group_client.request(&Request::QueryIntent(req)).await? {
                    Response::QueryIntent(resp) => Ok(resp.shard_keys),
                    _ => Err(Error::Internal(
                        "invalid response type, QueryIntent is required".into(),
                    )),
                }
            }
        });

        let mut found = Vec::new();
        for results in try_join_all(queries).await? {
            for result in results {
                if let Some(intent) = result.into_result()? {
                    found.push(intent);
                }
            }
        }
        Ok(found)
    }

    async fn commit_txn_with_expected_state(
        &self,
        start_version: u64,
        commit_version: u64,
        expected_state: TxnState,
    ) -> Result<()> {
        debug_assert!(start_version < commit_version);

        let hash_tag = system::txn::hash_tag(start_version);
        let request = TxnWriteRequest {
            phase: Some("commit"),
            hash_tag,
            puts: vec![
                WriteBuilder::new(keys::txn_state_key(hash_tag, start_version))
                    .expect_value(txn_state_value(expected_state))
                    .take_prev_value()
                    .ensure_put(txn_state_value(TxnState::Committed)),
                WriteBuilder::new(keys::txn_commit_key(hash_tag, start_version))
                    .ensure_put(txn_u64_value(commit_version)),
                WriteBuilder::new(keys::txn_heartbeat_key(hash_tag, start_version))
                    .ensure_put(txn_u64_value(timestamp_millis())),
            ],
            ..Default::default()
        };

        let (idx, cond_idx, prev_value) = match self.write(request).await {
            Err(Error::CasFailed(idx, cond_idx, prev_value)) => (idx, cond_idx, prev_value),
            Err(err) => return Err(err),
            Ok(_) => return Ok(()),
        };

        if idx != 0 || cond_idx != 0 {
            return Err(Error::Internal(format!("invalid cas failed response, idx {idx} and cond idx {cond_idx} are not expected").into()));
        }
        let Some(prev_value) = prev_value.as_ref().and_then(|v| v.content.as_ref()) else {
            return Err(Error::NotFound(format!("target txn {start_version}")));
        };

        match parse_txn_state(prev_value)? {
            TxnState::Committed => Ok(()),
            TxnState::Aborted => {
                Err(Error::InvalidArgument(format!("txn {start_version}, txn already aborted")))
            }
            state => Err(Error::InvalidArgument(format!(
                "txn {start_version}, expect {}, but got {}",
                expected_state.as_str_name(),
                state.as_str_name()
            ))),
        }
    }

    async fn abort_txn_with_expected_state(
        &self,
        start_version: u64,
        expected_state: TxnState,
    ) -> Result<()> {
        let hash_tag = system::txn::hash_tag(start_version);
        let request = TxnWriteRequest {
            hash_tag,
            puts: vec![
                WriteBuilder::new(keys::txn_state_key(hash_tag, start_version))
                    .expect_value(txn_state_value(expected_state))
                    .take_prev_value()
                    .ensure_put(txn_state_value(TxnState::Aborted)),
                WriteBuilder::new(keys::txn_heartbeat_key(hash_tag, start_version))
                    .ensure_put(txn_u64_value(timestamp_millis())),
            ],
            ..Default::default()
        };

        let (idx, cond_idx, prev_value) = match self.write(request).await {
            Err(Error::CasFailed(idx, cond_idx, prev_value)) => (idx, cond_idx, prev_value),
            Err(err) => return Err(err),
            Ok(_) => return Ok(()),
        };

        if idx != 0 || cond_idx != 0 {
            return Err(Error::Internal(format!("invalid cas failed response, idx {idx} and cond idx {cond_idx} are not expected").into()));
        }
        let Some(prev_value) = prev_value.as_ref().and_then(|v| v.content.as_ref()) else {
            return Err(Error::NotFound(format!("target txn {start_version}")));
        };

        match parse_txn_state(prev_value)? {
            TxnState::Aborted => Ok(()),
            TxnState::Committed => {
                Err(Error::InvalidArgument(format!("txn {start_version}, txn already committed")))
            }
            state => Err(Error::InvalidArgument(format!(
                "txn {start_version}, expect {}, but got {}",
                expected_state.as_str_name(),
                state.as_str_name()
            ))),
        }
    }
}

impl TxnStateTable {
    async fn scan_txn_keys(
        &self,
        txn_prefix: &[u8],
        start_version: u64,
    ) -> Result<ShardScanResponse> {
        let router = self.client.router();
        let mut retry_state = RetryState::new(TXN_TIMEOUT);
        loop {
            let route = router
                .locate_key(table::txn_table_id(), txn_prefix, retry_state.deadline())
                .await?;
            let (group_state, shard_desc) = (route.group, route.shard);
            trace!(
                "scan txn keys, group: {} shard {}, version: {}",
                group_state.id, shard_desc.id, start_version
            );

            let mut group_client = GroupClient::routed(&group_state, self.client.clone());
            group_client.set_timeout_opt(retry_state.timeout());

            let request = Request::Scan(ShardScanRequest {
                shard_id: shard_desc.id,
                start_version: system::txn::TXN_MAX_VERSION,
                prefix: Some(txn_prefix.to_vec()),
                ..Default::default()
            });
            match group_client.request(&request).await {
                Ok(Response::Scan(resp)) => return Ok(resp),
                Ok(_) => {
                    return Err(Error::Internal("invalid response type, Scan is required".into()));
                }
                Err(err) => retry_state.retry_routed(self.client.router(), err).await?,
            }
        }
    }

    async fn write(&self, request: TxnWriteRequest) -> Result<()> {
        let mut retry_state = RetryState::with_timeout_opt(self.timeout);
        loop {
            match self.write_inner(&request, retry_state.timeout()).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    trace!("write txn request: {err:?}");
                    retry_state.retry_routed(self.client.router(), err).await?;
                }
            }
        }
    }

    async fn write_inner(&self, write: &TxnWriteRequest, timeout: Option<Duration>) -> Result<()> {
        let router = self.client.router();
        let key = txn_lower_key(write.hash_tag);
        let retry = RetryState::with_timeout_opt(timeout);
        let route = router.locate_key(table::txn_table_id(), &key, retry.deadline()).await?;
        let (group_state, shard_desc) = (route.group, route.shard);

        #[cfg(debug_assertions)]
        check_txn_writes_in_shards(write, &shard_desc);

        let mut group_client = GroupClient::routed(&group_state, self.client.clone());
        group_client.set_timeout_opt(retry.timeout());

        let request = ShardWriteRequest {
            shard_id: shard_desc.id,
            deletes: write.deletes.clone(),
            puts: write.puts.clone(),
        };
        if let Some(phase) = write.phase {
            CLIENT_TXN_RECORD_PAYLOAD_BYTES
                .with_label_values(&[phase, "sent"])
                .inc_by(request.encoded_len() as u64);
        }
        match group_client.request(&Request::Write(request)).await? {
            Response::Write(resp) => {
                if let Some(phase) = write.phase {
                    CLIENT_TXN_RECORD_PAYLOAD_BYTES
                        .with_label_values(&[phase, "received"])
                        .inc_by(resp.encoded_len() as u64);
                }
                if resp.deletes.len() != write.deletes.len() || resp.puts.len() != write.puts.len()
                {
                    return Err(Error::Internal("invalid transaction write result count".into()));
                }
                resp.into_result().map_err(Error::from)
            }
            _ => Err(crate::Error::Internal("invalid response type, Write is required".into())),
        }
    }
}

fn parse_txn_record(
    hash_tag: u8,
    start_version: u64,
    values: Vec<ValueSet>,
) -> Result<Option<TxnRecord>> {
    let txn_commit_key = keys::txn_commit_key(hash_tag, start_version);
    let txn_deadline_key = keys::txn_deadline_key(hash_tag, start_version);
    let txn_heartbeat_key = keys::txn_heartbeat_key(hash_tag, start_version);
    let txn_keys_key = keys::txn_keys_key(hash_tag, start_version);
    let txn_state_key = keys::txn_state_key(hash_tag, start_version);

    if values.is_empty() {
        return Ok(None);
    }

    let mut txn_record = TxnRecord { start_version, ..Default::default() };
    let mut has_heartbeat = false;
    let mut has_state = false;
    for value_set in values {
        if value_set.user_key == txn_commit_key {
            txn_record.commit_version = Some(parse_txn_value(&value_set, parse_u64)?);
        } else if value_set.user_key == txn_deadline_key {
            txn_record.deadline_ms = Some(parse_txn_value(&value_set, parse_u64)?);
        } else if value_set.user_key == txn_heartbeat_key {
            txn_record.heartbeat = parse_txn_value(&value_set, parse_u64)?;
            has_heartbeat = true;
        } else if value_set.user_key == txn_keys_key {
            txn_record.async_keys = parse_txn_value(&value_set, parse_async_txn_keys)?;
        } else if value_set.user_key == txn_state_key {
            txn_record.state = parse_txn_value(&value_set, parse_txn_state)?;
            has_state = true;
        } else {
            return Err(Error::Internal(
                format!(
                    "unknown txn record key {:?}, start version: {start_version}",
                    value_set.user_key
                )
                .into(),
            ));
        }
    }

    if !has_heartbeat || !has_state {
        return Err(Error::Internal(
            format!("txn record misses heartbeat or state, start version: {start_version}").into(),
        ));
    }
    Ok(Some(txn_record))
}

fn parse_u64(bytes: &[u8]) -> Result<u64> {
    decode_u64(bytes).ok_or_else(|| {
        Error::Internal(
            format!("8 bytes is required to parse u64, but got {} bytes", bytes.len()).into(),
        )
    })
}

fn parse_txn_state(bytes: &[u8]) -> Result<TxnState> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(TxnState::from_str_name)
        .ok_or_else(|| Error::Internal(format!("unknown txn state value: {bytes:?}").into()))
}

fn parse_async_txn_keys(bytes: &[u8]) -> Result<Vec<AsyncTxnKey>> {
    let keys = AsyncTxnKeys::decode(bytes)
        .map_err(|err| Error::Internal(format!("decode async txn keys: {err}").into()))?;
    if keys.key_count != keys.keys.len() as u64 {
        return Err(Error::Internal(
            format!(
                "async txn key count mismatch, expect {}, got {}",
                keys.key_count,
                keys.keys.len()
            )
            .into(),
        ));
    }
    Ok(keys.keys)
}

fn parse_txn_value<Fn, T>(value_set: &ValueSet, parser: Fn) -> Result<T>
where
    Fn: FnOnce(&[u8]) -> Result<T>,
{
    value_set
        .values
        .first()
        .and_then(|v| v.content.as_ref())
        .ok_or_else(|| Error::Internal("at lease a value in scan value set is required".into()))
        .map(Vec::as_slice)
        .and_then(parser)
}

#[inline]
fn txn_state_value(state: TxnState) -> Vec<u8> {
    state.as_str_name().as_bytes().to_vec()
}

#[inline]
fn txn_u64_value(val: u64) -> Vec<u8> {
    val.to_be_bytes().to_vec()
}

#[cfg(debug_assertions)]
fn check_txn_writes_in_shards(write: &TxnWriteRequest, shard: &ShardDesc) {
    use sekas_rock::ascii::escape_bytes;
    use sekas_schema::shard::{belong_to, end_key, start_key};

    for delete in &write.deletes {
        assert!(
            belong_to(shard, &delete.key),
            "check txn writes in shards: delete key {} is not in range [{}, {})",
            escape_bytes(&delete.key),
            escape_bytes(&start_key(shard)),
            escape_bytes(&end_key(shard))
        );
    }

    for put in &write.puts {
        assert!(
            belong_to(shard, &put.key),
            "check txn writes in shards: put key {} is not in range [{}, {})",
            escape_bytes(&put.key),
            escape_bytes(&start_key(shard)),
            escape_bytes(&end_key(shard))
        )
    }
}

#[cfg(test)]
mod tests {
    use sekas_schema::system::keys::{
        txn_commit_key, txn_heartbeat_key, txn_prefix, txn_state_key,
    };

    use super::*;

    #[test]
    fn encode_and_parse_value() {
        let states = vec![TxnState::Running, TxnState::Committed, TxnState::Aborted];
        for expect_state in states {
            let bytes = txn_state_value(expect_state);
            let state = parse_txn_state(&bytes);
            assert!(
                matches!(state, Ok(state) if state == expect_state),
                "expect state: {}, but got {state:?}",
                expect_state.as_str_name()
            );
        }

        let val = parse_u64(&txn_u64_value(u64::MAX)).unwrap();
        assert_eq!(val, u64::MAX);
        let val = parse_u64(&txn_u64_value(0)).unwrap();
        assert_eq!(val, 0);
    }

    #[test]
    fn parse_empty_txn_record() {
        let result = parse_txn_record(1, 1, vec![]);
        assert!(matches!(result, Ok(None)));
    }

    #[test]
    fn parse_begin_txn_record() {
        let hash_tag = 1;
        let txn_id = 123;
        let state_key = txn_state_key(hash_tag, txn_id);
        let heartbeat_key = txn_heartbeat_key(hash_tag, txn_id);
        let values = vec![
            ValueSet {
                user_key: heartbeat_key.clone(),
                values: vec![
                    Value::with_value(txn_u64_value(123), 1), // heartbeat.
                ],
            },
            ValueSet {
                user_key: state_key.clone(),
                values: vec![
                    Value::with_value(txn_state_value(TxnState::Running), 1), // state
                ],
            },
        ];

        let txn_record =
            parse_txn_record(hash_tag, txn_id, values).expect("no error").expect("value exists");
        assert_eq!(txn_record.heartbeat, 123);
        assert_eq!(txn_record.state, TxnState::Running);
    }

    #[test]
    fn parse_commit_txn_record() {
        let hash_tag = 1;
        let txn_id = 123;
        let commit_key = txn_commit_key(hash_tag, txn_id);
        let state_key = txn_state_key(hash_tag, txn_id);
        let heartbeat_key = txn_heartbeat_key(hash_tag, txn_id);
        let values = vec![
            ValueSet {
                user_key: commit_key.clone(),
                values: vec![
                    Value::with_value(txn_u64_value(321), 1), // commit version.
                ],
            },
            ValueSet {
                user_key: heartbeat_key.clone(),
                values: vec![
                    Value::with_value(txn_u64_value(123), 1), // heartbeat.
                ],
            },
            ValueSet {
                user_key: state_key.clone(),
                values: vec![
                    Value::with_value(txn_state_value(TxnState::Running), 1), // state
                ],
            },
        ];

        let txn_record =
            parse_txn_record(hash_tag, txn_id, values).expect("no error").expect("value exists");
        assert_eq!(txn_record.commit_version, Some(321));
        assert_eq!(txn_record.heartbeat, 123);
        assert_eq!(txn_record.state, TxnState::Running);
    }

    #[test]
    fn parse_abort_txn_record() {
        let hash_tag = 1;
        let txn_id = 123;
        let state_key = txn_state_key(hash_tag, txn_id);
        let heartbeat_key = txn_heartbeat_key(hash_tag, txn_id);
        let values = vec![
            ValueSet {
                user_key: heartbeat_key.clone(),
                values: vec![
                    Value::with_value(txn_u64_value(123), 1), // heartbeat.
                ],
            },
            ValueSet {
                user_key: state_key.clone(),
                values: vec![
                    Value::with_value(txn_state_value(TxnState::Aborted), 1), // state
                ],
            },
        ];

        let txn_record =
            parse_txn_record(hash_tag, txn_id, values).expect("no error").expect("value exists");
        assert_eq!(txn_record.heartbeat, 123);
        assert_eq!(txn_record.state, TxnState::Aborted);
    }

    #[test]
    fn parse_partial_txn_record() {
        let hash_tag = 1;
        let txn_id = 123;
        let state_key = txn_state_key(hash_tag, txn_id);
        let values = vec![ValueSet {
            user_key: state_key.clone(),
            values: vec![
                Value::with_value(txn_state_value(TxnState::Running), 1), // state
            ],
        }];

        let result = parse_txn_record(hash_tag, txn_id, values);
        assert!(matches!(result, Err(Error::Internal(_))));
    }

    #[test]
    fn parse_txn_record_consume_all_keys() {
        let hash_tag = 1;
        let txn_id = 123;
        let state_key = txn_state_key(hash_tag, txn_id);
        let heartbeat_key = txn_heartbeat_key(hash_tag, txn_id);
        let mut other_key = txn_prefix(hash_tag, txn_id);
        other_key.extend_from_slice(b"zzzz");
        let values = vec![
            ValueSet {
                user_key: heartbeat_key.clone(),
                values: vec![
                    Value::with_value(txn_u64_value(123), 1), // heartbeat.
                ],
            },
            ValueSet {
                user_key: state_key.clone(),
                values: vec![
                    Value::with_value(txn_state_value(TxnState::Aborted), 1), // state
                ],
            },
            ValueSet {
                user_key: other_key,
                values: vec![
                    Value::with_value(txn_state_value(TxnState::Aborted), 1), // state
                ],
            },
        ];

        let result = parse_txn_record(hash_tag, txn_id, values);
        assert!(matches!(result, Err(Error::Internal(_))));
    }
}
