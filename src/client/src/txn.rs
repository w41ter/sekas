// Copyright 2023-present The Sekas Authors.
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

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures::StreamExt;
use log::{trace, warn};
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::*;
use sekas_rock::num::decode_i64;
use sekas_runtime::sync::OnceCell;
use sekas_schema::system::txn::TXN_MAX_VERSION;
use tokio::sync::mpsc;

use crate::group_client::GroupClient;
use crate::metrics::*;
use crate::range::RangeStream;
use crate::retry::RetryState;
use crate::rpc::{Route, RouterGroupState};
use crate::trace::{TraceFutureExt, span_name};
use crate::{
    AppError, AppResult, Database, Error, RangeRequest, Result, SekasClient, TxnStateTable,
    record_latency,
};
const TXN_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);
const ASYNC_COMMIT_MAX_KEYS: usize = 63;
const ASYNC_COMMIT_MAX_SIZE: usize = 64 * 1024;

#[derive(Debug, Default, Clone, Copy)]
pub struct TxnReadOptions {
    /// Whether point reads should overlay writes buffered in this transaction.
    pub overlay_writes: bool,
}

#[derive(Debug, Default, Clone)]
pub struct WriteBatchResponse {
    /// The version of this batch.
    pub version: u64,
    /// The prev value of the target key.
    ///
    /// Only for the requests with `take_prev_value`.
    pub deletes: Vec<Option<Value>>,
    /// The prev value of the target key.
    ///
    /// Only for the requests with `take_prev_value`.
    pub puts: Vec<Option<Value>>,
}

/// A structure to build write request.
pub struct WriteBuilder {
    /// The key to operate.
    key: Vec<u8>,
    /// The cas conditions.
    conditions: Vec<WriteCondition>,
    /// The TTL of key.
    ttl: Option<u64>,
    /// Whether to take prev values.
    take_prev_value: bool,
}

/// A structure to support snapshot-isolated transaction.
pub struct Txn {
    /// The database to submit transactions.
    db: Database,
    /// The deadline of this txn. The expired txn will be aborted.
    ///
    /// The default value is inherited from database, and it can be overwrite by
    /// [`Txn::set_timeout`].
    deadline: Option<Instant>,
    /// The transaction start version.
    start_version: OnceCell<u64>,
    /// Whether this transaction has observed a user snapshot.
    has_snapshot_read: AtomicBool,
    /// The put request to submit.
    puts: Vec<(u64, PutRequest)>,
    /// The delete request to submit.
    deletes: Vec<(u64, DeleteRequest)>,
}

/// A structure to hold the context about single write request.
struct WriteContext {
    /// The id of table to write.
    table_id: u64,
    /// The request.
    request: WriteRequest,
    /// The response.
    response: Option<WriteResponse>,
    /// The index in the request batch.
    index: usize,
    /// Is this request has been accepted.
    done: bool,
}

struct PrepareIntentGroup {
    group_state: Arc<RouterGroupState>,
    entries: Vec<PrepareIntentEntry>,
}

struct PrepareIntentEntry {
    context_index: usize,
    write_index: u64,
    write: ShardWriteRequest,
}

struct IntentKeyGroup {
    group_state: Arc<RouterGroupState>,
    entries: Vec<IntentKeyEntry>,
}

struct IntentKeyEntry {
    context_index: usize,
    shard_key: ShardKey,
}

struct LocalTxnWriteGroup {
    group_state: Arc<RouterGroupState>,
    request: LocalTxnWriteRequest,
}

/// A structure to hold the context about a write batch request.
pub struct WriteBatchContext {
    client: SekasClient,

    writes: Vec<WriteContext>,
    /// The number of doing requests.
    num_doing_writes: usize,
    /// The number of delete requests in this batch.
    num_deletes: usize,

    start_version: u64,
    check_write_conflict: bool,
    commit_version: u64,
    txn_started: bool,

    retry_state: RetryState,
}

impl WriteBuilder {
    pub fn new(key: Vec<u8>) -> Self {
        WriteBuilder { key, conditions: vec![], ttl: None, take_prev_value: false }
    }

    /// With ttl, in seconds. (WIP)
    ///
    /// Only works for put request.
    pub fn with_ttl(mut self, ttl: Option<u64>) -> Self {
        self.ttl = ttl;
        self
    }

    /// Build a put request.
    pub fn put(self, value: Vec<u8>) -> AppResult<PutRequest> {
        self.verify_conditions()?;
        validate_value_size(value.len())?;
        Ok(PutRequest {
            put_type: PutType::None.into(),
            key: self.key,
            value,
            ttl: self.ttl.unwrap_or_default(),
            take_prev_value: self.take_prev_value,
            conditions: self.conditions,
        })
    }

    /// Build a put request without any error.
    pub fn ensure_put(self, value: Vec<u8>) -> PutRequest {
        self.put(value).expect("Invalid put conditions")
    }

    /// Build a delete request.
    pub fn delete(self) -> AppResult<DeleteRequest> {
        self.verify_conditions()?;
        Ok(DeleteRequest {
            key: self.key,
            conditions: self.conditions,
            take_prev_value: self.take_prev_value,
        })
    }

    /// Build a delete request without any error.
    pub fn ensure_delete(self) -> DeleteRequest {
        self.delete().expect("Invalid delete conditions")
    }

    /// Build a nop request.
    pub fn nop(self) -> AppResult<PutRequest> {
        self.verify_conditions()?;
        Ok(PutRequest {
            put_type: PutType::Nop.into(),
            key: self.key,
            value: vec![],
            ttl: 0,
            conditions: self.conditions,
            take_prev_value: self.take_prev_value,
        })
    }

    /// Build a nop request without any error.
    pub fn ensure_nop(self) -> PutRequest {
        self.nop().expect("Invalid nop conditions")
    }

    /// Build an add request, the value will be interpreted as i64.
    #[allow(clippy::should_implement_trait)]
    pub fn add(self, val: i64) -> AppResult<PutRequest> {
        self.verify_conditions()?;
        Ok(PutRequest {
            put_type: PutType::AddI64.into(),
            key: self.key,
            value: val.to_be_bytes().to_vec(),
            ttl: self.ttl.unwrap_or_default(),
            conditions: self.conditions,
            take_prev_value: self.take_prev_value,
        })
    }

    /// Build an add request without any error, the value will be interpreted as
    /// i64.
    pub fn ensure_add(self, val: i64) -> PutRequest {
        self.add(val).expect("Invalid add conditions")
    }

    /// Expect that the max version of the key is less than the input value.
    ///
    /// One request only can contains one version related expection.
    pub fn expect_version_lt(mut self, expect: u64) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectVersionLt.into(),
            version: expect,
            ..Default::default()
        });
        self
    }

    /// Expect that the max version of the key is less than or equals to the
    /// input value.
    ///
    /// One request only can contains one version related expection.
    pub fn expect_version_le(mut self, expect: u64) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectVersionLe.into(),
            version: expect,
            ..Default::default()
        });
        self
    }

    /// Expect that the max version of the key is great than the input value.
    ///
    /// One request only can contains one version related expection.
    pub fn expect_version_gt(mut self, expect: u64) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectVersionGt.into(),
            version: expect,
            ..Default::default()
        });
        self
    }

    /// Expect that the max version of the key is great than or equal to the
    /// input value.
    ///
    /// One request only can contains one version related expection.
    pub fn expect_version_ge(mut self, expect: u64) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectVersionGe.into(),
            version: expect,
            ..Default::default()
        });
        self
    }

    /// Expect that the max version of the key is equal to the input value.
    ///
    /// One request only can contains one version related expection.
    pub fn expect_version(mut self, expect: u64) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectVersion.into(),
            version: expect,
            ..Default::default()
        });
        self
    }

    /// Expect that the target key is exists exists.
    pub fn expect_exists(mut self) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectExists.into(),
            ..Default::default()
        });
        self
    }

    /// Expect that the target key is not exists.
    pub fn expect_not_exists(mut self) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectNotExists.into(),
            ..Default::default()
        });
        self
    }

    /// Expect that the target key is equal to the input value.
    pub fn expect_value(mut self, value: Vec<u8>) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectValue.into(),
            value,
            ..Default::default()
        });
        self
    }

    /// Expect that the key contains the input value.
    pub fn expect_contains(mut self, value: Vec<u8>) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectContains.into(),
            value,
            ..Default::default()
        });
        self
    }

    /// Expect that the slice of the value is equal to the input value.
    pub fn expect_slice(mut self, begin: u64, value: Vec<u8>) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectSlice.into(),
            value,
            begin,
            ..Default::default()
        });
        self
    }

    /// Expect that the value of key is starts with the input value.
    pub fn expect_starts_with(mut self, value: Vec<u8>) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectStartsWith.into(),
            value,
            ..Default::default()
        });
        self
    }

    /// Expect that the value of key is ends with the input value.
    pub fn expect_ends_with(mut self, value: Vec<u8>) -> Self {
        self.conditions.push(WriteCondition {
            r#type: WriteConditionType::ExpectEndsWith.into(),
            value,
            ..Default::default()
        });
        self
    }

    /// Take the prev value.
    ///
    /// It is useful for cas operations. Default is `false`.
    pub fn take_prev_value(mut self) -> Self {
        self.take_prev_value = true;
        self
    }

    fn verify_conditions(&self) -> AppResult<()> {
        // TODO(walter) check conditions
        Ok(())
    }
}

impl Txn {
    pub(crate) fn new(db: Database) -> Self {
        let deadline = db.client.options().timeout.map(|v| Instant::now() + v);
        Txn {
            db,
            deadline,
            start_version: OnceCell::new(),
            has_snapshot_read: AtomicBool::new(false),
            puts: Vec::default(),
            deletes: Vec::default(),
        }
    }

    /// Issue a delete request to transaction.
    #[inline]
    pub fn delete(&mut self, table_id: u64, delete_req: DeleteRequest) {
        self.deletes.push((table_id, delete_req));
    }

    /// Issue a put request to transaction.
    #[inline]
    pub fn put(&mut self, table_id: u64, put_req: PutRequest) {
        self.puts.push((table_id, put_req));
    }

    /// Commit this transaction.
    ///
    /// A transaction that has not observed a user snapshot through get, scan or
    /// range is treated as a blind-write transaction. Blind writes may commit
    /// through the local-txn fast path or the distributed-intent path without
    /// checking for write-write conflicts against `start_version`; their writes
    /// are ordered by the local commit version or the final intent commit
    /// version. Once a user snapshot has been observed, the distributed-intent
    /// path preserves SI by checking write conflicts during intent preparation.
    pub async fn commit(self) -> AppResult<WriteBatchResponse> {
        self.commit_with_metrics(Some(DatabaseOperation::commit)).await
    }

    pub(crate) async fn commit_with_metrics(
        self,
        operation: Option<DatabaseOperation>,
    ) -> AppResult<WriteBatchResponse> {
        let _commit_timer = CLIENT_TXN_DURATION_SECONDS.commit.start_timer();
        let payload_bytes = self
            .puts
            .iter()
            .map(|(_, put)| put.key.len() + put.value.len())
            .chain(self.deletes.iter().map(|(_, delete)| delete.key.len()))
            .sum();
        let _timer = operation.map(|op| op.record_request(payload_bytes));
        CLIENT_TXN_COMMIT_KEYS.observe(self.write_key_count() as f64);

        let response = self.commit_writes(payload_bytes).await?;
        CLIENT_TXN_COMMITTED_BYTES_TOTAL.commit.inc_by(payload_bytes as u64);
        if let Some(operation) = operation {
            let bytes = response
                .puts
                .iter()
                .chain(&response.deletes)
                .flatten()
                .map(value_payload_len)
                .sum();
            operation.record_response(bytes);
        }
        Ok(response)
    }

    fn write_key_count(&self) -> usize {
        let count = self.puts.len() + self.deletes.len();
        if count <= 1 {
            return count;
        }
        let keys: HashSet<_> = self
            .puts
            .iter()
            .map(|(table, put)| (*table, put.key.as_slice()))
            .chain(self.deletes.iter().map(|(table, delete)| (*table, delete.key.as_slice())))
            .collect();
        keys.len()
    }

    async fn commit_writes(mut self, payload_bytes: usize) -> AppResult<WriteBatchResponse> {
        self.validate_limits()?;
        if self.start_version.get().is_none()
            && let Some(resp) =
                self.try_commit_local_txn().in_trace(span_name::CLIENT_TXN_LOCAL_COMMIT).await?
        {
            CLIENT_TXN_COMMITTED_BYTES_TOTAL.local.inc_by(payload_bytes as u64);
            return Ok(resp);
        }

        let _timer = CLIENT_TXN_DURATION_SECONDS.distributed.start_timer();
        let start_version = self.get_start_version().await?;
        let ctx = WriteBatchContext::new(
            start_version,
            self.deletes,
            self.puts,
            self.db.client,
            self.deadline,
            self.has_snapshot_read.load(Ordering::Acquire),
        );
        let response = ctx.commit().in_trace(span_name::CLIENT_TXN_DISTRIBUTED_COMMIT).await?;
        CLIENT_TXN_COMMITTED_BYTES_TOTAL.distributed.inc_by(payload_bytes as u64);
        Ok(response)
    }

    fn validate_limits(&self) -> AppResult<()> {
        validate_transaction_payload(&self.puts, &self.deletes)
    }

    async fn try_commit_local_txn(&mut self) -> Result<Option<WriteBatchResponse>> {
        let mut retry_state = RetryState::with_deadline_opt(self.deadline);
        let mut local_timer = None;
        let response = loop {
            let group = {
                record_latency!(&CLIENT_TXN_LOCAL_PREPARE_GROUP_DURATION_SECONDS);
                self.prepare_local_txn_group().in_trace(span_name::CLIENT_TXN_LOCAL_ROUTE).await
            };
            let Some(mut group) = (match group {
                Ok(group) => group,
                Err(err) if can_retry_local_txn(&err) => {
                    trace!("retry local txn route: {err:?}");
                    retry_state.retry_routed(self.db.client.router(), err).await?;
                    continue;
                }
                Err(err) => return Err(err),
            }) else {
                return Ok(None);
            };
            local_timer.get_or_insert_with(|| CLIENT_TXN_DURATION_SECONDS.local.start_timer());
            group.request.commit_version = {
                record_latency!(&CLIENT_TXN_LOCAL_ALLOC_VERSION_DURATION_SECONDS);
                self.db
                    .client
                    .root_client()
                    .alloc_txn_id(1, retry_state.timeout())
                    .in_trace(span_name::CLIENT_TXN_LOCAL_ALLOC_VERSION)
                    .await?
            };

            let mut client = GroupClient::routed(&group.group_state, self.db.client.clone());
            client.set_timeout_opt(retry_state.timeout());
            let request = Request::LocalTxnWrite(group.request);
            let response = {
                record_latency!(&CLIENT_TXN_LOCAL_GROUP_REQUEST_DURATION_SECONDS);
                client.request(&request).await
            };
            match response {
                Ok(Response::LocalTxnWrite(resp)) => break resp,
                Ok(other) => {
                    return Err(Error::Internal(
                        format!("invalid response {other:?}, `LocalTxnWrite` is required").into(),
                    ));
                }
                Err(Error::LocalTxnNotAllowed) => return Ok(None),
                Err(err) if can_retry_local_txn(&err) => {
                    trace!("retry local txn: {err:?}");
                    retry_state.retry_routed(self.db.client.router(), err).await?;
                }
                Err(err) => return Err(err),
            }
        };

        if response.writes.len() != self.deletes.len() + self.puts.len() {
            return Err(Error::Internal(
                format!(
                    "invalid LocalTxnWriteResponse length {}, expect {}",
                    response.writes.len(),
                    self.deletes.len() + self.puts.len()
                )
                .into(),
            ));
        }

        let mut writes = response.writes.into_iter();
        let mut deletes = Vec::with_capacity(self.deletes.len());
        for _ in 0..self.deletes.len() {
            deletes.push(writes.next().unwrap().into_result()?.prev_value);
        }
        let mut puts = Vec::with_capacity(self.puts.len());
        for _ in 0..self.puts.len() {
            puts.push(writes.next().unwrap().into_result()?.prev_value);
        }
        Ok(Some(WriteBatchResponse { version: response.commit_version, deletes, puts }))
    }

    async fn prepare_local_txn_group(&self) -> Result<Option<LocalTxnWriteGroup>> {
        let routes = self
            .db
            .client
            .router()
            .locate_keys(
                self.deletes
                    .iter()
                    .map(|(id, delete)| (*id, delete.key.as_slice()))
                    .chain(self.puts.iter().map(|(id, put)| (*id, put.key.as_slice()))),
                self.deadline,
            )
            .await?;
        let mut routes = routes.into_iter();
        let mut group_state: Option<Arc<RouterGroupState>> = None;
        let mut local_writes = Vec::with_capacity(self.deletes.len() + self.puts.len());
        for (_, delete) in &self.deletes {
            let route = routes.next().unwrap();
            if !push_local_txn_group(&mut group_state, route.group) {
                return Ok(None);
            }
            local_writes.push(ShardWriteRequest {
                shard_id: route.shard.id,
                deletes: vec![delete.clone()],
                puts: Vec::new(),
            });
        }
        for (_, put) in &self.puts {
            let route = routes.next().unwrap();
            if !push_local_txn_group(&mut group_state, route.group) {
                return Ok(None);
            }
            local_writes.push(ShardWriteRequest {
                shard_id: route.shard.id,
                deletes: Vec::new(),
                puts: vec![put.clone()],
            });
        }

        let Some(group_state) = group_state else {
            return Ok(None);
        };
        Ok(Some(LocalTxnWriteGroup {
            group_state,
            request: LocalTxnWriteRequest { commit_version: 0, writes: local_writes },
        }))
    }

    /// Return the transaction start version, allocating one if necessary.
    pub async fn start_version(&self) -> AppResult<u64> {
        Ok(self.get_start_version().await?)
    }

    /// Get key value within a transaction.
    ///
    /// NOTE: This request will be sent to node servers, and the put/delete
    /// requests already buffered in this TXN will be ignored.
    pub async fn get(&self, table_id: u64, key: Vec<u8>) -> AppResult<Option<Vec<u8>>> {
        let value = self.get_raw_value(table_id, key).await?;
        Ok(value.and_then(|v| v.content))
    }

    /// Get key value with explicit read options.
    pub async fn get_with_options(
        &self,
        table_id: u64,
        key: Vec<u8>,
        options: TxnReadOptions,
    ) -> AppResult<Option<Vec<u8>>> {
        let value = self.get_raw_value_with_options(table_id, key, options).await?;
        Ok(value.and_then(|v| v.content))
    }

    /// Get a raw key value from this transaction.
    ///
    /// NOTE: This request will be sent to node servers, and the put/delete
    /// requests already buffered in this TXN will be ignored.
    pub async fn get_raw_value(&self, table_id: u64, key: Vec<u8>) -> AppResult<Option<Value>> {
        self.get_raw_value_with_options(table_id, key, TxnReadOptions::default()).await
    }

    /// Get a raw key value with explicit read options.
    pub async fn get_raw_value_with_options(
        &self,
        table_id: u64,
        key: Vec<u8>,
        options: TxnReadOptions,
    ) -> AppResult<Option<Value>> {
        self.get_raw_value_at_version(table_id, key, options, None).await
    }

    pub(crate) async fn get_raw_value_at_version(
        &self,
        table_id: u64,
        key: Vec<u8>,
        options: TxnReadOptions,
        version: Option<u64>,
    ) -> AppResult<Option<Value>> {
        let _timer = DatabaseOperation::get.record_request(key.len());
        let value = self.get_raw_value_inner(table_id, &key, options, version).await?;
        let bytes = value.as_ref().map_or(0, value_payload_len);
        DatabaseOperation::get.record_response(bytes);
        Ok(value)
    }

    async fn get_raw_value_inner(
        &self,
        table_id: u64,
        key: &[u8],
        options: TxnReadOptions,
        version: Option<u64>,
    ) -> AppResult<Option<Value>> {
        if options.overlay_writes
            && let Some(value) = self.local_write_value(table_id, key).await?
        {
            return Ok(Some(value));
        }
        let mut retry_state = RetryState::with_deadline_opt(self.deadline);

        loop {
            match self.get_inner(table_id, key, version).await {
                Ok(value) => return Ok(value),
                Err(err) => {
                    retry_state.retry_routed(self.db.client.router(), err).await?;
                }
            }
        }
    }

    async fn get_inner(
        &self,
        table_id: u64,
        user_key: &[u8],
        version: Option<u64>,
    ) -> crate::Result<Option<Value>> {
        self.has_snapshot_read.store(true, Ordering::Release);
        let start_version = match version {
            Some(version) => version,
            None => self.get_read_version().in_trace(span_name::CLIENT_GET_READ_VERSION).await?,
        };
        let router = self.db.client.router();
        let Route { group, shard } = router
            .locate_key(table_id, user_key, self.deadline)
            .in_trace(span_name::CLIENT_ROUTER_FIND_SHARD)
            .await?;
        let req = Request::Get(ShardGetRequest {
            shard_id: shard.id,
            start_version,
            user_key: user_key.to_owned(),
        });

        trace!(
            "get key from shard {}, group: {}, start version: {}",
            shard.id, group.id, start_version
        );

        let mut group_client = GroupClient::routed(&group, self.db.client.clone());
        group_client.set_timeout_opt(RetryState::with_deadline_opt(self.deadline).timeout());
        match group_client.request(&req).in_trace(span_name::CLIENT_GROUP_REQUEST_GET).await? {
            Response::Get(ShardGetResponse { value }) => Ok(value),
            _ => Err(crate::Error::Internal("invalid response type, Get is required".into())),
        }
    }

    /// To issue a batch writes to a shard.
    #[allow(dead_code)]
    pub(crate) async fn write(
        &self,
        request: ShardWriteRequest,
    ) -> crate::Result<ShardWriteResponse> {
        let mut retry_state = RetryState::with_deadline_opt(self.deadline);
        loop {
            match self.write_inner(&request).await {
                Ok(value) => {
                    return Ok(value);
                }
                Err(err) => {
                    retry_state.retry_routed(self.db.client.router(), err).await?;
                }
            }
        }
    }

    async fn write_inner(&self, request: &ShardWriteRequest) -> crate::Result<ShardWriteResponse> {
        let router = self.db.client.router();
        let route = router.locate_shard(request.shard_id, self.deadline).await?;
        let mut group_client = GroupClient::routed(&route.group, self.db.client.clone());
        group_client.set_timeout_opt(RetryState::with_deadline_opt(self.deadline).timeout());
        let request = Request::Write(request.clone());
        match group_client.request(&request).await? {
            Response::Write(resp) => Ok(resp),
            _ => Err(crate::Error::Internal("invalid response type, Write is required".into())),
        }
    }

    /// To scan a shard.
    ///
    /// NOTE: This request will be sent to node servers, and the put/delete
    /// requests already buffered in this TXN will be ignored.
    pub async fn scan(&self, mut request: ShardScanRequest) -> AppResult<ShardScanResponse> {
        let bytes = request.prefix.as_ref().map_or_else(
            || {
                request.start_key.as_ref().map_or(0, Vec::len)
                    + request.end_key.as_ref().map_or(0, Vec::len)
            },
            Vec::len,
        );
        let _timer = DatabaseOperation::scan.record_request(bytes);
        let mut retry_state = RetryState::with_deadline_opt(self.deadline);
        loop {
            match self.scan_inner(&mut request).await {
                Ok(response) => {
                    DatabaseOperation::scan.record_response(scan_payload_len(&response.data));
                    return Ok(response);
                }
                Err(err) => {
                    retry_state.retry_routed(self.db.client.router(), err).await?;
                }
            }
        }
    }

    async fn scan_inner(&self, request: &mut ShardScanRequest) -> crate::Result<ShardScanResponse> {
        self.has_snapshot_read.store(true, Ordering::Release);
        request.start_version =
            self.get_read_version().in_trace(span_name::CLIENT_GET_READ_VERSION).await?;
        let route = self
            .db
            .client
            .router()
            .locate_shard(request.shard_id, self.deadline)
            .in_trace(span_name::CLIENT_ROUTER_FIND_SHARD)
            .await?;
        let request = Request::Scan(request.clone());
        let mut group_client = GroupClient::routed(&route.group, self.db.client.clone());
        group_client.set_timeout_opt(RetryState::with_deadline_opt(self.deadline).timeout());
        match group_client.request(&request).in_trace(span_name::CLIENT_GROUP_REQUEST_SCAN).await? {
            Response::Scan(resp) => Ok(resp),
            _ => Err(crate::Error::Internal("invalid response type, Scan is required".into())),
        }
    }

    /// Scan an range.
    ///
    /// NOTE: This request will be sent to node servers, and the put/delete
    /// requests already buffered in this TXN will be ignored.
    pub async fn range(&self, mut request: RangeRequest) -> AppResult<RangeStream> {
        self.has_snapshot_read.store(true, Ordering::Release);
        if request.version.is_none() {
            request.version =
                Some(self.get_read_version().in_trace(span_name::CLIENT_GET_READ_VERSION).await?);
        }
        Ok(RangeStream::init(self.db.client.clone(), request, self.deadline))
    }

    /// Watch an key.
    ///
    /// NOTE: This request will be sent to node servers, and the put/delete
    /// requests already buffered in this TXN will be ignored.
    pub async fn watch(&self, table_id: u64, key: &[u8]) -> AppResult<WatchKeyStream> {
        self.watch_with_version(table_id, key, 0).await
    }

    /// Watch an key with version.
    ///
    /// The values below this version are ignored.
    ///
    /// NOTE: This request will be sent to node servers, and the put/delete
    /// requests already buffered in this TXN will be ignored.
    pub async fn watch_with_version(
        &self,
        table_id: u64,
        key: &[u8],
        version: u64,
    ) -> AppResult<WatchKeyStream> {
        // TODO(walter) watch a key might have different deadline.
        let mut retry_state = RetryState::with_deadline_opt(self.deadline);
        let (sender, receiver) = mpsc::unbounded_channel();
        let db = self.db.clone();
        let user_key = key.to_vec();
        let _handler = sekas_runtime::spawn(async move {
            let mut ctx = WatchContext { table_id, version, user_key, sender };
            while let Err(err) = watch_key(&mut ctx, &db, &retry_state).await {
                if let Err(err) = retry_state.retry_routed(db.client.router(), err).await {
                    let _ = ctx.sender.send(Err(err.into()));
                    break;
                }
            }
        });

        Ok(WatchKeyStream { _handler, receiver })
    }

    async fn get_start_version(&self) -> crate::Result<u64> {
        trace!("txn get start version");
        let timeout = self.deadline.map(|d| d.saturating_duration_since(Instant::now()));
        self.start_version
            .get_or_try_init(|| async {
                record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.allocate_start_version);
                self.db.client.root_client().alloc_txn_id(1, timeout).await
            })
            .await
            .copied()
    }

    async fn get_read_version(&self) -> crate::Result<u64> {
        if self.db.read_without_version {
            Ok(TXN_MAX_VERSION)
        } else {
            self.get_start_version().await
        }
    }

    async fn local_write_value(&self, table_id: u64, key: &[u8]) -> AppResult<Option<Value>> {
        enum LocalWrite<'a> {
            Put(&'a PutRequest),
            Delete,
        }

        let mut local_writes = Vec::new();
        for (write_table_id, delete) in &self.deletes {
            if *write_table_id == table_id && delete.key == key {
                local_writes.push(LocalWrite::Delete);
            }
        }
        for (write_table_id, put) in &self.puts {
            if *write_table_id == table_id && put.key == key {
                local_writes.push(LocalWrite::Put(put));
            }
        }

        if local_writes.is_empty() {
            return Ok(None);
        }

        let start_version = self.get_read_version().await?;
        let mut value = self.get_inner(table_id, key, None).await?;
        for local_write in local_writes {
            match local_write {
                LocalWrite::Put(put) => match put.put_type() {
                    PutType::None => {
                        value = Some(Value::with_value(put.value.clone(), start_version));
                    }
                    PutType::Nop => {}
                    PutType::AddI64 => {
                        let delta = decode_i64(&put.value).ok_or_else(|| {
                            Error::InvalidArgument("input value is not a valid i64".into())
                        })?;
                        let former_value = match value.as_ref().and_then(|v| v.content.as_ref()) {
                            Some(content) => decode_i64(content).ok_or_else(|| {
                                Error::InvalidArgument("the exists value is not a valid i64".into())
                            })?,
                            None => 0,
                        };
                        value = Some(Value::with_value(
                            former_value.wrapping_add(delta).to_be_bytes().to_vec(),
                            start_version,
                        ));
                    }
                },
                LocalWrite::Delete => {
                    value = Some(Value::tombstone(start_version));
                }
            }
        }
        Ok(value)
    }
}

impl WriteContext {
    fn with_put((index, (table_id, put)): (usize, (u64, PutRequest))) -> Self {
        WriteContext {
            table_id,
            request: WriteRequest::Put(put),
            response: None,
            index,
            done: false,
        }
    }

    fn with_delete((index, (table_id, delete)): (usize, (u64, DeleteRequest))) -> Self {
        WriteContext {
            table_id,
            request: WriteRequest::Delete(delete),
            response: None,
            index,
            done: false,
        }
    }

    fn user_key(&self) -> &[u8] {
        match &self.request {
            WriteRequest::Put(put) => &put.key,
            WriteRequest::Delete(del) => &del.key,
        }
    }
}

fn can_retry_local_txn(err: &Error) -> bool {
    matches!(
        err,
        Error::NotFound(_)
            | Error::EpochNotMatch(_)
            | Error::ShardRouteChanged(_)
            | Error::GroupNotAccessable(_)
    )
}

fn push_local_txn_group(
    group_state: &mut Option<Arc<RouterGroupState>>,
    target_group: Arc<RouterGroupState>,
) -> bool {
    if group_state.as_ref().is_some_and(|group| group.id != target_group.id) {
        return false;
    }
    if group_state.as_ref().is_none_or(|group| group.epoch > target_group.epoch) {
        *group_state = Some(target_group);
    }
    true
}

fn value_payload_len(value: &Value) -> usize {
    value.content.as_ref().map_or(0, Vec::len)
}

fn approx_write_size(write: &WriteContext) -> usize {
    match &write.request {
        WriteRequest::Put(put) => approx_put_size(put),
        WriteRequest::Delete(delete) => approx_delete_size(delete),
    }
}

fn approx_put_size(put: &PutRequest) -> usize {
    put.key.len()
        + put.value.len()
        + put.conditions.iter().map(approx_condition_size).sum::<usize>()
}

fn approx_delete_size(delete: &DeleteRequest) -> usize {
    delete.key.len() + delete.conditions.iter().map(approx_condition_size).sum::<usize>()
}

fn validate_value_size(size: usize) -> AppResult<()> {
    if size > sekas_api::MAX_VALUE_SIZE {
        return Err(AppError::InvalidArgument(format!(
            "value size {size} exceeds limit {}",
            sekas_api::MAX_VALUE_SIZE
        )));
    }
    Ok(())
}

fn validate_transaction_payload(
    puts: &[(u64, PutRequest)],
    deletes: &[(u64, DeleteRequest)],
) -> AppResult<()> {
    for (_, put) in puts {
        validate_value_size(put.value.len())?;
    }
    let size = puts
        .iter()
        .map(|(_, put)| approx_put_size(put))
        .chain(deletes.iter().map(|(_, delete)| approx_delete_size(delete)))
        .try_fold(0_usize, usize::checked_add)
        .unwrap_or(usize::MAX);
    if size > sekas_api::MAX_TXN_SIZE {
        return Err(AppError::InvalidArgument(format!(
            "transaction size {size} exceeds limit {}",
            sekas_api::MAX_TXN_SIZE
        )));
    }
    Ok(())
}

fn approx_condition_size(condition: &WriteCondition) -> usize {
    condition.value.len() + std::mem::size_of::<u64>() * 2 + std::mem::size_of::<i32>()
}

impl WriteBatchContext {
    fn new(
        start_version: u64,
        deletes: Vec<(u64, DeleteRequest)>,
        puts: Vec<(u64, PutRequest)>,
        client: SekasClient,
        deadline: Option<Instant>,
        check_write_conflict: bool,
    ) -> Self {
        let num_deletes = deletes.len();
        let num_puts = puts.len();
        let num_doing_writes = num_deletes + num_puts;
        let mut writes = Vec::with_capacity(num_doing_writes);
        writes.extend(deletes.into_iter().enumerate().map(WriteContext::with_delete));
        writes.extend(
            puts.into_iter()
                .enumerate()
                .map(|(idx, put)| (num_deletes + idx, put))
                .map(WriteContext::with_put),
        );

        WriteBatchContext {
            client,
            writes,
            num_deletes,
            num_doing_writes,
            start_version,
            check_write_conflict,
            commit_version: 0,
            txn_started: false,
            retry_state: RetryState::with_deadline_opt(deadline),
        }
    }

    pub async fn commit(mut self) -> Result<WriteBatchResponse> {
        if let Some(keys) = self.async_txn_keys().await?
            && let Some(resp) = self.try_commit_async(keys).await?
        {
            self.detach_commit_intents();
            return Ok(resp);
        }

        self.start_txn().await?;
        self.txn_started = true;

        let start_version = self.start_version;
        let txn_table = TxnStateTable::new(self.client.clone(), self.retry_state.timeout());

        trace!(
            "commit txn, verison: {}, timeout: {:?}",
            self.start_version,
            self.retry_state.timeout()
        );

        let resp = tokio::select! {
            _ = Self::lease_txn(txn_table, start_version) => {
                unreachable!()
            },
            resp = self.commit_inner() => {
                resp
            }
        };

        match resp {
            Ok(resp) => {
                self.detach_commit_intents();
                Ok(resp)
            }
            Err(err) => self.finish_after_error(err).await,
        }
    }

    async fn lease_txn(txn_table: TxnStateTable, start_version: u64) -> ! {
        loop {
            if let Err(err) = txn_table.heartbeat(start_version).await {
                warn!("txn {start_version} lease heartbeat: {err}");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn commit_inner(&mut self) -> Result<WriteBatchResponse> {
        self.prepare_intents(false, 0).await?;
        self.commit_version = self.alloc_txn_version().await?;

        trace!(
            "commit txn, alloc txn version: {}, start version: {}",
            self.commit_version, self.start_version
        );

        self.commit_txn().await?;
        Ok(self.take_response(self.commit_version))
    }

    async fn try_commit_async(
        &mut self,
        keys: Vec<AsyncTxnKey>,
    ) -> Result<Option<WriteBatchResponse>> {
        let total_size = self.approx_txn_size() as u64;
        let deadline_ms = self.async_deadline_ms();
        let txn_table = TxnStateTable::new(self.client.clone(), self.retry_state.timeout());

        let start_version = self.start_version;
        let begin = async {
            record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.begin);
            txn_table.begin_async_txn(start_version, deadline_ms, keys, total_size).await
        };
        let prepare = self.prepare_intents(true, deadline_ms);
        if let Err(err) = tokio::try_join!(begin, prepare) {
            self.abort_async_after_error().await?;
            if matches!(err, Error::CasFailed(..) | Error::TxnConflict) {
                return Err(err);
            }
            self.reset_for_2pc_fallback().await?;
            return Ok(None);
        }

        self.commit_version = self
            .writes
            .iter()
            .filter_map(|write| write.response.as_ref().map(|resp| resp.candidate_version))
            .max()
            .unwrap_or(self.start_version.saturating_add(1));

        {
            record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.commit);
            TxnStateTable::new(self.client.clone(), self.retry_state.timeout())
                .commit_async_txn(self.start_version, self.commit_version)
                .await?;
        }
        Ok(Some(self.take_response(self.commit_version)))
    }

    async fn abort_async_after_error(&mut self) -> Result<()> {
        let mut retry = RetryState::new(TXN_CLEANUP_TIMEOUT);
        loop {
            let txn_table = TxnStateTable::new(self.client.clone(), retry.timeout());
            let result = {
                record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.abort);
                txn_table.abort_async_txn(self.start_version).await
            };
            match result {
                Ok(()) => return self.clear_intents().await,
                Err(Error::NotFound(_)) => {
                    if txn_table.abort_txn_if_absent(self.start_version).await? == TxnState::Aborted
                    {
                        return self.clear_intents().await;
                    }
                }
                Err(Error::InvalidArgument(_)) => {}
                Err(err) => return Err(err),
            }

            // A concurrent begin or commit may win the conditional abort.
            match txn_table.get_txn_record(self.start_version).await? {
                Some(record) if record.state == TxnState::Committed => {
                    self.commit_version = record.commit_version.ok_or_else(|| {
                        Error::Internal(
                            format!(
                                "txn {} is committed without commit version",
                                self.start_version
                            )
                            .into(),
                        )
                    })?;
                    return self.finish_commit_intents().await;
                }
                Some(record) if record.state == TxnState::Aborted => {
                    return self.clear_intents().await;
                }
                Some(record) if record.state == TxnState::Running => {
                    return Err(Error::InvalidArgument(format!(
                        "txn {}, cannot abort async txn in state {}",
                        self.start_version,
                        record.state.as_str_name()
                    )));
                }
                _ => retry.force_retry().await?,
            }
        }
    }

    async fn reset_for_2pc_fallback(&mut self) -> Result<()> {
        self.start_version = self.alloc_txn_version().await?;
        self.commit_version = 0;
        self.txn_started = false;
        self.num_doing_writes = self.writes.len();
        for write in &mut self.writes {
            write.done = false;
            write.response = None;
        }
        Ok(())
    }

    fn take_response(&mut self, version: u64) -> WriteBatchResponse {
        let mut deletes = Vec::with_capacity(self.num_deletes);
        let mut puts = Vec::with_capacity(self.writes.len() - self.num_deletes);
        for write in &mut self.writes {
            match &write.request {
                WriteRequest::Delete(_) => {
                    deletes.push(write.response.take().and_then(|v| v.prev_value));
                }
                WriteRequest::Put(_) => {
                    puts.push(write.response.take().and_then(|v| v.prev_value));
                }
            }
        }

        WriteBatchResponse { version, deletes, puts }
    }

    async fn finish_after_error(mut self, err: Error) -> Result<WriteBatchResponse> {
        if !self.txn_started {
            return Err(err);
        }

        if let Some(resp) = self.try_finish_committed_txn().await? {
            return Ok(resp);
        }

        if let Err(abort_err) = self.abort_txn().await {
            if let Some(resp) = self.try_finish_committed_txn().await? {
                return Ok(resp);
            }
            return Err(abort_err);
        }

        self.clear_intents().await?;
        Err(err)
    }

    async fn try_finish_committed_txn(&mut self) -> Result<Option<WriteBatchResponse>> {
        let txn_table = TxnStateTable::new(self.client.clone(), Some(TXN_CLEANUP_TIMEOUT));
        let Some(record) = txn_table.get_txn_record(self.start_version).await? else {
            return Ok(None);
        };
        if record.state != TxnState::Committed {
            return Ok(None);
        }

        let commit_version = record.commit_version.ok_or_else(|| {
            Error::Internal(
                format!("txn {} is committed without commit version", self.start_version).into(),
            )
        })?;
        if self.commit_version == 0 {
            self.commit_version = commit_version;
        }
        let resp = self.take_response(commit_version);
        self.finish_commit_intents().await?;
        Ok(Some(resp))
    }

    async fn finish_commit_intents(&mut self) -> Result<()> {
        record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.finish_commit_intents);
        self.num_doing_writes = self.writes.len();
        for write in &mut self.writes {
            write.done = false;
        }

        let mut retry_state = RetryState::new(TXN_CLEANUP_TIMEOUT);
        loop {
            match self.commit_intents_inner(&retry_state).await {
                Ok(false) => return Ok(()),
                Ok(true) => retry_state.force_retry().await?,
                Err(err) => retry_state.retry_routed(self.client.router(), err).await?,
            }
        }
    }

    async fn alloc_txn_version(&mut self) -> Result<u64> {
        record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.allocate_version);
        let root_client = self.client.root_client();
        loop {
            match root_client.alloc_txn_id(1, self.retry_state.timeout()).await {
                Ok(value) => {
                    return Ok(value);
                }
                Err(err) => {
                    self.retry_state.retry(err).await?;
                }
            }
        }
    }

    async fn start_txn(&mut self) -> Result<()> {
        record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.begin);
        trace!("start txn, version={}", self.start_version);
        TxnStateTable::new(self.client.clone(), self.retry_state.timeout())
            .begin_txn(self.start_version)
            .await
    }

    async fn prepare_intent_groups(&self) -> Result<Vec<PrepareIntentGroup>> {
        let writes = self.writes.iter().enumerate().filter(|(_, write)| !write.done);
        let routes = self
            .client
            .router()
            .locate_keys(
                writes.clone().map(|(_, write)| (write.table_id, write.user_key())),
                self.retry_state.deadline(),
            )
            .await?;
        let mut groups: Vec<PrepareIntentGroup> = Vec::new();
        for ((context_index, write), Route { group, shard: shard_desc }) in writes.zip(routes) {
            let group_state = group;
            debug_assert!(
                sekas_schema::shard::belong_to(&shard_desc, write.user_key()),
                "shard desc {:?}, user key {:?}",
                shard_desc,
                write.user_key()
            );
            let entry = PrepareIntentEntry {
                context_index,
                write_index: write.index as u64,
                write: ShardWriteRequest {
                    shard_id: shard_desc.id,
                    deletes: match write.request.clone() {
                        WriteRequest::Delete(delete) => vec![delete],
                        WriteRequest::Put(_) => Vec::new(),
                    },
                    puts: match write.request.clone() {
                        WriteRequest::Put(put) => vec![put],
                        WriteRequest::Delete(_) => Vec::new(),
                    },
                },
            };
            if let Some(group) =
                groups.iter_mut().find(|group| group.group_state.id == group_state.id)
            {
                if group_state.epoch < group.group_state.epoch {
                    group.group_state = group_state;
                }
                group.entries.push(entry);
            } else {
                groups.push(PrepareIntentGroup { group_state, entries: vec![entry] });
            }
        }
        Ok(groups)
    }

    async fn intent_key_groups(
        &self,
        done: bool,
        deadline: Option<Instant>,
    ) -> Result<Vec<IntentKeyGroup>> {
        let writes = self.writes.iter().enumerate().filter(|(_, write)| write.done == done);
        let routes = self
            .client
            .router()
            .locate_keys(
                writes.clone().map(|(_, write)| (write.table_id, write.user_key())),
                deadline,
            )
            .await?;
        Ok(Self::group_intent_keys(writes.zip(routes)))
    }

    fn group_intent_keys<'a>(
        writes: impl Iterator<Item = ((usize, &'a WriteContext), Route)>,
    ) -> Vec<IntentKeyGroup> {
        let mut groups: Vec<IntentKeyGroup> = Vec::new();
        for ((context_index, write), route) in writes {
            let group_state = route.group;
            let entry = IntentKeyEntry {
                context_index,
                shard_key: ShardKey {
                    shard_id: route.shard.id,
                    user_key: write.user_key().to_vec(),
                },
            };
            if let Some(group) =
                groups.iter_mut().find(|group| group.group_state.id == group_state.id)
            {
                if group_state.epoch < group.group_state.epoch {
                    group.group_state = group_state;
                }
                group.entries.push(entry);
            } else {
                groups.push(IntentKeyGroup { group_state, entries: vec![entry] });
            }
        }
        groups
    }

    fn async_deadline_ms(&self) -> u64 {
        self.retry_state
            .timeout()
            .map(|timeout| sekas_rock::time::timestamp_millis() + timeout.as_millis() as u64)
            .unwrap_or_else(|| {
                sekas_rock::time::timestamp_millis() + TXN_CLEANUP_TIMEOUT.as_millis() as u64
            })
    }

    async fn async_txn_keys(&self) -> Result<Option<Vec<AsyncTxnKey>>> {
        if self.writes.len() <= 1
            || self.writes.len() > ASYNC_COMMIT_MAX_KEYS
            || self.approx_txn_size() > ASYNC_COMMIT_MAX_SIZE
        {
            return Ok(None);
        }
        let routes = self
            .client
            .router()
            .locate_keys(
                self.writes.iter().map(|write| (write.table_id, write.user_key())),
                self.retry_state.deadline(),
            )
            .await?;
        if routes.iter().all(|route| route.group.id == routes[0].group.id) {
            return Ok(None);
        }
        let mut keys = Vec::with_capacity(self.writes.len());
        for (write, route) in self.writes.iter().zip(routes) {
            keys.push(AsyncTxnKey {
                table_id: write.table_id,
                shard_id: route.shard.id,
                user_key: write.user_key().to_vec(),
            });
        }
        keys.sort_unstable_by(|a, b| {
            a.shard_id.cmp(&b.shard_id).then_with(|| a.user_key.cmp(&b.user_key))
        });
        keys.dedup_by(|a, b| a.shard_id == b.shard_id && a.user_key == b.user_key);
        Ok(Some(keys))
    }

    fn approx_txn_size(&self) -> usize {
        self.writes.iter().map(approx_write_size).sum()
    }

    async fn prepare_intents(&mut self, async_commit: bool, deadline_ms: u64) -> Result<()> {
        record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.prepare);
        loop {
            match self.prepare_intents_inner(async_commit, deadline_ms).await {
                Ok(false) => return Ok(()),
                Ok(true) => self.retry_state.force_retry().await?,
                Err(err @ Error::GroupNotAccessable(_)) => {
                    self.retry_state.retry_routed(self.client.router(), err).await?;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn prepare_intents_inner(
        &mut self,
        async_commit: bool,
        deadline_ms: u64,
    ) -> Result<bool> {
        trace!("txn prepare intents, version: {}", self.start_version);
        let groups = self.prepare_intent_groups().await?;
        let mut handles = Vec::with_capacity(groups.len());
        for intent_group in groups {
            let mut client = GroupClient::routed(&intent_group.group_state, self.client.clone());
            let req = Request::WriteIntent(WriteIntentRequest {
                start_version: self.start_version,
                writes: intent_group.entries.iter().map(|entry| entry.write.clone()).collect(),
                check_write_conflict: self.check_write_conflict,
                async_commit,
                deadline_ms,
            });
            let index_map = intent_group
                .entries
                .iter()
                .map(|entry| (entry.context_index, entry.write_index))
                .collect::<Vec<_>>();
            if let Some(duration) = self.retry_state.timeout() {
                client.set_timeout(duration);
            }
            let handle = tokio::spawn(async move {
                match client.request(&req).await.map_err(|err| match err {
                    Error::CasFailed(batch_index, cond_index, prev_value) => {
                        let write_index = index_map
                            .get(batch_index as usize)
                            .map(|(_, write_index)| *write_index)
                            .unwrap_or(batch_index);
                        Error::CasFailed(write_index, cond_index, prev_value)
                    }
                    err => err,
                })? {
                    Response::WriteIntent(WriteIntentResponse { writes }) => {
                        Ok((writes, index_map))
                    }
                    other => Err(Error::Internal(
                        format!("invalid response {other:?}, `WriteIntent` is required").into(),
                    )),
                }
            });
            handles.push(handle);
        }

        let mut unreachable_group = None;
        for handle in handles {
            match handle.await? {
                Ok((responses, index_map)) => {
                    if responses.len() != index_map.len() {
                        return Err(Error::Internal(
                            format!(
                                "invalid WriteIntentResponse length {}, expect {}",
                                responses.len(),
                                index_map.len()
                            )
                            .into(),
                        ));
                    }
                    for (result, (index, write_index)) in responses.into_iter().zip(index_map) {
                        match result.into_result() {
                            Ok(resp) => {
                                self.num_doing_writes =
                                    self.num_doing_writes.checked_sub(1).expect("out of range");
                                let write = &mut self.writes[index];
                                write.done = true;
                                write.response = Some(resp);
                            }
                            Err(err) => {
                                let err = Error::from(err);
                                if let Error::CasFailed(_, cond_index, prev_value) = err {
                                    return Err(Error::CasFailed(
                                        write_index,
                                        cond_index,
                                        prev_value,
                                    ));
                                }
                                trace!("txn {} write intent: {err:?}", self.start_version);
                                if !self.retry_state.is_retryable(&err) {
                                    return Err(err);
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    trace!("txn {} write intent: {err:?}", self.start_version);
                    if !self.retry_state.is_retryable(&err) {
                        return Err(err);
                    }
                    if let Error::GroupNotAccessable(id) = err {
                        unreachable_group.get_or_insert(id);
                    }
                }
            }
        }
        trace!("txn {} write intent left {} writes", self.start_version, self.num_doing_writes);
        if let Some(id) = unreachable_group {
            return Err(Error::GroupNotAccessable(id));
        }
        Ok(self.num_doing_writes > 0)
    }

    async fn commit_txn(&mut self) -> Result<()> {
        record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.commit);
        trace!(
            "commit txn update txn table, start version: {}, commit version: {}",
            self.start_version, self.commit_version
        );
        TxnStateTable::new(self.client.clone(), self.retry_state.timeout())
            .commit_txn(self.start_version, self.commit_version)
            .await
    }

    async fn abort_txn(&mut self) -> Result<()> {
        record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.abort);
        TxnStateTable::new(self.client.clone(), Some(TXN_CLEANUP_TIMEOUT))
            .abort_txn(self.start_version)
            .await
    }

    fn detach_commit_intents(mut self) {
        record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.dispatch_commit_intents);
        // A successful commit must publish cleanup for every prepared intent;
        // `done` only tracks progress in the synchronous retry paths below.
        let router = self.client.router();
        let routes = self
            .writes
            .iter()
            .map(|write| router.cached_key(write.table_id, write.user_key()))
            .collect::<Option<Vec<_>>>();
        let Some(routes) = routes else {
            sekas_runtime::spawn_detached(async move {
                if let Err(err) = self.finish_commit_intents().await {
                    warn!(
                        "txn {} retry intent cleanup after routing changed: {err}",
                        self.start_version
                    );
                }
            });
            return;
        };
        let groups = Self::group_intent_keys(self.writes.iter().enumerate().zip(routes));
        for intent_group in groups {
            let mut client = GroupClient::routed(&intent_group.group_state, self.client.clone());
            client.set_timeout(TXN_CLEANUP_TIMEOUT);
            let req = CommitIntentRequest {
                start_version: self.start_version,
                commit_version: self.commit_version,
                shard_keys: intent_group.entries.into_iter().map(|entry| entry.shard_key).collect(),
            };
            if let Err(err) = client.detach_request(&Request::CommitIntent(req)) {
                warn!("txn {} submit detached intent cleanup: {err}", self.start_version);
            }
        }
    }

    async fn commit_intents_inner(&mut self, retry: &RetryState) -> Result<bool> {
        let groups = self.intent_key_groups(false, retry.deadline()).await?;
        let mut handles = Vec::with_capacity(groups.len());
        for intent_group in groups {
            let mut client = GroupClient::routed(&intent_group.group_state, self.client.clone());
            client.set_timeout_opt(retry.timeout());
            let index_map =
                intent_group.entries.iter().map(|entry| entry.context_index).collect::<Vec<_>>();
            let req = CommitIntentRequest {
                start_version: self.start_version,
                commit_version: self.commit_version,
                shard_keys: intent_group.entries.into_iter().map(|entry| entry.shard_key).collect(),
            };
            let handle = tokio::spawn(async move {
                match client.request(&Request::CommitIntent(req)).await {
                    Ok(Response::CommitIntent(resp)) => Ok((resp.shard_keys, index_map)),
                    Ok(other) => Err(Error::Internal(
                        format!("invalid response {other:?}, `CommitIntent` is required").into(),
                    )),
                    Err(err) => Err(err),
                }
            });
            handles.push(handle);
        }
        let mut unreachable_group = None;
        for handle in handles {
            match handle.await? {
                Ok((results, indexes)) => {
                    if results.len() != indexes.len() {
                        return Err(Error::Internal(
                            format!(
                                "invalid CommitIntentResponse length {}, expect {}",
                                results.len(),
                                indexes.len()
                            )
                            .into(),
                        ));
                    }
                    for (result, index) in results.into_iter().zip(indexes) {
                        match result.into_result() {
                            Ok(()) => {
                                self.writes[index].done = true;
                                self.num_doing_writes =
                                    self.num_doing_writes.checked_sub(1).expect("out of range");
                            }
                            Err(err) => {
                                let err = Error::from(err);
                                if !self.retry_state.is_retryable(&err) {
                                    return Err(err);
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    if !self.retry_state.is_retryable(&err) {
                        return Err(err);
                    }
                    if let Error::GroupNotAccessable(id) = err {
                        unreachable_group.get_or_insert(id);
                    }
                }
            }
        }
        trace!("txn {} commit intent left {} writes", self.start_version, self.num_doing_writes);
        if let Some(id) = unreachable_group {
            return Err(Error::GroupNotAccessable(id));
        }
        Ok(self.num_doing_writes > 0)
    }

    async fn clear_intents(&mut self) -> Result<()> {
        record_latency!(&CLIENT_TXN_PHASE_DURATION_SECONDS.clear_intents);
        let mut retry_state = RetryState::new(TXN_CLEANUP_TIMEOUT);
        loop {
            match self.clear_intents_inner(&retry_state).await {
                Ok(false) => return Ok(()),
                Ok(true) => retry_state.force_retry().await?,
                Err(err) => retry_state.retry_routed(self.client.router(), err).await?,
            }
        }
    }

    async fn clear_intents_inner(&mut self, retry: &RetryState) -> Result<bool> {
        let groups = self.intent_key_groups(true, retry.deadline()).await?;
        let mut handles = Vec::with_capacity(groups.len());
        for intent_group in groups {
            let mut client = GroupClient::routed(&intent_group.group_state, self.client.clone());
            client.set_timeout_opt(retry.timeout());
            let index_map =
                intent_group.entries.iter().map(|entry| entry.context_index).collect::<Vec<_>>();
            let req = ClearIntentRequest {
                start_version: self.start_version,
                shard_keys: intent_group.entries.into_iter().map(|entry| entry.shard_key).collect(),
            };
            let handle = tokio::spawn(async move {
                match client.request(&Request::ClearIntent(req)).await {
                    Ok(Response::ClearIntent(resp)) => Ok((resp.shard_keys, index_map)),
                    Ok(other) => Err(Error::Internal(
                        format!("invalid response {other:?}, `ClearIntent` is required").into(),
                    )),
                    Err(err) => Err(err),
                }
            });
            handles.push(handle);
        }

        let mut unreachable_group = None;
        for handle in handles {
            match handle.await? {
                Ok((results, indexes)) => {
                    if results.len() != indexes.len() {
                        return Err(Error::Internal(
                            format!(
                                "invalid ClearIntentResponse length {}, expect {}",
                                results.len(),
                                indexes.len()
                            )
                            .into(),
                        ));
                    }
                    for (result, index) in results.into_iter().zip(indexes) {
                        match result.into_result() {
                            Ok(()) => {
                                self.writes[index].done = false;
                            }
                            Err(err) => {
                                let err = Error::from(err);
                                if !self.retry_state.is_retryable(&err) {
                                    return Err(err);
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    if !self.retry_state.is_retryable(&err) {
                        return Err(err);
                    }
                    if let Error::GroupNotAccessable(id) = err {
                        unreachable_group.get_or_insert(id);
                    }
                }
            }
        }

        if let Some(id) = unreachable_group {
            return Err(Error::GroupNotAccessable(id));
        }
        Ok(self.writes.iter().any(|write| write.done))
    }
}

pub struct WatchKeyStream {
    _handler: sekas_runtime::JoinHandle<()>,
    receiver: mpsc::UnboundedReceiver<AppResult<Value>>,
}

impl futures::Stream for WatchKeyStream {
    type Item = AppResult<Value>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.get_mut().receiver.poll_recv(cx)
    }
}

struct WatchContext {
    table_id: u64,
    version: u64,
    user_key: Vec<u8>,

    sender: mpsc::UnboundedSender<AppResult<Value>>,
}

async fn watch_key(ctx: &mut WatchContext, db: &Database, retry: &RetryState) -> Result<()> {
    use watch_key_response::WatchResult;

    let router = db.client.router();
    loop {
        let route = router.locate_key(ctx.table_id, &ctx.user_key, retry.deadline()).await?;
        let mut group_client = GroupClient::routed(&route.group, db.client.clone());
        group_client.set_timeout_opt(retry.timeout());
        let mut stream = group_client.watch_key(route.shard.id, &ctx.user_key, ctx.version).await?;

        while let Some(resp) = stream.next().await {
            let resp = match resp {
                Ok(resp) => resp,
                Err(Error::EpochNotMatch(desc)) => {
                    router.observe_group(&desc);
                    if desc.id != route.group.id || desc.epoch <= route.group.epoch {
                        router.reject_shard_route(
                            route.shard.id,
                            route.group.id,
                            route.group.epoch,
                        );
                    }
                    return Err(Error::EpochNotMatch(desc));
                }
                Err(error @ Error::ShardRouteChanged(shard_id)) => {
                    router.reject_shard_route(shard_id, route.group.id, route.group.epoch);
                    return Err(error);
                }
                Err(Error::NotLeader(group, term, leader)) => {
                    if let Some(leader) = leader {
                        router.observe_leader(group, leader.id, term);
                    }
                    return Err(Error::GroupNotAccessable(group));
                }
                Err(Error::GroupNotFound(_)) => {
                    router.schedule_group_refresh(route.group.id, route.group.epoch);
                    return Err(Error::GroupNotAccessable(route.group.id));
                }
                Err(error) => return Err(error),
            };
            match WatchResult::try_from(resp.result).ok() {
                Some(WatchResult::ShardMoved) => {
                    router.reject_shard_route(route.shard.id, route.group.id, route.group.epoch);
                    break;
                }
                Some(WatchResult::ValueUpdated) => {
                    let value = resp.value.ok_or_else(|| {
                        Error::Internal("The value field in WatchKeyResponse is required".into())
                    })?;
                    ctx.version = value.version + 1;
                    if ctx.sender.send(Ok(value)).is_err() {
                        return Ok(());
                    }
                }
                None => {
                    return Err(Error::Internal(
                        format!("Unknown WatchResult value {}", resp.result).into(),
                    ));
                }
            }
        }
    }
}

#[cfg(test)]
mod local_txn_retry_tests {
    use super::*;

    #[test]
    fn group_not_accessable_is_retryable_for_local_txn() {
        assert!(can_retry_local_txn(&Error::GroupNotAccessable(1)));
        assert!(!can_retry_local_txn(&Error::DeadlineExceeded("timeout".into())));
    }

    #[test]
    fn put_value_limit_is_inclusive() {
        assert!(WriteBuilder::new(Vec::new()).put(vec![0; sekas_api::MAX_VALUE_SIZE]).is_ok());
        assert!(matches!(
            WriteBuilder::new(Vec::new()).put(vec![0; sekas_api::MAX_VALUE_SIZE + 1]),
            Err(AppError::InvalidArgument(_))
        ));
    }

    #[test]
    fn transaction_payload_limit_counts_all_writes() {
        let puts = (0..sekas_api::MAX_TXN_SIZE / sekas_api::MAX_VALUE_SIZE)
            .map(|_| {
                (1, PutRequest { value: vec![0; sekas_api::MAX_VALUE_SIZE], ..Default::default() })
            })
            .collect::<Vec<_>>();
        assert!(validate_transaction_payload(&puts, &[]).is_ok());

        let mut puts = puts;
        puts[0].1.key.push(0);
        assert!(matches!(
            validate_transaction_payload(&puts, &[]),
            Err(AppError::InvalidArgument(_))
        ));
    }
}
