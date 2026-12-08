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

use prost::Message;
use sekas_api::Epoch;
use sekas_api::server::v1::group_request_union::Request::{self, *};
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::*;
use sekas_rock::{lexical, memcomparable};
use sekas_schema::system::txn::TXN_MAX_VERSION;

pub(super) mod record;

use record::StoredRecord;

use crate::constants::ROOT_GROUP_ID;
use crate::engine::{Snapshot, SnapshotMode};
use crate::replica::Replica;
use crate::{Error, Result};

pub struct RootStore {
    replica: Arc<Replica>,
}

impl RootStore {
    pub fn new(replica: Arc<Replica>) -> Self {
        Self { replica }
    }

    pub(super) async fn term(&self) -> Result<u64> {
        self.replica
            .on_leader("root scheduling", true)
            .await?
            .ok_or_else(|| Error::NotRootLeader(RootDesc::default(), 0, None))
    }

    pub(super) async fn check_lease(&self) -> Result<()> {
        self.replica.check_lease().await
    }

    pub async fn batch_write(&self, batch: ShardWriteRequest) -> Result<()> {
        let counts = (batch.deletes.len(), batch.puts.len());
        let response = self
            .submit_request(Request::Write(batch))
            .await?
            .response
            .and_then(|response| response.response)
            .ok_or_else(|| Error::InvalidData("catalog write response".into()))?;
        check_write_response(response, counts)
    }

    pub async fn put(&self, shard_id: u64, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        self.batch_write(ShardWriteRequest {
            shard_id,
            puts: vec![PutRequest {
                put_type: PutType::None.into(),
                key,
                value,
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
    }

    pub async fn get(&self, shard_id: u64, user_key: &[u8]) -> Result<Option<Vec<u8>>> {
        let get = ShardGetRequest {
            shard_id,
            start_version: sekas_schema::system::txn::TXN_MAX_VERSION,
            user_key: user_key.to_owned(),
        };
        let resp = self.submit_request(Request::Get(get)).await?;
        let resp = resp
            .response
            .ok_or_else(|| Error::InvalidArgument("GetResponse".into()))?
            .response
            .ok_or_else(|| Error::InvalidArgument("GetResponseUnion".into()))?;
        if let group_response_union::Response::Get(resp) = resp {
            Ok(resp.value.and_then(|v| v.content))
        } else {
            Err(Error::InvalidArgument("GetResponse".into()))
        }
    }

    pub(super) async fn get_record<M: Message + Default>(
        &self,
        shard_id: u64,
        key: &[u8],
    ) -> Result<Option<StoredRecord<M>>> {
        let rows = self.scan(scan_request(shard_id, memcomparable::encode(key))).await?;
        let mut records = decode_scan(rows).await?;
        if records.len() > 1 {
            return Err(Error::InvalidData("multiple catalog records for one key".into()));
        }
        Ok(records.pop())
    }

    pub(super) async fn scan_records<M: Message + Default>(
        &self,
        shard_id: u64,
        prefix: &[u8],
    ) -> Result<Vec<StoredRecord<M>>> {
        let term = self.term().await?;
        let shard_epoch = Epoch(self.replica.epoch()).shard_epoch();
        let (start, end) = record_range(prefix);
        let engine = self.replica.group_engine();
        let snapshot =
            engine.snapshot(shard_id, SnapshotMode::Start { start_key: start.as_deref() })?;
        let rows = scan_snapshot_rows(snapshot, end.as_deref()).await?;
        let records = record::decode_records(rows).await?;
        if self.term().await? != term {
            return Err(Error::NotRootLeader(RootDesc::default(), 0, None));
        }
        if Epoch(self.replica.epoch()).shard_epoch() != shard_epoch {
            return Err(Error::EpochNotMatch(self.replica.descriptor()));
        }
        Ok(records)
    }

    pub(super) async fn list_entries(
        &self,
        shard_id: u64,
        prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self
            .scan(scan_request(shard_id, prefix.to_owned()))
            .await?
            .into_iter()
            .filter_map(|mut entry| Some((entry.user_key, entry.values.pop()?.content?)))
            .collect())
    }

    async fn scan(&self, request: Request) -> Result<Vec<ValueSet>> {
        let resp = self.submit_request(request).await?;
        let resp = resp
            .response
            .ok_or_else(|| Error::InvalidArgument("PrefixListResponse".into()))?
            .response
            .ok_or_else(|| Error::InvalidArgument("PrefixListUnionResponse".into()))?;

        if let group_response_union::Response::Scan(resp) = resp {
            Ok(resp.data)
        } else {
            Err(Error::InvalidArgument("PrefixListResponse".into()))
        }
    }

    async fn submit_request(&self, req: Request) -> Result<GroupResponse> {
        use crate::replica::ExecCtx;
        use crate::replica::retry::execute;

        let request = GroupRequest {
            group_id: ROOT_GROUP_ID,
            epoch: self.replica.epoch(),
            expected_term: None,
            request: Some(GroupRequestUnion { request: Some(req) }),
        };
        execute(&self.replica, &ExecCtx::default(), &request).await
    }
}

/// Keep one snapshot across batches so all parts of a record come from the same
/// read.
async fn scan_snapshot_rows(
    mut snapshot: Snapshot<'_>,
    end: Option<&[u8]>,
) -> Result<Vec<(Vec<u8>, Value)>> {
    const ROWS_PER_BATCH: usize = 64;
    let mut rows = Vec::new();
    loop {
        for _ in 0..ROWS_PER_BATCH {
            let Some(entries) = snapshot.next() else { return Ok(rows) };
            let mut entries = entries?;
            if end.is_some_and(|end| entries.user_key() >= end) {
                return Ok(rows);
            }
            if let Some(entry) = entries.next().transpose()? {
                if entry.version() > TXN_MAX_VERSION {
                    return Err(Error::InvalidData("transaction intent in catalog record".into()));
                }
                if entry.value().is_some() {
                    rows.push((entry.user_key().to_vec(), entry.into()));
                }
            }
        }
        sekas_runtime::yield_now().await;
    }
}

fn record_range(prefix: &[u8]) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    let end = lexical::lexical_next_boundary(prefix);
    // An encoded complete key is a lower bound for longer keys with this logical
    // prefix.
    let start = (!prefix.is_empty()).then(|| memcomparable::encode(prefix));
    let end = (!end.is_empty()).then(|| memcomparable::encode(&end));
    (start, end)
}

pub(super) fn scan_request(shard_id: u64, prefix: Vec<u8>) -> Request {
    Scan(ShardScanRequest {
        shard_id,
        prefix: Some(prefix),
        start_version: TXN_MAX_VERSION,
        ..Default::default()
    })
}

pub(super) fn record_range_request(shard_id: u64, prefix: &[u8]) -> Request {
    let (start_key, end_key) = record_range(prefix);
    Scan(ShardScanRequest {
        shard_id,
        start_key,
        end_key,
        exclude_end_key: true,
        start_version: TXN_MAX_VERSION,
        ..Default::default()
    })
}

pub(super) async fn decode_scan<M: Message + Default>(
    rows: Vec<ValueSet>,
) -> Result<Vec<StoredRecord<M>>> {
    record::decode_records(
        rows.into_iter().filter_map(|mut row| Some((row.user_key, row.values.pop()?))),
    )
    .await
}

pub(super) fn check_write_response(response: Response, counts: (usize, usize)) -> Result<()> {
    let Response::Write(response) = response else {
        return Err(Error::InvalidData("catalog write response".into()));
    };
    if (response.deletes.len(), response.puts.len()) != counts {
        return Err(Error::InvalidData("catalog write result count".into()));
    }
    let mut first_error = None;
    for result in response.deletes.into_iter().chain(response.puts) {
        if let Err(error) = result.into_result() {
            let error = Error::from(error);
            // A failed condition marks every other operation as unexecuted.
            if matches!(error, Error::CasFailed(..)) {
                return Err(error);
            }
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_bounds_scan_logical_prefixes() {
        let keys: &[&[u8]] =
            &[b"", b"db", b"db\0", b"db\0table", b"db\xff", b"dc", b"\xff", b"\xff\0"];
        for prefix in [b"".as_slice(), b"db", b"db\0", b"\xff"] {
            let Request::Scan(scan) = record_range_request(1, prefix) else { unreachable!() };
            for key in keys {
                let mut part_key = memcomparable::encode(key);
                part_key.extend_from_slice(&0_u32.to_be_bytes());
                let in_range = scan.start_key.as_ref().is_none_or(|start| start <= &part_key)
                    && scan.end_key.as_ref().is_none_or(|end| &part_key < end);
                assert_eq!(in_range, key.starts_with(prefix), "{prefix:?} {key:?}");
            }
        }
    }
}
