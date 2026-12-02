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
        let mut records = decode_scan(rows)?;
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
        decode_scan(self.scan(record_range_request(shard_id, prefix)).await?)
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
        self.submit_request_at_epoch(req, self.replica.epoch()).await
    }

    pub(super) async fn submit_request_at_epoch(
        &self,
        req: Request,
        epoch: u64,
    ) -> Result<GroupResponse> {
        use crate::replica::ExecCtx;
        use crate::replica::retry::execute;

        let range_scan = match &req {
            Request::Scan(scan) if scan.prefix.is_none() => Some(scan.shard_id),
            _ => None,
        };
        let mut request = GroupRequest {
            group_id: ROOT_GROUP_ID,
            epoch,
            expected_term: None,
            request: Some(GroupRequestUnion { request: Some(req) }),
        };

        let ctx = ExecCtx::default();
        loop {
            match execute(&self.replica, &ctx, &request).await {
                Err(Error::EpochNotMatch(desc))
                    if range_scan
                        .is_some_and(|shard| can_retry_range_scan(request.epoch, shard, &desc)) =>
                {
                    request.epoch = desc.epoch;
                }
                result => return result,
            }
        }
    }
}

fn can_retry_range_scan(epoch: u64, shard: u64, desc: &GroupDesc) -> bool {
    // Membership changes leave the catalog's key ranges intact.
    desc.epoch > epoch
        && Epoch(desc.epoch).shard_epoch() == Epoch(epoch).shard_epoch()
        && desc.shard(shard).is_some()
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
    let end = lexical::lexical_next_boundary(prefix);
    // The terminator of a complete key makes encode(prefix) a lower bound,
    // not a byte prefix of the longer keys in the range.
    Scan(ShardScanRequest {
        shard_id,
        start_key: (!prefix.is_empty()).then(|| memcomparable::encode(prefix)),
        end_key: (!end.is_empty()).then(|| memcomparable::encode(&end)),
        exclude_end_key: true,
        start_version: TXN_MAX_VERSION,
        ..Default::default()
    })
}

pub(super) fn decode_scan<M: Message + Default>(
    rows: Vec<ValueSet>,
) -> Result<Vec<StoredRecord<M>>> {
    record::decode_records(
        rows.into_iter().filter_map(|mut row| Some((row.user_key, row.values.pop()?))),
    )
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
    fn catalog_range_scan_can_retry_after_membership_change() {
        let epoch = sekas_api::apply_shard_delta(0);
        let member_change = GroupDesc {
            id: ROOT_GROUP_ID,
            epoch: sekas_api::apply_config_delta(epoch),
            shards: vec![ShardDesc::whole(1, 1)],
            ..Default::default()
        };
        assert!(can_retry_range_scan(epoch, 1, &member_change));
        assert!(!can_retry_range_scan(epoch, 2, &member_change));
        assert!(!can_retry_range_scan(member_change.epoch, 1, &member_change));

        let shard_change =
            GroupDesc { epoch: sekas_api::apply_shard_delta(member_change.epoch), ..member_change };
        assert!(!can_retry_range_scan(epoch, 1, &shard_change));
    }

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
