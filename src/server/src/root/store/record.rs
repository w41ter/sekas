// Copyright 2026-present The Sekas Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use prost::Message;
use sekas_api::MAX_VALUE_SIZE;
use sekas_api::server::v1::{
    DeleteRequest, PutRequest, ShardWriteRequest, Value, WriteCondition, WriteConditionType,
};
use sekas_rock::memcomparable;

use crate::{Error, Result};

const PART_INDEX_BYTES: usize = size_of::<u32>();
const HEADER_BYTES: usize = size_of::<u32>() * 2;

/// A record read from one snapshot. Every mutation is conditional on the
/// version of its first part, including a mutation that only changes the tail.
/// Append at most one mutation per record to a batch.
pub(in crate::root) struct StoredRecord<M> {
    pub value: M,
    prefix: Vec<u8>,
    version: u64,
    parts: Vec<Vec<u8>>,
}

impl<M: Message> StoredRecord<M> {
    pub fn insert(batch: &mut ShardWriteRequest, key: &[u8], value: &M) -> Result<()> {
        write_record(batch, &memcomparable::encode(key), None, &[], value)
    }

    pub fn replace(&self, batch: &mut ShardWriteRequest, value: &M) -> Result<()> {
        write_record(batch, &self.prefix, Some(self.version), &self.parts, value)
    }

    pub fn delete(&self, batch: &mut ShardWriteRequest) {
        for index in 0..self.parts.len() {
            batch.deletes.push(DeleteRequest {
                key: part_key(&self.prefix, index),
                conditions: if index == 0 { vec![condition(Some(self.version))] } else { vec![] },
                ..Default::default()
            });
        }
    }
}

/// Read in physical key order. Each record's parts are consecutive, and the
/// header describes the stored layout independently of the writer's part size.
pub(in crate::root) async fn decode_records<M: Message + Default>(
    rows: impl IntoIterator<Item = (Vec<u8>, Value)>,
) -> Result<Vec<StoredRecord<M>>> {
    const RECORDS_PER_YIELD: usize = 16;
    let mut rows = rows
        .into_iter()
        .filter_map(|(key, value)| Some((key, value.version, value.content?)))
        .peekable();
    let mut records = Vec::new();
    while let Some((key, version, head)) = rows.next() {
        if !records.is_empty() && records.len().is_multiple_of(RECORDS_PER_YIELD) {
            sekas_runtime::yield_now().await;
        }
        let (prefix, index) = split_part_key(&key)?;
        if index != 0 || head.len() < HEADER_BYTES {
            return Err(Error::InvalidData("catalog record header".into()));
        }
        let count = u32::from_be_bytes(head[..4].try_into().unwrap()) as usize;
        let total_len = u32::from_be_bytes(head[4..8].try_into().unwrap()) as usize;
        let mut len = head.len() - HEADER_BYTES;
        let mut parts = vec![head];
        while rows.peek().is_some_and(|(key, _, _)| {
            key.len() == prefix.len() + PART_INDEX_BYTES && key.starts_with(prefix)
        }) {
            let (key, _, part) = rows.next().unwrap();
            let (_, index) = split_part_key(&key)?;
            if index != parts.len() || index >= count || part.is_empty() {
                return Err(Error::InvalidData("catalog record part number or length".into()));
            }
            len += part.len();
            parts.push(part);
        }
        if parts.len() != count || len != total_len {
            return Err(Error::InvalidData("catalog record size".into()));
        }

        let value = if parts.len() == 1 {
            M::decode(&parts[0][HEADER_BYTES..])?
        } else {
            let mut bytes = Vec::with_capacity(len);
            bytes.extend_from_slice(&parts[0][HEADER_BYTES..]);
            for part in &parts[1..] {
                bytes.extend_from_slice(part);
            }
            M::decode(bytes.as_slice())?
        };
        records.push(StoredRecord { value, prefix: prefix.to_vec(), version, parts });
    }
    Ok(records)
}

fn split_part_key(key: &[u8]) -> Result<(&[u8], usize)> {
    let Some((prefix, index)) = key.split_last_chunk::<PART_INDEX_BYTES>() else {
        return Err(Error::InvalidData("catalog record key".into()));
    };
    if !memcomparable::is_encoded_key(prefix) {
        return Err(Error::InvalidData("catalog record key encoding".into()));
    }
    Ok((prefix, u32::from_be_bytes(*index) as usize))
}

fn write_record(
    batch: &mut ShardWriteRequest,
    prefix: &[u8],
    version: Option<u64>,
    old_parts: &[Vec<u8>],
    value: &impl Message,
) -> Result<()> {
    let len = u32::try_from(value.encoded_len())
        .map_err(|_| Error::ResourceExhausted("catalog record size".into()))?;
    let bytes = value.encode_to_vec();
    let (first, rest) = bytes.split_at(bytes.len().min(MAX_VALUE_SIZE - HEADER_BYTES));
    let count = 1 + rest.len().div_ceil(MAX_VALUE_SIZE);
    let mut head = Vec::with_capacity(HEADER_BYTES + first.len());
    head.extend_from_slice(&(count as u32).to_be_bytes());
    head.extend_from_slice(&len.to_be_bytes());
    head.extend_from_slice(first);

    batch.puts.push(PutRequest {
        key: part_key(prefix, 0),
        value: head,
        conditions: vec![condition(version)],
        ..Default::default()
    });
    for (offset, part) in rest.chunks(MAX_VALUE_SIZE).enumerate() {
        let index = offset + 1;
        if old_parts.get(index).is_some_and(|old| old == part) {
            continue;
        }
        batch.puts.push(PutRequest {
            key: part_key(prefix, index),
            value: part.to_vec(),
            ..Default::default()
        });
    }
    for index in count..old_parts.len() {
        batch.deletes.push(DeleteRequest { key: part_key(prefix, index), ..Default::default() });
    }
    Ok(())
}

fn condition(version: Option<u64>) -> WriteCondition {
    match version {
        Some(version) => WriteCondition {
            r#type: WriteConditionType::ExpectVersion.into(),
            version,
            ..Default::default()
        },
        None => WriteCondition {
            r#type: WriteConditionType::ExpectNotExists.into(),
            ..Default::default()
        },
    }
}

fn part_key(prefix: &[u8], index: usize) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + PART_INDEX_BYTES);
    key.extend_from_slice(prefix);
    key.extend_from_slice(&(index as u32).to_be_bytes());
    key
}

#[cfg(test)]
mod tests {
    use sekas_api::server::v1::DatabaseDesc;

    use super::*;

    #[sekas_macro::test]
    async fn reads_stored_parts_independently_of_write_size() {
        let value = DatabaseDesc { id: 42, name: "catalog".into() };
        let bytes = value.encode_to_vec();
        let key = b"db\0";
        let prefix = memcomparable::encode(key);
        let next = memcomparable::encode(b"db\0other");
        assert!(prefix < next);
        assert!(!next.starts_with(&prefix));

        let mut head = [2_u32.to_be_bytes(), (bytes.len() as u32).to_be_bytes()].concat();
        head.extend_from_slice(&bytes[..3]);
        let row = |prefix: &[u8], index: usize, bytes: Vec<u8>| {
            (part_key(prefix, index), Value { version: 1, content: Some(bytes) })
        };
        let short = row(&prefix, 0, head.clone());
        assert!(decode_records::<DatabaseDesc>([short]).await.is_err());

        let mut next_record = ShardWriteRequest::default();
        StoredRecord::insert(&mut next_record, b"db\0other", &value).unwrap();
        let records: Vec<StoredRecord<DatabaseDesc>> = decode_records([
            row(&prefix, 0, head),
            row(&prefix, 1, bytes[3..].to_vec()),
            row(&next, 0, next_record.puts.pop().unwrap().value),
        ])
        .await
        .unwrap();
        assert_eq!(records.len(), 2);
        assert!(records.iter().all(|record| record.value == value));
    }
}
