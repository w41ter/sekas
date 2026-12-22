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
use sekas_api::server::v1::*;
use sekas_client::trace::{local_span, span_name};
use sekas_schema::system::txn::TXN_INTENT_VERSION;

use super::cmd_get::decode_intent;
use super::committed_intent_value;
use crate::engine::{GroupEngine, MvccIterator, SnapshotMode};
use crate::node::move_shard::ForwardCtx;
use crate::node::txn_resolver::{TxnDecision, TxnRef};
use crate::read_io::{ReadIo, ReadKind};
use crate::replica::ExecCtx;
use crate::{Error, Result};

/// Merge the prefix covered by both scans of a moving shard.
pub(crate) fn merge_scan_response(
    req: &ShardScanRequest,
    target: ShardScanResponse,
    source: ShardScanResponse,
    target_through: Option<&[u8]>,
    source_through: Option<&[u8]>,
) -> Result<(ShardScanResponse, Option<Vec<u8>>)> {
    let mut scanned_through: Option<&[u8]> = None;
    for (page, through) in [(&target, target_through), (&source, source_through)] {
        if !page.has_more {
            continue;
        }
        let key =
            through.or_else(|| page.data.last().map(|row| row.user_key.as_slice())).ok_or_else(
                || Error::InvalidData("a truncated shard scan must have a continuation key".into()),
            )?;
        scanned_through = Some(scanned_through.map_or(key, |previous| previous.min(key)));
    }
    let scanned_through = scanned_through.map(<[u8]>::to_vec);

    let mut data = Vec::new();
    let mut total_bytes = 0_u64;
    let mut has_more = scanned_through.is_some();
    let mut target_iter = target.data.into_iter().peekable();
    let mut source_iter = source.data.into_iter().peekable();
    while let Some(row) = match (target_iter.peek(), source_iter.peek()) {
        (Some(target), Some(source)) if target.user_key == source.user_key => {
            source_iter.next();
            target_iter.next()
        }
        (Some(target), Some(source)) if source.user_key < target.user_key => source_iter.next(),
        (Some(_), _) => target_iter.next(),
        (None, _) => source_iter.next(),
    } {
        if scanned_through.as_ref().is_some_and(|key| row.user_key > *key) {
            break;
        }
        if !req.include_raw_data && row.values.first().is_none_or(|v| v.content.is_none()) {
            continue;
        }
        if (req.limit != 0 && data.len() as u64 == req.limit)
            || (req.limit_bytes != 0 && total_bytes >= req.limit_bytes)
        {
            has_more = true;
            break;
        }
        total_bytes += row.user_key.len() as u64;
        total_bytes += row
            .values
            .iter()
            .filter_map(|v| v.content.as_ref())
            .map(|v| v.len() as u64)
            .sum::<u64>();
        data.push(row);
    }

    Ok((ShardScanResponse { data, has_more }, scanned_through))
}

pub(crate) struct ScanCandidates {
    pub response: ShardScanResponse,
    pub through: Option<Vec<u8>>,
    intents: Vec<(usize, TxnIntent)>,
}

impl ScanCandidates {
    pub fn has_intents(&self) -> bool {
        !self.intents.is_empty()
    }

    pub fn blockers(&self, shard_id: u64, table_id: u64) -> Vec<TxnRef> {
        self.intents
            .iter()
            .map(|(index, intent)| {
                TxnRef::new(shard_id, Some(table_id), &self.response.data[*index].user_key, intent)
            })
            .collect()
    }

    pub fn finish(
        mut self,
        req: &ShardScanRequest,
        keep_tombstones: bool,
        decisions: &std::collections::HashMap<u64, TxnDecision>,
    ) -> ShardScanResponse {
        if self.intents.is_empty() {
            return self.response;
        }
        for (index, intent) in self.intents {
            if let Some(value) = committed_intent_value(&intent, decisions[&intent.start_version])
                .filter(|value| value.version <= req.start_version)
            {
                let values = &mut self.response.data[index].values;
                if req.include_raw_data {
                    match values.binary_search_by(|old| value.version.cmp(&old.version)) {
                        Ok(i) => values[i] = value,
                        Err(i) => values.insert(i, value),
                    }
                } else if values.first().is_none_or(|old| old.version <= value.version) {
                    values.clear();
                    values.push(value);
                }
            }
        }
        self.response.data.retain(|row| {
            row.values.first().is_some_and(|value| {
                req.include_raw_data || keep_tombstones || value.content.is_some()
            })
        });
        self.response
    }
}

const SCAN_SLICE_BYTES: u64 = 64 * 1024;

/// Capture the candidates from one snapshot before waiting for any decision.
pub(crate) async fn scan(
    io: &ReadIo,
    exec_ctx: &ExecCtx,
    engine: &GroupEngine,
    req: &ShardScanRequest,
    resume_after: Option<&[u8]>,
) -> Result<ScanCandidates> {
    if !req.allow_scan_moving_shard {
        if let Some(desc) = exec_ctx.move_shard_desc.as_ref().filter(|desc| {
            desc.get_shard_id() == req.shard_id && desc.src_group_id == exec_ctx.group_id
        }) {
            return Err(Error::Forward(ForwardCtx { movement: desc.clone(), payloads: vec![] }));
        }
    }

    let kind = if req.include_raw_data { ReadKind::RawScan } else { ReadKind::Scan };
    let engine = engine.clone();
    let req = req.clone();
    let resume_after = resume_after.map(<[u8]>::to_vec);
    let keep_tombstones = exec_ctx.scan_with_tombstones;
    io.run_sliced(kind, async move {
        scan_rows(&engine, &req, resume_after.as_deref(), keep_tombstones, SCAN_SLICE_BYTES).await
    })
    .await
}

async fn scan_rows(
    engine: &GroupEngine,
    req: &ShardScanRequest,
    resume_after: Option<&[u8]>,
    keep_tombstones: bool,
    slice_bytes: u64,
) -> Result<ScanCandidates> {
    let mode = match (&req.prefix, resume_after) {
        (Some(prefix), None) => SnapshotMode::Prefix { key: prefix },
        (_, resume_after) => {
            SnapshotMode::Start { start_key: resume_after.or(req.start_key.as_deref()) }
        }
    };
    let mut snapshot = {
        let _span = local_span(span_name::ENGINE_SNAPSHOT_RANGE);
        engine.snapshot(req.shard_id, mode)?
    };

    let mut data = Vec::new();
    let mut intents = Vec::new();
    let mut candidate_bytes = 0;
    let has_more = 'page: loop {
        let slice_start_bytes = snapshot.scanned_bytes();
        {
            let _span = local_span(span_name::ENGINE_SCAN_MVCC);
            while snapshot.scanned_bytes() - slice_start_bytes < slice_bytes {
                let Some(iter) = snapshot.next() else {
                    break 'page false;
                };
                let iter = iter?;
                let key = iter.user_key();
                if req.prefix.as_ref().is_some_and(|prefix| !key.starts_with(prefix))
                    || req.end_key.as_deref().is_some_and(|end| key > end)
                {
                    break 'page false;
                }
                if resume_after.is_some_and(|start| key <= start)
                    || (req.prefix.is_none()
                        && ((req.exclude_start_key && req.start_key.as_deref() == Some(key))
                            || (req.exclude_end_key && req.end_key.as_deref() == Some(key))))
                {
                    continue;
                }
                let (row, intent) = scan_row(iter, req)?;
                if let Some(intent) = intent {
                    candidate_bytes += intent.value.as_ref().map_or(0, Vec::len);
                    intents.push((data.len(), intent));
                } else if row.values.first().is_none_or(|value| {
                    value.content.is_none() && !req.include_raw_data && !keep_tombstones
                }) {
                    continue;
                }
                candidate_bytes += row.user_key.len()
                    + row
                        .values
                        .iter()
                        .filter_map(|value| value.content.as_ref())
                        .map(Vec::len)
                        .sum::<usize>();
                data.push(row);

                if (req.limit != 0 && req.limit as usize == data.len())
                    || (req.limit_bytes != 0 && req.limit_bytes as usize <= candidate_bytes)
                {
                    break 'page true;
                }
            }
        }
        ReadIo::yield_slice().await;
    };

    let through = if has_more { data.last().map(|row| row.user_key.clone()) } else { None };
    Ok(ScanCandidates { response: ShardScanResponse { data, has_more }, through, intents })
}

fn scan_row(
    mut iter: MvccIterator<'_, '_>,
    req: &ShardScanRequest,
) -> Result<(ValueSet, Option<TxnIntent>)> {
    let mut row = ValueSet { user_key: iter.user_key().to_vec(), values: Vec::new() };
    let mut intent = None;
    for entry in &mut iter {
        let entry = entry?;
        if entry.version() == TXN_INTENT_VERSION && !req.ignore_txn_intent {
            let txn = decode_intent(&row.user_key, entry.value())?;
            if txn.start_version < req.start_version {
                intent = Some(txn);
            }
            continue;
        }
        if entry.version() <= req.start_version {
            row.values.push(entry.into());
            if !req.include_raw_data {
                break;
            }
        }
    }
    Ok((row, intent))
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use futures::poll;
    use sekas_rock::fn_name;

    use super::*;
    use crate::engine::{WriteBatch, WriteStates, create_group_engine};
    use crate::testutil::TempDir;

    const SHARD_ID: u64 = 1;

    fn commit_values(engine: &GroupEngine, key: &[u8], values: &[Value]) {
        let mut wb = WriteBatch::default();
        for Value { version, content } in values {
            if let Some(value) = content {
                engine.put(&mut wb, SHARD_ID, key, value, *version).unwrap();
            } else {
                engine.tombstone(&mut wb, SHARD_ID, key, *version).unwrap();
            }
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();
    }

    async fn scan(
        exec_ctx: &ExecCtx,
        engine: &GroupEngine,
        req: &ShardScanRequest,
        resume_after: Option<&[u8]>,
    ) -> Result<ScanCandidates> {
        super::scan(ReadIo::for_test(), exec_ctx, engine, req, resume_after).await
    }

    #[sekas_macro::test]
    async fn scan_yields_after_filtered_bytes_and_keeps_its_read_view() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let b = Value::with_value(b"b".to_vec(), 1);
        commit_values(&engine, b"a", &[Value::tombstone(1)]);
        commit_values(&engine, b"b", std::slice::from_ref(&b));

        let req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 10,
            limit: 1,
            ..Default::default()
        };
        let mut scan = pin!(scan_rows(&engine, &req, None, false, 1));
        assert!(poll!(&mut scan).is_pending());

        commit_values(&engine, b"b", &[Value::tombstone(2)]);
        let page = scan.await.unwrap();
        assert_eq!(page.response.data, vec![ValueSet { user_key: b"b".to_vec(), values: vec![b] }]);
        assert_eq!(page.through.as_deref(), Some(b"b".as_slice()));
    }

    #[sekas_macro::test]
    async fn scan_inserts_resolved_intent_in_mvcc_order() {
        use prost::Message;

        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let intent = TxnIntent::with_put(100, Some(Vec::new()));
        let newest = Value::with_value(b"newer".to_vec(), 130);
        let prior = Value::with_value(b"prior".to_vec(), 110);
        commit_values(
            &engine,
            b"a",
            &[
                newest.clone(),
                Value::tombstone(120),
                prior.clone(),
                Value::with_value(intent.encode_to_vec(), TXN_INTENT_VERSION),
            ],
        );
        let mut request = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 130,
            include_raw_data: true,
            ..Default::default()
        };
        let ctx = ExecCtx::default();
        let decisions = [(100, TxnDecision::Committed(120))].into_iter().collect();
        let raw =
            scan(&ctx, &engine, &request, None).await.unwrap().finish(&request, false, &decisions);
        assert_eq!(
            raw.data[0].values,
            vec![newest.clone(), Value::with_value(Vec::new(), 120), prior]
        );

        request.include_raw_data = false;
        let normal =
            scan(&ctx, &engine, &request, None).await.unwrap().finish(&request, false, &decisions);
        assert_eq!(normal.data[0].values, vec![newest]);
    }

    #[sekas_macro::test]
    async fn scan_captures_progress_when_all_candidates_are_filtered() {
        use prost::Message;

        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let intent = TxnIntent::with_put(100, None);
        commit_values(
            &engine,
            b"a",
            &[Value::with_value(intent.encode_to_vec(), TXN_INTENT_VERSION)],
        );
        commit_values(&engine, b"b", &[Value::with_value(b"visible".to_vec(), 110)]);
        let request = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 120,
            limit: 1,
            ..Default::default()
        };
        let ctx = ExecCtx::default();
        let page = scan(&ctx, &engine, &request, None).await.unwrap();
        let through = page.through.clone();
        let decisions = [(100, TxnDecision::Committed(120))].into_iter().collect();
        let first = page.finish(&request, false, &decisions);
        assert!(first.data.is_empty());
        assert!(first.has_more);
        assert_eq!(through.as_deref(), Some(b"a".as_slice()));

        let next = scan(&ctx, &engine, &request, through.as_deref()).await.unwrap().response;
        assert_eq!(next.data[0].user_key, b"b");
    }

    #[sekas_macro::test]
    async fn scan_with_limit_should_returns_all_versions() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;

        let key = vec![0u8];
        for i in 1..101u8 {
            let value = vec![i];
            let value = Value::with_value(value, i as u64);
            commit_values(&engine, &key, &[value]);
        }

        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            limit: 1,
            include_raw_data: true,
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 1);
        assert_eq!(resp.data[0].values.len(), 100);
    }

    #[sekas_macro::test]
    async fn scan_with_limit_should_returns_more() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;

        for i in 1..100u8 {
            let (key, value) = (vec![i], vec![i]);
            let value = Value::with_value(value, 100);
            commit_values(&engine, &key, &[value]);
        }

        // case 1: scan single key returns has more.
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            limit: 1,
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert!(resp.has_more);

        // case 2: scan all keys returns no more.
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            limit: 1000,
            ..Default::default()
        };

        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert!(!resp.has_more);
    }

    #[test]
    fn merge_scan_response_respects_limit() {
        let req = ShardScanRequest { limit: 2, ..Default::default() };
        let target = ShardScanResponse {
            data: vec![
                ValueSet { user_key: b"a".to_vec(), values: vec![Value::with_value(vec![1], 1)] },
                ValueSet { user_key: b"c".to_vec(), values: vec![Value::with_value(vec![3], 1)] },
            ],
            has_more: false,
        };
        let source = ShardScanResponse {
            data: vec![
                ValueSet { user_key: b"b".to_vec(), values: vec![Value::with_value(vec![2], 1)] },
                ValueSet { user_key: b"d".to_vec(), values: vec![Value::with_value(vec![4], 1)] },
            ],
            has_more: false,
        };

        let (resp, _) = merge_scan_response(&req, target, source, None, None).unwrap();
        assert_eq!(resp.data.len(), 2);
        assert_eq!(resp.data[0].user_key, b"a".to_vec());
        assert_eq!(resp.data[1].user_key, b"b".to_vec());
        assert!(resp.has_more);
    }

    #[test]
    fn merge_scan_response_stops_at_the_shorter_scan() {
        let row = |key: u8| ValueSet {
            user_key: vec![key],
            values: vec![Value::with_value(vec![key], 1)],
        };
        let earlier = ShardScanResponse { data: vec![row(b'b')], has_more: true };
        let later = ShardScanResponse { data: vec![row(b'a'), row(b'd')], has_more: false };
        let request = ShardScanRequest::default();
        for (target, source) in [(earlier.clone(), later.clone()), (later, earlier)] {
            let (response, scanned_through) =
                merge_scan_response(&request, target, source, None, None).unwrap();
            assert_eq!(response.data, vec![row(b'a'), row(b'b')]);
            assert_eq!(scanned_through, Some(vec![b'b']));
            assert!(response.has_more);
        }
    }

    #[test]
    fn merge_scan_response_respects_combined_byte_limit() {
        let row = |key: u8| ValueSet {
            user_key: vec![key],
            values: vec![Value::with_value(vec![key], 1)],
        };
        let target = ShardScanResponse { data: vec![row(b'a'), row(b'c')], has_more: false };
        let source = ShardScanResponse { data: vec![row(b'b')], has_more: false };
        let request = ShardScanRequest { limit_bytes: 4, ..Default::default() };
        let (response, _) = merge_scan_response(&request, target, source, None, None).unwrap();
        assert_eq!(response.data, vec![row(b'a'), row(b'b')]);
        assert!(response.has_more);
    }

    #[sekas_macro::test]
    async fn scan_with_request_range() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;

        for i in 1..100u8 {
            let (key, value) = (vec![i], vec![i]);
            let value = Value::with_value(value, 100);
            commit_values(&engine, &key, &[value]);
        }

        // case 1: scan exclude start key.
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            start_key: Some(vec![1u8]),
            exclude_start_key: true,
            limit: 1,
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 1);
        assert_eq!(resp.data[0].user_key, vec![2u8]);

        // case 2: scan exclude end key.
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            start_key: Some(vec![1u8]),
            end_key: Some(vec![2u8]),
            exclude_end_key: true,
            limit: 2,
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert!(!resp.has_more);
        assert_eq!(resp.data.len(), 1);
        assert_eq!(resp.data[0].user_key, vec![1u8]);

        // case 3: scan in range.
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            start_key: Some(vec![3u8]),
            end_key: Some(vec![4u8]),
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 2);
        assert_eq!(resp.data[0].user_key, vec![3u8]);
        assert_eq!(resp.data[1].user_key, vec![4u8]);
    }

    #[sekas_macro::test]
    async fn scan_with_prefix() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;

        // prepare keys
        // a1, b1, b2, c1
        let i: u8 = 1;
        let (key, value) = (vec![b'a', i], vec![i]);
        let value = Value::with_value(value, 100);
        commit_values(&engine, &key, &[value]);

        let (key, value) = (vec![b'b', i], vec![i]);
        let value = Value::with_value(value, 100);
        commit_values(&engine, &key, &[value]);

        let i = 2;
        let (key, value) = (vec![b'b', i], vec![i]);
        let value = Value::with_value(value, 100);
        commit_values(&engine, &key, &[value]);

        let i = 1;
        let (key, value) = (vec![b'c', i], vec![i]);
        let value = Value::with_value(value, 100);
        commit_values(&engine, &key, &[value]);

        // case 1. scan b'a'
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            prefix: Some(vec![b'a']),
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 1);
        assert_eq!(resp.data[0].user_key, vec![b'a', 1]);

        // case 2. scan b'b'
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            prefix: Some(vec![b'b']),
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 2);
        assert_eq!(resp.data[0].user_key, vec![b'b', 1]);
        assert_eq!(resp.data[1].user_key, vec![b'b', 2]);

        // case 3. scan b'c'
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            prefix: Some(vec![b'c']),
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 1);
        assert_eq!(resp.data[0].user_key, vec![b'c', 1]);

        // case 4. scan b'd'
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            prefix: Some(vec![b'd']),
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert!(resp.data.is_empty());
    }

    #[sekas_macro::test]
    async fn scan_value_set_ignore_tombstones() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;

        // prepare keys
        // a1 [value] 100,
        // b1 [tombstone] 100, [value] 90
        let i: u8 = 1;
        let (key, value) = (vec![b'a', i], vec![i]);
        let value = Value::with_value(value, 100);
        commit_values(&engine, &key, &[value]);

        let key = vec![b'b', i];
        let value = Value::tombstone(100);
        commit_values(&engine, &key, &[value]);

        let (key, value) = (vec![b'b', i], vec![i]);
        let value = Value::with_value(value, 90);
        commit_values(&engine, &key, &[value]);

        // case 1. the tombstone will be ignored.
        let scan_req =
            ShardScanRequest { shard_id: SHARD_ID, start_version: 1000, ..Default::default() };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 1);
        assert_eq!(resp.data[0].user_key, vec![b'a', 1]);

        // case 2. the value is visible if tombstone is not visible.
        let scan_req =
            ShardScanRequest { shard_id: SHARD_ID, start_version: 99, ..Default::default() };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 1);
        assert_eq!(resp.data[0].user_key, vec![b'b', 1]);
        assert_eq!(resp.data[0].values[0].version, 90);
    }

    #[sekas_macro::test]
    async fn scan_value_set_with_include_raws() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;

        // prepare keys
        // a1 [value] 100,
        // b1 [tombstone] 100, [value] 90
        let i: u8 = 1;
        let (key, value) = (vec![b'a', i], vec![i]);
        let value = Value::with_value(value, 100);
        commit_values(&engine, &key, &[value]);

        let key = vec![b'b', i];
        let value = Value::tombstone(100);
        commit_values(&engine, &key, &[value]);

        let (key, value) = (vec![b'b', i], vec![i]);
        let value = Value::with_value(value, 90);
        commit_values(&engine, &key, &[value]);

        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            include_raw_data: true,
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 2);
        assert_eq!(resp.data[0].user_key, vec![b'a', 1]);
        assert_eq!(resp.data[1].user_key, vec![b'b', 1]);
        assert_eq!(resp.data[1].values.len(), 2);
        assert_eq!(resp.data[1].values[0].version, 100);
        assert_eq!(resp.data[1].values[1].version, 90);
    }

    #[sekas_macro::test]
    async fn scan_value_set_ignore_txn_intent() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;

        // prepare keys
        // a1 [value] TXN INTENT, [value] 100
        let i: u8 = 1;
        let (key, value) = (vec![b'a', i], vec![i]);
        let value = Value::with_value(value, TXN_INTENT_VERSION);
        commit_values(&engine, &key, &[value]);
        let value = Value::with_value(vec![i], 100);
        commit_values(&engine, &key, &[value]);

        // case 1: ignore txn intent
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: 1000,
            include_raw_data: true,
            ignore_txn_intent: true,
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 1);
        assert_eq!(resp.data[0].user_key, vec![b'a', 1]);
        assert_eq!(resp.data[0].values.len(), 1);
        assert_eq!(resp.data[0].values[0].version, 100);

        // case 2: ignore txn intent and with TXN_INTENT_VERSION
        let scan_req = ShardScanRequest {
            shard_id: SHARD_ID,
            start_version: TXN_INTENT_VERSION,
            include_raw_data: true,
            ignore_txn_intent: true,
            ..Default::default()
        };
        let resp = scan(&ExecCtx::default(), &engine, &scan_req, None).await.unwrap().response;
        assert_eq!(resp.data.len(), 1);
        assert_eq!(resp.data[0].user_key, vec![b'a', 1]);
        assert_eq!(resp.data[0].values.len(), 2);
        assert_eq!(resp.data[0].values[0].version, TXN_INTENT_VERSION);
        assert_eq!(resp.data[0].values[1].version, 100);
    }
}
