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

use prost::Message;
use sekas_api::server::v1::*;
use sekas_client::trace::{local_span, span_name};
use sekas_schema::system::txn::TXN_INTENT_VERSION;

use crate::engine::{GroupEngine, SnapshotMode};
use crate::node::move_shard::ForwardCtx;
use crate::read_io::{ReadIo, ReadKind};
use crate::replica::ExecCtx;
use crate::{Error, Result};

pub(crate) async fn get(
    io: &ReadIo,
    exec_ctx: &ExecCtx,
    engine: &GroupEngine,
    req: &ShardGetRequest,
) -> Result<(Option<Value>, Option<TxnIntent>)> {
    let movement = exec_ctx.move_shard_desc.as_ref().filter(|d| d.get_shard_id() == req.shard_id);
    let kind = if movement.is_some() { ReadKind::AllVersions } else { ReadKind::Get };
    let (engine, req, movement) = (engine.clone(), req.clone(), movement.cloned());
    io.run(kind, move || {
        if let Some(movement) = movement {
            let payload = engine.get_all_versions(req.shard_id, &req.user_key)?;
            let forward_ctx = ForwardCtx { movement, payloads: vec![payload] };
            return Err(Error::Forward(forward_ctx));
        }
        read_key(&engine, req.shard_id, &req.user_key, req.start_version)
    })
    .await
}

fn read_key(
    engine: &GroupEngine,
    shard_id: u64,
    key: &[u8],
    read_version: u64,
) -> Result<(Option<Value>, Option<TxnIntent>)> {
    let mut snapshot = {
        let _span = local_span(span_name::ENGINE_SNAPSHOT_KEY);
        engine.snapshot(shard_id, SnapshotMode::Key { key })?
    };
    let mut intent = None;
    if let Some(iter) = snapshot.next() {
        for entry in iter? {
            let entry = entry?;
            if entry.version() == TXN_INTENT_VERSION {
                let txn = decode_intent(key, entry.value())?;
                if txn.start_version < read_version {
                    intent = Some(txn);
                }
            } else if entry.version() <= read_version {
                return Ok((Some(entry.into()), intent));
            }
        }
    }
    Ok((None, intent))
}

pub(super) fn decode_intent(key: &[u8], value: Option<&[u8]>) -> Result<TxnIntent> {
    let value =
        value.ok_or_else(|| Error::InvalidData(format!("intent for {key:?} has no value")))?;
    Ok(TxnIntent::decode(value)?)
}

#[cfg(test)]
mod tests {

    use sekas_rock::fn_name;

    use super::*;
    use crate::engine::{WriteBatch, WriteStates, create_group_engine};
    use crate::testutil::TempDir;

    fn commit_values(engine: &GroupEngine, key: &[u8], values: &[Value]) {
        let mut wb = WriteBatch::default();
        for Value { version, content } in values {
            if let Some(value) = content {
                engine.put(&mut wb, 1, key, value, *version).unwrap();
            } else {
                engine.tombstone(&mut wb, 1, key, *version).unwrap();
            }
        }
        engine.commit(wb, WriteStates::default(), false).unwrap();
    }

    #[sekas_macro::test]
    async fn read_key_without_intent() {
        // read_key should return the first value, including tombstone.
        struct TestCase {
            values: Vec<Value>,
            expect: Option<Value>,
        }
        let cases = vec![
            // empty values.
            TestCase { values: vec![], expect: None },
            // a tombstone.
            TestCase { values: vec![Value::tombstone(1)], expect: Some(Value::tombstone(1)) },
            // a write.
            TestCase {
                values: vec![Value::with_value(vec![b'1'], 1)],
                expect: Some(Value::with_value(vec![b'1'], 1)),
            },
            // a write overwrite a tombstone.
            TestCase {
                values: vec![Value::with_value(vec![b'1'], 2), Value::tombstone(1)],
                expect: Some(Value::with_value(vec![b'1'], 2)),
            },
            // a tombstone overwrite a write.
            TestCase {
                values: vec![Value::with_value(vec![b'1'], 1), Value::tombstone(2)],
                expect: Some(Value::tombstone(2)),
            },
        ];

        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        for (idx, TestCase { values, expect }) in cases.into_iter().enumerate() {
            let key = idx.to_string();
            commit_values(&engine, key.as_bytes(), &values);

            let got = read_key(&engine, 1, key.as_bytes(), 3).unwrap().0;
            assert_eq!(got, expect, "idx = {idx}");
        }
    }

    #[sekas_macro::test]
    async fn read_key_with_version_but_without_intent() {
        // read_key should return the first value in the target version, including
        // tombstone.
        struct TestCase {
            values: Vec<Value>,
            expect: Option<Value>,
        }
        let txn_version = 10;
        let cases = vec![
            // empty values.
            TestCase { values: vec![], expect: None },
            // a visible tombstone.
            TestCase { values: vec![Value::tombstone(10)], expect: Some(Value::tombstone(10)) },
            // a non-visible tombstone.
            TestCase { values: vec![Value::tombstone(11)], expect: None },
            // a visible write.
            TestCase {
                values: vec![Value::with_value(vec![b'1'], 1)],
                expect: Some(Value::with_value(vec![b'1'], 1)),
            },
            // a non-visible write.
            TestCase { values: vec![Value::with_value(vec![b'1'], 11)], expect: None },
            // a write overwrite a visible tombstone.
            TestCase {
                values: vec![Value::with_value(vec![b'1'], 11), Value::tombstone(1)],
                expect: Some(Value::tombstone(1)),
            },
            // a tombstone overwrite a visible write.
            TestCase {
                values: vec![Value::with_value(vec![b'1'], 1), Value::tombstone(20)],
                expect: Some(Value::with_value(vec![b'1'], 1)),
            },
        ];

        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        for (idx, TestCase { values, expect }) in cases.into_iter().enumerate() {
            let key = idx.to_string();
            commit_values(&engine, key.as_bytes(), &values);

            let got = read_key(&engine, 1, key.as_bytes(), txn_version).unwrap().0;
            assert_eq!(got, expect, "idx = {idx}");
        }
    }

    #[sekas_macro::test]
    async fn read_key_captures_only_intents_that_can_be_visible() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let intent = TxnIntent::with_put(100, Some(b"new".to_vec()));
        let old = Value::with_value(b"old".to_vec(), 90);
        commit_values(
            &engine,
            b"k",
            &[old.clone(), Value::with_value(intent.encode_to_vec(), TXN_INTENT_VERSION)],
        );
        assert_eq!(read_key(&engine, 1, b"k", 100).unwrap(), (Some(old.clone()), None));
        assert_eq!(read_key(&engine, 1, b"k", 120).unwrap(), (Some(old), Some(intent)));
    }
}
