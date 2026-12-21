// Copyright 2026-present The Sekas Authors.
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

use std::collections::HashMap;

use prost::Message;
use sekas_api::server::v1::{ShardKey, TxnIntent, Value};
use sekas_client::trace::{TraceFutureExt, local_span, span_name};
use sekas_schema::system::txn::TXN_INTENT_VERSION;

use super::metrics::{WriteMetrics, WriteStage};
use super::pending::{
    CommitFence, PendingMutationEntry, PendingMutationKind, PendingMutationOverlay, ProposalWatcher,
};
use crate::engine::{GroupEngine, SnapshotMode};
use crate::{Error, Result};

#[derive(Clone)]
pub(super) struct PendingWriteView {
    overlay: PendingMutationOverlay,
}

pub(super) struct WriteEvalContext<'a> {
    engine: &'a GroupEngine,
    overlay: PendingMutationOverlay,
    dependencies: CommitFence,
    inputs: HashMap<ShardKey, IntentRead>,
    term: u64,
    pub(super) metrics: WriteMetrics,
}

#[derive(Clone)]
pub(super) struct IntentRead {
    pub intent: Option<TxnIntent>,
    pub previous_value: Option<Value>,
    pub pending: Option<ProposalWatcher>,
}

impl PendingWriteView {
    pub fn new(overlay: PendingMutationOverlay) -> Self {
        PendingWriteView { overlay }
    }

    pub fn context<'a>(
        &self,
        engine: &'a GroupEngine,
        metrics: WriteMetrics,
        term: u64,
    ) -> WriteEvalContext<'a> {
        WriteEvalContext {
            engine,
            overlay: self.overlay.clone(),
            dependencies: CommitFence::default(),
            inputs: HashMap::new(),
            term,
            metrics,
        }
    }
}

impl WriteEvalContext<'_> {
    #[cfg(test)]
    pub(super) fn new(
        engine: &GroupEngine,
        overlay: PendingMutationOverlay,
    ) -> WriteEvalContext<'_> {
        PendingWriteView::new(overlay).context(engine, WriteMetrics::default(), 0)
    }

    pub fn engine(&self) -> &GroupEngine {
        self.engine
    }

    pub fn take_dependencies(&mut self) -> CommitFence {
        std::mem::take(&mut self.dependencies)
    }

    pub fn capture_input(&mut self, key: &ShardKey) -> Result<&IntentRead> {
        let input = self.intent_and_next_value(key.shard_id, &key.user_key)?;
        Ok(self.inputs.entry(key.clone()).insert_entry(input).into_mut())
    }

    pub fn resolve_inputs(
        &mut self,
        start_version: Option<u64>,
        decisions: &HashMap<u64, crate::node::txn_resolver::TxnDecision>,
    ) {
        for input in self.inputs.values_mut() {
            let intent = input.intent.take_if(|intent| Some(intent.start_version) != start_version);
            let Some(intent) = intent else { continue };
            if let Some(value) =
                super::eval::committed_intent_value(&intent, decisions[&intent.start_version])
            {
                if input.previous_value.as_ref().is_none_or(|old| old.version <= value.version) {
                    input.previous_value = Some(value);
                }
            }
        }
    }

    pub fn write_input(&mut self, shard_id: u64, key: &[u8]) -> Result<IntentRead> {
        let row = ShardKey { shard_id, user_key: key.to_vec() };
        if let Some(input) = self.inputs.get(&row) {
            return Ok(input.clone());
        }
        #[cfg(test)]
        return self.intent_and_next_value(shard_id, key);
        #[cfg(not(test))]
        Err(Error::InvalidData(format!("missing captured write input for {row:?}")))
    }

    pub async fn latest_value(&mut self, shard_id: u64, key: &[u8]) -> Result<Option<Value>> {
        let _read = self.metrics.timer(WriteStage::MvccRead);
        let pending = self.overlay.entries(shard_id, key, self.term);
        if pending.is_empty() {
            return self.engine.get(shard_id, key).in_trace(span_name::REPLICA_WRITE_MVCC).await;
        }
        Ok(self.first_values(shard_id, key, pending, 1)?.pop())
    }

    pub async fn wait_pending_intent(&self, watcher: ProposalWatcher) -> Result<()> {
        let _wait = self.metrics.timer(WriteStage::PendingIntent);
        watcher.wait().in_trace(span_name::REPLICA_WRITE_WAIT_PENDING_INTENT).await
    }

    pub fn intent_and_next_value(&mut self, shard_id: u64, key: &[u8]) -> Result<IntentRead> {
        let _read = self.metrics.timer(WriteStage::MvccRead);
        let pending = self.overlay.entries(shard_id, key, self.term);
        let pending_intent = pending
            .iter()
            .rev()
            .find(|entry| entry.mutation.version == TXN_INTENT_VERSION)
            .filter(|entry| matches!(entry.mutation.kind, PendingMutationKind::Put(_)))
            .map(|entry| entry.watcher.clone());
        let mut values = self.first_values(shard_id, key, pending, 2)?.into_iter();
        let first = values.next();
        if let Some(value) = first.as_ref().filter(|value| value.version == TXN_INTENT_VERSION) {
            let content = value.content.as_ref().ok_or_else(|| {
                Error::InvalidData(format!(
                    "intent value must exist, shard={shard_id}, key={key:?}"
                ))
            })?;
            return Ok(IntentRead {
                intent: Some(TxnIntent::decode(content.as_slice())?),
                previous_value: values.next(),
                pending: pending_intent,
            });
        }
        Ok(IntentRead { intent: None, previous_value: first, pending: None })
    }

    pub async fn target_intent(
        &mut self,
        start_version: u64,
        shard_id: u64,
        key: &[u8],
    ) -> Result<Option<TxnIntent>> {
        let Some(value) = self.latest_value(shard_id, key).await? else {
            return Ok(None);
        };
        if value.version != TXN_INTENT_VERSION {
            return Ok(None);
        }

        let content = value.content.ok_or_else(|| {
            Error::InvalidData(format!("txn intent without value, shard {shard_id} key {key:?}"))
        })?;
        let intent = TxnIntent::decode(content.as_slice())?;
        if intent.start_version != start_version {
            return Ok(None);
        }
        Ok(Some(intent))
    }

    fn first_values(
        &mut self,
        shard_id: u64,
        key: &[u8],
        pending: Vec<PendingMutationEntry>,
        limit: usize,
    ) -> Result<Vec<Value>> {
        let _span = local_span(span_name::REPLICA_WRITE_MVCC);
        for entry in &pending {
            self.dependencies.include(&entry.watcher);
        }
        let mut pending_values = std::collections::BTreeMap::<u64, Option<Value>>::new();
        for entry in pending {
            let value = match entry.mutation.kind {
                PendingMutationKind::Put(value) => {
                    Some(Value::with_value(value, entry.mutation.version))
                }
                PendingMutationKind::Tombstone => Some(Value::tombstone(entry.mutation.version)),
                PendingMutationKind::Delete => None,
            };
            pending_values.insert(entry.mutation.version, value);
        }
        let mut pending_values = pending_values.into_iter().rev().peekable();

        let mut snapshot = self.engine.snapshot(shard_id, SnapshotMode::Key { key })?;
        let mut committed_values = snapshot.next().transpose()?.map(|iter| iter.peekable());
        let mut values = Vec::with_capacity(limit);
        while values.len() < limit {
            let committed_version = match committed_values.as_mut().and_then(|iter| iter.peek()) {
                Some(Ok(entry)) => Some(entry.version()),
                Some(Err(_)) => {
                    let err = committed_values.as_mut().unwrap().next().unwrap().unwrap_err();
                    return Err(err);
                }
                None => None,
            };
            let pending_version = pending_values.peek().map(|(version, _)| *version);

            let value = match (committed_version, pending_version) {
                (Some(committed_version), Some(pending_version))
                    if committed_version > pending_version =>
                {
                    committed_values.as_mut().unwrap().next().transpose()?.map(Into::into)
                }
                (Some(committed_version), Some(pending_version))
                    if committed_version == pending_version =>
                {
                    committed_values.as_mut().unwrap().next().transpose()?;
                    pending_values.next().unwrap().1
                }
                (_, Some(_)) => pending_values.next().unwrap().1,
                (Some(_), None) => {
                    committed_values.as_mut().unwrap().next().transpose()?.map(Into::into)
                }
                (None, None) => break,
            };
            if let Some(value) = value {
                values.push(value);
            }
        }
        Ok(values)
    }
}

#[cfg(test)]
mod tests {
    use sekas_api::server::v1::Value;
    use sekas_rock::fn_name;

    use super::*;
    use crate::engine::{WriteBatch, WriteStates, create_group_engine};
    use crate::replica::pending::PendingMutation;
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

    #[sekas_macro::test]
    async fn latest_value_reads_pending_mutation() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        commit_values(&engine, b"k", &[Value::with_value(b"committed".to_vec(), 10)]);

        let overlay = PendingMutationOverlay::default();
        overlay.insert_batch(
            &[PendingMutation::put(SHARD_ID, b"k".to_vec(), b"pending".to_vec(), 20)],
            &crate::replica::pending::ProposalWatcher::new(crate::serverpb::v1::EntryId {
                term: 0,
                index: 1,
            }),
        );
        let mut ctx = WriteEvalContext::new(&engine, overlay);

        let value = ctx.latest_value(SHARD_ID, b"k").await.unwrap().unwrap();
        assert_eq!(value.version, 20);
        assert_eq!(value.content.as_deref(), Some(&b"pending"[..]));
    }

    #[sekas_macro::test]
    async fn pending_delete_hides_same_version_intent() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let previous = Value::with_value(b"committed".to_vec(), 10);
        commit_values(
            &engine,
            b"k",
            &[previous.clone(), Value::with_value(b"intent".to_vec(), TXN_INTENT_VERSION)],
        );

        let overlay = PendingMutationOverlay::default();
        overlay.insert_batch(
            &[PendingMutation::delete(SHARD_ID, b"k".to_vec(), TXN_INTENT_VERSION)],
            &crate::replica::pending::ProposalWatcher::new(crate::serverpb::v1::EntryId {
                term: 0,
                index: 1,
            }),
        );
        let mut ctx = WriteEvalContext::new(&engine, overlay);

        assert_eq!(ctx.latest_value(SHARD_ID, b"k").await.unwrap(), Some(previous));
    }

    #[sekas_macro::test]
    async fn apply_between_overlay_capture_and_engine_read_preserves_the_value() {
        use crate::serverpb::v1::EntryId;

        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let overlay = PendingMutationOverlay::default();
        let entry = EntryId { term: 0, index: 1 };
        let watcher = ProposalWatcher::new(entry);
        let mutation = PendingMutation::put(SHARD_ID, b"k".to_vec(), b"new".to_vec(), 20);
        overlay.insert_batch(std::slice::from_ref(&mutation), &watcher);
        let mut ctx = WriteEvalContext::new(&engine, overlay.clone());
        let captured = overlay.entries(SHARD_ID, b"k", 0);

        let value = Value::with_value(b"new".to_vec(), 20);
        commit_values(&engine, b"k", std::slice::from_ref(&value));
        overlay.remove_batch(&[mutation], entry, true);
        watcher.complete_result(Ok(())).unwrap();

        let from_captured = ctx.first_values(SHARD_ID, b"k", captured, 1).unwrap().pop();
        assert_eq!(from_captured, Some(value.clone()));
        let fence = ctx.take_dependencies();
        assert!(!fence.is_empty());
        fence.wait().await.unwrap();

        assert_eq!(ctx.latest_value(SHARD_ID, b"k").await.unwrap(), Some(value));
        assert!(ctx.take_dependencies().is_empty());
    }

    #[sekas_macro::test]
    async fn intent_and_next_value_handles_deep_history_and_pending_overrides() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let intent = TxnIntent::with_put(123, Some(b"intent".to_vec()));
        let mut values = vec![Value::with_value(intent.encode_to_vec(), TXN_INTENT_VERSION)];
        values.extend(
            (1..=100)
                .rev()
                .map(|version| Value::with_value(format!("value-{version}").into_bytes(), version)),
        );
        commit_values(&engine, b"k", &values);

        let mut ctx = WriteEvalContext::new(&engine, PendingMutationOverlay::default());
        let read = ctx.intent_and_next_value(SHARD_ID, b"k").unwrap();
        assert_eq!(read.intent, Some(intent));
        assert_eq!(read.previous_value.unwrap().version, 100);

        let overlay = PendingMutationOverlay::default();
        overlay.insert_batch(
            &[
                PendingMutation::delete(SHARD_ID, b"k".to_vec(), TXN_INTENT_VERSION),
                PendingMutation::put(SHARD_ID, b"k".to_vec(), b"pending".to_vec(), 100),
            ],
            &crate::replica::pending::ProposalWatcher::new(crate::serverpb::v1::EntryId {
                term: 0,
                index: 1,
            }),
        );
        let mut ctx = WriteEvalContext::new(&engine, overlay);

        let read = ctx.intent_and_next_value(SHARD_ID, b"k").unwrap();
        assert!(read.intent.is_none());
        assert_eq!(read.previous_value.unwrap(), Value::with_value(b"pending".to_vec(), 100));
    }
}
