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

use std::sync::Arc;
use std::time::Duration;

use async_stream::try_stream;
use futures::TryStreamExt;
use log::{debug, warn};
use prost::Message;
use sekas_api::server::v1::{ShardKey, TxnIntent, TxnState};
use sekas_client::TxnStateTable;
use sekas_runtime::JoinHandle;
use sekas_schema::system::txn::TXN_INTENT_VERSION;
use sekas_schema::system::{keys as system_keys, table};

use crate::Result;
use crate::engine::{MvccEntry, SnapshotMode};
use crate::node::NodeConfig;
use crate::node::txn_resolver::{TxnDecision, TxnResolver};
use crate::read_io::{ReadIo, ReadKind};
use crate::replica::{ExecCtx, IntentCleanupWait, Replica};

const RECOVERY_SLICE_ENTRIES: usize = 256;
const ORPHAN_ASYNC_INTENT_GRACE_MS: u64 = 30_000;

pub(crate) fn setup(cfg: NodeConfig, replica: Arc<Replica>) -> Option<JoinHandle<()>> {
    if cfg.mvcc_gc_interval_ms == 0 {
        return None;
    }

    Some(sekas_runtime::spawn(async move {
        let interval = Duration::from_millis(cfg.mvcc_gc_interval_ms);
        loop {
            sekas_runtime::time::sleep(interval).await;
            if let Err(err) = resolve_replica(&replica).await {
                warn!(
                    "group {} replica {} async txn resolver: {err}",
                    replica.replica_info().group_id,
                    replica.replica_info().replica_id
                );
            }
        }
    }))
}

async fn resolve_replica(replica: &Arc<Replica>) -> Result<()> {
    if replica.move_shard_state().is_some() {
        debug!(
            "group {} replica {} skip async txn resolver because shard is moving",
            replica.replica_info().group_id,
            replica.replica_info().replica_id
        );
        return Ok(());
    }

    let group_engine = replica.group_engine();
    let mut shards = group_engine.with_metadata(|group| {
        group.shards.values().map(|shard| (shard.id, shard.table_id)).collect::<Vec<_>>()
    });
    shards.sort_unstable();
    for (id, table_id) in shards {
        resolve_shard(replica, id, table_id == table::txn_table_id()).await?;
    }
    Ok(())
}

enum RecoveryCandidate {
    Commit(u64),
    Resolve { user_key: Vec<u8>, intent: TxnIntent },
}

async fn resolve_shard(replica: &Replica, shard_id: u64, txn_table_shard: bool) -> Result<()> {
    let engine = replica.group_engine();
    let scan = try_stream! {
        let mut snapshot = engine.snapshot(shard_id, SnapshotMode::Start { start_key: None })?;
        let mut scanned = 0;
        while let Some(entries) = snapshot.next() {
            // Only the latest version can have a pending transaction to recover.
            for (index, entry) in entries?.enumerate() {
                let entry = entry?;
                scanned += 1;
                let candidate = if index == 0 {
                    recovery_candidate(entry, txn_table_shard)?
                } else {
                    None
                };
                if let Some(candidate) = candidate {
                    yield candidate;
                    scanned = 0;
                } else if scanned == RECOVERY_SLICE_ENTRIES {
                    ReadIo::yield_slice().await;
                    scanned = 0;
                }
            }
        }
    };
    let txn_table = TxnStateTable::new(replica.client(), Some(Duration::from_secs(5)));
    let mut candidates = std::pin::pin!(replica.read_io().scan(ReadKind::TxnRecovery, scan));
    while let Some(candidate) = candidates.try_next().await? {
        match candidate {
            RecoveryCandidate::Commit(start_version) => {
                txn_table.try_commit_async_txn(start_version).await?;
            }
            RecoveryCandidate::Resolve { user_key, intent } => {
                resolve_async_intent(&txn_table, replica, shard_id, user_key, intent).await?;
            }
        }
    }
    Ok(())
}

fn recovery_candidate(
    entry: MvccEntry,
    txn_table_shard: bool,
) -> Result<Option<RecoveryCandidate>> {
    let Some(content) = entry.value() else { return Ok(None) };
    if txn_table_shard {
        let Some(start_version) = parse_txn_state_key(entry.user_key()) else { return Ok(None) };
        let state = std::str::from_utf8(content).ok().and_then(TxnState::from_str_name);
        return Ok((state == Some(TxnState::AsyncCommitting))
            .then_some(RecoveryCandidate::Commit(start_version)));
    }
    if entry.version() != TXN_INTENT_VERSION {
        return Ok(None);
    }
    let intent = TxnIntent::decode(content)?;
    Ok(intent
        .async_commit
        .then(|| RecoveryCandidate::Resolve { user_key: entry.user_key().to_vec(), intent }))
}

fn parse_txn_state_key(user_key: &[u8]) -> Option<u64> {
    let prefix_len = system_keys::TXN_PREFIX.len();
    let tag_len = 1;
    let txn_id_len = std::mem::size_of::<u64>();
    let header_len = prefix_len + tag_len + txn_id_len;
    if user_key.len() != header_len + system_keys::TXN_SUFFIX_STATE.len() {
        return None;
    }
    if &user_key[..prefix_len] != system_keys::TXN_PREFIX {
        return None;
    }
    if &user_key[header_len..] != system_keys::TXN_SUFFIX_STATE {
        return None;
    }
    let txn_id_bytes: [u8; 8] = user_key[prefix_len + tag_len..header_len].try_into().ok()?;
    Some(u64::from_be_bytes(txn_id_bytes))
}

async fn resolve_async_intent(
    txn_table: &TxnStateTable,
    replica: &Replica,
    shard_id: u64,
    user_key: Vec<u8>,
    intent: TxnIntent,
) -> Result<()> {
    let start_version = intent.start_version;
    let state = match txn_table.get_txn_record(start_version).await? {
        Some(record) if record.state == TxnState::AsyncCommitting => {
            txn_table.try_commit_async_txn(start_version).await?.state
        }
        Some(record) => record.state,
        None if orphan_intent_expired(intent.deadline_ms) => {
            txn_table.abort_txn_if_absent(start_version).await?
        }
        None => return Ok(()),
    };

    let decision = match state {
        TxnState::Committed => {
            let Some(record) = txn_table.get_txn_record(start_version).await? else {
                return Ok(());
            };
            let Some(commit_version) = record.commit_version else {
                return Ok(());
            };
            TxnDecision::Committed(commit_version)
        }
        TxnState::Aborted => TxnDecision::Aborted,
        TxnState::Running | TxnState::AsyncCommitting => return Ok(()),
    };
    TxnResolver::submit_local_cleanup(
        replica,
        &ExecCtx::default(),
        start_version,
        decision,
        vec![ShardKey { shard_id, user_key }],
        IntentCleanupWait::Applied,
    )
    .await
}

fn orphan_intent_expired(deadline_ms: u64) -> bool {
    deadline_ms.saturating_add(ORPHAN_ASYNC_INTENT_GRACE_MS) <= sekas_rock::time::timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orphan_intent_expiration_respects_grace_period() {
        let now = sekas_rock::time::timestamp_millis();
        assert!(!orphan_intent_expired(now));
        assert!(!orphan_intent_expired(now.saturating_sub(ORPHAN_ASYNC_INTENT_GRACE_MS / 2)));
        assert!(orphan_intent_expired(now.saturating_sub(ORPHAN_ASYNC_INTENT_GRACE_MS + 1)));
    }
}
