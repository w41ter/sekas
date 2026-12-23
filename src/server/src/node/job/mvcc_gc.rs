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
use futures::{Stream, TryStreamExt, stream};
use log::warn;
use sekas_runtime::JoinHandle;
use sekas_schema::system::txn::TXN_INTENT_VERSION;

use crate::engine::{GroupEngine, SnapshotMode};
use crate::error::BusyReason;
use crate::node::NodeConfig;
use crate::node::metrics::NODE_MVCC_GC_DELETE_VERSIONS_TOTAL;
use crate::read_io::{ReadIo, ReadKind};
use crate::replica::Replica;
use crate::{Error, Result};

const GC_SLICE_ENTRIES: usize = 256;

type GcBatch = Vec<(Vec<u8>, u64)>;

pub(crate) fn setup(cfg: NodeConfig, replica: Arc<Replica>) -> Option<JoinHandle<()>> {
    if cfg.mvcc_gc_interval_ms == 0 || cfg.mvcc_gc_keys == 0 {
        return None;
    }

    Some(sekas_runtime::spawn(async move {
        let interval = Duration::from_millis(cfg.mvcc_gc_interval_ms);
        loop {
            sekas_runtime::time::sleep(interval).await;
            if let Err(err) = gc_replica(&cfg, &replica).await
                && !matches!(
                    err,
                    Error::NotLeader(..)
                        | Error::EpochNotMatch(_)
                        | Error::ServiceIsBusy(BusyReason::Moving)
                )
            {
                warn!(
                    "group {} replica {} mvcc gc: {err}",
                    replica.replica_info().group_id,
                    replica.replica_info().replica_id
                );
            }
        }
    }))
}

async fn gc_replica(cfg: &NodeConfig, replica: &Replica) -> Result<()> {
    if replica.on_leader("mvcc gc", true).await?.is_none() || replica.move_shard_state().is_some() {
        return Ok(());
    }

    let group_engine = replica.group_engine();
    let (epoch, min_allowed_version, shards) = group_engine.with_metadata(|metadata| {
        let desc = &metadata.desc;
        let shards = if desc.gc_version > 0 {
            metadata.shards.keys().copied().collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        (desc.epoch, desc.gc_version, shards)
    });
    // The GC watermark only advances. A scan can survive a change of leader
    // as long as the shard placement still matches when deleting the batch.
    for shard in shards {
        match gc_shard(replica, epoch, shard, min_allowed_version, cfg.mvcc_gc_keys).await {
            Ok(()) | Err(Error::ShardNotFound(_)) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

async fn gc_shard(
    replica: &Replica,
    scan_epoch: u64,
    shard_id: u64,
    min_allowed_version: u64,
    batch_limit: usize,
) -> Result<()> {
    let mut batches = std::pin::pin!(scan_gc_batches(
        replica.read_io(),
        replica.group_engine(),
        shard_id,
        min_allowed_version,
        batch_limit,
    ));
    while let Some(batch) = batches.try_next().await? {
        NODE_MVCC_GC_DELETE_VERSIONS_TOTAL.inc_by(batch.len() as u64);
        replica.delete_chunks(scan_epoch, shard_id, &batch).await?;
    }
    Ok(())
}

fn scan_gc_batches(
    io: &ReadIo,
    engine: GroupEngine,
    shard_id: u64,
    min_allowed_version: u64,
    batch_limit: usize,
) -> impl Stream<Item = Result<GcBatch>> + '_ {
    let scan = try_stream! {
        let mut snapshot = engine.snapshot(shard_id, SnapshotMode::Start { start_key: None })?;
        let mut collector = GcKeyCollector::new(min_allowed_version, batch_limit);
        let mut scanned = 0;
        while let Some(iter) = snapshot.next() {
            let iter = iter?;
            collector.reset_key(iter.user_key().to_vec());
            for entry in iter {
                scanned += 1;
                if collector.push_version(entry?.version()) {
                    yield collector.take_batch();
                    scanned = 0;
                } else if scanned == GC_SLICE_ENTRIES {
                    ReadIo::yield_slice().await;
                    scanned = 0;
                }
            }
        }
        let batch = collector.take_batch();
        if !batch.is_empty() {
            yield batch;
        }
    };

    // Resume the same snapshot only when the previous deletion has completed.
    stream::try_unfold(Box::pin(scan), move |mut scan| {
        io.run_sliced(ReadKind::MvccGc, async move {
            scan.try_next().await.map(|batch| batch.map(|batch| (batch, scan)))
        })
    })
}

struct GcKeyCollector {
    min_allowed_version: u64,
    batch_limit: usize,
    current_key: Vec<u8>,
    floor_version_kept: bool,
    batch: GcBatch,
}

impl GcKeyCollector {
    fn new(min_allowed_version: u64, batch_limit: usize) -> Self {
        GcKeyCollector {
            min_allowed_version,
            batch_limit,
            current_key: vec![],
            floor_version_kept: false,
            batch: Vec::with_capacity(batch_limit),
        }
    }

    fn reset_key(&mut self, user_key: Vec<u8>) {
        self.current_key = user_key;
        self.floor_version_kept = false;
    }

    fn push_version(&mut self, version: u64) -> bool {
        if version == TXN_INTENT_VERSION || version >= self.min_allowed_version {
            return false;
        }
        if !self.floor_version_kept {
            self.floor_version_kept = true;
            return false;
        }
        self.batch.push((self.current_key.clone(), version));
        self.batch.len() >= self.batch_limit
    }

    fn take_batch(&mut self) -> GcBatch {
        std::mem::replace(&mut self.batch, Vec::with_capacity(self.batch_limit))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use futures::channel::{mpsc, oneshot};
    use sekas_api::server::v1::{RaftRole, ReplicaDesc, ReplicaState, ShardDesc};
    use sekas_client::{ClientOptions, SekasClient};
    use sekas_rock::fn_name;

    use super::*;
    use crate::engine::{WriteBatch, create_group_engine};
    use crate::raftgroup::RaftGroup;
    use crate::replica::{LeaseState, ReplicaInfo};
    use crate::schedule::MoveReplicasProvider;
    use crate::serverpb::v1::{MoveShardState, ReplicaLocalState};
    use crate::testutil::TempDir;

    #[sekas_macro::test]
    async fn gc_scan_keeps_snapshot_and_floor_across_batches() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let mut writes = WriteBatch::default();
        for version in 1..=GC_SLICE_ENTRIES as u64 + 6 {
            engine.put(&mut writes, 1, b"k", b"value", version).unwrap();
        }
        engine.commit(writes, Default::default(), false).unwrap();

        let mut batches =
            std::pin::pin!(scan_gc_batches(ReadIo::for_test(), engine.clone(), 1, 7, 2,));
        let expected = |versions: &[u64]| {
            Some(versions.iter().map(|&version| (b"k".to_vec(), version)).collect())
        };
        assert_eq!(batches.try_next().await.unwrap(), expected(&[5, 4]));

        let mut writes = WriteBatch::default();
        engine.delete(&mut writes, 1, b"k", 1).unwrap();
        engine.commit(writes, Default::default(), false).unwrap();

        assert_eq!(batches.try_next().await.unwrap(), expected(&[3, 2]));
        assert_eq!(batches.try_next().await.unwrap(), expected(&[1]));
        assert_eq!(batches.try_next().await.unwrap(), None);
    }

    #[sekas_macro::test]
    async fn gc_batch_rejects_scan_from_before_split() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let mut state = LeaseState::new(engine.group_desc(), None, mpsc::unbounded().0);
        state.replica_state =
            ReplicaState { term: 4, role: RaftRole::Leader as i32, ..Default::default() };
        state.applied_term = 4;
        let state = Arc::new(Mutex::new(state));
        let (sender, mut requests) = mpsc::channel(16);
        let client = SekasClient::new(ClientOptions::default(), vec!["127.0.0.1:5000".to_string()])
            .await
            .unwrap();
        let txn_resolver =
            Arc::new(crate::node::txn_resolver::TxnResolver::new(client.clone(), None));
        let replica = Replica::new(
            Arc::new(ReplicaInfo::new(
                &ReplicaDesc { id: 1, ..Default::default() },
                1,
                ReplicaLocalState::Normal,
            )),
            state.clone(),
            RaftGroup::open(sender, oneshot::channel().1),
            engine.clone(),
            crate::read_io::ReadIo::for_test().clone(),
            client,
            txn_resolver,
            Arc::new(MoveReplicasProvider::new()),
            std::sync::mpsc::channel().0,
            Default::default(),
        );
        let scan_epoch = replica.topology().epoch;
        let keys = [(b"key".to_vec(), 20)];

        {
            let mut current = state.lock().unwrap();
            current.replica_state.term += 1;
            current.applied_term += 1;
        }
        {
            let mut delete = std::pin::pin!(replica.delete_chunks(scan_epoch, 1, &keys));
            assert!(futures::poll!(&mut delete).is_pending());
            assert!(requests.try_recv().is_ok());
        }

        let mut split = engine.topology();
        split.epoch += 1;
        split.shards = vec![
            ShardDesc::with_range(1, 1, vec![], b"k".to_vec()),
            ShardDesc::with_range(2, 1, b"k".to_vec(), vec![]),
        ];
        let split_epoch = split.epoch;
        state.lock().unwrap().descriptor.epoch = split_epoch;
        engine.commit(WriteBatch::default(), engine.replace_topology(split), false).unwrap();
        assert!(matches!(
            replica.delete_chunks(scan_epoch, 1, &keys).await,
            Err(Error::EpochNotMatch(desc)) if desc.epoch == split_epoch
        ));

        state.lock().unwrap().move_shard_state = Some(MoveShardState::default());
        assert!(matches!(
            replica.delete_chunks(split_epoch, 2, &keys).await,
            Err(Error::ServiceIsBusy(BusyReason::Moving))
        ));
        assert!(requests.try_recv().is_err());
    }

    #[test]
    fn collector_keeps_floor_version() {
        let mut collector = GcKeyCollector::new(60, 16);
        collector.reset_key(b"k".to_vec());
        for version in [100, 80, 50, 20] {
            assert!(!collector.push_version(version));
        }
        assert_eq!(collector.take_batch(), vec![(b"k".to_vec(), 20)]);

        collector.reset_key(b"k".to_vec());
        for version in [50, 20] {
            assert!(!collector.push_version(version));
        }
        assert_eq!(collector.take_batch(), vec![(b"k".to_vec(), 20)]);

        collector.reset_key(b"k".to_vec());
        for version in [100, 80] {
            assert!(!collector.push_version(version));
        }
        assert!(collector.take_batch().is_empty());
    }

    #[test]
    fn collector_keeps_intent_and_tombstone_floor() {
        let mut collector = GcKeyCollector::new(60, 16);
        collector.reset_key(b"k".to_vec());
        for version in [TXN_INTENT_VERSION, 50, 20] {
            assert!(!collector.push_version(version));
        }
        assert_eq!(collector.take_batch(), vec![(b"k".to_vec(), 20)]);
    }

    #[test]
    fn collector_signals_when_batch_is_full() {
        let mut collector = GcKeyCollector::new(60, 2);
        collector.reset_key(b"k".to_vec());
        assert!(!collector.push_version(50));
        assert!(!collector.push_version(20));
        assert!(collector.push_version(10));
        assert_eq!(collector.take_batch(), vec![(b"k".to_vec(), 20), (b"k".to_vec(), 10)]);
    }
}
