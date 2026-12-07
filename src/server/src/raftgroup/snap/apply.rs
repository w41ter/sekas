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

use raft::prelude::{Snapshot, SnapshotMetadata};
use sekas_api::server::v1::ReplicaDesc;

use super::create::stable_snapshot_meta;
use super::download::download_snap;
use super::{SNAP_DATA, SnapManager};
use crate::engine::{GroupEngine, PreparedGroupSnapshot};
use crate::raftgroup::metrics::*;
use crate::raftgroup::{ChannelManager, conf_state_from_group_descriptor};
use crate::replica::fsm::prepare_snapshot;
use crate::serverpb::v1::SnapshotMeta;
use crate::{Error, Result, record_latency};

pub(crate) async fn download_and_ingest_snapshot(
    replica_id: u64,
    snap_mgr: SnapManager,
    transport: Arc<ChannelManager>,
    source: ReplicaDesc,
    mut snapshot: Snapshot,
    engine: GroupEngine,
) -> Result<PreparedGroupSnapshot> {
    record_latency!(&RAFTGROUP_PREPARE_SNAPSHOT_DURATION_SECONDS);
    let expected = snapshot.take_metadata();
    let (dir, meta) =
        download_snap(replica_id, transport, snap_mgr.clone(), source, snapshot.data).await?;
    let io = snap_mgr.shared.io.clone();
    io.run_exclusive("ingest", move || {
        let result = validate_snapshot(replica_id, &meta, &expected)
            .and_then(|()| prepare_snapshot(&engine, &dir.join(SNAP_DATA), &meta));
        if result.is_ok() {
            // Saving a reusable copy is optional once the SSTs have been ingested.
            match stable_snapshot_meta(&dir, &meta) {
                Ok(()) => {
                    snap_mgr.install(replica_id, &dir, &meta);
                }
                Err(err) => {
                    log::warn!("replica {replica_id} cache received snapshot: {err}");
                    snap_mgr.recycle_directory(replica_id, dir);
                }
            }
        } else {
            snap_mgr.recycle_directory(replica_id, dir);
        }
        result
    })
    .await
}

fn validate_snapshot(
    replica_id: u64,
    meta: &SnapshotMeta,
    expected: &SnapshotMetadata,
) -> Result<()> {
    if meta
        .apply_state
        .is_none_or(|state| state.index != expected.index || state.term != expected.term)
    {
        return Err(Error::SnapshotRejected(format!(
            "replica {replica_id} snapshot position changed"
        )));
    }
    let desc = meta.group_desc.as_ref().ok_or_else(|| {
        Error::SnapshotRejected(format!("replica {replica_id} snapshot has no group descriptor"))
    })?;
    let conf_state = conf_state_from_group_descriptor(desc)
        .map_err(|err| Error::SnapshotRejected(err.to_string()))?;
    if !expected
        .conf_state
        .as_ref()
        .is_some_and(|expected| raft::conf_state_eq(expected, &conf_state))
    {
        return Err(Error::SnapshotRejected(format!(
            "replica {replica_id} snapshot descriptor differs from Raft configuration"
        )));
    }
    Ok(())
}
