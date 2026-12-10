// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

use std::collections::HashMap;
use std::time::Duration;

use futures::stream::{self, StreamExt};
use vaelo::http;

use super::model::{LocalRaftPeer, LocalReplica, LocalSnapshot, SnapshotRequest};
use super::operations::{HttpError, ok, parse};
use crate::{Error, Server};

pub(super) async fn replicas(
    server: &Server,
    params: &HashMap<String, String>,
) -> Result<http::Response<String>, HttpError> {
    let filter = params
        .get("replica_id")
        .map(|id| id.parse::<u64>())
        .transpose()
        .map_err(|_| HttpError::bad_request("replica_id must be an unsigned integer".into()))?;
    let node_id = server.root.current_node_id();
    let snapshots = server.node.raft_manager().snapshot_manager();
    let replicas = server.node.replica_table().replicas();
    let mut status: Vec<_> = stream::iter(replicas)
        .map(|replica| async move {
            let info = replica.replica_info();
            if info.is_terminated() || filter.is_some_and(|id| id != info.replica_id) {
                return None;
            }
            let raft = replica.raft_node();
            let state =
                sekas_runtime::time::timeout(Duration::from_secs(2), raft.raft_group_state())
                    .await
                    .ok()
                    .flatten();
            let mut peers: Vec<_> = state
                .iter()
                .flat_map(|state| state.peers.iter())
                .map(|(&replica_id, progress)| LocalRaftPeer {
                    replica_id,
                    matched: progress.matched,
                    recent_active: progress.recent_active,
                    receiving_snapshot: progress.receiving_snapshot,
                })
                .collect();
            peers.sort_unstable_by_key(|peer| peer.replica_id);
            let snapshots = snapshots
                .snapshot_history(info.replica_id)
                .into_iter()
                .map(|(id, applied)| LocalSnapshot {
                    replica_id: info.replica_id,
                    snapshot_id: String::from_utf8_lossy(&id).into_owned(),
                    index: applied.index,
                    term: applied.term,
                })
                .collect();
            let desc = replica.group_desc();
            Some(LocalReplica {
                node_id,
                group_id: info.group_id,
                replica_id: info.replica_id,
                epoch: desc.epoch,
                gc_version: desc.gc_version,
                role: state.as_ref().map(|state| format!("{:?}", state.ss.raft_state)),
                term: state.as_ref().map(|state| state.hs.term),
                leader_id: state.as_ref().map(|state| state.ss.leader_id).filter(|&id| id != 0),
                first_index: state.as_ref().map(|state| state.first_index),
                wal_index: state.as_ref().map(|state| state.last_index),
                committed_index: state.as_ref().map(|state| state.committed),
                applied_index: state.as_ref().map(|state| state.applied),
                peers,
                snapshots,
            })
        })
        .buffer_unordered(16)
        .filter_map(futures::future::ready)
        .collect()
        .await;
    status.sort_unstable_by_key(|replica| replica.replica_id);
    Ok(ok(&status))
}

pub(super) async fn snapshot(
    server: &Server,
    body: http::Incoming,
) -> Result<http::Response<String>, HttpError> {
    let SnapshotRequest { replica_id } = parse(body).await?;
    let replica = server
        .node
        .replica_table()
        .replicas()
        .into_iter()
        .find(|replica| {
            let info = replica.replica_info();
            info.replica_id == replica_id && !info.is_terminated()
        })
        .ok_or_else(|| Error::InvalidArgument(format!("replica {replica_id} is not local")))?;
    let snapshot_id = replica.raft_node().create_snapshot().await?;
    let snapshots = server.node.raft_manager().snapshot_manager();
    let snapshot = snapshots
        .lock_snap(replica_id, &snapshot_id)
        .ok_or_else(|| Error::InvalidData("created snapshot is unavailable".into()))?;
    let applied = snapshot
        .meta
        .apply_state
        .ok_or_else(|| Error::InvalidData("created snapshot has no apply state".into()))?;
    Ok(ok(&LocalSnapshot {
        replica_id,
        snapshot_id: String::from_utf8_lossy(&snapshot_id).into_owned(),
        index: applied.index,
        term: applied.term,
    }))
}
