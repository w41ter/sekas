// Copyright 2026-present The Sekas Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0

use std::path::{Path, PathBuf};

/// Run a test server and expose its initialized node/root for deterministic
/// scheduling tests, without changing production polling intervals.
pub fn run_with_server(
    config: crate::Config,
    executor: sekas_runtime::Executor,
    shutdown: sekas_runtime::Shutdown,
    ready: tokio::sync::oneshot::Sender<crate::Server>,
) -> crate::Result<()> {
    executor.block_on(crate::bootstrap::run_in_async(config, shutdown, Some(ready)))
}

/// Supply fixture statistics and drive exactly one scheduler poll.
pub async fn drive_scheduling(
    server: &crate::Server,
    stats: Vec<sekas_api::server::v1::GroupStats>,
) -> crate::Result<()> {
    server.root.poll_with_stats(stats).await
}

/// Persist a transfer intent so a test can order a failure against its
/// execution.
pub async fn enqueue_leader_transfer(
    server: &crate::Server,
    inspected: &sekas_api::server::v1::InspectGroupResponse,
    target: u64,
) -> crate::Result<()> {
    server.root.enqueue_test_leader_transfer(inspected, target).await
}

/// Persist a replica move to test its execution independently of placement.
pub async fn enqueue_replica_move(
    server: &crate::Server,
    group: u64,
    outgoing: u64,
    target_node: u64,
) -> crate::Result<()> {
    server.root.enqueue_test_replica_move(group, outgoing, target_node).await
}

/// Exercise the replica request gate directly, without the node's busy retry
/// loop.
pub async fn try_group_request(
    server: &crate::Server,
    group: u64,
    epoch: u64,
    request: &sekas_api::server::v1::group_request_union::Request,
) -> crate::Result<sekas_api::server::v1::group_response_union::Response> {
    let replica =
        server.node.replica_table().find(group).ok_or(crate::Error::GroupNotFound(group))?;
    match replica.try_execute(crate::replica::ExecCtx::with_epoch(epoch), request).await? {
        crate::replica::ReplicaOutcome::Ready(response) => Ok(response),
    }
}

/// Wait for the transaction through the Node resolver. An abort has no commit
/// version.
pub async fn wait_for_txn_decision(
    server: &crate::Server,
    start_version: u64,
    async_deadline_ms: Option<u64>,
) -> crate::Result<Option<u64>> {
    use crate::node::txn_resolver::TxnDecision;

    match server.node.txn_resolver.wait_for_decision(start_version, async_deadline_ms).await? {
        TxnDecision::Committed(version) => Ok(Some(version)),
        TxnDecision::Aborted => Ok(None),
    }
}

/// Drive the Node resolver for intents found in a single local group.
pub async fn resolve_txn_intents(
    server: &crate::Server,
    group_id: u64,
    intents: Vec<(u64, sekas_api::server::v1::ShardKey)>,
    wait_for_cleanup: bool,
) -> crate::Result<std::collections::HashMap<u64, Option<u64>>> {
    use crate::node::txn_resolver::{ResolverWaitState, TxnDecision, TxnRef};

    let mut origin = crate::replica::ExecCtx::default();
    origin.group_id = group_id;
    let intents = intents
        .into_iter()
        .map(|(start_version, key)| TxnRef { key, start_version, async_deadline_ms: None })
        .collect();
    let wait = if wait_for_cleanup {
        ResolverWaitState::IntentResolved
    } else {
        ResolverWaitState::TxnDecided
    };
    let decisions = server
        .node
        .txn_resolver
        .resolve(server.node.replica_table(), &origin, intents, wait)
        .await?;
    Ok(decisions
        .into_iter()
        .map(|(version, decision)| {
            let commit_version = match decision {
                TxnDecision::Committed(commit_version) => Some(commit_version),
                TxnDecision::Aborted => None,
            };
            (version, commit_version)
        })
        .collect())
}

/// Compatibility wrapper used while keeping test call sites concise.
pub struct TempDir(tempfile::TempDir);

impl TempDir {
    pub fn new(prefix: &str) -> std::io::Result<Self> {
        tempfile::Builder::new().prefix(prefix).tempdir().map(Self)
    }

    pub fn path(&self) -> &Path {
        self.0.path()
    }

    #[allow(deprecated)]
    pub fn into_path(self) -> PathBuf {
        self.0.into_path()
    }
}

impl AsRef<Path> for TempDir {
    fn as_ref(&self) -> &Path {
        self.path()
    }
}
