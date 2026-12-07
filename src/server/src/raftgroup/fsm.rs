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

use std::path::Path;

use sekas_api::server::v1::{ChangeReplicas, GroupDesc};

use crate::Result;
use crate::serverpb::v1::{ApplyState, EvalResult, SnapshotMeta};

/// A helper structure to used to access the internal field of entries.
pub enum ApplyEntry {
    Empty,
    ConfigChange { change_replicas: ChangeReplicas, auto_leave: Option<bool> },
    Proposal { eval_result: EvalResult },
}

/// The state machine used by `RaftNode` to apply entries and snapshots.
pub trait StateMachine: Send {
    type Snapshot: Send;

    fn start_plug(&mut self) -> Result<()>;
    fn apply(&mut self, index: u64, term: u64, entry: ApplyEntry) -> Result<()>;
    fn finish_plug(&mut self) -> Result<()>;

    /// Apply the snapshot and return its applied position before Raft is
    /// restored.
    fn apply_snapshot(&mut self, snapshot: Self::Snapshot) -> Result<ApplyState>;

    fn snapshot_builder(&self) -> Box<dyn SnapshotBuilder>;

    fn descriptor(&self) -> GroupDesc;

    /// Return the latest applied index and term persisted on disk.
    fn flushed_apply_state(&self) -> ApplyState;
}

/// An abstraction of snapshot generation.
pub trait SnapshotBuilder: Send + Sync {
    /// Materialize a checkpoint covering at least `min_index`. File paths are
    /// relative to the parent of `base_dir`. The snapshot manager adds
    /// checksums.
    fn checkpoint(&self, base_dir: &Path, min_index: u64) -> Result<SnapshotMeta>;
}
