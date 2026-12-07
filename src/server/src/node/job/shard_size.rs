// Copyright 2026-present The Sekas Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::cmp::Reverse;
use std::time::{Duration, Instant};

use log::warn;
use sekas_runtime::JoinHandle;

use crate::node::ReplicaRouteTable;

const REFRESH_INTERVAL: Duration = Duration::from_secs(5);
const REFRESH_LIMIT: usize = 64;
const MAX_SAMPLE_AGE: Duration = Duration::from_secs(120);
const MIN_WRITTEN_BYTES: u64 = 1024 * 1024;

pub(crate) fn setup(replicas: ReplicaRouteTable) -> JoinHandle<()> {
    sekas_runtime::spawn(async move {
        loop {
            sekas_runtime::time::sleep(REFRESH_INTERVAL).await;
            let replicas = replicas.clone();
            if let Err(err) = sekas_runtime::spawn_blocking(move || refresh(&replicas)).await {
                warn!("refresh shard size estimates: {err}");
            }
        }
    })
}

fn refresh(replicas: &ReplicaRouteTable) {
    let now = Instant::now();
    let mut candidates = Vec::new();
    for replica in replicas.replicas() {
        let refreshes = replica.shard_size_refreshes(now, MAX_SAMPLE_AGE, MIN_WRITTEN_BYTES);
        candidates.extend(refreshes.into_iter().map(|refresh| (replica.clone(), refresh)));
    }
    candidates.sort_unstable_by_key(|(_, refresh)| Reverse(refresh.priority));
    for (replica, refresh) in candidates.into_iter().take(REFRESH_LIMIT) {
        replica.sample_shard_size(refresh.term, refresh.group_epoch, &refresh.shard);
    }
}
