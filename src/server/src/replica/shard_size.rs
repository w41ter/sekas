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
use std::collections::HashMap;
use std::time::{Duration, Instant};

use log::warn;
use sekas_api::server::v1::{GroupDesc, ShardDesc};

use super::{LeaseState, Replica};
use crate::Error;

#[derive(Default)]
pub(super) struct ShardSizeCache {
    term: u64,
    group_epoch: u64,
    samples: HashMap<u64, ShardSizeSample>,
}

struct ShardSizeSample {
    shard: ShardDesc,
    bytes: u64,
    sampled_at: Instant,
    write_bytes_at_sample: u64,
}

pub(crate) struct ShardSizeRefresh {
    pub(crate) priority: RefreshPriority,
    pub(crate) term: u64,
    pub(crate) group_epoch: u64,
    pub(crate) shard: ShardDesc,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum RefreshPriority {
    Written(u64),
    Overdue(Reverse<Instant>),
}

impl ShardSizeCache {
    pub(super) fn reconcile(&mut self, term: u64, group: &GroupDesc) {
        if self.term != term {
            self.samples.clear();
        } else if self.group_epoch != group.epoch && !self.samples.is_empty() {
            // Keep estimates for unchanged ranges across descriptor updates.
            let mut previous = std::mem::take(&mut self.samples);
            self.samples = group
                .shards
                .iter()
                .filter_map(|shard| {
                    let sample = previous.remove(&shard.id)?;
                    (sample.shard == *shard).then_some((shard.id, sample))
                })
                .collect();
        }
        self.term = term;
        self.group_epoch = group.epoch;
    }
}

impl Replica {
    pub(super) fn cached_shard_size(&self, term: u64, shard: &ShardDesc) -> Option<u64> {
        let cache = self.shard_sizes.lock().unwrap();
        let sample = cache.samples.get(&shard.id)?;
        (cache.term == term && sample.shard == *shard).then_some(sample.bytes)
    }

    pub(crate) fn shard_size_refreshes(
        &self,
        now: Instant,
        max_age: Duration,
        min_written_bytes: u64,
    ) -> Vec<ShardSizeRefresh> {
        let state = self.lease_state.lock().unwrap();
        if self.info.is_terminated() || !state.is_ready_for_serving() {
            return vec![];
        }
        let term = state.replica_state.term;
        let mut cache = self.shard_sizes.lock().unwrap();
        cache.reconcile(term, &state.descriptor);
        cache
            .samples
            .values()
            .filter_map(|sample| {
                let priority = if now.saturating_duration_since(sample.sampled_at) >= max_age {
                    RefreshPriority::Overdue(Reverse(sample.sampled_at))
                } else {
                    let written = self
                        .traffic
                        .write_bytes(sample.shard.id)
                        .saturating_sub(sample.write_bytes_at_sample);
                    if written < min_written_bytes {
                        return None;
                    }
                    RefreshPriority::Written(written)
                };
                Some(ShardSizeRefresh {
                    priority,
                    term,
                    group_epoch: state.descriptor.epoch,
                    shard: sample.shard.clone(),
                })
            })
            .collect()
    }

    pub(crate) fn sample_shard_size(
        &self,
        term: u64,
        group_epoch: u64,
        shard: &ShardDesc,
    ) -> Option<u64> {
        let is_current = |state: &LeaseState| {
            !self.info.is_terminated()
                && state.is_ready_for_serving()
                && state.replica_state.term == term
                && state.descriptor.epoch == group_epoch
        };
        if !is_current(&self.lease_state.lock().unwrap()) {
            return None;
        }

        // Writes during estimation still count towards the next refresh.
        let sampled_at = Instant::now();
        let write_bytes_at_sample = self.traffic.write_bytes(shard.id);
        let bytes = match self.group_engine.get_approximate_size(shard) {
            Ok(bytes) => bytes,
            Err(Error::GroupNotFound(_) | Error::ShardNotFound(_)) => return None,
            Err(err) => {
                warn!(
                    "get approximate size of shard {}: {err}, group_id={}",
                    shard.id, self.info.group_id
                );
                return None;
            }
        };

        let state = self.lease_state.lock().unwrap();
        if !is_current(&state) {
            return None;
        }
        let mut cache = self.shard_sizes.lock().unwrap();
        cache.reconcile(term, &state.descriptor);
        if let Some(sample) = cache.samples.get(&shard.id)
            && sample.sampled_at > sampled_at
        {
            return Some(sample.bytes);
        }
        cache.samples.insert(
            shard.id,
            ShardSizeSample { shard: shard.clone(), bytes, sampled_at, write_bytes_at_sample },
        );
        Some(bytes)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use futures::channel::{mpsc, oneshot};
    use sekas_api::Epoch;
    use sekas_api::server::v1::group_request_union::Request;
    use sekas_api::server::v1::group_response_union::Response;
    use sekas_api::server::v1::{
        PutRequest, RaftRole, ReplicaDesc, ReplicaState, ShardWriteRequest, ShardWriteResponse,
        WriteResponse, WriteResult,
    };
    use sekas_client::{ClientOptions, SekasClient};
    use sekas_rock::fn_name;

    use super::*;
    use crate::engine::{WriteBatch, WriteStates, create_group_engine};
    use crate::raftgroup::RaftGroup;
    use crate::replica::ReplicaInfo;
    use crate::schedule::MoveReplicasProvider;
    use crate::serverpb::v1::ReplicaLocalState;
    use crate::testutil::TempDir;

    #[sekas_macro::test]
    async fn shard_size_reports_reuse_samples_and_refresh_only_current_ranges() {
        let dir = TempDir::new(fn_name!()).unwrap();
        let engine = create_group_engine(dir.path(), 1, 1, 1).await;
        let mut group = engine.descriptor();
        let shard = group.shards[0].clone();
        let term = 4;
        let mut state = LeaseState::new(group.clone(), None, mpsc::unbounded().0);
        state.replica_state =
            ReplicaState { term, role: RaftRole::Leader as i32, ..Default::default() };
        state.applied_term = term;
        let replica = Replica::new(
            Arc::new(ReplicaInfo::new(
                &ReplicaDesc { id: 1, ..Default::default() },
                group.id,
                ReplicaLocalState::Normal,
            )),
            Arc::new(Mutex::new(state)),
            RaftGroup::open(mpsc::channel(1).0, oneshot::channel().1),
            engine.clone(),
            SekasClient::new(ClientOptions::default(), vec!["127.0.0.1:12345".to_owned()])
                .await
                .unwrap(),
            Arc::new(MoveReplicasProvider::new()),
            std::sync::mpsc::channel().0,
            Default::default(),
        );

        let max_age = Duration::from_secs(120);
        assert!(replica.shard_size_refreshes(Instant::now(), max_age, 1).is_empty());
        let first = replica.collect_group_stats().await.unwrap();
        replica.record_traffic(
            &Request::Write(ShardWriteRequest {
                shard_id: shard.id,
                puts: vec![PutRequest {
                    key: b"a".to_vec(),
                    value: b"b".to_vec(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            &Response::Write(ShardWriteResponse {
                puts: vec![WriteResult::ok(WriteResponse::default())],
                ..Default::default()
            }),
        );
        let next = replica.collect_group_stats().await.unwrap();
        assert_eq!(next.shard_stats[0].shard_size, first.shard_stats[0].shard_size);
        assert_eq!(next.shard_stats[0].traffic.unwrap().write_bytes, 2);

        let now = Instant::now();
        let refreshes = replica.shard_size_refreshes(now, max_age, 1);
        assert_eq!(refreshes.len(), 1);
        let refresh = &refreshes[0];
        assert!(matches!(refresh.priority, RefreshPriority::Written(2)));
        assert!(
            replica.sample_shard_size(refresh.term, refresh.group_epoch, &refresh.shard).is_some()
        );
        assert!(replica.shard_size_refreshes(Instant::now(), max_age, 1).is_empty());
        let overdue = replica.shard_size_refreshes(Instant::now() + max_age, max_age, 1);
        assert!(overdue[0].priority > refresh.priority);

        group.epoch = Epoch(group.epoch).apply_shard_delta().0;
        group.shards[0].range.as_mut().unwrap().end = b"m".to_vec();
        group.shards.push(ShardDesc::with_range(2, shard.table_id, b"m".to_vec(), vec![]));
        engine
            .commit(
                WriteBatch::default(),
                WriteStates { descriptor: Some(group.clone()), ..Default::default() },
                false,
            )
            .unwrap();
        replica.lease_state.lock().unwrap().descriptor = group.clone();
        assert!(
            replica.sample_shard_size(refresh.term, refresh.group_epoch, &refresh.shard).is_none()
        );
        assert!(replica.shard_size_refreshes(Instant::now() + max_age, max_age, 1).is_empty());
        let split = replica.collect_group_stats().await.unwrap();
        assert_eq!(split.shard_stats.len(), 2);
        assert_eq!(split.shard_stats[0].range, group.shards[0].range);

        {
            let mut state = replica.lease_state.lock().unwrap();
            state.replica_state.term += 1;
            state.applied_term += 1;
        }
        assert!(replica.shard_size_refreshes(Instant::now() + max_age, max_age, 1).is_empty());
        let new_term = replica.collect_group_stats().await.unwrap();
        assert_eq!(new_term.sample.unwrap().term, term + 1);
        assert_eq!(new_term.shard_stats.len(), 2);
    }
}
