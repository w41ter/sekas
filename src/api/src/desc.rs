// Copyright 2023-present The Engula Authors.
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

//! A mod to hold the helper functions of XxxDesc.

use crate::server::v1::{GroupDesc, GroupTopology, RangePartition, ShardDesc};

impl ShardDesc {
    pub fn whole(shard_id: u64, table_id: u64) -> Self {
        ShardDesc {
            id: shard_id,
            table_id,
            range: Some(RangePartition { start: vec![], end: vec![] }),
            group_id: 0,
        }
    }

    pub fn with_range(shard_id: u64, table_id: u64, start: Vec<u8>, end: Vec<u8>) -> Self {
        ShardDesc {
            id: shard_id,
            table_id,
            range: Some(RangePartition { start, end }),
            group_id: 0,
        }
    }

    /// Compare the shard identity and bounds without considering its owner.
    pub fn same_partition(&self, other: &Self) -> bool {
        (self.id, self.table_id, &self.range) == (other.id, other.table_id, &other.range)
    }
}

impl GroupTopology {
    pub fn group(&self) -> GroupDesc {
        GroupDesc {
            id: self.id,
            epoch: self.epoch,
            replicas: self.replicas.clone(),
            gc_version: self.gc_version,
            joint_config: self.joint_config.clone(),
        }
    }

    pub fn new(group: GroupDesc, mut shards: Vec<ShardDesc>) -> Self {
        shards.sort_unstable_by_key(|shard| shard.id);
        let GroupDesc { id, epoch, replicas, gc_version, joint_config } = group;
        Self { id, epoch, shards, replicas, gc_version, joint_config }
    }

    /// Get the target shard desc, [`None`] is returned if no such shard exists.
    pub fn shard(&self, shard_id: u64) -> Option<&ShardDesc> {
        self.shards.iter().find(|shard| shard.id == shard_id)
    }

    /// Get the target shard desc, [`None`] is returned if no such shard exists.
    pub fn shard_mut(&mut self, shard_id: u64) -> Option<&mut ShardDesc> {
        self.shards.iter_mut().find(|shard| shard.id == shard_id)
    }

    // Drop the target shard.
    pub fn drop_shard(&mut self, shard_id: u64) {
        self.shards.retain(|shard| shard.id != shard_id);
    }
}
