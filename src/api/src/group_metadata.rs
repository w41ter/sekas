// Copyright 2023-present The Sekas Authors.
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

use std::collections::HashMap;

use crate::server::v1::{GroupDesc, GroupTopology, ShardDesc};

/// In-memory group metadata with indexed shard ownership.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GroupMetadata {
    pub desc: GroupDesc,
    pub shards: HashMap<u64, ShardDesc>,
}

impl GroupMetadata {
    pub fn new(desc: GroupDesc, shards: impl IntoIterator<Item = ShardDesc>) -> Self {
        Self { desc, shards: shards.into_iter().map(|shard| (shard.id, shard)).collect() }
    }

    pub fn shard(&self, id: u64) -> Option<&ShardDesc> {
        self.shards.get(&id)
    }

    pub fn insert_shard(&mut self, mut shard: ShardDesc) {
        shard.group_id = self.desc.id;
        self.shards.insert(shard.id, shard);
    }

    pub fn topology(&self) -> GroupTopology {
        GroupTopology::new(self.desc.clone(), self.shards.values().cloned().collect())
    }
}

impl From<GroupTopology> for GroupMetadata {
    fn from(topology: GroupTopology) -> Self {
        let GroupTopology { id, epoch, replicas, gc_version, joint_config, shards } = topology;
        Self::new(GroupDesc { id, epoch, replicas, gc_version, joint_config }, shards)
    }
}

impl From<GroupMetadata> for GroupTopology {
    fn from(group: GroupMetadata) -> Self {
        GroupTopology::new(group.desc, group.shards.into_values().collect())
    }
}
