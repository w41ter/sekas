// Copyright 2024-present The Sekas Authors.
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

use sekas_api::server::v1::{MoveShardDesc, ShardDesc};

/// Root's durable placement intent. Groups expose business state for recovery.
#[derive(Clone, PartialEq, prost::Message)]
pub struct PlacementJob {
    #[prost(oneof = "Action", tags = "1, 2, 3, 4, 5")]
    pub action: Option<Action>,
    #[prost(string, tag = "7")]
    pub reason: String,
    #[prost(string, optional, tag = "8")]
    pub policy: Option<String>,
    #[prost(uint64, tag = "9")]
    pub created_at: u64,
    /// A terminal result removes the job from the active set in the same write.
    #[prost(message, optional, tag = "10")]
    pub outcome: Option<Outcome>,
    #[prost(string, optional, tag = "11")]
    pub request_id: Option<String>,
    #[prost(string, optional, tag = "12")]
    pub manual_operation: Option<String>,
    #[prost(bool, tag = "13")]
    pub started: bool,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Action {
    #[prost(message, tag = "1")]
    MoveShard(MoveShard),
    #[prost(message, tag = "2")]
    TransferLeader(TransferLeader),
    #[prost(message, tag = "3")]
    MoveReplica(MoveReplica),
    #[prost(message, tag = "4")]
    SplitShard(SplitShard),
    #[prost(message, tag = "5")]
    MergeShards(MergeShards),
}

/// Once saved, the request may already have reached the group. Retries preserve
/// these admission conditions until the effect or the fence has been observed.
#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct GroupVersion {
    #[prost(uint64, tag = "1")]
    pub epoch: u64,
    #[prost(uint64, tag = "2")]
    pub term: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Outcome {
    #[prost(enumeration = "OutcomeKind", tag = "1")]
    pub kind: i32,
    #[prost(string, tag = "2")]
    pub detail: String,
    #[prost(uint64, tag = "3")]
    pub finished_at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
pub enum OutcomeKind {
    Succeeded = 0,
    Cancelled = 1,
    Failed = 2,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct MoveShard {
    #[prost(message, required, tag = "1")]
    pub desc: MoveShardDesc,
    #[prost(uint64, tag = "2")]
    pub target_term: u64,
    /// Only moves that continue a size-based split have a merge phase.
    #[prost(oneof = "MoveMerge", tags = "3, 4, 5")]
    pub merge_phase: Option<MoveMerge>,
}

impl MoveShard {
    pub fn copying(&self) -> Option<&MoveShardDesc> {
        matches!(self.merge_phase, None | Some(MoveMerge::AfterCopy(()))).then_some(&self.desc)
    }
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum MoveMerge {
    #[prost(uint64, tag = "3")]
    CheckUntil(u64),
    #[prost(message, tag = "4")]
    Merge(MergeShards),
    #[prost(message, tag = "5")]
    AfterCopy(()),
}

#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct TransferLeader {
    #[prost(uint64, tag = "1")]
    pub group: u64,
    #[prost(uint64, tag = "2")]
    pub source: u64,
    #[prost(uint64, tag = "3")]
    pub target: u64,
    #[prost(uint64, optional, tag = "4")]
    pub draining_node: Option<u64>,
    #[prost(message, required, tag = "5")]
    pub version: GroupVersion,
}

#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct MoveReplica {
    #[prost(uint64, tag = "1")]
    pub group: u64,
    #[prost(uint64, tag = "2")]
    pub outgoing: u64,
    #[prost(uint64, tag = "3")]
    pub target_node: u64,
    #[prost(message, optional, tag = "4")]
    pub learner: Option<LearnerAdmission>,
    #[prost(uint64, optional, tag = "5")]
    pub evacuating_node: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct LearnerAdmission {
    #[prost(uint64, tag = "1")]
    pub id: u64,
    /// Group epoch at which the fixed ID may be added to the configuration.
    #[prost(uint64, tag = "2")]
    pub epoch: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SplitShard {
    #[prost(uint64, tag = "1")]
    pub group: u64,
    #[prost(uint64, tag = "2")]
    pub epoch: u64,
    #[prost(message, required, tag = "3")]
    pub shard: ShardDesc,
    #[prost(uint64, optional, tag = "4")]
    pub target_bytes: Option<u64>,
    #[prost(message, optional, tag = "5")]
    pub prepared: Option<PreparedSplit>,
    /// A hot shard split must leave at least one piece that can move.
    #[prost(uint64, tag = "6")]
    pub max_movable_split_bytes: u64,
    /// Once the split is observed, let the allocator choose a move using fresh
    /// sizes.
    #[prost(uint64, optional, tag = "7")]
    pub wait_for_move_until: Option<u64>,
}

impl SplitShard {
    pub(in crate::root) fn can_continue_as(&self, movement: &MoveShardDesc, now: u64) -> bool {
        if self.wait_for_move_until.is_none_or(|until| now >= until)
            || movement.src_group_id != self.group
        {
            return false;
        }
        let piece = movement.get_shard_desc();
        let (Some(original), Some(prepared), Some(range)) =
            (&self.shard.range, &self.prepared, &piece.range)
        else {
            return false;
        };
        piece.table_id == self.shard.table_id
            && ((piece.id == self.shard.id
                && range.start == original.start
                && range.end == prepared.key)
                || (piece.id == prepared.new_shard
                    && range.start == prepared.key
                    && range.end == original.end))
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PreparedSplit {
    #[prost(uint64, tag = "1")]
    pub new_shard: u64,
    #[prost(bytes = "vec", tag = "2")]
    pub key: Vec<u8>,
    #[prost(uint64, tag = "3")]
    pub term: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct MergeShards {
    #[prost(uint64, tag = "1")]
    pub group: u64,
    #[prost(message, required, tag = "2")]
    pub left: ShardDesc,
    #[prost(message, required, tag = "3")]
    pub right: ShardDesc,
    #[prost(message, required, tag = "4")]
    pub version: GroupVersion,
}

pub(super) fn adjacent_shards<'a>(
    first: &'a ShardDesc,
    second: &'a ShardDesc,
) -> Option<(&'a ShardDesc, &'a ShardDesc)> {
    if first.id == second.id || first.table_id != second.table_id {
        return None;
    }
    let (a, b) = (first.range.as_ref()?, second.range.as_ref()?);
    if !a.end.is_empty() && a.end == b.start {
        Some((first, second))
    } else if !b.end.is_empty() && b.end == a.start {
        Some((second, first))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_split_continues_only_with_a_move_of_one_of_its_observed_pieces() {
        let mut split = SplitShard {
            group: 1,
            shard: ShardDesc::whole(10, 3),
            target_bytes: Some(20),
            prepared: Some(PreparedSplit { new_shard: 11, key: b"m".to_vec(), term: 1 }),
            ..Default::default()
        };
        let mut movement = MoveShardDesc {
            src_group_id: 1,
            dest_group_id: 2,
            shard_desc: Some(ShardDesc::with_range(10, 3, vec![], b"m".to_vec())),
            ..Default::default()
        };
        assert!(!split.can_continue_as(&movement, 0));
        split.wait_for_move_until = Some(100);
        assert!(split.can_continue_as(&movement, 99));
        assert!(!split.can_continue_as(&movement, 100));
        movement.shard_desc = Some(ShardDesc::with_range(11, 3, b"m".to_vec(), vec![]));
        assert!(split.can_continue_as(&movement, 99));
        movement.src_group_id = 4;
        assert!(!split.can_continue_as(&movement, 99));
        movement.src_group_id = 1;
        movement.shard_desc = Some(ShardDesc::with_range(11, 3, b"n".to_vec(), vec![]));
        assert!(!split.can_continue_as(&movement, 99));
    }
}
