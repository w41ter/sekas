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

pub use sekas_schema::{
    FIRST_GROUP_ID, FIRST_NODE_ID, FIRST_REPLICA_ID, INIT_USER_REPLICA_ID, INITIAL_EPOCH,
    INITIAL_JOB_ID, LOCAL_TABLE_ID, ROOT_GROUP_ID, STATE_REPLICA_ID,
};

pub const REPLICA_PER_GROUP: usize = 3;
pub(crate) const TXN_HEARTBEAT_GRACE_MS: u64 = 500;
