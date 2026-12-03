// Copyright 2023-present The Sekas Authors.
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

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use super::Instant;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum CooldownKey {
    LeaderTarget { group: u64, replica: u64 },
    FailedLeaderTarget { group: u64, replica: u64 },
    ShardMaintenance { shard: u64 },
}

#[derive(Default)]
pub(super) struct PlacementCooldowns {
    deadlines: Mutex<HashMap<CooldownKey, Instant>>,
}

impl PlacementCooldowns {
    pub(super) fn record_until(&self, key: CooldownKey, deadline: Instant) {
        self.deadlines.lock().unwrap().insert(key, deadline);
    }

    pub(super) fn active_at(&self, now: Instant) -> HashSet<CooldownKey> {
        let mut deadlines = self.deadlines.lock().unwrap();
        deadlines.retain(|_, deadline| *deadline > now);
        deadlines.keys().copied().collect()
    }

    pub(super) fn clear(&self) {
        self.deadlines.lock().unwrap().clear();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn expires_and_clears_cooldowns_by_target() {
        let cooldowns = PlacementCooldowns::default();
        let now = Instant::now();
        let shard = CooldownKey::ShardMaintenance { shard: 1 };
        let leader = CooldownKey::LeaderTarget { group: 1, replica: 1 };
        let shard_deadline = now + Duration::from_secs(1);
        let leader_deadline = now + Duration::from_secs(2);
        cooldowns.record_until(shard, shard_deadline);
        cooldowns.record_until(leader, shard_deadline);
        cooldowns.record_until(leader, leader_deadline);

        let active = cooldowns.active_at(now);
        assert_eq!(active.len(), 2);
        assert!(active.contains(&shard));
        assert!(active.contains(&leader));

        let active = cooldowns.active_at(shard_deadline);
        assert_eq!(active.len(), 1);
        assert!(active.contains(&leader));
        assert!(cooldowns.active_at(leader_deadline).is_empty());

        cooldowns.record_until(shard, leader_deadline + Duration::from_secs(1));
        cooldowns.clear();
        assert!(cooldowns.active_at(leader_deadline).is_empty());
    }
}
