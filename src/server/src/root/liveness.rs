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

use std::collections::{HashMap, hash_map};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone)]
pub struct NodeLiveness {
    expiration: u128,
    last_success: Option<(u64, u128)>,
}

impl NodeLiveness {
    pub fn is_dead(&self) -> bool {
        self.expiration < current_timestamp()
    }

    #[allow(dead_code)]
    pub fn is_alive(&self) -> bool {
        self.expiration > current_timestamp()
    }
}

#[derive(Clone)]
pub struct Liveness {
    liveness_threshold: Duration,
    nodes: Arc<Mutex<HashMap<u64, NodeLiveness>>>,
}

impl Liveness {
    pub fn new(liveness_threshold: Duration) -> Self {
        Self { liveness_threshold, nodes: Default::default() }
    }

    pub fn get(&self, node: &u64) -> NodeLiveness {
        let nodes = self.nodes.lock().unwrap();
        nodes.get(node).cloned().unwrap_or_else(|| NodeLiveness {
            expiration: self.new_expiration(),
            last_success: None,
        })
    }

    pub fn renew(&self, node_id: u64, term: u64) {
        let mut nodes = self.nodes.lock().unwrap();
        let now = current_timestamp();
        let expiration = now + self.liveness_threshold.as_millis();
        let node = nodes.entry(node_id).or_insert(NodeLiveness { expiration, last_success: None });
        node.expiration = node.expiration.max(expiration);
        node.last_success = Some((term, now));
    }

    pub(super) fn last_successful_heartbeats(&self, term: u64) -> HashMap<u64, u128> {
        self.nodes
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(id, node)| {
                let (observed_term, timestamp) = node.last_success?;
                (observed_term == term).then_some((*id, timestamp))
            })
            .collect()
    }

    pub fn init_node_if_first_seen(&self, node_id: u64) {
        // Give `liveness_threshold` time window to retry before mark as offline.
        let mut nodes = self.nodes.lock().unwrap();
        if let hash_map::Entry::Vacant(ent) = nodes.entry(node_id) {
            ent.insert(NodeLiveness { expiration: self.new_expiration(), last_success: None });
        }
    }

    pub fn reset(&self) {
        self.nodes.lock().unwrap().clear();
    }

    fn new_expiration(&self) -> u128 {
        current_timestamp() + self.liveness_threshold.as_millis()
    }
}

fn current_timestamp() -> u128 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let start = SystemTime::now();
    let since_the_epoch = start.duration_since(UNIX_EPOCH).unwrap();
    since_the_epoch.as_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn successful_heartbeat_age_is_scoped_to_the_observing_term() {
        let liveness = Liveness::new(Duration::from_secs(5));
        liveness.init_node_if_first_seen(1);
        assert!(liveness.last_successful_heartbeats(4).is_empty());

        liveness.renew(1, 4);
        assert!(liveness.last_successful_heartbeats(4).contains_key(&1));
        assert!(liveness.last_successful_heartbeats(5).is_empty());

        liveness.renew(1, 5);
        assert!(liveness.last_successful_heartbeats(5).contains_key(&1));
        assert!(liveness.last_successful_heartbeats(4).is_empty());
    }
}
