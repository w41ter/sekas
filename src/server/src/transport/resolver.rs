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
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sekas_api::server::v1::NodeDesc;
use sekas_client::RootClient;
use sekas_runtime::JoinHandle;
use sekas_runtime::time::sleep;

use crate::engine::StateEngine;
use crate::{Error, Result};

pub struct AddressResolver {
    nodes: Arc<Mutex<HashMap<u64, String>>>,
    _refresh: JoinHandle<()>,
    state_engine: StateEngine,
    initial_nodes: Mutex<HashMap<u64, String>>,
}

impl AddressResolver {
    pub fn new(root_client: RootClient, state_engine: StateEngine) -> Self {
        let nodes = Arc::new(Mutex::new(HashMap::new()));
        let refresh = sekas_runtime::spawn(refresh_node_addresses(nodes.clone(), root_client));
        Self { nodes, _refresh: refresh, state_engine, initial_nodes: Mutex::default() }
    }

    pub(crate) fn find_node_addr(&self, id: u64) -> Option<String> {
        self.nodes.lock().unwrap().get(&id).cloned()
    }

    pub(crate) fn total_nodes(&self) -> usize {
        self.nodes.lock().unwrap().len()
    }

    pub fn set_initial_nodes(&self, initial_nodes: Vec<NodeDesc>) {
        let mut guard = self.initial_nodes.lock().unwrap();
        *guard = initial_nodes.into_iter().map(|n| (n.id, n.addr)).collect::<HashMap<_, _>>();
    }
}

#[crate::async_trait]
impl crate::raftgroup::AddressResolver for AddressResolver {
    async fn resolve(&self, node_id: u64) -> Result<NodeDesc> {
        if let Some(addr) = self.find_node_addr(node_id) {
            return Ok(NodeDesc { id: node_id, addr, ..Default::default() });
        }

        let initial_addr = self.initial_nodes.lock().unwrap().get(&node_id).cloned();
        if let Some(addr) = initial_addr {
            return Ok(NodeDesc { id: node_id, addr, ..Default::default() });
        }

        // The persisted Root descriptor is available before the first ListNodes RPC.
        if let Some(root) = self.state_engine.load_root_desc().await?
            && let Some(node) = root.root_nodes.into_iter().find(|node| node.id == node_id)
        {
            return Ok(node);
        }

        Err(Error::InvalidArgument("no such node exists".into()))
    }
}

async fn refresh_node_addresses(nodes: Arc<Mutex<HashMap<u64, String>>>, root_client: RootClient) {
    const REFRESH_INTERVAL: Duration = Duration::from_secs(1);
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
    const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(100);

    let mut retry_delay = INITIAL_RETRY_DELAY;
    loop {
        match root_client.list_nodes(REQUEST_TIMEOUT).await {
            Ok(current) => {
                let addresses = current.into_iter().map(|node| (node.id, node.addr)).collect();
                *nodes.lock().unwrap() = addresses;
                retry_delay = INITIAL_RETRY_DELAY;
                sleep(REFRESH_INTERVAL).await;
            }
            Err(error) => {
                log::warn!("refresh node addresses: {error}");
                sleep(retry_delay).await;
                retry_delay = (retry_delay * 2).min(REFRESH_INTERVAL);
            }
        }
    }
}
