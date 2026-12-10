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
use std::sync::Arc;
use std::time::Instant;

use sekas_api::server::v1::locate_query::Target;
use sekas_api::server::v1::locate_result::Result as Outcome;
use sekas_api::server::v1::{GroupTopology, LocateGroup, LocateQuery, ReplicaDesc, ShardDesc};

use super::RootClient;
use super::locate::{Locator, Route};
use crate::{Error, Result};

#[derive(Debug, Clone)]
pub struct Router {
    locate: Arc<Locator>,
}

#[derive(Debug, Clone, Default)]
pub struct RouterGroupState {
    pub id: u64,
    pub epoch: u64,
    pub leader_state: Option<(/* id */ u64, /* term */ u64)>,
    pub replicas: HashMap<u64, ReplicaDesc>,
}

impl From<&LocateGroup> for RouterGroupState {
    fn from(group: &LocateGroup) -> Self {
        Self {
            id: group.group_id,
            epoch: group.epoch,
            leader_state: group.leader_replica_id.map(|id| (id, group.leader_term)),
            replicas: group.replicas.iter().map(|replica| (replica.id, *replica)).collect(),
        }
    }
}

impl Router {
    pub fn new(root_client: RootClient) -> Self {
        Self { locate: Arc::new(Locator::new(root_client)) }
    }

    pub(crate) async fn locate_key(
        &self,
        table: u64,
        key: &[u8],
        deadline: Option<Instant>,
    ) -> crate::Result<Route> {
        let _timer = crate::metrics::CLIENT_ROUTE_LOOKUP_DURATION.key.start_timer();
        self.locate.key(table, key, deadline).await
    }

    pub(crate) fn cached_key(&self, table: u64, key: &[u8]) -> Option<Route> {
        self.locate.cached_key(table, key)
    }

    pub(crate) fn locate_keys<'a>(
        &'a self,
        keys: impl IntoIterator<Item = (u64, &'a [u8])>,
        deadline: Option<Instant>,
    ) -> impl Future<Output = crate::Result<Vec<Route>>> + Send + 'a {
        let keys = keys.into_iter().collect();
        async move {
            let _timer = crate::metrics::CLIENT_ROUTE_LOOKUP_DURATION.keys.start_timer();
            self.locate.keys(keys, deadline).await
        }
    }

    pub(crate) async fn locate_shard(
        &self,
        id: u64,
        deadline: Option<Instant>,
    ) -> crate::Result<Route> {
        let _timer = crate::metrics::CLIENT_ROUTE_LOOKUP_DURATION.shard.start_timer();
        self.locate.shard(id, deadline).await
    }

    pub(crate) async fn locate_group(
        &self,
        id: u64,
        deadline: Option<Instant>,
    ) -> crate::Result<RouterGroupState> {
        let _timer = crate::metrics::CLIENT_ROUTE_LOOKUP_DURATION.group.start_timer();
        Ok((*self.locate.group(id, deadline).await?).clone())
    }

    pub(crate) fn observe_group(&self, desc: &GroupTopology) {
        self.locate.observe_group(desc);
    }

    pub(crate) fn observe_leader(&self, group: u64, id: u64, term: u64) {
        self.locate.leader(group, id, term);
    }

    pub(crate) fn schedule_group_refresh(&self, group: u64, epoch: u64) {
        self.locate.schedule_group_refresh(group, epoch);
    }

    pub(crate) async fn refresh_group(
        &self,
        group: u64,
        epoch: u64,
        deadline: Option<Instant>,
    ) -> Result<Arc<RouterGroupState>> {
        self.locate.refresh_group(group, epoch, deadline).await
    }

    pub(crate) fn reject_shard_route(&self, shard: u64, group: u64, epoch: u64) {
        self.locate.reject(shard, group, epoch);
    }

    /// Read the current route from Root, refreshing this router's cache.
    pub async fn find_shard(
        &self,
        table_id: u64,
        user_key: &[u8],
    ) -> Result<(RouterGroupState, ShardDesc)> {
        self.find_shard_route(table_id, Target::UserKey(user_key.to_vec())).await
    }

    pub async fn find_group_by_shard(&self, shard_id: u64) -> Result<RouterGroupState> {
        self.find_shard_route(0, Target::ShardId(shard_id)).await.map(|(group, _)| group)
    }

    async fn find_shard_route(
        &self,
        table_id: u64,
        target: Target,
    ) -> Result<(RouterGroupState, ShardDesc)> {
        let response = self
            .locate
            .inspect(LocateQuery { table_id, target: Some(target), ..Default::default() })
            .await?;
        let Some(Outcome::Route(route)) =
            response.results.into_iter().next().and_then(|r| r.result)
        else {
            return Err(Error::Internal("expected a Locate shard route".into()));
        };
        let group = response.groups.iter().find(|group| group.group_id == route.group_id);
        match (group, route.shard) {
            (Some(group), Some(shard)) => Ok((group.into(), shard)),
            _ => Err(Error::Internal("incomplete Locate shard route".into())),
        }
    }

    /// Read current membership and leader information from Root.
    pub async fn find_group(&self, id: u64) -> Result<RouterGroupState> {
        let response = self
            .locate
            .inspect(LocateQuery { target: Some(Target::GroupId(id)), ..Default::default() })
            .await?;
        response
            .groups
            .iter()
            .find(|group| group.group_id == id)
            .map(Into::into)
            .ok_or_else(|| Error::Internal("expected a Locate group route".into()))
    }

    pub(crate) fn cached_group(&self, id: u64) -> Option<Arc<RouterGroupState>> {
        self.locate.cached_group(id)
    }

    pub fn find_node_addr(&self, id: u64) -> Result<String> {
        self.locate.node(id).ok_or_else(|| Error::NotFound(format!("node_addr (node_id={id:?})")))
    }
}
