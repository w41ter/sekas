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

use std::collections::{BTreeMap, HashMap};

use sekas_api::server::v1::{GroupDesc, GroupTopology, ShardDesc, ShardWriteRequest};
use sekas_api::{Epoch, GroupMetadata};
use sekas_schema::system::table::GROUP_SHARD_ID;

use super::Schema;
use crate::root::locate::{Change, GroupChange};
use crate::root::store::record::StoredRecord;
use crate::serverpb::v1::GroupCatalogRecord;
use crate::serverpb::v1::group_catalog_record::Value;
use crate::{Error, Result};

impl Schema {
    pub(in crate::root) async fn record_group(&self, mut desc: GroupTopology) -> Result<bool> {
        let schema = self.clone();
        for shard in desc.shards.iter_mut() {
            shard.group_id = desc.id;
        }
        self.locate
            .write(async move {
                let change = schema.write_topology(desc).await?;
                Ok(change.map(Change::Group))
            })
            .await
    }

    async fn write_topology(&self, topology: GroupTopology) -> Result<Option<GroupChange>> {
        let key = topology.id.to_be_bytes();
        let group = topology.group();
        let group_value = GroupCatalogRecord { value: Some(Value::Group(group.clone())) };
        loop {
            let current = self.store.get_record::<GroupCatalogRecord>(GROUP_SHARD_ID, &key).await?;
            let mut batch = ShardWriteRequest { shard_id: GROUP_SHARD_ID, ..Default::default() };
            let shards_changed = if let Some(current) = current {
                let Some(Value::Group(old)) = current.value.value.as_ref() else {
                    return Err(Error::InvalidData("expected group catalog record".into()));
                };
                if (old.epoch, old.gc_version) >= (group.epoch, group.gc_version) {
                    return Ok(None);
                }
                current.replace(&mut batch, &group_value)?;
                Epoch(old.epoch).shard_epoch() != Epoch(group.epoch).shard_epoch()
            } else {
                StoredRecord::insert(&mut batch, &key, &group_value)?;
                true
            };
            let shards = if shards_changed {
                self.write_shards(&topology, &mut batch).await?
            } else {
                Vec::new()
            };

            match self.store.batch_write(batch).await {
                Ok(()) => return Ok(Some(GroupChange { group, shards })),
                Err(Error::CasFailed(..)) => continue,
                Err(err) => return Err(err),
            }
        }
    }

    // A group and its shards share a key prefix and a single catalog shard.
    // Use the group's conditional write to commit the entire change together.
    async fn write_shards(
        &self,
        topology: &GroupTopology,
        batch: &mut ShardWriteRequest,
    ) -> Result<Vec<(u64, Option<ShardDesc>)>> {
        let group_key = topology.id.to_be_bytes();
        let records =
            self.store.scan_records::<GroupCatalogRecord>(GROUP_SHARD_ID, &group_key).await?;
        let mut current: HashMap<_, _> = records
            .into_iter()
            .filter_map(|record| {
                let Some(Value::Shard(shard)) = record.value.value.as_ref() else { return None };
                Some((shard.id, record))
            })
            .collect();

        let mut changes = Vec::new();
        for shard in topology.shards.iter() {
            let value = GroupCatalogRecord { value: Some(Value::Shard(shard.clone())) };
            match current.remove(&shard.id) {
                Some(record) if record.value == value => continue,
                Some(record) => record.replace(batch, &value)?,
                None => {
                    StoredRecord::insert(batch, &shard_key(topology.id, shard.id), &value)?;
                }
            }
            changes.push((shard.id, Some(shard.clone())));
        }
        for (id, record) in current {
            record.delete(batch);
            changes.push((id, None));
        }
        Ok(changes)
    }

    pub async fn get_group_desc(&self, id: u64) -> Result<Option<GroupDesc>> {
        let group =
            self.store.get_record::<GroupCatalogRecord>(GROUP_SHARD_ID, &id.to_be_bytes()).await?;
        group
            .map(|record| match record.value.value {
                Some(Value::Group(group)) => Ok(group),
                _ => Err(Error::InvalidData("expected group catalog record".into())),
            })
            .transpose()
    }

    pub(in crate::root) async fn get_shard(
        &self,
        group_id: u64,
        shard_id: u64,
    ) -> Result<Option<ShardDesc>> {
        let key = shard_key(group_id, shard_id);
        let record = self.store.get_record::<GroupCatalogRecord>(GROUP_SHARD_ID, &key).await?;
        record
            .map(|record| match record.value.value {
                Some(Value::Shard(shard)) => Ok(shard),
                _ => Err(Error::InvalidData("expected shard catalog record".into())),
            })
            .transpose()
    }

    pub(in crate::root) async fn get_group(&self, id: u64) -> Result<Option<GroupMetadata>> {
        Ok(self.read_group_metadata(&id.to_be_bytes()).await?.pop())
    }

    pub async fn delete_group(&self, id: u64) -> Result<()> {
        let schema = self.clone();
        self.locate
            .write(async move {
                let key = id.to_be_bytes();
                loop {
                    let records = schema
                        .store
                        .scan_records::<GroupCatalogRecord>(GROUP_SHARD_ID, &key)
                        .await?;
                    if records.is_empty() {
                        return Ok(None);
                    }
                    let mut batch =
                        ShardWriteRequest { shard_id: GROUP_SHARD_ID, ..Default::default() };
                    for record in records {
                        record.delete(&mut batch);
                    }
                    match schema.store.batch_write(batch).await {
                        Ok(()) => return Ok(Some(Change::DeleteGroup(id))),
                        Err(Error::CasFailed(..)) => continue,
                        Err(err) => return Err(err),
                    }
                }
            })
            .await?;
        Ok(())
    }

    pub(in crate::root) async fn list_group(&self) -> Result<Vec<GroupMetadata>> {
        self.read_group_metadata(&[]).await
    }

    async fn read_group_metadata(&self, prefix: &[u8]) -> Result<Vec<GroupMetadata>> {
        let records = self.store.scan_records::<GroupCatalogRecord>(GROUP_SHARD_ID, prefix).await?;
        let mut groups = BTreeMap::new();
        let mut shards = HashMap::<u64, HashMap<_, _>>::new();
        for record in records {
            match record.value.value {
                Some(Value::Group(group)) => {
                    groups.insert(group.id, group);
                }
                Some(Value::Shard(shard)) => {
                    shards.entry(shard.group_id).or_default().insert(shard.id, shard);
                }
                None => return Err(Error::InvalidData("empty group catalog record".into())),
            }
        }
        Ok(groups
            .into_values()
            .map(|group| {
                let owned = shards.remove(&group.id).unwrap_or_default();
                GroupMetadata { desc: group, shards: owned }
            })
            .collect())
    }
}

fn shard_key(group_id: u64, shard_id: u64) -> [u8; 16] {
    let mut key = [0; 16];
    key[..8].copy_from_slice(&group_id.to_be_bytes());
    key[8..].copy_from_slice(&shard_id.to_be_bytes());
    key
}
