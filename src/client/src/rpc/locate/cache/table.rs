// Copyright 2026 The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::ops::Bound::{Included, Unbounded};
use std::sync::Arc;

use super::Placement;

const PAGE_SIZE: usize = 128;
const MAX_PAGE_SIZE: usize = 3 * PAGE_SIZE / 2;

/// Cloning a table shares its pages. Edits copy only the pages they touch.
#[derive(Clone, Default)]
pub(super) struct Table {
    pages: Vec<Arc<Page>>,
}

#[derive(Clone)]
struct Page {
    // The first entry's start key, kept in the page for directory searches.
    first: Vec<u8>,
    entries: BTreeMap<Vec<u8>, Arc<Placement>>,
}

impl Table {
    pub(super) fn predecessor(&self, key: &[u8]) -> Option<&Arc<Placement>> {
        self.pages.get(self.page_index(key))?.predecessor(key)
    }

    pub(super) fn overlapping<'a>(
        &'a self,
        start: &'a [u8],
        end: Option<&'a [u8]>,
    ) -> impl Iterator<Item = &'a Arc<Placement>> {
        self.pages[self.page_index(start)..]
            .iter()
            .enumerate()
            .flat_map(move |(offset, page)| {
                let lower = if offset == 0 {
                    let predecessor = page.predecessor(start).filter(|p| {
                        let end = &p.bounds().end;
                        end.is_empty() || end.as_slice() > start
                    });
                    Included(predecessor.map_or(start, |p| p.bounds().start.as_slice()))
                } else {
                    Unbounded
                };
                page.entries.range::<[u8], _>((lower, Unbounded)).map(|(_, p)| p)
            })
            .take_while(move |p| end.is_none_or(|end| p.bounds().start.as_slice() < end))
    }

    pub(super) fn insert(&mut self, placement: Arc<Placement>) {
        let start = placement.bounds().start.clone();
        if self.pages.is_empty() {
            self.pages.push(Arc::new(Page {
                first: start.clone(),
                entries: BTreeMap::from([(start, placement)]),
            }));
            return;
        }
        let index = self.page_index(&start);
        let page = Arc::make_mut(&mut self.pages[index]);
        if start < page.first {
            page.first = start.clone();
        }
        page.entries.insert(start, placement);
        if page.entries.len() > MAX_PAGE_SIZE {
            let pivot = page.entries.keys().nth(page.entries.len() / 2).unwrap().clone();
            let entries = page.entries.split_off(&pivot);
            self.pages.insert(index + 1, Arc::new(Page { first: pivot, entries }));
        }
    }

    pub(super) fn remove(&mut self, start: &[u8]) {
        let index = self.page_index(start);
        let page = Arc::make_mut(&mut self.pages[index]);
        page.entries.remove(start).unwrap();
        if page.entries.is_empty() {
            self.pages.remove(index);
            return;
        }
        if start == page.first {
            page.first = page.entries.first_key_value().unwrap().0.clone();
        }
        if page.entries.len() < PAGE_SIZE / 2 {
            self.merge_sparse_page(index);
        }
    }

    fn page_index(&self, key: &[u8]) -> usize {
        self.pages.partition_point(|page| page.first.as_slice() <= key).saturating_sub(1)
    }

    fn merge_sparse_page(&mut self, index: usize) {
        let len = self.pages[index].entries.len();
        let neighbor = [index.checked_sub(1), Some(index + 1)]
            .into_iter()
            .flatten()
            .find(|&i| self.pages.get(i).is_some_and(|page| len + page.entries.len() <= PAGE_SIZE));
        if let Some(neighbor) = neighbor {
            let left = index.min(neighbor);
            let mut right = Arc::unwrap_or_clone(self.pages.remove(left + 1));
            Arc::make_mut(&mut self.pages[left]).entries.append(&mut right.entries);
        }
    }
}

impl Page {
    fn predecessor(&self, key: &[u8]) -> Option<&Arc<Placement>> {
        self.entries.range::<[u8], _>((Unbounded, Included(key))).next_back().map(|(_, p)| p)
    }
}

#[cfg(test)]
mod tests {
    use sekas_api::server::v1::{RangePartition, ShardDesc};

    use super::*;

    #[test]
    fn edits_share_untouched_pages_and_merge_sparse_neighbors() {
        let key = |id: usize| (id as u16).to_be_bytes();
        let mut original = Table::default();
        for id in (1..=MAX_PAGE_SIZE + 1).rev() {
            original.insert(Arc::new(Placement {
                shard: Arc::new(ShardDesc {
                    id: id as u64,
                    table_id: 1,
                    group_id: 0,
                    range: Some(RangePartition {
                        start: key(id).to_vec(),
                        end: key(id + 1).to_vec(),
                    }),
                }),
                group_id: 1,
                epoch: 0.into(),
                rejected: false,
            }));
        }
        assert_eq!(original.pages.len(), 2);
        assert!(original.predecessor(&key(0)).is_none());

        let mut edited = original.clone();
        edited.remove(&key(1));
        assert!(!Arc::ptr_eq(&original.pages[0], &edited.pages[0]));
        assert!(Arc::ptr_eq(&original.pages[1], &edited.pages[1]));

        let removed = MAX_PAGE_SIZE + 1 - PAGE_SIZE;
        for id in 2..=removed {
            edited.remove(&key(id));
        }
        assert_eq!(edited.pages.len(), 1);
        assert!(edited.predecessor(&key(removed)).is_none());
        assert_eq!(edited.predecessor(&key(removed + 1)).unwrap().shard.id, (removed + 1) as u64);
        assert_eq!(edited.pages[0].entries.len(), PAGE_SIZE);
        assert_eq!(original.predecessor(&key(1)).unwrap().shard.id, 1);
    }
}
