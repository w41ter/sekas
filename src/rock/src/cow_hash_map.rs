// Copyright 2026 The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash};
use std::mem;
use std::sync::Mutex;
use std::sync::atomic::Ordering;

use crossbeam_epoch::{self as epoch, Atomic, Guard, Owned};
use hashbrown::HashMap;
use hashbrown::hash_map::RawEntryMut;

type Entries<K, V> = HashMap<K, V, RandomState>;

/// A concurrent hash map for read-heavy workloads.
///
/// A lookup reads one immutable bucket under an epoch guard. Writers serialize
/// within a bucket and publish a copy of that bucket. Separate lookups may
/// observe different publications.
pub struct CowHashMap<K, V, const N: usize = 64> {
    buckets: [Bucket<K, V>; N],
    hasher: RandomState,
}

struct Bucket<K, V> {
    writer: Mutex<()>,
    entries: Atomic<Entries<K, V>>,
}

impl<K, V, const N: usize> Default for CowHashMap<K, V, N> {
    fn default() -> Self {
        assert!(N.is_power_of_two(), "bucket count must be a nonzero power of two");
        let hasher = RandomState::new();
        let buckets = std::array::from_fn(|_| Bucket {
            writer: Mutex::new(()),
            entries: Atomic::new(HashMap::with_hasher(hasher.clone())),
        });
        Self { buckets, hasher }
    }
}

impl<K: Eq + Hash, V, const N: usize> CowHashMap<K, V, N> {
    /// Read a value while its bucket is pinned. Keep the callback short.
    pub fn get_with<R>(&self, key: &K, read: impl FnOnce(&V) -> R) -> Option<R> {
        let (bucket, hash) = self.bucket(key);
        let guard = epoch::pin();
        let (_, value) = bucket.load(&guard).raw_entry().from_hash(hash, |entry| entry == key)?;
        Some(read(value))
    }

    fn bucket(&self, key: &K) -> (&Bucket<K, V>, u64) {
        let hash = self.hasher.hash_one(key);
        (&self.buckets[hash as usize & (N - 1)], hash)
    }
}

impl<K, V, const N: usize> CowHashMap<K, V, N>
where
    K: Eq + Hash + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    pub fn insert(&self, key: K, value: V) -> Option<V> {
        let (bucket, hash) = self.bucket(&key);
        let _writer = bucket.writer.lock().unwrap();
        let guard = epoch::pin();
        let mut next = bucket.load(&guard).clone();
        let previous = match next.raw_entry_mut().from_hash(hash, |entry| entry == &key) {
            RawEntryMut::Occupied(mut entry) => Some(entry.insert(value)),
            RawEntryMut::Vacant(entry) => {
                entry.insert_hashed_nocheck(hash, key, value);
                None
            }
        };
        bucket.publish(next, &guard);
        previous
    }

    /// Remove the entry only if its current value satisfies the predicate.
    /// The predicate runs with the bucket's writer lock held.
    pub fn remove_if(&self, key: &K, predicate: impl FnOnce(&V) -> bool) -> Option<V> {
        let (bucket, hash) = self.bucket(key);
        let _writer = bucket.writer.lock().unwrap();
        let guard = epoch::pin();
        let current = bucket.load(&guard);
        let (_, value) = current.raw_entry().from_hash(hash, |entry| entry == key)?;
        if !predicate(value) {
            return None;
        }
        let mut next = current.clone();
        let previous = next.remove(key);
        bucket.publish(next, &guard);
        previous
    }
}

impl<K, V> Bucket<K, V> {
    fn load<'a>(&'a self, guard: &'a Guard) -> &'a Entries<K, V> {
        let entries = self.entries.load(Ordering::Acquire, guard);
        // SAFETY: Live buckets always contain an immutable table. The guard
        // prevents reclamation for the lifetime of the returned reference.
        unsafe { entries.deref() }
    }
}

impl<K: Send + Sync + 'static, V: Send + Sync + 'static> Bucket<K, V> {
    fn publish(&self, next: Entries<K, V>, guard: &Guard) {
        let previous = self.entries.swap(Owned::new(next), Ordering::AcqRel, guard);
        // SAFETY: The previous table is unreachable to new readers. Readers
        // that already loaded it hold a guard until their callback returns.
        unsafe { guard.defer_destroy(previous) };
    }
}

impl<K, V> Drop for Bucket<K, V> {
    fn drop(&mut self) {
        let entries = mem::replace(&mut self.entries, Atomic::null());
        // SAFETY: Exclusive access to the bucket means no readers can still
        // borrow its current table. Earlier tables were retired by publish.
        unsafe { drop(entries.into_owned()) };
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use super::CowHashMap;

    #[test]
    fn reader_keeps_previous_bucket_during_updates() {
        let map = CowHashMap::<_, _, 1>::default();
        map.insert(1, String::from("old"));
        let reader_ready = Barrier::new(2);
        let update_done = Barrier::new(2);

        std::thread::scope(|scope| {
            scope.spawn(|| {
                let observed = map.get_with(&1, |value| {
                    reader_ready.wait();
                    update_done.wait();
                    value.clone()
                });
                assert_eq!(observed.as_deref(), Some("old"));
            });

            reader_ready.wait();
            for version in 0..256 {
                map.insert(1, version.to_string());
            }
            update_done.wait();
        });

        assert_eq!(map.get_with(&1, String::clone).as_deref(), Some("255"));
        assert_eq!(map.remove_if(&1, |value| value == "old"), None);
        assert_eq!(map.remove_if(&1, |value| value == "255").as_deref(), Some("255"));
        assert_eq!(map.get_with(&1, String::clone), None);
    }
}
