use std::{collections::HashMap, sync::Arc};

use crossbeam_utils::CachePadded;
use parking_lot::Mutex;

pub const ITERATION: usize = 4_000_000;

type CacheLineMutex<T> = CachePadded<Mutex<T>>;

#[derive(Debug, Clone)]
pub struct SharedMap(Arc<Vec<CacheLineMutex<HashMap<usize, usize>>>>);
impl SharedMap {
    pub fn new(capacity: usize, shard: usize) -> Self {
        let shard = shard.max(1);
        let mut maps = Vec::with_capacity(shard);
        let cap = capacity / shard;
        for _ in 0..shard {
            maps.push(crossbeam_utils::CachePadded::new(parking_lot::Mutex::new(
                std::collections::HashMap::with_capacity(cap),
            )));
        }
        Self(Arc::new(maps))
    }

    #[inline(always)]
    pub fn insert(&self, key: usize, value: usize) -> Option<usize> {
        let shard = key % self.0.len();
        unsafe { self.0.get_unchecked(shard).lock().insert(key, value) }
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.0.iter().fold(0, |sum, shard| sum + shard.lock().len())
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
