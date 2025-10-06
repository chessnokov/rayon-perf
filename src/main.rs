use std::{
    hint::{
        // black_box,
        spin_loop,
    },
    sync::{
        Arc,
        atomic::{AtomicIsize, Ordering},
    },
};

const ITERATION: usize = 4_000_000;

fn main() {
    let cpus = num_cpus::get();
    println!("CPUs: {cpus}");
    rayon::ThreadPoolBuilder::new()
        .num_threads(cpus)
        .start_handler(|thread| {
            core_affinity::set_for_current(core_affinity::CoreId { id: thread });
        })
        .build_global()
        .unwrap();

    let counter = Arc::new(AtomicIsize::new(0));
    // let map = SharedMap::new(ITERATION, cpus);
    let map = SharedMap::new(ITERATION, cpus);

    for key in 0..ITERATION {
        let counter_ = counter.clone();
        let map_ = map.clone();
        counter_.fetch_add(1, Ordering::Relaxed);
        rayon::spawn_fifo(move || {
            map_.insert(key, key);
            counter_.fetch_sub(1, Ordering::Relaxed);
        });
    }

    let mut last = 0;
    loop {
        let current = counter.load(Ordering::Relaxed);
        if current != last {
            last = current;
            if last == 0 {
                break;
            }
        } else {
            spin_loop();
        }
    }

    println!("Finish")
}

#[derive(Debug, Clone)]
struct SharedMap(
    Arc<
        Vec<
            crossbeam_utils::CachePadded<
                parking_lot::Mutex<std::collections::HashMap<usize, usize>>,
            >,
        >,
    >,
);
impl SharedMap {
    fn new(capacity: usize, shard: usize) -> Self {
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
    fn insert(&self, key: usize, value: usize) -> Option<usize> {
        let shard = key % self.0.len();
        unsafe { self.0.get_unchecked(shard).lock().insert(key, value) }
    }
}
