use std::{
    hint::spin_loop,
    sync::{
        Arc,
        atomic::{AtomicIsize, Ordering},
    },
};

use rayon_perf::{ITERATION, SharedMap};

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
