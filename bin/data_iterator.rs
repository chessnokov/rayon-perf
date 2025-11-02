use rayon::prelude::*;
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

    let map = SharedMap::new(ITERATION, cpus);

    (0..ITERATION).into_par_iter().for_each(|key| {
        // Каждый поток выполняет этот код для своего "куска" ключей.
        // Никакого спауна, никаких атомарных счетчиков.
        map.insert(key, key);
    });
    println!("Finish: {}", map.len())
}
