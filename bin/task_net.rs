use std::thread;

use crossbeam_channel::bounded; // Используем crossbeam
use rayon_perf::{ITERATION, SharedMap};

const QUEUE_LEN: usize = 1024;

fn main() {
    let cpus = num_cpus::get();
    println!("CPUs: {cpus}");
    rayon::ThreadPoolBuilder::new()
        .num_threads(cpus)
        .build_global()
        .unwrap();

    let map = SharedMap::new(ITERATION, cpus);

    // 1. Создаем "конвейер" - ограниченный канал.
    // Ограничение (здесь 1024) нужно, чтобы производитель не "забил" всю память,
    // если потребители не успевают. Это называется backpressure.
    let (sender, receiver) = bounded::<usize>(QUEUE_LEN);

    // 2. Запускаем "Производителя" в отдельном системном потоке.
    // Его задача - только читать из сети и отправлять в канал.
    let producer_handle = thread::spawn(move || {
        // --- СИМУЛЯЦИЯ ПОЛУЧЕНИЯ ДАННЫХ ИЗ СЕТИ ---
        for key in 0..ITERATION {
            // Отправляем данные в канал. Если канал полон, эта операция заблокируется.
            if sender.send(key).is_err() {
                // Ошибка возникает, если все получатели (receiver) закрыты.
                // Значит, потребители завершили работу, и нам тоже пора.
                break;
            }
        }
        // Когда производитель заканчивает работу, `sender` уничтожается.
        // Это автоматически закрывает канал, что является сигналом для потребителей.
    });

    // 3. Запускаем "Потребителей" с помощью rayon::scope.
    // `rayon::scope` позволяет запускать задачи, которые могут заимствовать
    // переменные из внешней области видимости.
    rayon::scope(|s| {
        for _ in 0..cpus {
            // Для каждого воркера клонируем приемник `receiver`.
            // crossbeam позволяет иметь много потребителей на одном канале.
            let receiver_clone = receiver.clone();
            let map_clone = map.clone();

            s.spawn(move |_| {
                // Каждый воркер входит в цикл, вытаскивая данные из канала.
                // Этот цикл `for` автоматически ждет, если канал пуст,
                // и автоматически завершается, когда канал закрыт.
                for key in &receiver_clone {
                    map_clone.insert(key, key);
                }
            });
        }
    });
    // `rayon::scope` завершится только тогда, когда все потребители
    // закончат свою работу (т.е. когда их циклы `for` завершатся).

    // Опционально: дожидаемся завершения потока производителя
    producer_handle.join().unwrap();

    println!("Finish: {}", map.len());
}
