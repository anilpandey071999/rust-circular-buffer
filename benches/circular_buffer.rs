use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use rust_circular_buffer::CircularBuffer;
use std::collections::VecDeque;
use std::hint::black_box;

fn configure() -> Criterion {
    Criterion::default()
        .sample_size(100)
        .measurement_time(std::time::Duration::from_secs(15))
        .warm_up_time(std::time::Duration::from_secs(5))
}

fn benchmark_vecdeque_push_pop(c: &mut Criterion) {
    c.bench_function("VecDeque push_pop", |b| {
        b.iter_batched(
            || VecDeque::with_capacity(1024),
            |mut queue| {
                // let mut queue = VecDeque::with_capacity(1024);

                for i in 0..1024 {
                    queue.push_back(black_box(i));
                }

                for _ in 0..1024 {
                    black_box(queue.pop_front());
                }
            },
            BatchSize::SmallInput,
        );
    });
}

fn benchmark_circular_buffer_push_pop(c: &mut Criterion) {
    c.bench_function("CircularBuffer push_pop", |b| {
        b.iter_batched(
            || CircularBuffer::new(1024),
            |mut queue| {
                for i in 0..1024 {
                    queue.push(black_box(i)).unwrap();
                }

                for _ in 0..1024 {
                    black_box(queue.pop());
                }
            },
            BatchSize::SmallInput,
        );
    });
}

fn benchmark_vecdeque_steady_state(c: &mut Criterion) {
    c.bench_function("VecDeque steady_state", |b| {
        b.iter_batched(
            || {
                let mut queue = VecDeque::with_capacity(1024);
                queue.extend(0..1024);
                queue
            },
            |mut queue| {
                for i in 0..100_000 {
                    black_box(queue.pop_front());
                    queue.push_back(black_box(i));
                }
            },
            BatchSize::SmallInput,
        );
    });
}

fn benchmark_circular_buffer_steady_state(c: &mut Criterion) {
    c.bench_function("CircularBuffer steady_state", |b| {
        b.iter_batched(
            || {
                let mut queue = CircularBuffer::new(1024);
                for i in 0..1024 {
                    queue.push(i).unwrap();
                }
                queue
            },
            |mut queue| {
                for i in 0..100_000 {
                    black_box(queue.pop());
                    queue.push(black_box(i)).unwrap();
                }
            },
            BatchSize::SmallInput,
        );
    });
}

criterion_group!(
    name = benches;
    config = configure();
    targets = benchmark_vecdeque_push_pop,
            benchmark_circular_buffer_push_pop,
            benchmark_vecdeque_steady_state,
            benchmark_circular_buffer_steady_state
);
criterion_main!(benches);
