# Rust Circular Buffer

A generic, dynamically growing circular buffer implemented in Rust, with iterator support and a thread-safe producer-consumer queue built using `Arc`, `Mutex`, and `Condvar`.

This project explores Rust ownership, memory management, iterators, synchronization primitives, concurrency, and performance benchmarking.

## Features

### 1. Circular Buffer

A generic FIFO data structure backed by a `Vec<Option<T>>`.

- Generic implementation supporting different data types.
- O(1) push and pop under normal conditions.
- Automatic capacity growth when the buffer is full.
- Configurable initial capacity.
- FIFO ordering.
- Wraparound indexing.
- Supports non-`Clone` types.

### 2. Iterator Support

Custom iterator implementation for traversing the circular buffer.

- Implements `Iterator` for `CircularBufferIter`.
- Implements `IntoIterator` for `&CircularBuffer<T>`.
- Supports Rust's native `for` loop syntax.
- Handles wraparound while iterating.
- Does not modify the underlying buffer.

Example:

```rust
let mut buffer = CircularBuffer::new(5);

for i in 1..=5 {
    buffer.push(i).unwrap();
}

// Borrowed iteration
for value in &buffer {
    println!("{value}");
}

// Collect values
let values: Vec<_> = buffer.iter().copied().collect();
```

### 3. Thread-Safe Producer-Consumer Queue

A concurrent queue built on top of the circular buffer.

The implementation uses:

| Primitive | Responsibility                                   |
| --------- | ------------------------------------------------ |
| `Arc`     | Shared ownership between producers and consumers |
| `Mutex`   | Protects shared queue state                      |
| `Condvar` | Coordinates producers and consumers              |
| `Clone`   | Allows multiple producer and consumer handles    |
| `Drop`    | Tracks producer handle lifecycle                 |

**Producer**

- Inserts elements into the queue.
- Waits when the queue is full.
- Wakes consumers when an element is produced.
- Supports explicit shutdown.

**Consumer**

- Removes elements from the queue.
- Waits when the queue is empty.
- Wakes producers when an element is consumed.
- Drains remaining elements after shutdown.

### 4. Shutdown Handling

The queue supports explicit shutdown.

Expected behaviour:

- Producers cannot insert new elements after shutdown.
- Waiting producers and consumers are notified.
- Consumers can drain remaining elements.
- Consumers receive an error when the queue is shut down and empty.

Automatic shutdown based on the lifecycle of all producer and consumer handles is an area for further development.

## Architecture

```text
                RingBufferQueueStd
                         |
                   SharedState<T>
                         |
              Arc<Mutex<QueueState<T>>>
                         |
               +---------+---------+
               |                   |
           Producer              Consumer
               |                   |
           produce()            consume()
               |                   |
               +---------+---------+
                         |
                   CircularBuffer
                         |
                    Vec<Option<T>>
```

Synchronization:

```text
Producer                     Consumer
   |                             |
   | acquire Mutex               |
   |                             |
   | wait if full                | wait if empty
   |                             |
   | push(element)               | pop(element)
   |                             |
   | notify not_empty            | notify not_full
   |                             |
   +--------- release Mutex -----+
```

## Testing

The project includes unit tests for circular buffer behaviour and concurrent queue operations.

Run the complete test suite:

```bash
cargo test
```

Important test scenarios include:

**Circular Buffer**

- Basic push and pop.
- FIFO ordering.
- Wraparound.
- Automatic growth.
- Reserve and capacity management.
- Iterator behaviour.
- Non-Clone elements.
- Property-based testing against `VecDeque`.

**Concurrent Queue**

- Basic producer-consumer operations.
- Producer blocking when full.
- Consumer blocking when empty.
- Multiple producers and consumers.
- Capacity-one queue.
- Multiple waiting consumers.
- Shutdown behaviour.
- Waking blocked producers and consumers during shutdown.
- Processing 1,000 elements.

## Benchmarking

The project uses Criterion for performance benchmarking against Rust's standard library `VecDeque`.

Run benchmarks:

```bash
cargo bench --bench circular_buffer
```

Benchmark scenarios:

| Benchmark        | Description                                  |
| ---------------- | -------------------------------------------- |
| `push_pop`       | Repeated insertion and removal               |
| `steady_state`   | Repeated operations on an established buffer |
| `VecDeque`       | Standard library baseline                    |
| `CircularBuffer` | Custom implementation                        |

Benchmark results depend on hardware, compiler version, optimization settings, and system load.

## Project Structure

```text
rust-circular-buffer/
├── src/
│   ├── circular_buffer/
│   │   ├── ring_buffer.rs
│   │   └── std_queue/
│   │       └── shared_state.rs
│   ├── lib.rs
│   └── main.rs
├── benches/
│   └── circular_buffer.rs
├── Cargo.toml
└── README.md
```

## Technologies

- Rust
- Standard Library (`std::sync`)
- Arc
- Mutex
- Condvar
- Iterator and IntoIterator traits
- Criterion
- Proptest

## Learning Objectives

This project is also an exercise in understanding:

1. Ownership and borrowing.
2. Generic data structures.
3. Trait implementations.
4. Iterator design.
5. Shared ownership and synchronization.
6. Condition variables and thread coordination.
7. Producer-consumer concurrency patterns.
8. Benchmarking and compiler optimizations.
9. Assembly inspection and performance analysis.

## Future Improvements

- Consumer lifecycle tracking.
- Automatic channel closure when all producers are dropped.
- Detecting when all consumers have been dropped.
- Improved error types instead of `String`.
- More concurrency stress tests.
- Performance comparison with other queue implementations.
- Explore alternative synchronization strategies.

---

**Status:** Work in progress.

Built to understand how Rust data structures and concurrent communication primitives work internally, rather than relying entirely on existing implementations.
