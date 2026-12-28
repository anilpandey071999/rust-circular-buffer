# Rust Queue

A Rust library exploring the design and implementation of efficient, concurrent, and reusable queue data structures.

The project focuses on understanding the engineering behind concurrent data structures: memory management, synchronization, ownership, thread safety, performance, and API design.

## Project Goals

Build a reusable Rust library that provides multiple queue implementations with clearly documented concurrency guarantees and performance characteristics.

The long-term objective is to provide:

- Efficient ring-buffer based storage.
- Blocking producer-consumer queues.
- Lock-free concurrent queues.
- Async-compatible producer-consumer APIs.
- Configurable queue capacity and behaviour.
- Comprehensive correctness and concurrency testing.
- Reproducible performance benchmarks.

## Architecture

The library separates storage primitives from concurrency implementations.

```text
src/
├── circular_buffer/
│   ├── blocking_queue/
│   │   ├── error.rs
│   │   ├── mod.rs
│   │   └── shared_state.rs
│   ├── iter.rs
│   ├── mod.rs
│   └── ring_buffer.rs
├── lib.rs
└── main.rs

benches/
└── circular_buffer.rs
```

### Components

| Component       | Responsibility                               | Status      |
| --------------- | -------------------------------------------- | ----------- |
| Ring Buffer     | Generic circular storage with dynamic growth | Implemented |
| Iterator        | Iterate over buffer elements                 | Implemented |
| Blocking Queue  | Concurrent producer-consumer queue           | Implemented |
| Lock-free Queue | Atomic-based concurrent queue                | Planned     |
| Async Queue     | Async producer-consumer operations           | Planned     |
| Metrics         | Queue performance and operational statistics | Planned     |

## Implemented Features

### 1. Generic Circular Buffer

A generic circular buffer implemented using Rust's ownership model.

Features:

- Generic storage supporting different value types.
- FIFO ordering.
- Dynamic capacity growth.
- Wraparound indexing.
- Push and pop operations.
- Custom iterator implementation.
- Support for non-`Clone` values.

### 2. Blocking Producer-Consumer Queue

A concurrent queue built using:

- `Arc` for shared ownership.
- `Mutex` for synchronized access.
- `Condvar` for coordinating producers and consumers.

Features:

- Multiple producers.
- Multiple consumers.
- Bounded queue behaviour.
- Producers wait when the queue is full.
- Consumers wait when the queue is empty.
- Shutdown support.
- Producer lifecycle tracking.
- Queue disconnection handling.

## Planned Implementations

### Lock-free Queue

A separate bounded concurrent queue implementation based on atomic synchronization.

The intended design will explore:

- Atomic read and write positions.
- Per-slot sequence numbers.
- Compare-and-exchange operations.
- Acquire and release memory ordering.
- Safe ownership transfer between producers and consumers.
- MPMC concurrency.
- Lock-free progress guarantees.

The implementation will be evaluated independently from the blocking queue.

### Async Queue

An asynchronous producer-consumer implementation designed to integrate with Rust async runtimes.

Planned capabilities:

- Async send and receive.
- Backpressure.
- Capacity management.
- Cancellation-safe operations.
- Graceful shutdown.

## Engineering and Quality Goals

Correctness and performance are first-class goals.

### Testing

- Unit tests for storage operations.
- Boundary and wraparound tests.
- Producer-consumer integration tests.
- Multi-threaded stress tests.
- Property-based testing.
- Concurrency model checking with Loom.

### Benchmarking

Use Criterion to measure:

- Push/pop throughput.
- Producer-consumer throughput.
- Single-threaded and multi-threaded performance.
- Different queue capacities.
- Contention under concurrent workloads.
- Latency and throughput comparisons.

Planned comparisons against established implementations such as:

- `std::sync::mpsc`
- `crossbeam-channel`
- Tokio channels

### Documentation

Document:

- Public API contracts.
- Thread-safety guarantees.
- Blocking and non-blocking semantics.
- Memory ordering decisions.
- Concurrency design.
- Benchmark methodology.
- Architectural trade-offs.

## Design Principles

1. **Separation of concerns:** Storage and synchronization should remain independent.
2. **Explicit guarantees:** APIs must clearly communicate blocking, non-blocking and lock-free behaviour.
3. **Memory safety:** Avoid unsafe code unless necessary and thoroughly justified.
4. **Correctness before optimization:** Establish correctness before pursuing performance.
5. **Measurable performance:** Benchmark against established implementations.
6. **Reusable APIs:** Design the library for external consumers rather than only internal examples.

## Development

Run tests:

```bash
cargo test
```

Run benchmarks:

```bash
cargo bench
```

Build documentation:

```bash
cargo doc --no-deps --open
```

## Current Status

The generic circular buffer, iterator and blocking producer-consumer queue are implemented.

The next major milestone is the design and implementation of a bounded lock-free MPMC queue.

This is an evolving systems programming project focused on practical Rust concurrency, data structure design and performance engineering.

## License

MIT OR Apache-2.0
