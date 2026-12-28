use std::{
    fmt::Debug,
    sync::{Arc, Condvar, Mutex},
};

use crate::CircularBuffer;
use crate::circular_buffer::blocking_queue::{QueueError, SendError};

#[derive(Debug)]
struct QueueState<T> {
    buffer: CircularBuffer<T>,
    is_shutdown: bool,
    producer_count: usize,
}

#[derive(Debug)]
struct SharedState<T> {
    buffer: Mutex<QueueState<T>>,
    not_full: Condvar,
    not_empty: Condvar,
}

pub struct Producer<T> {
    shread: Arc<SharedState<T>>,
}

impl<T: Debug> Producer<T> {
    pub fn produce(&self, value: T) -> Result<(), SendError<T>> {
        let mut state = match self.shread.buffer.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(SendError::LockPoisoned(value)),
        };

        while state.buffer.is_full() && !state.is_shutdown {
            state = match self.shread.not_full.wait(state) {
                Ok(guard) => guard,
                Err(_) => return Err(SendError::LockPoisoned(value)),
            };
        }

        if state.is_shutdown {
            return Err(SendError::Shutdown(value));
        }

        if let Err(value) = state.buffer.push(value) {
            return Err(SendError::BufferPushFailed(value));
        }

        self.shread.not_empty.notify_one();

        Ok(())
    }

    pub fn shut_down(&self) -> Result<(), QueueError> {
        let mut status = self.shread.buffer.lock()?;
        status.is_shutdown = true;
        self.shread.not_empty.notify_all();
        self.shread.not_full.notify_all();
        Ok(())
    }
}

impl<T> Clone for Producer<T> {
    fn clone(&self) -> Self {
        {
            let mut state = self.shread.buffer.lock().unwrap_or_else(|p| p.into_inner());

            state.producer_count += 1;
        }

        Self {
            shread: Arc::clone(&self.shread),
        }
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        let mut state = self
            .shread
            .buffer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.producer_count -= 1;

        if state.producer_count == 0 {
            state.is_shutdown = true;
            self.shread.not_empty.notify_all();
        }
    }
}

pub struct Consumer<T> {
    shread: Arc<SharedState<T>>,
}

impl<T: Debug> Consumer<T> {
    pub fn consume(&self) -> Result<T, QueueError> {
        let mut state = self.shread.buffer.lock()?;

        while state.buffer.is_empty() && !state.is_shutdown {
            state = self.shread.not_empty.wait(state)?;
        }

        if state.is_shutdown && state.buffer.is_empty() {
            return Err(QueueError::Disconnected);
        }

        let element = state.buffer.pop().ok_or(QueueError::Disconnected)?;

        self.shread.not_full.notify_one();

        Ok(element)
    }
}

impl<T> Clone for Consumer<T> {
    fn clone(&self) -> Self {
        Self {
            shread: Arc::clone(&self.shread),
        }
    }
}
pub struct RingBufferQueueStd;

impl RingBufferQueueStd {
    pub fn channel<T: Debug>(capacity: usize) -> (Producer<T>, Consumer<T>) {
        let buffer: QueueState<T> = QueueState {
            buffer: CircularBuffer::new(capacity),
            is_shutdown: false,
            producer_count: 1,
        };
        let shared_state = Arc::new(SharedState {
            buffer: Mutex::new(buffer),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
        });
        let producer = Producer {
            shread: shared_state.clone(),
        };
        let consumer = Consumer {
            shread: shared_state,
        };
        (producer, consumer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_producer_consumer() {
        let (producer, consumer) = RingBufferQueueStd::channel(5);

        let producer_thread = std::thread::spawn(move || {
            for i in 0..100 {
                producer.produce(i).unwrap();
            }
        });

        let consumer_thread = std::thread::spawn(move || {
            let mut received = Vec::new();

            for _ in 0..100 {
                received.push(consumer.consume().unwrap());
            }

            received
        });

        producer_thread.join().unwrap();

        let received = consumer_thread.join().unwrap();

        assert_eq!(received, (0..100).collect::<Vec<_>>());
    }

    #[test]
    fn test_basic_producer_consumer() {
        let (producer, consumer) = RingBufferQueueStd::channel(5);

        producer.produce(10).unwrap();
        producer.produce(20).unwrap();
        producer.produce(30).unwrap();

        assert_eq!(consumer.consume().unwrap(), 10);
        assert_eq!(consumer.consume().unwrap(), 20);
        assert_eq!(consumer.consume().unwrap(), 30);
    }

    #[test]
    fn test_producer_blocks_when_full() {
        use std::sync::mpsc;
        use std::time::Duration;

        let (producer, consumer) = RingBufferQueueStd::channel(2);

        producer.produce(10).unwrap();
        producer.produce(20).unwrap();

        let producer_clone = producer.clone();
        let (tx, rx) = mpsc::channel();

        let handle = std::thread::spawn(move || {
            producer_clone.produce(30).unwrap();
            tx.send(()).unwrap();
        });

        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());

        assert_eq!(consumer.consume().unwrap(), 10);

        rx.recv_timeout(Duration::from_secs(2)).unwrap();

        assert_eq!(consumer.consume().unwrap(), 20);
        assert_eq!(consumer.consume().unwrap(), 30);

        handle.join().unwrap();
    }

    #[test]
    fn test_consumer_blocks_when_empty() {
        use std::sync::mpsc;
        use std::time::Duration;

        let (producer, consumer) = RingBufferQueueStd::channel(2);

        let (tx, rx) = mpsc::channel();

        let handle = std::thread::spawn(move || {
            let value = consumer.consume().unwrap();
            tx.send(value).unwrap();
        });

        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err());

        producer.produce(100).unwrap();

        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 100);

        handle.join().unwrap();
    }

    #[test]
    fn test_single_producer_consumer_1000_items() {
        let (producer, consumer) = RingBufferQueueStd::channel(10);

        let producer_thread = std::thread::spawn(move || {
            for i in 0..1000 {
                producer.produce(i).unwrap();
            }
        });

        let consumer_thread = std::thread::spawn(move || {
            let mut received = Vec::new();

            for _ in 0..1000 {
                received.push(consumer.consume().unwrap());
            }

            received
        });

        producer_thread.join().unwrap();

        let received = consumer_thread.join().unwrap();

        assert_eq!(received, (0..1000).collect::<Vec<_>>());
    }

    #[test]
    fn test_multiple_producers_consumers() {
        use std::sync::{Arc, Mutex};

        const PRODUCERS: usize = 3;
        const CONSUMERS: usize = 3;
        const ITEMS_PER_PRODUCER: usize = 1000;

        let (producer, consumer) = RingBufferQueueStd::channel(10);

        let received = Arc::new(Mutex::new(Vec::new()));

        let mut consumer_handles = Vec::new();

        for _ in 0..CONSUMERS {
            let consumer = consumer.clone();
            let received = Arc::clone(&received);

            consumer_handles.push(std::thread::spawn(move || {
                for _ in 0..(PRODUCERS * ITEMS_PER_PRODUCER / CONSUMERS) {
                    let value = consumer.consume().unwrap();
                    received.lock().unwrap().push(value);
                }
            }));
        }

        let mut producer_handles = Vec::new();

        for producer_id in 0..PRODUCERS {
            let producer = producer.clone();

            producer_handles.push(std::thread::spawn(move || {
                for sequence in 0..ITEMS_PER_PRODUCER {
                    let id = producer_id * ITEMS_PER_PRODUCER + sequence;
                    producer.produce(id).unwrap();
                }
            }));
        }

        for handle in producer_handles {
            handle.join().unwrap();
        }

        for handle in consumer_handles {
            handle.join().unwrap();
        }

        let received = received.lock().unwrap();

        assert_eq!(received.len(), PRODUCERS * ITEMS_PER_PRODUCER);

        let mut sorted = received.clone();
        sorted.sort_unstable();

        let expected: Vec<usize> = (0..PRODUCERS * ITEMS_PER_PRODUCER).collect();

        assert_eq!(*sorted, expected);
    }

    #[test]
    fn test_capacity_one() {
        let (producer, consumer) = RingBufferQueueStd::channel(1);

        let producer_thread = std::thread::spawn(move || {
            for i in 0..100 {
                producer.produce(i).unwrap();
            }
        });

        let consumer_thread = std::thread::spawn(move || {
            let mut values = Vec::new();

            for _ in 0..100 {
                values.push(consumer.consume().unwrap());
            }

            values
        });

        producer_thread.join().unwrap();

        assert_eq!(
            consumer_thread.join().unwrap(),
            (0..100).collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_multiple_waiting_consumers() {
        use std::sync::mpsc;
        use std::time::Duration;

        let (producer, consumer) = RingBufferQueueStd::channel(5);

        let mut handles = Vec::new();
        let (tx, rx) = mpsc::channel();

        for _ in 0..3 {
            let consumer = consumer.clone();
            let tx = tx.clone();

            handles.push(std::thread::spawn(move || {
                tx.send(consumer.consume().unwrap()).unwrap();
            }));
        }

        // Give consumers an opportunity to block on the empty queue.
        std::thread::sleep(Duration::from_millis(100));

        producer.produce(10).unwrap();
        producer.produce(20).unwrap();
        producer.produce(30).unwrap();

        let mut values = Vec::new();

        for _ in 0..3 {
            values.push(rx.recv_timeout(Duration::from_secs(2)).unwrap());
        }

        for handle in handles {
            handle.join().unwrap();
        }

        values.sort_unstable();

        assert_eq!(values, vec![10, 20, 30]);
    }

    #[test]
    fn test_shutdown_producer() {
        let (producer, _consumer) = RingBufferQueueStd::channel(10);

        for i in 1..5 {
            producer.produce(i * 10).unwrap();
        }

        producer.shut_down().unwrap();

        let result = producer.produce(60);

        assert_eq!(result, Err(SendError::Shutdown(60)));
    }

    #[test]
    fn test_shutdown_consumer_drains_queue() {
        let (producer, consumer) = RingBufferQueueStd::channel(10);

        for i in 1..5 {
            producer.produce(i * 10).unwrap();
        }

        producer.shut_down().unwrap();

        for i in 1..5 {
            assert_eq!(consumer.consume().unwrap(), i * 10);
        }

        assert!(consumer.consume().is_err());
    }

    #[test]
    fn test_shutdown_empty_consumer() {
        let (producer, consumer) = RingBufferQueueStd::channel::<i32>(10);

        producer.shut_down().unwrap();

        assert!(consumer.consume().is_err());
    }

    #[test]
    fn test_shutdown_wakes_waiting_consumer() {
        use std::thread;
        use std::time::Duration;

        let (producer, consumer) = RingBufferQueueStd::channel::<i32>(10);

        let handle = thread::spawn(move || consumer.consume());

        thread::sleep(Duration::from_millis(100));

        producer.shut_down().unwrap();

        let result = handle.join().unwrap();

        assert!(result.is_err());
    }

    #[test]
    fn test_shutdown_wakes_waiting_producer() {
        use std::thread;
        use std::time::Duration;

        let (producer, consumer) = RingBufferQueueStd::channel(1);

        producer.produce(10).unwrap();

        let producer_clone = producer.clone();

        let handle = thread::spawn(move || producer_clone.produce(20));

        thread::sleep(Duration::from_millis(100));

        producer.shut_down().unwrap();

        let result = handle.join().unwrap();

        assert!(result.is_err());

        // Existing item should still be available.
        assert_eq!(consumer.consume().unwrap(), 10);

        // Queue is now empty and shut down.
        assert!(consumer.consume().is_err());
    }

    #[test]
    fn test_drop_one_producer() {
        let (producer, consumer) = RingBufferQueueStd::channel(5);

        let producer2 = producer.clone();

        drop(producer);

        producer2.produce(100).unwrap();

        assert_eq!(consumer.consume().unwrap(), 100);
    }

    #[test]
    fn test_drop_last_producer_wakes_consumer() {
        use std::thread;
        use std::time::Duration;

        let (producer, consumer) = RingBufferQueueStd::channel::<i32>(5);

        let handle = thread::spawn(move || consumer.consume());

        thread::sleep(Duration::from_millis(100));

        drop(producer);

        assert!(handle.join().unwrap().is_err());
    }

    #[test]
    fn test_last_producer_drop_drains_pending_items() {
        let (producer, consumer) = RingBufferQueueStd::channel(5);

        producer.produce(10).unwrap();
        producer.produce(20).unwrap();
        producer.produce(30).unwrap();

        drop(producer);

        assert_eq!(consumer.consume().unwrap(), 10);
        assert_eq!(consumer.consume().unwrap(), 20);
        assert_eq!(consumer.consume().unwrap(), 30);

        assert!(consumer.consume().is_err());
    }
}
