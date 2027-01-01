use std::{
    cell::UnsafeCell,
    mem::MaybeUninit,
    sync::atomic::{AtomicUsize, Ordering},
};

pub struct LockFreeCircularBuffer<T> {
    head: AtomicUsize,
    len: AtomicUsize,
    buffer: Box<[UnsafeCell<MaybeUninit<T>>]>,
}

unsafe impl<T: Send> Sync for LockFreeCircularBuffer<T> {}

impl<T> LockFreeCircularBuffer<T> {
    pub fn new(capacity: usize) -> Self {
        let buffer: Box<[UnsafeCell<MaybeUninit<T>>]> = (0..capacity)
            .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
            .collect();
        Self {
            head: AtomicUsize::new(0),
            len: AtomicUsize::new(0),
            buffer,
        }
    }

    pub fn get_capacity(&self) -> usize {
        self.buffer.len()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_full(&self) -> bool {
        self.len() >= self.get_capacity()
    }

    pub fn push(&self, value: T) -> Result<(), T> {
        if self.is_full() {
            return Err(value);
        }
        let capacity = self.get_capacity();
        let mut tail_index = self.head.load(Ordering::Acquire) + self.len();
        if tail_index >= capacity {
            tail_index -= capacity;
        }
        unsafe { (*self.buffer[tail_index].get()).write(value) };
        self.len.fetch_add(1, Ordering::Release);
        Ok(())
    }

    pub fn pop(&self) -> Option<T> {
        if self.is_empty() {
            return None;
        }
        let val = unsafe {
            let element = self.buffer[self.head.load(Ordering::Acquire)]
                .get()
                .replace(MaybeUninit::uninit());
            self.len.fetch_sub(1, Ordering::Release);
            let head = self.head.load(Ordering::Relaxed);
            let next_head = (head + 1) % self.get_capacity();

            self.head.store(next_head, Ordering::Relaxed);
            element.assume_init_read()
        };
        Some(val)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_buffer() {
        let buffer = LockFreeCircularBuffer::<i32>::new(4);

        assert_eq!(buffer.get_capacity(), 4);
        assert_eq!(buffer.len(), 0);
        assert!(buffer.is_empty());
        assert!(!buffer.is_full());
    }

    #[test]
    fn test_push_until_full() {
        let buffer = LockFreeCircularBuffer::new(3);

        assert!(buffer.push(10).is_ok());
        assert!(buffer.push(20).is_ok());
        assert!(buffer.push(30).is_ok());

        assert_eq!(buffer.len(), 3);
        assert!(buffer.is_full());
    }

    #[test]
    fn test_push_when_full_returns_value() {
        let buffer = LockFreeCircularBuffer::new(2);

        buffer.push(10).unwrap();
        buffer.push(20).unwrap();

        let result = buffer.push(30);

        assert_eq!(result, Err(30));
        assert_eq!(buffer.len(), 2);
    }

    #[test]
    fn test_push_pop_wraparound() {
        let buffer = LockFreeCircularBuffer::new(3);

        buffer.push(10).unwrap();
        buffer.push(20).unwrap();
        buffer.push(30).unwrap();

        assert_eq!(buffer.pop(), Some(10));
        assert_eq!(buffer.pop(), Some(20));

        buffer.push(40).unwrap();
        buffer.push(50).unwrap();

        assert_eq!(buffer.pop(), Some(30));
        assert_eq!(buffer.pop(), Some(40));
        assert_eq!(buffer.pop(), Some(50));

        assert!(buffer.is_empty());
    }

    #[test]
    fn test_push_after_empty_and_wraparound() {
        let buffer = LockFreeCircularBuffer::new(3);

        buffer.push(10).unwrap();
        buffer.push(20).unwrap();
        buffer.push(30).unwrap();

        assert_eq!(buffer.pop(), Some(10));
        assert_eq!(buffer.pop(), Some(20));
        assert_eq!(buffer.pop(), Some(30));

        assert!(buffer.is_empty());

        buffer.push(40).unwrap();
        buffer.push(50).unwrap();

        assert_eq!(buffer.pop(), Some(40));
        assert_eq!(buffer.pop(), Some(50));
        assert!(buffer.is_empty());
    }

    #[test]
    fn test_mpmc_concurrent_push_pop() {
        use std::{
            collections::{HashMap, HashSet},
            sync::{
                Arc, Mutex,
                atomic::{AtomicUsize, Ordering},
            },
            thread,
        };

        const PRODUCERS: usize = 1;
        const CONSUMERS: usize = 1;
        const ITEMS_PER_PRODUCER: usize = 40_000;
        const TOTAL_ITEMS: usize = 40_000;

        let buffer = Arc::new(LockFreeCircularBuffer::new(128));
        let consumed = Arc::new(Mutex::new(Vec::new()));
        let consumed_count = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();

        for producer_id in 0..PRODUCERS {
            let buffer = Arc::clone(&buffer);

            handles.push(thread::spawn(move || {
                for item_id in 0..ITEMS_PER_PRODUCER {
                    let value = producer_id * ITEMS_PER_PRODUCER + item_id;

                    let mut pending = value;

                    loop {
                        match buffer.push(pending) {
                            Ok(()) => break,
                            Err(value) => {
                                pending = value;
                                thread::yield_now();
                            }
                        }
                    }
                }
            }));
        }

        for _ in 0..CONSUMERS {
            let buffer = Arc::clone(&buffer);
            let consumed = Arc::clone(&consumed);
            let consumed_count = Arc::clone(&consumed_count);

            handles.push(thread::spawn(move || {
                loop {
                    if consumed_count.load(Ordering::Acquire) >= TOTAL_ITEMS {
                        break;
                    }

                    if let Some(value) = buffer.pop() {
                        consumed.lock().unwrap().push(value);
                        consumed_count.fetch_add(1, Ordering::Release);
                    } else {
                        thread::yield_now();
                    }
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }

        let results = consumed.lock().unwrap();
        let mut counts = HashMap::new();

        for value in results.iter() {
            *counts.entry(value).or_insert(0) += 1;
        }

        let duplicates: Vec<_> = counts.iter().filter(|(_, count)| **count > 1).collect();

        println!("Total consumed: {}", results.len());
        println!("Unique consumed: {}", counts.len());
        println!("Duplicate values: {:?}", duplicates);
        assert_eq!(results.len(), TOTAL_ITEMS);

        let unique: HashSet<_> = results.iter().copied().collect();

        assert_eq!(unique.len(), TOTAL_ITEMS);
        assert!(buffer.is_empty());
    }
}
