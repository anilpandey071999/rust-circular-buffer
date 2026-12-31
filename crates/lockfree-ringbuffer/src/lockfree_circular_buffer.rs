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
}
