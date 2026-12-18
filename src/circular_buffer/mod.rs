pub struct CircularBuffer<T>{
    head: usize,
    len: usize,
    // capacity: usize,
    buffer: Vec<Option<T>>
}

impl<T> CircularBuffer<T> {
    pub fn new(capacity: usize) -> Self {
        let mut vec_data = Vec::with_capacity(capacity);
        vec_data.resize_with(capacity, ||None);
        Self{
            head: 0,
            len:0,
            // capacity,
            buffer: vec_data
        }
    }

    fn get_capacity(&self) -> usize { self.buffer.len() }
    pub fn is_full(&self) -> bool { self.get_capacity() == self.len}
    pub fn is_empty(&self) -> bool { self.len == 0 }

    pub fn push(&mut self, element: T) -> Result<(), T> {
        if self.is_full() {
            return Err(element);
        }
        let tail_index = (self.head + self.len) % self.get_capacity();
        self.buffer[tail_index] = Some(element);
        self.len += 1;
        Ok(())
    }

    pub fn pop(&mut self) -> Option<T> {
        if self.is_empty(){
            return None;
        }
        let val = self.buffer[self.head].take();
        self.len -= 1;
        self.head = (self.head + 1) % self.get_capacity();
        val
    }

    pub fn reserve(&mut self, new_capacity: usize) -> Result<(), &str>{
        if new_capacity < self.len {
            return Err("New capacity cannot be smaller than current length");
        }

        if new_capacity <= self.get_capacity() {
            return Ok(());
        }
        // 1. new create new vec
        let mut new_ring_buffer: CircularBuffer<T> = CircularBuffer::new(new_capacity);
        // 2. fill it up
        let capacity = self.get_capacity();
        let mut old_head = self.head;
        for i in 0..self.len{
            if let Some(element) =  self.buffer[old_head % capacity].take(){
                 // let _ = new_ring_buffer.push(element);
                 new_ring_buffer.buffer[i] =  Some(element);
                 new_ring_buffer.len += 1;
            }
            old_head = (old_head + 1) % capacity;
        }
        // 3. shift all the element from the old to new with same head and len unchange
        if new_ring_buffer.len == self.len {
            self.head = 0;
            self.buffer = new_ring_buffer.buffer;
            return Ok(());
        }

        Err("Failed to size!!")
    }
}

#[cfg(test)]
mod tests {
    use crate::circular_buffer;

use super::*;

    #[test]
    fn test_push() {
        let mut circular_buffer = circular_buffer::CircularBuffer::new(5);
        let _ = circular_buffer.push(0);
        assert_eq!(1, circular_buffer.len);
        // as (0+1)%5 = 1
        // assert_eq!(1, circular_buffer.head);
        let _ = circular_buffer.push(0);
        assert_eq!(2, circular_buffer.len);
        let _ = circular_buffer.push(0);
        assert_eq!(3, circular_buffer.len);
        let _ = circular_buffer.push(0);
        assert_eq!(4, circular_buffer.len);
        let _ = circular_buffer.push(0);
        assert_eq!(5, circular_buffer.len);
        let a = circular_buffer.push(0);
        assert_eq!(a.is_err(), true);
        circular_buffer.pop();
        assert_eq!(4, circular_buffer.len);
        circular_buffer.pop();
        assert_eq!(3, circular_buffer.len);
        circular_buffer.pop();
        assert_eq!(2, circular_buffer.len);
        circular_buffer.pop();
        assert_eq!(1, circular_buffer.len);
        circular_buffer.pop();
        assert_eq!(0, circular_buffer.len);
        assert_eq!(circular_buffer.is_full(), false)
    }

    #[test]
    fn test_wraparound() {
        let mut queue = CircularBuffer::new(5);

        for i in 0..5 {
            assert!(queue.push(i).is_ok());
        }

        assert_eq!(queue.pop(), Some(0));
        assert_eq!(queue.pop(), Some(1));

        assert!(queue.push(5).is_ok());
        assert!(queue.push(6).is_ok());

        assert_eq!(queue.pop(), Some(2));
        assert_eq!(queue.pop(), Some(3));
        assert_eq!(queue.pop(), Some(4));
        assert_eq!(queue.pop(), Some(5));
        assert_eq!(queue.pop(), Some(6));

        assert!(queue.is_empty());
    }

    #[test]
    fn test_resize() {
        let mut queue = CircularBuffer::new(5);

        for i in 0..5 {
            queue.push(i).unwrap();
        }

        queue.pop();
        queue.pop();

        assert_eq!(queue.head, 2);

        queue.reserve(10).unwrap();

        assert_eq!(queue.head, 0);
        assert_eq!(queue.len, 3);
    }
}
