pub struct CircularBuffer<T>{
    head: usize,
    len: usize,
    capacity: usize,
    buffer: Vec<Option<T>>
}

impl<T> CircularBuffer<T> {
    pub fn new(capacity: usize) -> Self {
        let mut vec_data = Vec::with_capacity(capacity);
        vec_data.resize_with(capacity, ||None);
        Self{
            head: 0,
            len:0,
            capacity,
            buffer: vec_data
        }
    }

    pub fn is_full(&self) -> bool { self.capacity == self.len}
    pub fn is_empty(&self) -> bool { self.len == 0 }

    pub fn push(&mut self, element: T) -> Result<(), T> {
        if self.is_full() {
            return Err(element);
        }
        let tail_index = (self.head + self.len) % self.capacity;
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
        self.head = (self.head + 1) % self.capacity;
        val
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
}
