use std::fmt::Debug;

#[derive(Debug)]
pub struct CircularBuffer<T> {
    head: usize,
    len: usize,
    buffer: Vec<Option<T>>,
}

pub struct CircularBufferIter<'a, T> {
    buffer: &'a CircularBuffer<T>,
    position: usize,
    remaining: usize,
}

impl<T> CircularBuffer<T>
where
    T: Debug,
{
    pub fn new(capacity: usize) -> Self {
        let mut vec_data = Vec::with_capacity(capacity);
        vec_data.resize_with(capacity, || None);
        Self {
            head: 0,
            len: 0,
            buffer: vec_data,
        }
    }

    fn get_capacity(&self) -> usize {
        self.buffer.len()
    }
    pub fn is_full(&self) -> bool {
        self.get_capacity() == self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline(always)]
    pub fn push(&mut self, element: T) -> Result<(), T> {
        if self.is_full() {
            if let Err(_err) = self.grow() {
                return Err(element);
            }
        }
        let capacity = self.get_capacity();
        let mut tail_index = self.head + self.len;
        if tail_index >= capacity {
            tail_index -= capacity;
        }
        self.buffer[tail_index] = Some(element);
        self.len += 1;
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn grow(&mut self) -> Result<(), &'static str> {
        let new_capacity = self
            .get_capacity()
            .checked_mul(2)
            .unwrap_or(usize::MAX)
            .max(1);
        if let Err(err) = self.reserve(new_capacity) {
            eprintln!("{err}");
            return Err("Failed to grow {err}");
        }
        Ok(())
    }

    pub fn pop(&mut self) -> Option<T> {
        if self.is_empty() {
            return None;
        }
        let val = self.buffer[self.head].take();
        self.len -= 1;
        self.head += 1;
        if self.head == self.get_capacity() {
            self.head = 0;
        }
        val
    }

    pub fn reserve(&mut self, new_capacity: usize) -> Result<(), &str> {
        if new_capacity < self.len {
            return Err("New capacity cannot be smaller than current length");
        }

        if new_capacity <= self.get_capacity() {
            return Ok(());
        }

        let mut new_buffer: Vec<Option<T>> = Vec::new();

        new_buffer.resize_with(new_capacity, || None);
        let capacity = self.get_capacity();
        let mut old_head = self.head;
        for i in 0..self.len {
            if let Some(element) = self.buffer[old_head % capacity].take() {
                new_buffer[i] = Some(element);
            }
            old_head = (old_head + 1) % capacity;
        }
        self.head = 0;
        self.buffer = new_buffer;
        Ok(())
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.buffer
            .iter()
            .cycle()
            .skip(self.head)
            .take(self.len)
            .filter_map(|item| item.as_ref())
    }
}

impl<'a, T> Iterator for CircularBufferIter<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let value = self.buffer.buffer[self.position].as_ref();
        self.position += 1;
        if self.position >= self.buffer.buffer.len() {
            self.position = 0;
        }
        self.remaining -= 1;
        value
    }
}

impl<'a, T> IntoIterator for &'a CircularBuffer<T> {
    type Item = &'a T;

    type IntoIter = CircularBufferIter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        CircularBufferIter {
            buffer: self,
            position: self.head,
            remaining: self.len,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use proptest::prelude::*;
    use std::collections::VecDeque;
    // --------------------------------------------------
    // 1. CONSTRUCTION
    // --------------------------------------------------

    #[test]
    fn test_new_buffer() {
        let queue: CircularBuffer<i32> = CircularBuffer::new(5);

        assert_eq!(queue.len, 0);
        assert_eq!(queue.head, 0);
        assert_eq!(queue.get_capacity(), 5);
        assert!(queue.is_empty());
        assert!(!queue.is_full());
    }

    #[test]
    fn test_new_zero_capacity() {
        let queue: CircularBuffer<i32> = CircularBuffer::new(0);

        assert_eq!(queue.len, 0);
        assert_eq!(queue.head, 0);
        assert_eq!(queue.get_capacity(), 0);
        assert!(queue.is_empty());
        assert!(queue.is_full());
    }

    // --------------------------------------------------
    // 2. BASIC PUSH / POP
    // --------------------------------------------------

    #[test]
    fn test_single_push_and_pop() {
        let mut queue = CircularBuffer::new(5);

        queue.push(10).unwrap();

        assert_eq!(queue.len, 1);
        assert_eq!(queue.pop(), Some(10));
        assert_eq!(queue.len, 0);
        assert!(queue.is_empty());
    }

    #[test]
    fn test_fifo_order() {
        let mut queue = CircularBuffer::new(5);

        for i in 1..=5 {
            queue.push(i).unwrap();
        }

        for expected in 1..=5 {
            assert_eq!(queue.pop(), Some(expected));
        }

        assert!(queue.is_empty());
    }

    #[test]
    fn test_pop_from_empty_buffer() {
        let mut queue: CircularBuffer<i32> = CircularBuffer::new(5);

        assert_eq!(queue.pop(), None);
        assert_eq!(queue.len, 0);
        assert_eq!(queue.head, 0);
    }

    #[test]
    fn test_multiple_push_pop_cycles() {
        let mut queue = CircularBuffer::new(3);

        for round in 0..10 {
            for i in 0..3 {
                queue.push(round * 10 + i).unwrap();
            }

            for i in 0..3 {
                assert_eq!(queue.pop(), Some(round * 10 + i));
            }

            assert!(queue.is_empty());
        }
    }

    // --------------------------------------------------
    // 3. WRAPAROUND
    // --------------------------------------------------

    #[test]
    fn test_wraparound() {
        let mut queue = CircularBuffer::new(5);

        for i in 0..5 {
            queue.push(i).unwrap();
        }

        assert_eq!(queue.pop(), Some(0));
        assert_eq!(queue.pop(), Some(1));

        queue.push(5).unwrap();
        queue.push(6).unwrap();

        for expected in 2..7 {
            assert_eq!(queue.pop(), Some(expected));
        }

        assert!(queue.is_empty());
    }

    #[test]
    fn test_multiple_wraparounds() {
        let mut queue = CircularBuffer::new(3);

        for i in 0..30 {
            queue.push(i).unwrap();
            assert_eq!(queue.pop(), Some(i));
        }

        assert!(queue.is_empty());
    }

    #[test]
    fn test_wraparound_with_partial_buffer() {
        let mut queue = CircularBuffer::new(5);

        for i in 0..5 {
            queue.push(i).unwrap();
        }

        queue.pop();
        queue.pop();
        queue.pop();

        queue.push(5).unwrap();
        queue.push(6).unwrap();
        queue.push(7).unwrap();

        assert_eq!(queue.pop(), Some(3));
        assert_eq!(queue.pop(), Some(4));
        assert_eq!(queue.pop(), Some(5));
        assert_eq!(queue.pop(), Some(6));
        assert_eq!(queue.pop(), Some(7));
    }

    // --------------------------------------------------
    // 4. RESERVE / RESIZING
    // --------------------------------------------------

    #[test]
    fn test_reserve_increases_capacity() {
        let mut queue = CircularBuffer::new(5);

        for i in 0..5 {
            queue.push(i).unwrap();
        }

        queue.reserve(10).unwrap();

        assert_eq!(queue.get_capacity(), 10);
        assert_eq!(queue.len, 5);
        assert_eq!(queue.head, 0);
    }

    #[test]
    fn test_reserve_preserves_fifo_order() {
        let mut queue = CircularBuffer::new(5);

        for i in 0..5 {
            queue.push(i).unwrap();
        }

        queue.pop();
        queue.pop();

        queue.reserve(10).unwrap();

        assert_eq!(queue.head, 0);

        for expected in 2..5 {
            assert_eq!(queue.pop(), Some(expected));
        }
    }

    #[test]
    fn test_reserve_after_wraparound() {
        let mut queue = CircularBuffer::new(5);

        for i in 0..5 {
            queue.push(i).unwrap();
        }

        queue.pop();
        queue.pop();

        queue.push(5).unwrap();
        queue.push(6).unwrap();

        assert_eq!(queue.head, 2);
        assert_eq!(queue.len, 5);

        queue.reserve(10).unwrap();

        assert_eq!(queue.head, 0);
        assert_eq!(queue.len, 5);

        for expected in 2..7 {
            assert_eq!(queue.pop(), Some(expected));
        }
    }

    #[test]
    fn test_reserve_smaller_than_current_capacity_is_noop() {
        let mut queue = CircularBuffer::new(10);

        queue.push(10).unwrap();
        queue.push(20).unwrap();

        queue.reserve(5).unwrap();

        assert_eq!(queue.get_capacity(), 10);
        assert_eq!(queue.len, 2);
        assert_eq!(queue.pop(), Some(10));
        assert_eq!(queue.pop(), Some(20));
    }

    #[test]
    fn test_reserve_equal_capacity_is_noop() {
        let mut queue = CircularBuffer::new(5);

        queue.push(10).unwrap();

        queue.reserve(5).unwrap();

        assert_eq!(queue.get_capacity(), 5);
        assert_eq!(queue.pop(), Some(10));
    }

    #[test]
    fn test_reserve_smaller_than_len_returns_error() {
        let mut queue = CircularBuffer::new(5);

        for i in 0..5 {
            queue.push(i).unwrap();
        }

        let result = queue.reserve(2);

        assert!(result.is_err());
        assert_eq!(queue.len, 5);
        assert_eq!(queue.get_capacity(), 5);

        for expected in 0..5 {
            assert_eq!(queue.pop(), Some(expected));
        }
    }

    #[test]
    fn test_reserve_zero_capacity_buffer() {
        let mut queue: CircularBuffer<i32> = CircularBuffer::new(0);

        queue.reserve(5).unwrap();

        assert_eq!(queue.get_capacity(), 5);

        queue.push(100).unwrap();

        assert_eq!(queue.pop(), Some(100));
    }

    // --------------------------------------------------
    // 5. AUTOMATIC GROWTH
    // --------------------------------------------------

    #[test]
    fn test_automatic_growth() {
        let mut queue = CircularBuffer::new(2);

        queue.push(10).unwrap();
        queue.push(20).unwrap();

        assert_eq!(queue.get_capacity(), 2);

        queue.push(30).unwrap();

        assert_eq!(queue.get_capacity(), 4);
        assert_eq!(queue.len, 3);

        assert_eq!(queue.pop(), Some(10));
        assert_eq!(queue.pop(), Some(20));
        assert_eq!(queue.pop(), Some(30));
    }

    #[test]
    fn test_multiple_automatic_growth() {
        let mut queue = CircularBuffer::new(1);

        for i in 0..100 {
            queue.push(i).unwrap();
        }

        assert_eq!(queue.len, 100);
        assert!(queue.get_capacity() >= 100);

        for expected in 0..100 {
            assert_eq!(queue.pop(), Some(expected));
        }

        assert!(queue.is_empty());
    }

    #[test]
    fn test_growth_after_wraparound() {
        let mut queue = CircularBuffer::new(4);

        for i in 1..=4 {
            queue.push(i).unwrap();
        }

        assert_eq!(queue.pop(), Some(1));
        assert_eq!(queue.pop(), Some(2));

        queue.push(5).unwrap();
        queue.push(6).unwrap();

        assert_eq!(queue.head, 2);

        queue.push(7).unwrap();

        assert_eq!(queue.get_capacity(), 8);
        assert_eq!(queue.head, 0);

        for expected in 3..=7 {
            assert_eq!(queue.pop(), Some(expected));
        }
    }

    #[test]
    fn test_automatic_growth_from_zero_capacity() {
        let mut queue = CircularBuffer::new(0);

        queue.push(10).unwrap();

        assert_eq!(queue.get_capacity(), 1);
        assert_eq!(queue.pop(), Some(10));

        queue.push(20).unwrap();

        assert_eq!(queue.get_capacity(), 1);
        assert_eq!(queue.pop(), Some(20));
    }

    // --------------------------------------------------
    // 6. OWNERSHIP / GENERIC TYPES
    // --------------------------------------------------

    #[derive(Debug)]
    struct UserEvent {
        id: u64,
        message: String,
    }

    #[test]
    fn test_non_clone_elements() {
        let mut queue = CircularBuffer::new(1);

        queue
            .push(UserEvent {
                id: 100,
                message: "payment received".into(),
            })
            .unwrap();

        queue
            .push(UserEvent {
                id: 200,
                message: "payment settled".into(),
            })
            .unwrap();

        let event = queue.pop().unwrap();

        assert_eq!(event.id, 100);
        assert_eq!(event.message, "payment received");

        let event = queue.pop().unwrap();

        assert_eq!(event.id, 200);
        assert_eq!(event.message, "payment settled");
    }

    // --------------------------------------------------
    // 7. STATE / INVARIANT TESTS
    // --------------------------------------------------

    #[test]
    fn test_head_advances_after_pop() {
        let mut queue = CircularBuffer::new(5);

        for i in 0..3 {
            queue.push(i).unwrap();
        }

        queue.pop();

        assert_eq!(queue.head, 1);
        assert_eq!(queue.len, 2);
    }

    #[test]
    fn test_head_wraps_after_last_index() {
        let mut queue = CircularBuffer::new(3);

        for i in 0..3 {
            queue.push(i).unwrap();
        }

        for _ in 0..3 {
            queue.pop();
        }

        assert_eq!(queue.head, 0);
        assert!(queue.is_empty());
    }

    #[test]
    fn test_len_and_capacity_invariants() {
        let mut queue = CircularBuffer::new(3);

        for i in 0..100 {
            queue.push(i).unwrap();

            assert!(queue.len <= queue.get_capacity());
        }

        for _ in 0..100 {
            queue.pop();

            assert!(queue.len <= queue.get_capacity());
        }
    }

    #[test]
    fn test_iter_wrap_around() {
        let mut queue = CircularBuffer::new(5);

        for i in 0..=4 {
            queue.push(i).unwrap();
        }
        assert_eq!(
            queue.iter().copied().collect::<Vec<i32>>(),
            vec![0, 1, 2, 3, 4]
        );
        assert_eq!(queue.pop(), Some(0));

        queue.push(5).unwrap();

        assert_eq!(
            queue.iter().copied().collect::<Vec<i32>>(),
            vec![1, 2, 3, 4, 5]
        );
    }

    #[test]
    fn test_into_iter_basic() {
        let mut queue = CircularBuffer::new(5);

        for i in 1..=5 {
            queue.push(i).unwrap();
        }

        let values: Vec<i32> = (&queue).into_iter().copied().collect();

        assert_eq!(values, vec![1, 2, 3, 4, 5]);
    }

    #[test]
    fn test_into_iter_empty() {
        let queue: CircularBuffer<i32> = CircularBuffer::new(5);

        let mut iter = (&queue).into_iter();

        assert_eq!(iter.next(), None);
        assert_eq!(iter.next(), None);
    }

    #[test]
    fn test_iterator_next_progression() {
        let mut queue = CircularBuffer::new(5);

        for i in 10..=14 {
            queue.push(i).unwrap();
        }

        let mut iter = (&queue).into_iter();

        assert_eq!(iter.next(), Some(&10));
        assert_eq!(iter.next(), Some(&11));
        assert_eq!(iter.next(), Some(&12));
        assert_eq!(iter.next(), Some(&13));
        assert_eq!(iter.next(), Some(&14));
        assert_eq!(iter.next(), None);
    }

    #[test]
    fn test_into_iter_wraparound() {
        let mut queue = CircularBuffer::new(5);

        for i in 1..=5 {
            queue.push(i).unwrap();
        }

        queue.pop();
        queue.pop();

        queue.push(6).unwrap();
        queue.push(7).unwrap();

        let values: Vec<i32> = (&queue).into_iter().copied().collect();

        assert_eq!(values, vec![3, 4, 5, 6, 7]);
    }

    #[test]
    fn test_iterator_multiple_next_after_wraparound() {
        let mut queue = CircularBuffer::new(5);

        for i in 1..=5 {
            queue.push(i).unwrap();
        }

        queue.pop();
        queue.pop();

        queue.push(6).unwrap();
        queue.push(7).unwrap();

        let mut iter = (&queue).into_iter();

        assert_eq!(iter.next(), Some(&3));
        assert_eq!(iter.next(), Some(&4));
        assert_eq!(iter.next(), Some(&5));
        assert_eq!(iter.next(), Some(&6));
        assert_eq!(iter.next(), Some(&7));
        assert_eq!(iter.next(), None);
    }

    #[test]
    fn test_iterator_does_not_modify_buffer() {
        let mut queue = CircularBuffer::new(5);

        for i in 1..=3 {
            queue.push(i).unwrap();
        }

        let _values: Vec<i32> = (&queue).into_iter().copied().collect();

        assert_eq!(queue.len, 3);
        assert_eq!(queue.pop(), Some(1));
        assert_eq!(queue.pop(), Some(2));
        assert_eq!(queue.pop(), Some(3));
    }

    #[test]
    fn test_iterator_non_clone_type() {
        #[derive(Debug)]
        struct User {
            id: u32,
        }

        let mut queue = CircularBuffer::new(3);

        queue.push(User { id: 10 }).unwrap();
        queue.push(User { id: 20 }).unwrap();

        let ids: Vec<u32> = (&queue).into_iter().map(|user| user.id).collect();

        assert_eq!(ids, vec![10, 20]);
    }

    #[test]
    fn test_for_loop_ring_buffer() {
        let mut c = CircularBuffer::new(7);
        for i in 0..5 {
            c.push(i).unwrap();
        }

        let mut i = 0;
        for c_value in &c {
            assert_eq!(c_value, &i);
            i += 1;
        }

        assert_eq!(i, 5);
    }

    proptest! {
        #[test]
        fn circular_buffer_matches_vecdeque(
            capacity in 0usize..20,
            operations in prop::collection::vec(
                (0u8..3, 0i32..1000, 0i32..1000),
                0..500
            )
        ){
            let mut actual = CircularBuffer::new(capacity);
            let mut expected = VecDeque::new();

            for (operation, value, reserve) in operations{
                match operation {
                    0 => {
                        let _ = actual.push(value);
                        expected.push_back(value);
                    }
                    1 => {
                        let actual_value = actual.pop();
                        let expected_value = expected.pop_front();

                        prop_assert_eq!(actual_value, expected_value);
                    }
                    2 => {
                        let old_len = actual.len;
                        let result =  actual.reserve(reserve as usize);
                        if reserve < old_len as i32 {
                            prop_assert!(result.is_err())
                        } else {
                            prop_assert!(result.is_ok());
                        }
                    }

                    _ => unreachable!()
                }

                prop_assert_eq!(
                    (0..actual.len)
                        .map(|i| {
                            let index = (actual.head + i) % actual.get_capacity();
                            actual.buffer[index].as_ref().copied()
                        }).collect::<Vec<_>>(),
                    expected.iter().copied().map(Some).collect::<Vec<_>>()
                );
                prop_assert_eq!(
                    actual.buffer.iter().filter(|slot| slot.is_some()).count(),
                    actual.len
                );
                prop_assert_eq!(actual.len, expected.len());
                prop_assert!(actual.len <= actual.get_capacity());
            }
        }
    }
}
