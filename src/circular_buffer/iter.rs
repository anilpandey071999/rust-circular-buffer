use crate::CircularBuffer;

pub struct CircularBufferIter<'a, T> {
    buffer: &'a CircularBuffer<T>,
    position: usize,
    remaining: usize,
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
