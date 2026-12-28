use std::{cell::UnsafeCell, mem::MaybeUninit, sync::atomic::AtomicUsize};

pub struct LockFreeCircularBuffer<T> {
    capacity: usize,
    enqueue_pos: AtomicUsize,
    dequeue_pos: AtomicUsize,
    slot: Box<[Slot<T>]>,
}

struct Slot<T> {
    sequence: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
}
