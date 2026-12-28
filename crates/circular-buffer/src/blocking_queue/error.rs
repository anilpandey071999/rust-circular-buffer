use std::sync::PoisonError;

#[derive(Debug, PartialEq, Eq)]
pub enum QueueError {
    Disconnected,
    LockPoisoned,
}

impl std::fmt::Display for QueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disconnected => {
                write!(f, "Queue is closed and drained")
            }
            Self::LockPoisoned => {
                write!(f, "Queue mutex was poisoned")
            }
        }
    }
}

impl std::error::Error for QueueError {}

impl<T> From<PoisonError<T>> for QueueError {
    fn from(_: PoisonError<T>) -> Self {
        Self::LockPoisoned
    }
}

// Preserves the original item when sending fails.
#[derive(Debug, PartialEq, Eq)]
pub enum SendError<T> {
    Shutdown(T),
    LockPoisoned(T),
    BufferPushFailed(T),
}

impl<T> std::fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Shutdown(_) => write!(f, "Queue has been shut down"),
            Self::LockPoisoned(_) => write!(f, "Queue mutex was poisoned"),
            Self::BufferPushFailed(_) => write!(f, "Failed to insert item"),
        }
    }
}

impl<T: std::fmt::Debug> std::error::Error for SendError<T> {}
