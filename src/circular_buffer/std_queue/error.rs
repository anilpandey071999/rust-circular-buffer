use std::sync::PoisonError;

#[derive(Debug, PartialEq, Eq)]
pub enum QueueError {
    Shutdown,
    Disconnected,
    LockPoisoned,
}

impl std::fmt::Display for QueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Shutdown => write!(f, "Queue has been shut down"),
            Self::Disconnected => write!(f, "Queue has no active producers"),
            Self::LockPoisoned => write!(f, "Queue mutex was poisoned"),
        }
    }
}

impl std::error::Error for QueueError {}

impl<T> From<PoisonError<T>> for QueueError {
    fn from(_: PoisonError<T>) -> Self {
        Self::LockPoisoned
    }
}
