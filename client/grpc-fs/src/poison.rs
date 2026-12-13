//! The crate's one policy for poisoned locks.
use std::sync::{LockResult, PoisonError};

/// Takes the guard out of a `Mutex::lock`, `Condvar::wait*` or `Mutex::into_inner` result even when
/// the lock is poisoned: a poisoned lock is recovered instead of cascading the panic of the thread
/// that died holding it to every later caller (that thread has already reported its own panic).
pub(crate) trait Unpoison<T> {
    fn unpoison(self) -> T;
}

impl<T> Unpoison<T> for LockResult<T> {
    fn unpoison(self) -> T {
        self.unwrap_or_else(PoisonError::into_inner)
    }
}
