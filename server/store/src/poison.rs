//! Locking that survives poisoning. A std `Mutex` is poisoned when a thread panics while holding it; the data it guards here (caches, bookkeeping sets,
//! snapshots) stays usable, so a poisoned lock is recovered (`PoisonError::into_inner`) instead of cascading the panic to every later caller.
use std::sync::{Mutex, MutexGuard, PoisonError};

/// [`Mutex::lock`] that takes over a poisoned mutex instead of panicking in turn.
pub(crate) trait MutexExt<T: ?Sized> {
    fn lock_unpoisoned(&self) -> MutexGuard<'_, T>;
}
impl<T: ?Sized> MutexExt<T> for Mutex<T> {
    fn lock_unpoisoned(&self) -> MutexGuard<'_, T> {
        self.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
