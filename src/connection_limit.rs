//! The most connections a socket holds from the peers it accepts on its bound endpoints.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Counts the connections a socket holds from the peers it accepted, up to a maximum. Every
/// bound endpoint of the socket shares one count.
#[derive(Debug)]
pub(crate) struct ConnectionLimit {
    max: usize,
    held: AtomicUsize,
}

impl ConnectionLimit {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            max,
            held: AtomicUsize::new(0),
        }
    }

    pub(crate) fn max(&self) -> usize {
        self.max
    }

    /// Takes a slot for a connection just accepted, or returns `None` when the socket already
    /// holds its maximum.
    pub(crate) fn try_acquire(self: &Arc<Self>) -> Option<ConnectionSlot> {
        let mut held = self.held.load(Ordering::Relaxed);
        loop {
            if held >= self.max {
                return None;
            }
            // `held` is below `max`, so adding one cannot overflow.
            match self.held.compare_exchange_weak(
                held,
                held + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Some(ConnectionSlot {
                        limit: Arc::clone(self),
                    })
                }
                Err(current) => held = current,
            }
        }
    }
}

/// An accepted connection's place in its socket's [`ConnectionLimit`]. Dropping it gives the
/// place back, so it lives exactly as long as the connection's stream.
#[derive(Debug)]
pub(crate) struct ConnectionSlot {
    limit: Arc<ConnectionLimit>,
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        self.limit.held.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_limit_hands_out_at_most_its_maximum_of_slots() {
        let limit = Arc::new(ConnectionLimit::new(2));
        let first = limit.try_acquire();
        let second = limit.try_acquire();
        assert!(first.is_some());
        assert!(second.is_some());
        assert!(limit.try_acquire().is_none());
    }

    #[test]
    fn a_dropped_slot_frees_its_place() {
        let limit = Arc::new(ConnectionLimit::new(1));
        let slot = limit.try_acquire();
        assert!(limit.try_acquire().is_none());
        drop(slot);
        assert!(limit.try_acquire().is_some());
    }

    #[test]
    fn a_limit_of_zero_refuses_every_connection() {
        let limit = Arc::new(ConnectionLimit::new(0));
        assert!(limit.try_acquire().is_none());
    }
}
