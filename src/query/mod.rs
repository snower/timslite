//! Query module

pub mod hot_block;
pub(crate) mod index_iter;
pub mod iter;
pub mod length_iter;

/// Deterministic projection instrumentation used by index-filter query tests.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static PROJECTION_ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

    pub(crate) fn reset_projection_attempts() {
        PROJECTION_ATTEMPTS.store(0, Ordering::SeqCst);
    }

    pub(crate) fn projection_attempts() -> usize {
        PROJECTION_ATTEMPTS.load(Ordering::SeqCst)
    }

    pub(crate) fn record_projection_attempt() {
        PROJECTION_ATTEMPTS.fetch_add(1, Ordering::SeqCst);
    }
}
