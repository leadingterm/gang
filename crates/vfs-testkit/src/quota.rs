use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Deterministic backing-volume accounting shared by clones.
#[derive(Clone, Debug)]
pub struct QuotaLedger {
    limit: u64,
    used: Arc<AtomicU64>,
}

impl QuotaLedger {
    /// Starts an empty ledger with a fixed capacity.
    #[must_use]
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            used: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Charges bytes without oversubscription, or returns `None` when there is no space.
    #[must_use]
    pub fn reserve(&self, bytes: u64) -> Option<Charge> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current
                    .checked_add(bytes)
                    .filter(|total| *total <= self.limit)
            })
            .ok()?;
        Some(Charge {
            used: Arc::clone(&self.used),
            bytes,
        })
    }

    /// Returns the total live charges.
    #[must_use]
    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }
}

/// Counts against a [`QuotaLedger`] until it is dropped.
#[derive(Debug)]
pub struct Charge {
    used: Arc<AtomicU64>,
    bytes: u64,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::QuotaLedger;

    #[test]
    fn releases_a_charge_created_by_another_owner() {
        let quota = QuotaLedger::new(12);
        let attempt = quota.clone();
        let charge = attempt.reserve(12).unwrap();
        drop(attempt);
        assert!(quota.reserve(1).is_none());
        assert_eq!(quota.used(), 12);
        drop(charge);
        assert_eq!(quota.used(), 0);
        assert!(quota.reserve(12).is_some());
    }
}
