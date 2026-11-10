use crate::scheduler::clock::{AdvanceableSchedulerClock, SchedulerClock};
use async_trait::async_trait;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

/// A manually advanced clock. Each elapsed millisecond supplies one tick,
/// which can be consumed by one caller even if the clock advanced before it waited.
/// Time is rounded down to milliseconds and clamped between the Unix epoch and
/// the last millisecond representable by both the platform clock and the counter.
#[derive(Default)]
pub struct VirtualClock {
    current_time: AtomicU64,
    notify: Notify,
    consumed_through: AtomicU64,
}

static LAST_MILLISECOND: LazyLock<u64> = LazyLock::new(|| {
    let (mut low, mut high) = (0, u64::MAX);
    while low < high {
        let candidate = low + (high - low).div_ceil(2);
        if UNIX_EPOCH
            .checked_add(Duration::from_millis(candidate))
            .is_some()
        {
            low = candidate;
        } else {
            high = candidate - 1;
        }
    }
    low
});

fn millis_since_epoch(time: SystemTime) -> u64 {
    let millis = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    u64::try_from(millis).unwrap_or(u64::MAX)
}

impl VirtualClock {
    pub fn new(initial_time: SystemTime) -> Self {
        VirtualClock::from_value(millis_since_epoch(initial_time))
    }

    pub fn from_value(initial_value: u64) -> Self {
        let initial_value = initial_value.min(*LAST_MILLISECOND);
        VirtualClock {
            current_time: AtomicU64::new(initial_value),
            notify: Notify::new(),
            consumed_through: AtomicU64::new(initial_value),
        }
    }

    pub fn from_current_time() -> Self {
        Self::new(SystemTime::now())
    }

    pub fn from_epoch() -> Self {
        Self::new(SystemTime::UNIX_EPOCH)
    }
}

impl SchedulerClock for VirtualClock {
    fn now(&self) -> SystemTime {
        let now = self.current_time.load(Ordering::Acquire);
        UNIX_EPOCH + Duration::from_millis(now)
    }

    async fn idle_to(&self, to: SystemTime) {
        loop {
            let notified = self.notify.notified();
            if self.now() >= to {
                return;
            }

            notified.await;
        }
    }

    async fn tick(&self) {
        loop {
            // Create the waiter before checking the time so an advance cannot be lost.
            let notified = self.notify.notified();
            let now = self.current_time.load(Ordering::Acquire);
            let mut consumed = self.consumed_through.load(Ordering::Relaxed);
            while consumed < now {
                match self.consumed_through.compare_exchange_weak(
                    consumed,
                    consumed + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => return,
                    Err(actual) => consumed = actual,
                }
            }
            notified.await;
        }
    }
}

#[async_trait]
impl AdvanceableSchedulerClock for VirtualClock {
    fn advance(&self, duration: Duration) {
        let millis = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
        let mut previous = self.current_time.load(Ordering::Relaxed);
        loop {
            let next = previous.saturating_add(millis).min(*LAST_MILLISECOND);
            if next == previous {
                return;
            }
            match self.current_time.compare_exchange_weak(
                previous,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.notify.notify_waiters();
                    return;
                }
                Err(actual) => previous = actual,
            }
        }
    }

    fn advance_to(&self, to: SystemTime) {
        let to_millis = millis_since_epoch(to).min(*LAST_MILLISECOND);

        let previous = self.current_time.fetch_max(to_millis, Ordering::AcqRel);
        if previous < to_millis {
            self.notify.notify_waiters();
        }
    }
}
