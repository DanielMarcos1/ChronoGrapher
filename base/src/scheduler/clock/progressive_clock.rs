use crate::scheduler::clock::SchedulerClock;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;

pub struct ProgressiveClock(Arc<Notify>, tokio::task::JoinHandle<()>);

impl Default for ProgressiveClock {
    fn default() -> Self {
        let notify = Arc::new(Notify::new());
        let notify_clone = notify.clone();

        let ticker = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(1));

            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

            loop {
                interval.tick().await;
                notify_clone.notify_waiters();
            }
        });

        Self(notify, ticker)
    }
}

impl Drop for ProgressiveClock {
    fn drop(&mut self) {
        self.1.abort();
    }
}

impl SchedulerClock for ProgressiveClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }

    fn idle_to(&self, to: SystemTime) -> impl Future<Output = ()> + Send {
        let now = SystemTime::now();
        let duration = to.duration_since(now).unwrap_or(Duration::ZERO);

        tokio::time::sleep(duration)
    }

    fn tick(&self) -> impl Future<Output = ()> + Send {
        self.0.notified()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dropping_clock_stops_its_ticker() {
        let clock = ProgressiveClock::default();
        let notify = Arc::downgrade(&clock.0);
        tokio::task::yield_now().await;
        drop(clock);
        tokio::time::timeout(Duration::from_secs(5), async {
            while notify.strong_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the ticker must release its notification state");
    }
}
