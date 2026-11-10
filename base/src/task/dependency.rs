use crate::task::{Task, TaskFrame};
use parking_lot::Mutex;
use std::num::NonZeroU16;
use std::ops::{BitAnd, BitOr, BitXor, Not};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Weak};

type ExternalFn = Box<dyn Fn() -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync>;

enum DependencyInner {
    RunCountdown(Arc<AtomicU16>),
    External(ExternalFn),
    LogicalAnd(Box<DependencyInner>, Box<DependencyInner>),
    LogicalOr(Box<DependencyInner>, Box<DependencyInner>),
    LogicalXor(Box<DependencyInner>, Box<DependencyInner>),
    LogicalNot(Box<DependencyInner>),
}

impl DependencyInner {
    fn is_resolved(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        match self {
            DependencyInner::RunCountdown(countdown) => {
                Box::pin(std::future::ready(countdown.load(Ordering::Relaxed) == 0))
            }
            DependencyInner::External(func) => func(),
            DependencyInner::LogicalAnd(dep1, dep2) => {
                Box::pin(async move { dep1.is_resolved().await && dep2.is_resolved().await })
            }
            DependencyInner::LogicalOr(dep1, dep2) => {
                Box::pin(async move { dep1.is_resolved().await || dep2.is_resolved().await })
            }
            DependencyInner::LogicalXor(left, right) => {
                Box::pin(async move { left.is_resolved().await ^ right.is_resolved().await })
            }
            DependencyInner::LogicalNot(dep1) => Box::pin(async move { !dep1.is_resolved().await }),
        }
    }
}

pub struct FrameDependency {
    inner: DependencyInner,
    disabled: AtomicBool,
}

type RunSubscription = (Weak<AtomicU16>, Option<bool>);

#[derive(Default)]
pub(super) struct DependencyTaskMonitor(Mutex<Vec<RunSubscription>>);

impl DependencyTaskMonitor {
    pub(super) fn complete_run(&self, succeeded: bool) {
        self.0.lock().retain(|(countdown, kind)| {
            let Some(countdown) = countdown.upgrade() else {
                return false;
            };
            if kind.is_none_or(|success| success == succeeded) {
                // The list lock serializes updates. Resolved dependencies are removed below.
                countdown.fetch_sub(1, Ordering::Relaxed);
            }
            countdown.load(Ordering::Relaxed) != 0
        });
    }

    fn subscribe(&self, countdown: &Arc<AtomicU16>, matches_outcome: Option<bool>) {
        let mut subscriptions = self.0.lock();
        if subscriptions.len() == subscriptions.capacity() {
            subscriptions.retain(|(countdown, _)| countdown.strong_count() != 0);
        }
        subscriptions.push((Arc::downgrade(countdown), matches_outcome));
    }
}

impl FrameDependency {
    // Used by synchronous workflow macro constructors.
    #[doc(hidden)]
    pub fn count_runs(
        task: &Task<impl TaskFrame>,
        value: NonZeroU16,
        matches_outcome: Option<bool>,
    ) -> Self {
        let countdown = Arc::new(AtomicU16::new(value.get()));
        task.dependencies.subscribe(&countdown, matches_outcome);
        Self {
            inner: DependencyInner::RunCountdown(countdown),
            disabled: AtomicBool::new(false),
        }
    }

    pub async fn runs(task: &Task<impl TaskFrame>, value: NonZeroU16) -> FrameDependency {
        Self::count_runs(task, value, None)
    }

    pub async fn successful_runs(
        task: &Task<impl TaskFrame>,
        value: NonZeroU16,
    ) -> FrameDependency {
        Self::count_runs(task, value, Some(true))
    }

    pub async fn failed_runs(task: &Task<impl TaskFrame>, value: NonZeroU16) -> FrameDependency {
        Self::count_runs(task, value, Some(false))
    }

    pub fn external<F: Future<Output = bool> + Send>(
        value: impl Fn() -> F + Send + Sync + 'static,
    ) -> FrameDependency {
        let value = Arc::new(value);

        FrameDependency {
            inner: DependencyInner::External(Box::new(move || {
                let value = Arc::clone(&value);

                Box::pin(async move { value().await })
            })),

            disabled: AtomicBool::new(false),
        }
    }

    pub fn disable(&self) {
        self.disabled.store(true, Ordering::Relaxed);
    }

    pub fn enable(&self) {
        self.disabled.store(false, Ordering::Relaxed);
    }

    pub fn is_disabled(&self) -> bool {
        self.disabled.load(Ordering::Relaxed)
    }

    pub async fn is_resolved(&self) -> bool {
        if self.is_disabled() {
            return false;
        }

        self.inner.is_resolved().await
    }
}

impl BitAnd for FrameDependency {
    type Output = FrameDependency;

    fn bitand(self, rhs: Self) -> Self::Output {
        FrameDependency {
            inner: DependencyInner::LogicalAnd(Box::new(self.inner), Box::new(rhs.inner)),
            disabled: AtomicBool::new(false),
        }
    }
}

impl BitOr for FrameDependency {
    type Output = FrameDependency;

    fn bitor(self, rhs: Self) -> Self::Output {
        FrameDependency {
            inner: DependencyInner::LogicalOr(Box::new(self.inner), Box::new(rhs.inner)),
            disabled: AtomicBool::new(false),
        }
    }
}

impl BitXor for FrameDependency {
    type Output = FrameDependency;

    fn bitxor(self, rhs: Self) -> Self::Output {
        FrameDependency {
            inner: DependencyInner::LogicalXor(Box::new(self.inner), Box::new(rhs.inner)),
            disabled: AtomicBool::new(false),
        }
    }
}

impl Not for FrameDependency {
    type Output = FrameDependency;

    fn not(self) -> Self::Output {
        FrameDependency {
            inner: DependencyInner::LogicalNot(Box::new(self.inner)),
            disabled: AtomicBool::new(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::DependencyTaskMonitor;
    use std::sync::{Arc, atomic::AtomicU16};

    #[test]
    fn expired_subscriptions_are_reused_even_if_the_task_never_runs() {
        let monitor = DependencyTaskMonitor::default();
        let live = Arc::new(AtomicU16::new(1));
        monitor.subscribe(&live, None);
        for _ in 0..100 {
            monitor.subscribe(&Arc::new(AtomicU16::new(1)), None);
        }
        assert!(monitor.0.lock().len() < 100);
        monitor.complete_run(true);
        assert!(monitor.0.lock().is_empty());
    }
}
