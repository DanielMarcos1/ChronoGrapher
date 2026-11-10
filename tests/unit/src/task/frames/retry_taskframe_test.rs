use chronographer::task::{
    ConstantBackoffStrategy, ExponentialBackoffStrategy, JitterBackoffStrategy,
    LinearBackoffStrategy, RetriableTaskFrame, RetryBackoffStrategy, Task, TaskFrame,
    TaskFrameContext, TaskScheduleImmediate,
};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

macro_rules! retry_frame_builder {
    ($frame:expr, retries = $retries:expr, when = $when:expr) => {
        RetriableTaskFrame::builder()
            .frame($frame)
            .retries(NonZeroU32::new($retries).unwrap())
            .constant(Duration::ZERO)
            .filter($when)
            .build()
    };
    ($frame:expr, retries = $retries:expr) => {
        RetriableTaskFrame::builder()
            .frame($frame)
            .retries(NonZeroU32::new($retries).unwrap())
            .constant(Duration::ZERO)
            .build()
    };
}

struct FailNTimesFrame {
    counter: Arc<AtomicUsize>,
    fail_times: usize,
}

impl TaskFrame for FailNTimesFrame {
    type Error = String;
    type Args = ();
    type Workflow = Self;

    async fn execute(
        &self,
        _ctx: &TaskFrameContext,
        _args: &Self::Args,
    ) -> Result<(), Self::Error> {
        let attempt = self.counter.fetch_add(1, Ordering::SeqCst);
        if attempt < self.fail_times {
            return Err("frame failed".to_string());
        }
        Ok(())
    }
}

macro_rules! backoff_spawn {
    ($frame:expr) => {
        tokio::spawn(async move {
            Task::new($frame, TaskScheduleImmediate)
                .into_erased()
                .run()
                .await
        })
    };
}

fn inspect_filter(err: &String) -> bool {
    err == "retry"
}

const NS: Duration = Duration::from_nanos(1);

#[tokio::test]
async fn retry_succeeds_eventually() {
    let counter = Arc::new(AtomicUsize::new(0));
    let fail_times = 2;

    let frame = retry_frame_builder!(
        FailNTimesFrame {
            counter: counter.clone(),
            fail_times
        },
        retries = 3
    );

    let result = Task::new(frame, TaskScheduleImmediate)
        .into_erased()
        .run()
        .await;

    assert!(result.is_ok(), "should succeed after retries");
    assert_eq!(
        counter.load(Ordering::SeqCst),
        fail_times + 1,
        "should attempt exactly fail_times + 1 times"
    );
}

#[tokio::test]
async fn retry_exhausted_returns_err() {
    let counter = Arc::new(AtomicUsize::new(0));
    let retries = 3u32;

    let frame = retry_frame_builder!(
        FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX
        },
        retries = retries
    );

    let result = Task::new(frame, TaskScheduleImmediate)
        .into_erased()
        .run()
        .await;

    assert!(result.is_err(), "should fail after retries exhausted");
    assert_eq!(
        counter.load(Ordering::SeqCst),
        retries as usize + 1,
        "should attempt retries + 1 times total"
    );
}

#[tokio::test]
async fn retry_skipped_on_success() {
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = retry_frame_builder!(
        FailNTimesFrame {
            counter: counter.clone(),
            fail_times: 0
        },
        retries = 3
    );

    let result = Task::new(frame, TaskScheduleImmediate)
        .into_erased()
        .run()
        .await;

    assert!(result.is_ok(), "should succeed on first attempt");
    assert_eq!(
        counter.load(Ordering::SeqCst),
        1,
        "should only attempt once"
    );
}

#[tokio::test]
async fn retry_when_filter_stops_retry() {
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = retry_frame_builder!(
        FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX
        },
        retries = 3,
        when = false
    );

    let result = Task::new(frame, TaskScheduleImmediate)
        .into_erased()
        .run()
        .await;

    assert!(
        result.is_err(),
        "when=false stops retry and propagates the error"
    );
    assert_eq!(
        counter.load(Ordering::SeqCst),
        1,
        "should only attempt once before filter stops retry"
    );
}

#[tokio::test]
async fn retry_when_filter_always_true_exhausts_retries() {
    let counter = Arc::new(AtomicUsize::new(0));
    let retries = 3u32;

    let frame = retry_frame_builder!(
        FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX
        },
        retries = retries,
        when = true
    );

    let result = Task::new(frame, TaskScheduleImmediate)
        .into_erased()
        .run()
        .await;

    assert!(result.is_err(), "when=true should not suppress retries");
    assert_eq!(
        counter.load(Ordering::SeqCst),
        retries as usize + 1,
        "should attempt retries + 1 times"
    );
}

struct SelectiveErrorFrame {
    counter: Arc<AtomicUsize>,
    stop_at: usize,
}

impl TaskFrame for SelectiveErrorFrame {
    type Error = String;
    type Args = ();
    type Workflow = Self;

    async fn execute(
        &self,
        _ctx: &TaskFrameContext,
        _args: &Self::Args,
    ) -> Result<(), Self::Error> {
        let attempt = self.counter.fetch_add(1, Ordering::SeqCst);
        if attempt == self.stop_at {
            Err("stop".to_string())
        } else {
            Err("retry".to_string())
        }
    }
}

#[tokio::test]
async fn retry_when_filter_inspects_error_value_stops_on_match() {
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = retry_frame_builder!(
        SelectiveErrorFrame {
            counter: counter.clone(),
            stop_at: 1
        },
        retries = 5,
        when = inspect_filter as for<'a> fn(&'a _) -> bool
    );

    let result = Task::new(frame, TaskScheduleImmediate)
        .into_erased()
        .run()
        .await;

    assert_eq!(result, Err("stop".to_string()));
    assert_eq!(
        counter.load(Ordering::SeqCst),
        2,
        "should stop after hitting the non-retriable error"
    );
}

#[tokio::test]
async fn retry_when_filter_retries_past_matching_errors() {
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = retry_frame_builder!(
        SelectiveErrorFrame {
            counter: counter.clone(),
            stop_at: 3
        },
        retries = 5,
        when = inspect_filter as for<'a> fn(&'a _) -> bool
    );

    let result = Task::new(frame, TaskScheduleImmediate)
        .into_erased()
        .run()
        .await;

    assert_eq!(result, Err("stop".to_string()));
    assert_eq!(counter.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn constant_backoff_delays_between_retries() {
    tokio::time::pause();
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = RetriableTaskFrame::builder()
        .frame(FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX,
        })
        .retries(NonZeroU32::new(2).unwrap())
        .backoff(ConstantBackoffStrategy::new(Duration::from_millis(100)))
        .build();

    let handle = backoff_spawn!(frame);

    tokio::time::sleep(NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_millis(100) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 2);

    tokio::time::sleep(Duration::from_millis(100) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 3);

    assert!(handle.await.unwrap().is_err());
}

#[tokio::test]
async fn exponential_backoff_delays_grow() {
    tokio::time::pause();
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = RetriableTaskFrame::builder()
        .frame(FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX,
        })
        .retries(NonZeroU32::new(3).unwrap())
        .backoff(ExponentialBackoffStrategy::new(2.0))
        .build();

    let handle = backoff_spawn!(frame);

    tokio::time::sleep(NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_secs(1) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 2);

    tokio::time::sleep(Duration::from_secs(2) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 3);

    tokio::time::sleep(Duration::from_secs(4) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 4);

    assert!(handle.await.unwrap().is_err());
}

#[tokio::test]
async fn exponential_backoff_clamped_at_max() {
    tokio::time::pause();
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = RetriableTaskFrame::builder()
        .frame(FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX,
        })
        .retries(NonZeroU32::new(3).unwrap())
        .backoff(ExponentialBackoffStrategy::new_with(
            3.0,
            Duration::from_secs(5),
        ))
        .build();

    let handle = backoff_spawn!(frame);

    tokio::time::sleep(NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_secs(1) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 2);

    tokio::time::sleep(Duration::from_secs(3) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 3);

    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(counter.load(Ordering::SeqCst), 3);

    tokio::time::sleep(Duration::from_secs(1) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 4);

    assert!(handle.await.unwrap().is_err());
}

#[tokio::test]
async fn linear_backoff_delays_grow() {
    tokio::time::pause();
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = RetriableTaskFrame::builder()
        .frame(FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX,
        })
        .retries(NonZeroU32::new(3).unwrap())
        .backoff(
            LinearBackoffStrategy::builder()
                .factor(Duration::from_secs(2))
                .start(Duration::from_secs(1))
                .build(),
        )
        .build();

    let handle = backoff_spawn!(frame);

    // First retry uses the configured start delay.
    tokio::time::sleep(NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    tokio::time::sleep(Duration::from_secs(1) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 2);

    tokio::time::sleep(Duration::from_secs(3) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 3);

    tokio::time::sleep(Duration::from_secs(5) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 4);

    assert!(handle.await.unwrap().is_err());
}

#[test]
fn linear_backoff_without_start_grows_and_saturates() {
    let strategy = LinearBackoffStrategy::builder()
        .factor(Duration::from_secs(2))
        .build();
    assert_eq!(strategy.compute(0), Duration::ZERO);
    assert_eq!(strategy.compute(3), Duration::from_secs(6));

    let strategy = LinearBackoffStrategy::builder()
        .factor(Duration::MAX)
        .start(Duration::from_secs(1))
        .build();
    assert_eq!(strategy.compute(u32::MAX), Duration::MAX);
}

#[test]
fn exponential_backoff_handles_invalid_factors_and_preserves_exact_cap() {
    for factor in [-2.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_eq!(
            ExponentialBackoffStrategy::new(factor).compute(3),
            Duration::from_secs(1)
        );
    }
    assert_eq!(
        ExponentialBackoffStrategy::new(f64::MAX).compute(2),
        Duration::MAX
    );
    let cap = Duration::new(1 << 55, 1);
    assert_eq!(
        ExponentialBackoffStrategy::new_with(f64::MAX, cap).compute(2),
        cap
    );
}

#[test]
fn jitter_backoff_handles_invalid_factors_caps_and_overflow() {
    let base = || ConstantBackoffStrategy::new(Duration::from_secs(1));
    for factor in [-1.0, f64::NAN, f64::INFINITY] {
        let value = JitterBackoffStrategy::equal(base(), factor).compute(0);
        assert!((Duration::from_millis(500)..=Duration::from_secs(1)).contains(&value));
    }
    for cap in [-1.0, f64::NAN] {
        let value = JitterBackoffStrategy::decorrelated(base(), 1.0, cap).compute(0);
        assert!(value <= Duration::from_secs(1));
    }
    let value = JitterBackoffStrategy::decorrelated(base(), f64::MAX, 2.0).compute(0);
    assert!(value <= Duration::from_secs(2));
    assert_eq!(
        JitterBackoffStrategy::full(base(), f64::MAX).compute(0),
        Duration::MAX
    );
}

#[tokio::test(start_paused = true)]
async fn overflowed_backoff_returns_the_task_error_instead_of_waiting() {
    let counter = Arc::new(AtomicUsize::new(0));
    let frame = RetriableTaskFrame::builder()
        .frame(FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX,
        })
        .retries(NonZeroU32::new(2).unwrap())
        .backoff(ExponentialBackoffStrategy::new(f64::MAX))
        .build();
    let task = Task::new(frame, TaskScheduleImmediate).into_erased();
    let start = tokio::time::Instant::now();
    assert!(task.run().await.is_err());
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    assert_eq!(counter.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn exhausted_retry_returns_without_an_extra_backoff() {
    let frame = RetriableTaskFrame::builder()
        .frame(FailNTimesFrame {
            counter: Arc::new(AtomicUsize::new(0)),
            fail_times: usize::MAX,
        })
        .retries(NonZeroU32::MIN)
        .constant(Duration::from_secs(1))
        .build();
    let task = Task::new(frame, TaskScheduleImmediate).into_erased();
    let start = tokio::time::Instant::now();
    assert!(task.run().await.is_err());
    assert_eq!(start.elapsed(), Duration::from_secs(1));
}

#[tokio::test]
async fn linear_backoff_clamped_at_max() {
    tokio::time::pause();
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = RetriableTaskFrame::builder()
        .frame(FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX,
        })
        .retries(NonZeroU32::new(3).unwrap())
        .backoff(
            LinearBackoffStrategy::builder()
                .factor(Duration::from_secs(2))
                .start(Duration::from_secs(1))
                .clamp(Duration::from_secs(3))
                .build(),
        )
        .build();

    let handle = backoff_spawn!(frame);

    tokio::time::sleep(NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    tokio::time::sleep(Duration::from_secs(1) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 2);

    tokio::time::sleep(Duration::from_secs(3) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 3);

    tokio::time::sleep(Duration::from_secs(3) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 4);

    assert!(handle.await.unwrap().is_err());
}

#[tokio::test]
async fn jitter_full_delay_within_max() {
    tokio::time::pause();
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = RetriableTaskFrame::builder()
        .frame(FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX,
        })
        .retries(NonZeroU32::new(1).unwrap())
        .backoff(JitterBackoffStrategy::full(
            ConstantBackoffStrategy::new(Duration::from_secs(4)),
            1.0,
        ))
        .build();

    let handle = backoff_spawn!(frame);

    tokio::time::sleep(NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_secs(4) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 2);

    assert!(handle.await.unwrap().is_err());
}

#[tokio::test]
async fn jitter_equal_delay_within_range() {
    tokio::time::pause();
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = RetriableTaskFrame::builder()
        .frame(FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX,
        })
        .retries(NonZeroU32::new(1).unwrap())
        .backoff(JitterBackoffStrategy::equal(
            ConstantBackoffStrategy::new(Duration::from_secs(4)),
            1.0,
        ))
        .build();

    let handle = backoff_spawn!(frame);

    tokio::time::sleep(NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_millis(1999)).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_millis(2001) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 2);

    assert!(handle.await.unwrap().is_err());
}

#[tokio::test]
async fn jitter_decorrelated_delay_within_max() {
    tokio::time::pause();
    let counter = Arc::new(AtomicUsize::new(0));

    let frame = RetriableTaskFrame::builder()
        .frame(FailNTimesFrame {
            counter: counter.clone(),
            fail_times: usize::MAX,
        })
        .retries(NonZeroU32::new(1).unwrap())
        .backoff(JitterBackoffStrategy::decorrelated(
            ConstantBackoffStrategy::new(Duration::from_secs(2)),
            1.0,
            10.0,
        ))
        .build();

    let handle = backoff_spawn!(frame);

    tokio::time::sleep(NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_secs(6) + NS).await;
    assert_eq!(counter.load(Ordering::SeqCst), 2);

    assert!(handle.await.unwrap().is_err());
}
