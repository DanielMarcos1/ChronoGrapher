use chronographer::scheduler::clock::{AdvanceableSchedulerClock, SchedulerClock, VirtualClock};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, UNIX_EPOCH};
use tokio::try_join;

// A small value to avoid floating precision errors
const EPSILON: Duration = Duration::from_millis(1);

#[test]
fn concurrent_relative_advances_accumulate() {
    let clock = VirtualClock::from_epoch();
    let barrier = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                barrier.wait();
                for _ in 0..1_000 {
                    clock.advance(Duration::from_millis(1));
                }
            });
        }
    });
    assert_eq!(clock.now(), UNIX_EPOCH + Duration::from_secs(8));
}

#[test]
fn virtual_clock_clamps_unrepresentable_time_without_wrapping() {
    let before_epoch = UNIX_EPOCH - Duration::from_secs(1);
    let clock = VirtualClock::new(before_epoch);
    assert_eq!(clock.now(), UNIX_EPOCH);
    clock.advance(Duration::MAX);
    let last = clock.now();
    assert!(last > UNIX_EPOCH);
    assert_eq!(last, VirtualClock::from_value(u64::MAX).now());
    clock.advance(Duration::from_millis(1));
    clock.advance_to(before_epoch);
    assert_eq!(clock.now(), last);
}

#[test]
fn one_advance_does_not_release_two_waiting_consumers() {
    let clock = VirtualClock::from_epoch();
    let mut first = std::pin::pin!(clock.tick());
    let mut second = std::pin::pin!(clock.tick());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(std::future::Future::poll(first.as_mut(), &mut cx).is_pending());
    assert!(std::future::Future::poll(second.as_mut(), &mut cx).is_pending());

    clock.advance(Duration::from_millis(1));
    assert!(std::future::Future::poll(first.as_mut(), &mut cx).is_ready());
    assert!(std::future::Future::poll(second.as_mut(), &mut cx).is_pending());
    clock.advance(Duration::from_millis(1));
    assert!(std::future::Future::poll(second.as_mut(), &mut cx).is_ready());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_tick_consumers_share_each_elapsed_millisecond_once() {
    let clock = Arc::new(VirtualClock::from_value(100));
    let mut consumers = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let clock = clock.clone();
        consumers.spawn(async move { clock.tick().await });
    }

    clock.advance(Duration::from_millis(4));
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(result) = consumers.join_next().await {
            result.unwrap();
        }
    })
    .await
    .expect("four milliseconds must release four consumers");

    let mut next = std::pin::pin!(clock.tick());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(std::future::Future::poll(next.as_mut(), &mut cx).is_pending());
    clock.advance(Duration::from_millis(1));
    assert!(std::future::Future::poll(next.as_mut(), &mut cx).is_ready());
}

macro_rules! assert_approx {
    ($left:expr, $right:expr) => {{
        let left_val = $left;
        let right_val = $right;
        let epsilon_val = EPSILON;
        let diff = if left_val > right_val {
            left_val.duration_since(right_val).unwrap()
        } else {
            right_val.duration_since(left_val).unwrap()
        };
        assert!(
            diff <= epsilon_val,
            "assertion failed: `(left ≈ right)` \
             (left: `{:?}`, right: `{:?}`, difference: `{:?}`, epsilon: `{:?}`)",
            left_val,
            right_val,
            diff,
            epsilon_val
        );
    }};
}

#[tokio::test]
async fn test_initial_epoch() {
    let clock = VirtualClock::from_epoch();
    assert_approx!(clock.now(), UNIX_EPOCH);
}

#[tokio::test]
async fn test_custom_time() {
    let time0 = UNIX_EPOCH + Duration::from_secs(45);
    let clock = VirtualClock::new(time0);
    assert_approx!(clock.now(), time0);
}

#[tokio::test]
async fn test_advance() {
    let clock = VirtualClock::from_epoch();
    clock.advance(Duration::from_secs(1));
    assert_eq!(clock.now(), UNIX_EPOCH + Duration::from_secs(1));
    clock.advance(Duration::from_secs(100));
    assert_eq!(clock.now(), UNIX_EPOCH + Duration::from_secs(101));
}

#[tokio::test]
async fn test_advance_to() {
    let clock = VirtualClock::from_epoch();
    let target = UNIX_EPOCH + Duration::from_secs(19);
    clock.advance_to(target);
    assert_approx!(clock.now(), target);

    let target = UNIX_EPOCH + Duration::from_secs(235);
    clock.advance_to(target);
    assert_approx!(clock.now(), target);
}

#[tokio::test]
async fn test_idle_to_same_time() {
    let clock = VirtualClock::from_epoch();
    clock.advance(Duration::from_secs(5));

    let target = UNIX_EPOCH + Duration::from_secs(5);
    clock.idle_to(target).await;

    let now = clock.now();
    assert_approx!(now, target);
}

#[tokio::test]
async fn test_single_idle_to_past_time() {
    let clock = VirtualClock::from_epoch();
    clock.advance(Duration::from_secs(1));

    clock.idle_to(UNIX_EPOCH).await;
    let now = clock.now();
    assert_approx!(now, UNIX_EPOCH + Duration::from_secs(1));
}

#[tokio::test]
async fn test_single_idle_to_future_time() {
    let clock = Arc::new(VirtualClock::from_epoch());
    clock.advance(Duration::from_secs(1));
    let clock_clone = clock.clone();

    let task1 = tokio::spawn(async move {
        clock_clone
            .idle_to(UNIX_EPOCH + Duration::from_secs(1))
            .await;
        let now = clock_clone.now();
        assert_approx!(now, UNIX_EPOCH + Duration::from_secs(1));
    });

    let task2 = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        clock.advance(Duration::from_secs(1));
    });

    try_join!(task1, task2).unwrap();
}

#[tokio::test]
async fn test_single_cancelled_idle_to() {
    let clock = Arc::new(VirtualClock::from_epoch());
    let clock_clone = clock.clone();

    let task_idled = Arc::new(AtomicBool::new(false));
    let task_idled_clone = task_idled.clone();
    let task = tokio::spawn(async move {
        clock_clone
            .idle_to(UNIX_EPOCH + Duration::from_secs(1))
            .await;
        task_idled_clone.store(true, Ordering::Release);
    });

    task.abort();
    assert!(
        !task_idled.load(Ordering::Acquire),
        "Task shouldn't have stopped idling due to cancellation"
    );

    clock.advance(Duration::from_secs(1));
    assert!(
        !task_idled.load(Ordering::Acquire),
        "Task shouldn't have stopped idling due to cancellation"
    );
}

#[tokio::test]
async fn test_multi_idle_to_mixed_time() {
    let clock = VirtualClock::from_epoch();
    clock.advance(Duration::from_secs(1));

    let past = clock.idle_to(UNIX_EPOCH);
    let current = clock.idle_to(UNIX_EPOCH + Duration::from_secs(1));
    let future = clock.idle_to(UNIX_EPOCH + Duration::from_secs(2));
    let (mut past, mut current, mut future) = (
        std::pin::pin!(past),
        std::pin::pin!(current),
        std::pin::pin!(future),
    );
    struct WakeFlag(AtomicBool);
    impl std::task::Wake for WakeFlag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let flag = Arc::new(WakeFlag(AtomicBool::new(false)));
    let waker = std::task::Waker::from(flag.clone());
    let mut ctx = std::task::Context::from_waker(&waker);
    use std::future::Future;

    assert!(past.as_mut().poll(&mut ctx).is_ready());
    assert!(current.as_mut().poll(&mut ctx).is_ready());
    assert!(future.as_mut().poll(&mut ctx).is_pending());

    clock.advance(Duration::from_secs(1));
    assert!(flag.0.load(Ordering::Relaxed));
    assert!(future.as_mut().poll(&mut ctx).is_ready());
}

#[tokio::test]
async fn test_backwards_advancement() {
    let clock = Arc::new(VirtualClock::from_epoch());
    clock.advance(Duration::from_secs(1));
    clock.advance_to(UNIX_EPOCH);

    assert_eq!(
        clock.now(),
        UNIX_EPOCH + Duration::from_secs(1),
        "VirtualClock should NEVER move backward"
    );
}

#[tokio::test]
async fn test_zero_duration_advancement() {
    let clock = Arc::new(VirtualClock::from_epoch());
    let now = clock.now();
    clock.advance(Duration::from_secs(0));

    assert_eq!(
        clock.now(),
        now,
        "Zero-based duration advancements should result in the same time"
    );
}

#[tokio::test]
async fn test_multi_advancement() {
    let clock = Arc::new(VirtualClock::from_epoch());
    let target = clock.now() + Duration::from_secs(2);

    let clock_clone = clock.clone();
    let task1 = tokio::spawn(async move {
        clock_clone.advance(Duration::from_secs(1));
    });

    let clock_clone = clock.clone();
    let task2 = tokio::spawn(async move {
        clock_clone.advance(Duration::from_secs(1));
    });

    try_join!(task1, task2).unwrap();
    assert_eq!(
        clock.now(),
        target,
        "Advancements should have summed up together"
    );
}
