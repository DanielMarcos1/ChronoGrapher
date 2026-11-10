use crate::scheduler::clock::SchedulerClock;
use crate::scheduler::engine::SchedulerEngine;
use crate::scheduler::{SchedulerConfig, SchedulerKey};
use crate::utils::hierarchical_timing_wheel::HierarchicalTimingWheel;
use crossbeam::queue::SegQueue;
use std::error::Error;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;

enum WheelCommand<C: SchedulerConfig> {
    Insert(SchedulerKey<C>, SystemTime, Duration),
    Clear,
}

const READY_BATCH_CAPACITY: usize = 16;
const WHEEL_MAX_DELAY: Duration = Duration::from_millis((1 << 40) - 1);
const WHEEL_TICK: Duration = Duration::from_millis(1);

pub struct DefaultSchedulerEngine<C: SchedulerConfig> {
    command_batch: Arc<SegQueue<WheelCommand<C>>>,
    ready: Mutex<mpsc::Receiver<Vec<SchedulerKey<C>>>>,
    clock: Arc<C::SchedulerClock>,
    worker: JoinHandle<()>,
}

impl<C: SchedulerConfig> Default for DefaultSchedulerEngine<C>
where
    C::SchedulerClock: Default,
{
    fn default() -> Self {
        let clock = Arc::new(C::SchedulerClock::default());

        let mut hierarchical_wheel =
            HierarchicalTimingWheel::<(SchedulerKey<C>, SystemTime)>::default();

        let command_batch = Arc::new(SegQueue::new());
        let (ready_tx, ready_rx) = mpsc::channel(READY_BATCH_CAPACITY);

        let clock_clone = clock.clone();
        let batch_clone = command_batch.clone();
        let worker = tokio::spawn(async move {
            loop {
                tokio::task::consume_budget().await;
                clock_clone.tick().await;
                while let Some(command) = batch_clone.pop() {
                    tokio::task::consume_budget().await;
                    match command {
                        WheelCommand::Insert(key, deadline, delay) => {
                            hierarchical_wheel.insert((key, deadline), delay.max(WHEEL_TICK));
                        }

                        WheelCommand::Clear => hierarchical_wheel.clear(),
                    }
                }
                let mut ready = Vec::new();
                let now = clock_clone.now();
                for (key, deadline) in hierarchical_wheel.tick() {
                    if let Ok(remaining) = deadline.duration_since(now)
                        && !remaining.is_zero()
                    {
                        // The wheel can be catching up after a jump or a full ready queue.
                        hierarchical_wheel.insert(
                            (key, deadline),
                            remaining.clamp(WHEEL_TICK, WHEEL_MAX_DELAY),
                        );
                    } else {
                        ready.push(key);
                    }
                }
                if !ready.is_empty() && ready_tx.send(ready).await.is_err() {
                    return;
                }
            }
        });

        Self {
            clock,
            command_batch,
            ready: Mutex::new(ready_rx),
            worker,
        }
    }
}

impl<C: SchedulerConfig> Drop for DefaultSchedulerEngine<C> {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl<C: SchedulerConfig> SchedulerEngine<C> for DefaultSchedulerEngine<C> {
    /// Waits for the next nonempty batch of ready tasks.
    async fn retrieve(&self) -> Vec<SchedulerKey<C>> {
        let mut ready = self.ready.lock().await;
        if let Some(batch) = ready.recv().await {
            return batch;
        }
        // The public engine API has no error result. Surface unexpected worker
        // termination instead of spinning or waiting forever on a closed queue.
        panic!("scheduler engine worker stopped");
    }

    fn clock(&self) -> &C::SchedulerClock {
        self.clock.as_ref()
    }

    fn schedule(
        &self,
        id: &SchedulerKey<C>,
        time: SystemTime,
    ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send {
        let now = self.clock.now();
        let delay = time.duration_since(now).unwrap_or(Duration::ZERO);
        let result = if delay > WHEEL_MAX_DELAY {
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "deadline exceeds timing wheel range",
            )
            .into())
        } else {
            self.command_batch
                .push(WheelCommand::Insert(id.clone(), time, delay));
            Ok(())
        };
        std::future::ready(result)
    }

    fn clear(&self) -> impl Future<Output = ()> + Send {
        self.command_batch.push(WheelCommand::Clear);
        std::future::ready(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::clock::{AdvanceableSchedulerClock, VirtualClock};
    use crate::scheduler::task_dispatcher::DefaultTaskDispatcher;
    use crate::scheduler::task_store::{EphemeralSchedulerTaskStore, SchedulerTaskStore};
    use crate::task::{NoOperationTaskFrame, Task, TaskScheduleImmediate};
    use std::time::UNIX_EPOCH;
    use tokio::time::timeout;

    struct TestConfig;

    impl SchedulerConfig for TestConfig {
        type TaskError = String;
        type SchedulerTaskStore = EphemeralSchedulerTaskStore<Self>;
        type SchedulerTaskDispatcher = DefaultTaskDispatcher<Self>;
        type SchedulerEngine = DefaultSchedulerEngine<Self>;
        type SchedulerClock = VirtualClock;
    }

    #[tokio::test]
    async fn ready_batches_are_bounded_and_empty_ticks_are_skipped() {
        let engine = DefaultSchedulerEngine::<TestConfig>::default();
        let store = EphemeralSchedulerTaskStore::<TestConfig>::default();
        let key = store
            .store(Arc::new(
                Task::new(NoOperationTaskFrame::default(), TaskScheduleImmediate).into_erased(),
            ))
            .unwrap();

        assert!(
            engine
                .schedule(&key, UNIX_EPOCH + WHEEL_MAX_DELAY + WHEEL_TICK)
                .await
                .is_err()
        );
        // Leave empty ticks between expirations, then pause consumption until the queue fills.
        let batches = READY_BATCH_CAPACITY * 2;
        for index in 1..=batches {
            let deadline = UNIX_EPOCH + WHEEL_TICK * (index as u32 * 2);
            engine.schedule(&key, deadline).await.unwrap();
        }
        engine.clock().advance(WHEEL_TICK * (batches as u32 * 2));
        // Insert while the wheel is behind the clock. Its relative slot becomes
        // ready during replay, but its actual deadline is still in the future.
        let future_delay = WHEEL_TICK * 10;
        engine
            .schedule(&key, engine.clock().now() + future_delay)
            .await
            .unwrap();

        timeout(Duration::from_secs(5), async {
            while engine.ready.lock().await.len() < READY_BATCH_CAPACITY {
                tokio::task::yield_now().await;
            }
            assert_eq!(engine.ready.lock().await.len(), READY_BATCH_CAPACITY);
            for _ in 0..batches {
                assert_eq!(
                    engine.retrieve().await.as_slice(),
                    std::slice::from_ref(&key)
                );
            }
            engine.schedule(&key, UNIX_EPOCH).await.unwrap();
            engine.clock().advance(WHEEL_TICK);
            assert_eq!(
                engine.retrieve().await.as_slice(),
                std::slice::from_ref(&key)
            );
            engine.clock().advance(future_delay);
            assert_eq!(
                engine.retrieve().await.as_slice(),
                std::slice::from_ref(&key)
            );
        })
        .await
        .expect("the consumer should receive every nonempty batch");
    }

    #[tokio::test]
    async fn dropping_engine_releases_its_worker_clock() {
        let engine = DefaultSchedulerEngine::<TestConfig>::default();
        let clock = Arc::downgrade(&engine.clock);
        tokio::task::yield_now().await;
        drop(engine);
        timeout(Duration::from_secs(5), async {
            while clock.strong_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the worker must stop retaining the clock");
    }
}
