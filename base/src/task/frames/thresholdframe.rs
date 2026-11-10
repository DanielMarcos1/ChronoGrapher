use crate::errors::TaskError;
use crate::task::{RestrictTaskFrameContext, TaskFrame, TaskFrameContext};
use async_trait::async_trait;
use parking_lot::Mutex;
use std::num::NonZeroUsize;
use tokio::sync::Notify;
use typed_builder::TypedBuilder;

#[async_trait]
pub trait ThresholdLogic<T: TaskError>: Send + Sync {
    async fn counts(&self, res: Option<&T>, ctx: &RestrictTaskFrameContext) -> bool;
}

macro_rules! impl_error_count_logic {
    ($name: ident, $code: expr) => {
        pub struct $name;

        #[async_trait]
        impl<T: TaskError> ThresholdLogic<T> for $name {
            async fn counts(&self, res: Option<&T>, ctx: &RestrictTaskFrameContext) -> bool {
                ($code)(res, ctx)
            }
        }
    };
}

impl_error_count_logic!(ThresholdErrorsCountLogic, |res: Option<&T>, _| res
    .is_some());
impl_error_count_logic!(ThresholdSuccessesCountLogic, |res: Option<&T>, _| res
    .is_none());
impl_error_count_logic!(ThresholdIdentityCountLogic, |_: Option<&T>, _| true);

#[async_trait]
pub trait ThresholdReachBehaviour<T: TaskError>: Send + Sync {
    async fn results(&self, ctx: &RestrictTaskFrameContext) -> Result<(), T>;
}

macro_rules! impl_threshold_reach_logic {
    ($name: ident, $code: expr) => {
        pub struct $name;

        #[async_trait]
        impl<T: TaskError> ThresholdReachBehaviour<T> for $name {
            async fn results(&self, ctx: &RestrictTaskFrameContext) -> Result<(), T> {
                ($code)(ctx)
            }
        }
    };
}

impl_threshold_reach_logic!(ThresholdSuccessReachBehaviour, |_| Ok(()));

#[derive(TypedBuilder)]
#[builder(build_method(into = ThresholdTaskFrame<T>))]
pub struct ThresholdFrameConfig<T: TaskFrame> {
    frame: T,

    #[builder(default = Box::new(ThresholdIdentityCountLogic))]
    count_behaviour: Box<dyn ThresholdLogic<T::Error>>,

    #[builder(default = Box::new(ThresholdSuccessReachBehaviour))]
    reach_behaviour: Box<dyn ThresholdReachBehaviour<T::Error>>,
    #[builder(setter(strip_option(fallback = threshold_option)))]
    threshold: Option<NonZeroUsize>,
}

impl<T: TaskFrame> From<ThresholdFrameConfig<T>> for ThresholdTaskFrame<T> {
    fn from(config: ThresholdFrameConfig<T>) -> Self {
        Self {
            frame: config.frame,
            threshold_logic: config.count_behaviour,
            threshold_reach_behaviour: config.reach_behaviour,
            threshold: config.threshold.map_or(0, NonZeroUsize::get),
            state: Mutex::new(ThresholdState::default()),
            changed: Notify::new(),
        }
    }
}

pub struct ThresholdTaskFrame<T: TaskFrame> {
    frame: T,
    threshold_logic: Box<dyn ThresholdLogic<T::Error>>,
    threshold_reach_behaviour: Box<dyn ThresholdReachBehaviour<T::Error>>,
    threshold: usize,
    state: Mutex<ThresholdState>,
    changed: Notify,
}

#[derive(Default)]
struct ThresholdState {
    completed: usize,
    in_flight: usize,
}

struct ThresholdReservation<'a> {
    state: &'a Mutex<ThresholdState>,
    changed: &'a Notify,
    counts: bool,
}

impl Drop for ThresholdReservation<'_> {
    fn drop(&mut self) {
        {
            let mut state = self.state.lock();
            state.in_flight -= 1;
            state.completed += usize::from(self.counts);
        }
        self.changed.notify_waiters();
    }
}

impl<T: TaskFrame> ThresholdTaskFrame<T> {
    pub fn builder() -> ThresholdFrameConfigBuilder<T> {
        ThresholdFrameConfig::builder()
    }

    async fn reserve(&self) -> Option<ThresholdReservation<'_>> {
        let limit = self.threshold;
        loop {
            let changed = self.changed.notified();
            {
                let mut state = self.state.lock();
                if state.completed == limit {
                    return None;
                }
                // An unfinished run may still count. Reserve its place until we know.
                if state.in_flight < limit - state.completed {
                    state.in_flight += 1;
                    return Some(ThresholdReservation {
                        state: &self.state,
                        changed: &self.changed,
                        counts: false,
                    });
                }
            }
            changed.await;
        }
    }
}

impl<T: TaskFrame> TaskFrame for ThresholdTaskFrame<T> {
    type Error = T::Error;
    type Args = T::Args;
    type Workflow = Self;

    async fn execute(&self, ctx: &TaskFrameContext, args: &Self::Args) -> Result<(), Self::Error> {
        let Some(mut reservation) = self.reserve().await else {
            return self.threshold_reach_behaviour.results(&ctx.0).await;
        };

        let res = self.frame.execute(ctx, args).await;
        reservation.counts = self
            .threshold_logic
            .counts(res.as_ref().err(), &ctx.0)
            .await;
        res
    }
}
