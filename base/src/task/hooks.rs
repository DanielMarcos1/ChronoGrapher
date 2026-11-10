use crate::errors::TaskError;
#[allow(unused_imports)]
use crate::task::frames::*;
use crate::task::{Sealed, TaskHookLayer};
use crate::utils::macros::{define_event, define_event_group};
use async_trait::async_trait;
use dashmap::DashMap;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};

pub mod events {
    pub use crate::task::OnTaskEnd;
    pub use crate::task::OnTaskStart;
    pub use crate::task::frames::ChildTaskFrameEvents;
    pub use crate::task::frames::ConditionalPredicateEvents;
    pub use crate::task::frames::DelayEvents;
    pub use crate::task::frames::OnChildTaskFrameEnd;
    pub use crate::task::frames::OnChildTaskFrameStart;
    pub use crate::task::frames::OnDelayEnd;
    pub use crate::task::frames::OnDelayStart;
    pub use crate::task::frames::OnDependencyValidation;
    pub use crate::task::frames::OnFallback;
    pub use crate::task::frames::OnFalseyValueEvent;
    pub use crate::task::frames::OnRetryAttemptEnd;
    pub use crate::task::frames::OnRetryAttemptStart;
    pub use crate::task::frames::OnTimeout;
    pub use crate::task::frames::OnTruthyValueEvent;
    pub use crate::task::frames::RetryAttemptEvents;
    pub use crate::task::hooks::OnHookAttach;
    pub use crate::task::hooks::OnHookDetach;
    pub use crate::task::hooks::TaskHookEvent;
    pub use crate::task::hooks::TaskHookLifecycleEvents;
    pub use crate::task::hooks::TaskLifecycleEvents;
} // skipcq: RS-D1001

pub(crate) static TASKHOOK_REGISTRY: LazyLock<TaskHookContainer> =
    LazyLock::new(|| TaskHookContainer(DashMap::new()));

/*
   The TaskHook registry use a promotion-based system to reduce unnecessary memory allocations for
   small enough Event -> TaskHook instances, the same idea applies to TaskHookInstances. The reason
   for the existence of TaskHookInstances is to have a history of the instances (it is a queue essentially).
*/

#[derive(Default)]
pub(crate) enum TaskHookInstances {
    #[default]
    Empty,
    Single(Arc<dyn ErasedTaskHook>),
    Multiple(Vec<Arc<dyn ErasedTaskHook>>),
}

impl TaskHookInstances {
    #[inline(always)]
    fn push(&mut self, hook: Arc<dyn ErasedTaskHook>) {
        match self {
            TaskHookInstances::Empty => *self = TaskHookInstances::Single(hook),
            TaskHookInstances::Single(prev_hook) => {
                *self = TaskHookInstances::Multiple(vec![prev_hook.clone(), hook])
            }

            TaskHookInstances::Multiple(hooks) => {
                hooks.push(hook);
            }
        }
    }

    #[inline(always)]
    fn get(&self) -> Option<Arc<dyn ErasedTaskHook>> {
        match self {
            Self::Empty => None,
            Self::Single(hook) => Some(hook.clone()),
            Self::Multiple(hooks) => hooks.last().cloned(),
        }
    }

    #[inline(always)]
    fn pop(&mut self) -> Option<Arc<dyn ErasedTaskHook>> {
        match std::mem::take(self) {
            TaskHookInstances::Empty => None,
            TaskHookInstances::Single(instance) => Some(instance),

            TaskHookInstances::Multiple(mut instances) => {
                let val = unsafe { instances.pop().unwrap_unchecked() };
                if instances.len() == 1 {
                    *self =
                        TaskHookInstances::Single(unsafe { instances.pop().unwrap_unchecked() });
                } else {
                    *self = TaskHookInstances::Multiple(instances);
                }
                Some(val)
            }
        }
    }
}

#[derive(Default)]
pub(crate) enum TaskHooksPromotion {
    #[default]
    Empty,
    Single(TypeId, TaskHookInstances),
    Double((TypeId, TaskHookInstances), (TypeId, TaskHookInstances)),
    Triplet(
        (TypeId, TaskHookInstances),
        (TypeId, TaskHookInstances),
        (TypeId, TaskHookInstances),
    ),
    Multiple(HashMap<TypeId, TaskHookInstances>),
}

impl TaskHooksPromotion {
    #[inline(always)]
    fn promote(&mut self, hook_id: TypeId, hook: Arc<dyn ErasedTaskHook>) {
        match self {
            TaskHooksPromotion::Empty => {
                *self = TaskHooksPromotion::Single(hook_id, TaskHookInstances::Single(hook));
            }

            TaskHooksPromotion::Single(prev_id, prev_hook) => {
                if prev_id == &hook_id {
                    prev_hook.push(hook);
                    return;
                }
                let prev_instances = std::mem::take(prev_hook);

                *self = TaskHooksPromotion::Double(
                    (*prev_id, prev_instances),
                    (hook_id, TaskHookInstances::Single(hook)),
                );
            }

            TaskHooksPromotion::Double((id1, hooks1), (id2, hooks2)) => {
                if id1 == &hook_id {
                    hooks1.push(hook);
                    return;
                } else if id2 == &hook_id {
                    hooks2.push(hook);
                    return;
                }

                let prev_instances1 = std::mem::take(hooks1);
                let prev_instances2 = std::mem::take(hooks2);

                *self = TaskHooksPromotion::Triplet(
                    (*id1, prev_instances1),
                    (*id2, prev_instances2),
                    (hook_id, TaskHookInstances::Single(hook)),
                );
            }

            TaskHooksPromotion::Triplet((id1, hooks1), (id2, hooks2), (id3, hooks3)) => {
                if id1 == &hook_id {
                    hooks1.push(hook);
                    return;
                } else if id2 == &hook_id {
                    hooks2.push(hook);
                    return;
                } else if id3 == &hook_id {
                    hooks3.push(hook);
                    return;
                }

                let prev_instances1 = std::mem::take(hooks1);
                let prev_instances2 = std::mem::take(hooks2);
                let prev_instances3 = std::mem::take(hooks3);

                let mut map = HashMap::with_capacity(4);
                map.insert(*id1, prev_instances1);
                map.insert(*id2, prev_instances2);
                map.insert(*id3, prev_instances3);
                map.insert(hook_id, TaskHookInstances::Single(hook));
                *self = TaskHooksPromotion::Multiple(map);
            }

            TaskHooksPromotion::Multiple(map) => {
                map.entry(hook_id)
                    .or_insert_with(TaskHookInstances::default)
                    .push(hook);
            }
        }
    }

    #[inline(always)]
    fn fetch(&self, hook_id: &TypeId) -> Option<Arc<dyn ErasedTaskHook>> {
        match self {
            TaskHooksPromotion::Single(id, instances) if *id == *hook_id => {
                return instances.get();
            }
            TaskHooksPromotion::Double((id1, instances1), (id2, instances2)) => {
                if *id1 == *hook_id {
                    return instances1.get();
                }
                if *id2 == *hook_id {
                    return instances2.get();
                }
            }
            TaskHooksPromotion::Triplet(
                (id1, instances1),
                (id2, instances2),
                (id3, instances3),
            ) => {
                if *id1 == *hook_id {
                    return instances1.get();
                }
                if *id2 == *hook_id {
                    return instances2.get();
                }
                if *id3 == *hook_id {
                    return instances3.get();
                }
            }
            TaskHooksPromotion::Multiple(vals) => {
                return vals.get(hook_id)?.get();
            }

            _ => {}
        };

        None
    }

    #[inline(always)]
    fn remove(&mut self, hook_id: TypeId) -> Option<Arc<dyn ErasedTaskHook>> {
        match self {
            Self::Single(id, instances) if *id == hook_id => instances.pop(),
            Self::Double((id1, first), (id2, second)) => {
                if *id1 == hook_id {
                    first.pop()
                } else if *id2 == hook_id {
                    second.pop()
                } else {
                    None
                }
            }
            Self::Triplet((id1, first), (id2, second), (id3, third)) => {
                if *id1 == hook_id {
                    first.pop()
                } else if *id2 == hook_id {
                    second.pop()
                } else if *id3 == hook_id {
                    third.pop()
                } else {
                    None
                }
            }
            Self::Multiple(map) => map.get_mut(&hook_id)?.pop(),
            _ => None,
        }
    }

    fn snapshot(&self) -> Vec<Arc<dyn ErasedTaskHook>> {
        match self {
            Self::Empty => Vec::new(),
            Self::Single(_, hook) => hook.get().into_iter().collect(),
            Self::Double((_, first), (_, second)) => {
                [first.get(), second.get()].into_iter().flatten().collect()
            }
            Self::Triplet((_, first), (_, second), (_, third)) => {
                [first.get(), second.get(), third.get()]
                    .into_iter()
                    .flatten()
                    .collect()
            }
            Self::Multiple(map) => map.values().filter_map(TaskHookInstances::get).collect(),
        }
    }
}

type TaskEventHooks = DashMap<TypeId, TaskHooksPromotion>;

pub(crate) struct TaskHookContainer(pub DashMap<usize, Arc<TaskEventHooks>>);

// This guard moves with Task::into_erased, so type erasure never unregisters a live task.
pub(crate) struct TaskHookOwner(usize);

impl TaskHookOwner {
    pub(crate) fn new(instance_id: usize) -> Self {
        TASKHOOK_REGISTRY
            .0
            .insert(instance_id, Arc::new(DashMap::new()));
        Self(instance_id)
    }
}

impl Drop for TaskHookOwner {
    fn drop(&mut self) {
        // remove returns owned data. User hook destructors run after the registry lock is released.
        let removed = TASKHOOK_REGISTRY.0.remove(&self.0);
        drop(removed);
    }
}

impl TaskHookContainer {
    fn events(&self, instance_id: usize) -> Option<Arc<TaskEventHooks>> {
        self.0.get(&instance_id).map(|entry| entry.value().clone())
    }

    pub async fn attach<E: TaskHookEvent>(
        &self,
        ctx: &TaskHookContext,
        hook: Arc<impl TaskHook<E>>,
    ) {
        let Some(events) = self.events(ctx.0) else {
            return;
        };
        let hook_id = hook.as_ref().type_id();
        let erased_hook = Arc::new(ErasedTaskHookWrapper::<E>::new(hook.clone()));
        events
            .entry(TypeId::of::<E>())
            .or_insert(TaskHooksPromotion::Empty)
            .promote(hook_id, erased_hook);
        drop(events);

        self.emit::<OnHookAttach<E>>(ctx, &(hook.as_ref() as &dyn TaskHook<E>))
            .await;
    }

    pub fn get<E: TaskHookEvent, T: TaskHook<E>>(&self, instance_id: usize) -> Option<Arc<T>> {
        let events = self.events(instance_id)?;
        let hook = events.get(&TypeId::of::<E>())?.fetch(&TypeId::of::<T>())?;
        hook.as_any().downcast::<T>().ok()
    }

    pub(super) fn get_or_insert<E: TaskHookEvent, T: TaskHook<E> + Default>(
        &self,
        ctx: &TaskHookContext,
    ) -> Arc<T> {
        let events = self
            .events(ctx.0)
            .expect("borrowed task must be registered");
        {
            let mut category = events
                .entry(TypeId::of::<E>())
                .or_insert(TaskHooksPromotion::Empty);
            let type_id = TypeId::of::<T>();
            if let Some(existing) = category.fetch(&type_id) {
                return existing
                    .as_any()
                    .downcast::<T>()
                    .expect("hook type must match");
            }
            let hook = Arc::new(T::default());
            category.promote(
                type_id,
                Arc::new(ErasedTaskHookWrapper::<E>::new(hook.clone())),
            );
            hook
        }
    }

    pub async fn detach<E: TaskHookEvent, T: TaskHook<E>>(&self, ctx: &TaskHookContext) {
        let Some(events) = self.events(ctx.0) else {
            return;
        };
        let hook = {
            let Some(mut category) = events.get_mut(&TypeId::of::<E>()) else {
                return;
            };
            category.remove(TypeId::of::<T>())
        };
        drop(events);
        let Some(hook) = hook else {
            return;
        };
        let typed = hook
            .as_any()
            .downcast::<T>()
            .expect("registered hook type must match");
        drop(hook);
        self.emit::<OnHookDetach<E>>(ctx, &(typed.as_ref() as &dyn TaskHook<E>))
            .await;
    }

    pub async fn emit<E: TaskHookEvent>(&self, ctx: &TaskHookContext, payload: &E::Payload<'_>) {
        let Some(events) = self.events(ctx.0) else {
            return;
        };
        let hooks = events
            .get(&TypeId::of::<E>())
            .map(|entry| entry.snapshot())
            .unwrap_or_default();
        drop(events);
        // A snapshot owns its wrappers until dispatch completes, even if the task or hook is removed.
        for hook in hooks {
            hook.on_emit(ctx, &payload).await;
        }
    }
}

pub trait TaskHookEvent: Send + Sync + Default + 'static {
    type Payload<'a>: Send + Sync
    where
        Self: 'a;
}

pub enum NonEmittable {}

impl TaskHookEvent for () {
    type Payload<'a>
        = NonEmittable
    where
        Self: 'a;
}

#[async_trait]
pub trait TaskHook<E: TaskHookEvent>: Send + Sync + 'static {
    async fn on_event(&self, _ctx: &TaskHookContext, _payload: &E::Payload<'_>) {}
}

pub trait NonObserverTaskHook: Send + Sync + 'static {}

#[async_trait]
impl<T: NonObserverTaskHook> TaskHook<()> for T {}

#[derive(Clone)]
struct ErasedTaskHookWrapper<E: TaskHookEvent> {
    hook: Arc<dyn TaskHook<E>>,
    concrete: Arc<dyn Any + Send + Sync>,
    _marker: PhantomData<E>,
}

impl<E: TaskHookEvent> ErasedTaskHookWrapper<E> {
    pub fn new<T: TaskHook<E>>(hook: Arc<T>) -> Self {
        Self {
            hook: hook.clone(),
            concrete: hook,
            _marker: PhantomData,
        }
    }
}

#[async_trait]
pub(crate) trait ErasedTaskHook: Send + Sync {
    async fn on_emit<'a>(&self, ctx: &TaskHookContext, payload: &'a (dyn Send + Sync));
    fn as_any(&self) -> Arc<dyn Any + Send + Sync>;
}

#[async_trait]
impl<E: TaskHookEvent + 'static> ErasedTaskHook for ErasedTaskHookWrapper<E> {
    async fn on_emit<'a>(&self, ctx: &TaskHookContext, payload: &'a (dyn Send + Sync)) {
        let payload = unsafe {
            &*(payload as *const (dyn Send + Sync) as *const &<E as TaskHookEvent>::Payload<'a>)
        };

        self.hook.on_event(ctx, payload).await;
    }

    fn as_any(&self) -> Arc<dyn Any + Send + Sync> {
        // Return the original concrete hook, not the wrapper
        self.concrete.clone()
    }
}

define_event!(OnTaskStart, ());

define_event!(OnTaskEnd, Option<&'a dyn TaskError>);

define_event_group!(TaskLifecycleEvents, OnTaskStart, OnTaskEnd);

macro_rules! define_hook_event {
    ($(#[$($attrs:tt)*])* $name: ident) => {
        $(#[$($attrs)*])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub struct $name<E: TaskHookEvent>(PhantomData<E>);

        impl<E: TaskHookEvent> Default for $name<E> {
            fn default() -> Self {
                $name(PhantomData)
            }
        }

        impl<E: TaskHookEvent> TaskHookEvent for $name<E> {
            type Payload<'a> = &'a dyn TaskHook<E> where Self: 'a;
        }
    };
}

define_hook_event!(OnHookAttach);

define_hook_event!(OnHookDetach);

pub trait TaskHookLifecycleEvents<E: TaskHookEvent>:
    for<'a> TaskHookEvent<Payload<'a> = &'a dyn TaskHook<E>>
{
}

impl<E: TaskHookEvent> TaskHookLifecycleEvents<E> for OnHookAttach<E> {}
impl<E: TaskHookEvent> TaskHookLifecycleEvents<E> for OnHookDetach<E> {}

/// A task-scoped hook context. Hook operations become inactive after the owning task drops.
/// An emission that already captured its hooks may finish after removal.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct TaskHookContext(pub(crate) usize);

impl TaskHookContext {
    pub async fn emit<E: TaskHookEvent>(&self, payload: &E::Payload<'_>) {
        TASKHOOK_REGISTRY.emit::<E>(self, payload).await;
    }

    pub async fn attach_hook<E: TaskHookEvent>(&self, hook: Arc<impl TaskHook<E>>) {
        TASKHOOK_REGISTRY.attach::<E>(self, hook).await;
    }

    pub async fn detach_hook<E: TaskHookEvent, T: TaskHook<E>>(&self) {
        TASKHOOK_REGISTRY.detach::<E, T>(self).await;
    }

    pub fn get_hook<E: TaskHookEvent, T: TaskHook<E>>(&self) -> Option<Arc<T>> {
        TASKHOOK_REGISTRY.get::<E, T>(self.0)
    }
}

impl Sealed for TaskHookContext {}

impl TaskHookLayer for TaskHookContext {
    fn attach<EV: TaskHookEvent>(
        &self,
        hook: Arc<impl TaskHook<EV>>,
    ) -> impl Future<Output = ()> + Send {
        self.attach_hook(hook)
    }

    fn get<EV: TaskHookEvent, T: TaskHook<EV>>(&self) -> Option<Arc<T>> {
        self.get_hook::<EV, T>()
    }

    fn emit<EV: TaskHookEvent>(
        &self,
        payload: &EV::Payload<'_>,
    ) -> impl Future<Output = ()> + Send {
        self.emit::<EV>(payload)
    }

    fn detach<EV: TaskHookEvent, T: TaskHook<EV>>(&self) -> impl Future<Output = ()> + Send {
        self.detach_hook::<EV, T>()
    }
}
