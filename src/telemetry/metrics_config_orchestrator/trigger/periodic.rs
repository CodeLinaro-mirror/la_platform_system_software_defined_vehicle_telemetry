// Copyright (C) 2026 The Android Open Source Project
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use async_trait::async_trait;
use sdv_dump::DumpStateReporter;
use sdv_telemetry_expr::node_evaluation_context::NodeEvaluationContext;
use std::num::NonZero;
use std::sync::{Arc, Weak};
use tokio::select;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::{Duration, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tokio_util::sync::DropGuard;

use super::base::BaseTrigger;
use super::Trigger;
use crate::metrics_config_orchestrator::node_evaluation_context_factory::NodeEvaluationContextFactory;
use crate::metrics_config_orchestrator::subscription_manager::{Activatable, ActivationId};
use crate::metrics_config_orchestrator::trigger::{TriggerCallbackFn, TriggerSubscriber};
use crate::metrics_config_uuid::MetricsConfigUuid;

#[derive(strum_macros::Display)]
#[strum(serialize_all = "title_case")]
pub(super) enum PeriodicTriggerState {
    Inactive,
    Active { _cancellation_drop_guard: DropGuard },
}

pub(crate) struct PeriodicTrigger {
    base: BaseTrigger,
    state: AsyncMutex<PeriodicTriggerState>,

    parent_triggers: Vec<Arc<dyn Trigger>>,
    interval: Duration,
    count: Option<NonZero<u32>>,

    subscriber: TriggerSubscriber,
    node_evaluation_context_factory: Arc<dyn NodeEvaluationContextFactory>,
}

impl PeriodicTrigger {
    pub(crate) fn new(
        name: String,
        metrics_config_uuid: MetricsConfigUuid,
        parent_triggers: Vec<Arc<dyn Trigger>>,
        interval: Duration,
        count: Option<NonZero<u32>>,
        node_evaluation_context_factory: Arc<dyn NodeEvaluationContextFactory>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|me: &Weak<Self>| Self {
            base: BaseTrigger::new(
                name.clone(),
                metrics_config_uuid,
                Weak::clone(me) as Weak<dyn Activatable<_, _>>,
            ),
            state: PeriodicTriggerState::Inactive.into(),
            parent_triggers,
            interval,
            count,
            subscriber: TriggerSubscriber::PeriodicTrigger { name },
            node_evaluation_context_factory,
        })
    }

    async fn run_periodic_sequence(
        trigger_weak: Weak<PeriodicTrigger>,
        interval: Duration,
        count: Option<NonZero<u32>>,
        cancellation_token: CancellationToken,
        activation_id: ActivationId,
    ) {
        let mut timer = tokio::time::interval(interval);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);

        // Trigger first tick that returns immediately.
        timer.tick().await;

        let mut fired_count = 0;
        loop {
            select! {
                biased;
                _ = cancellation_token.cancelled() => {
                    return;
                }
                _ = timer.tick() => {
                    let Some(trigger) = trigger_weak.upgrade() else {
                        return;
                    };
                    let context = Arc::new(trigger.node_evaluation_context_factory.create());
                    trigger.base.fire_trigger(activation_id, context).await;

                    if let Some(count) = count {
                        fired_count += 1;
                        if fired_count >= count.get() {
                            return;
                        }
                    }
                }
            }
        }
    }
}

#[async_trait]
impl Trigger for PeriodicTrigger {
    fn get_name(&self) -> &str {
        self.base.get_name()
    }

    fn get_metrics_config_uuid(&self) -> &MetricsConfigUuid {
        self.base.get_metrics_config_uuid()
    }

    async fn subscribe(
        self: Arc<Self>,
        subscriber: &TriggerSubscriber,
        on_fired_callback: TriggerCallbackFn,
    ) {
        self.base.subscription_manager.subscribe(subscriber.clone(), on_fired_callback).await;
    }

    async fn unsubscribe(&self, subscriber: &TriggerSubscriber) {
        self.base.subscription_manager.unsubscribe(subscriber).await;
    }

    async fn fire_manually(&self, context: Arc<NodeEvaluationContext>) {
        let maybe_activation_id = self.base.subscription_manager.get_current_activation_id().await;
        if let Some(activation_id) = maybe_activation_id {
            self.base.fire_trigger(activation_id, context).await;
        }
    }
}

impl DumpStateReporter for PeriodicTrigger {
    fn dump(
        &self,
        writer: &mut dyn std::io::Write,
        _args: &[&std::ffi::CStr],
    ) -> Result<(), std::io::Error> {
        write!(
            writer,
            "[{}] '{}', periodic trigger with interval {}s",
            self.state.blocking_lock(),
            self.get_name(),
            self.interval.as_secs_f64(),
        )?;
        Ok(())
    }
}

#[async_trait]
impl Activatable<TriggerSubscriber, Arc<NodeEvaluationContext>> for PeriodicTrigger {
    async fn activate(self: Arc<Self>, activation_id: ActivationId) {
        // Lock state mutex and hold it until the state transition is complete.
        let mut state_lock = self.state.lock().await;
        assert!(
            matches!(*state_lock, PeriodicTriggerState::Inactive),
            "Unable to activate trigger {}: it's in {} state",
            self.get_name(),
            state_lock
        );

        let cancellation_token = CancellationToken::new();

        if self.parent_triggers.is_empty() {
            tokio::spawn(Self::run_periodic_sequence(
                Arc::downgrade(&self),
                self.interval,
                self.count,
                cancellation_token.clone(),
                activation_id,
            ));
        } else {
            for parent in &self.parent_triggers {
                let cancellation_token_clone = cancellation_token.clone();
                let trigger_weak = Arc::downgrade(&self);
                let interval = self.interval;
                let count = self.count;
                let subscriber = self.subscriber.clone();

                Arc::clone(parent)
                    .subscribe(
                        &subscriber,
                        Box::new(move |_, compute_level, countdown_latch| {
                            let cancellation_token_clone = cancellation_token_clone.clone();
                            let trigger_weak = Weak::clone(&trigger_weak);

                            tokio::spawn(async move {
                                countdown_latch.count_down(compute_level).await;

                                Self::run_periodic_sequence(
                                    trigger_weak,
                                    interval,
                                    count,
                                    cancellation_token_clone,
                                    activation_id,
                                )
                                .await;
                            });
                        }),
                    )
                    .await;
            }
        }

        // Set the new state and release the mutex.
        *state_lock = PeriodicTriggerState::Active {
            _cancellation_drop_guard: cancellation_token.drop_guard(),
        };
    }

    async fn deactivate(&self) {
        // Lock state mutex and hold it until the state transition is complete.
        let mut state_lock = self.state.lock().await;
        assert!(
            matches!(*state_lock, PeriodicTriggerState::Active { .. }),
            "Unable to deactivate trigger {}: it's in {} state",
            self.get_name(),
            state_lock
        );

        for parent in &self.parent_triggers {
            parent.unsubscribe(&self.subscriber).await;
        }

        // Set the new state and release the mutex.
        *state_lock = PeriodicTriggerState::Inactive;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use lazy_static::lazy_static;
    use sdv_telemetry_platform_abstraction_layer::new_stub_pal;
    use std::time::Duration;
    use tokio::sync::{mpsc, Notify};

    use crate::metrics_config_orchestrator::node_evaluation_context_factory::NodeEvaluationContextFactoryImpl;
    use crate::metrics_config_orchestrator::subscription_manager::{
        Activatable, SubscriptionManager,
    };
    use crate::metrics_config_orchestrator::trigger::mock::{
        MockCallbackListener, MockSubscriptionManager, MockTrigger,
    };

    lazy_static! {
        static ref CONFIG_UUID: MetricsConfigUuid =
            "01bf0754-df95-46bb-bb35-522b6af66600".parse().unwrap();
    }

    const TRIGGER_NAME: &str = "trigger";
    const PARENT_TRIGGER_NAME: &str = "parent_trigger";
    const INTERVAL: Duration = Duration::from_millis(50);
    const ACTIVATION_ID: ActivationId = ActivationId::new(3);

    fn create_periodic_trigger_with_params(
        parent_triggers: Vec<Arc<dyn Trigger>>,
        count: Option<NonZero<u32>>,
    ) -> Arc<PeriodicTrigger> {
        PeriodicTrigger::new(
            TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            parent_triggers,
            INTERVAL,
            count,
            Arc::new(NodeEvaluationContextFactoryImpl::new(new_stub_pal())),
        )
    }

    fn create_periodic_trigger_with_mock_subscription_manager_and_params(
        parent_triggers: Vec<Arc<dyn Trigger>>,
        count: Option<NonZero<u32>>,
    ) -> (Arc<PeriodicTrigger>, MockSubscriptionManager) {
        let mut trigger =
            Arc::into_inner(create_periodic_trigger_with_params(parent_triggers, count)).unwrap();
        let subscription_manager = MockSubscriptionManager::new();
        trigger.base.subscription_manager = Box::new(subscription_manager.clone());

        (Arc::new(trigger), subscription_manager)
    }

    fn create_valid_periodic_trigger() -> Arc<PeriodicTrigger> {
        create_periodic_trigger_with_params(vec![], None)
    }

    fn create_valid_periodic_trigger_with_mock_subscription_manager(
    ) -> (Arc<PeriodicTrigger>, MockSubscriptionManager) {
        create_periodic_trigger_with_mock_subscription_manager_and_params(vec![], None)
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn subscribe_calls_subscription_manager() {
        let (trigger, subscription_manager) =
            create_valid_periodic_trigger_with_mock_subscription_manager();

        Arc::clone(&trigger)
            .subscribe(&TriggerSubscriber::MetricsConfigStart, Box::new(|_, _, _| {}))
            .await;

        // Verify that the key and the callback are set.
        let subscription_key = subscription_manager.key.lock().take().unwrap();
        assert!(
            subscription_key == TriggerSubscriber::MetricsConfigStart,
            "{} != {}",
            subscription_key,
            TriggerSubscriber::MetricsConfigStart
        );
        assert!(subscription_manager.callback.lock().is_some());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn unsubscribe_calls_subscription_manager() {
        let (trigger, subscription_manager) =
            create_valid_periodic_trigger_with_mock_subscription_manager();

        trigger.unsubscribe(&TriggerSubscriber::MetricsConfigStart).await;

        // Verify that the key is set and the callback is empty.
        let subscription_key = subscription_manager.key.lock().take().unwrap();
        assert!(
            subscription_key == TriggerSubscriber::MetricsConfigStart,
            "{} != {}",
            subscription_key,
            TriggerSubscriber::MetricsConfigStart
        );
        assert!(subscription_manager.callback.lock().is_none());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn fire_manually_inactive_does_nothing() {
        let (trigger, subscription_manager) =
            create_valid_periodic_trigger_with_mock_subscription_manager();

        trigger.fire_manually(Arc::new(NodeEvaluationContext::new(None))).await;
        assert_eq!(subscription_manager.get_notify_count(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn fire_manually_notifies_subscriber() {
        let (trigger, subscription_manager) =
            create_valid_periodic_trigger_with_mock_subscription_manager();
        let callback_listener = Arc::new(MockCallbackListener::new());

        subscription_manager
            .subscribe_for_test(
                TriggerSubscriber::MetricsConfigStart,
                callback_listener.create_callback(),
            )
            .await;

        // Manually set activation_id to simulate an active state
        subscription_manager.set_activation_id(ACTIVATION_ID).await;

        let context = Arc::new(NodeEvaluationContext::new(None));
        trigger.fire_manually(Arc::clone(&context)).await;

        let (activation_id, received_context) = callback_listener.wait_for_callback_fired().await;

        assert_eq!(activation_id, ACTIVATION_ID);
        assert!(Arc::ptr_eq(&received_context, &context));
        assert_eq!(callback_listener.get_fired_count(), 1);
        assert_eq!(subscription_manager.get_notify_count(), 1);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn activate_periodic_trigger_fires_twice() {
        let (trigger, subscription_manager) =
            create_valid_periodic_trigger_with_mock_subscription_manager();

        let (tx, mut rx) = mpsc::unbounded_channel();
        subscription_manager
            .subscribe_for_test(
                TriggerSubscriber::MetricsConfigStart,
                Box::new(move |arg, _, _| tx.send(arg).unwrap()),
            )
            .await;

        // Activate trigger.
        Arc::clone(&trigger).activate(ACTIVATION_ID).await;

        // Wait for trigger to fire twice.
        let (activation_id1, context1) = rx.recv().await.unwrap();
        let (activation_id2, context2) = rx.recv().await.unwrap();

        // Unsubscribe from trigger.
        trigger.deactivate().await;

        assert!(context1.root_id() < context2.root_id());
        assert_eq!(activation_id1, ACTIVATION_ID);
        assert_eq!(activation_id2, ACTIVATION_ID);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn shares_context_across_subscribers() {
        let trigger = create_valid_periodic_trigger();

        let callback_listener1 = Arc::new(MockCallbackListener::new());
        let callback_listener2 = Arc::new(MockCallbackListener::new());

        Arc::clone(&trigger)
            .subscribe(&TriggerSubscriber::MetricsConfigStart, callback_listener1.create_callback())
            .await;
        Arc::clone(&trigger)
            .subscribe(&TriggerSubscriber::MetricsConfigEnd, callback_listener2.create_callback())
            .await;

        // Wait for trigger to fire and both callbacks to run.
        let context1 = callback_listener1.wait_for_callback_fired().await;
        let context2 = callback_listener2.wait_for_callback_fired().await;

        trigger.deactivate().await;

        assert!(
            Arc::ptr_eq(&context1, &context2),
            "All contexts of a single firing of a periodic trigger should be equal."
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn activate_periodic_trigger_deactivate_from_callback_success() {
        let (trigger, subscription_manager) =
            create_valid_periodic_trigger_with_mock_subscription_manager();
        let mut trigger_clone = Some(Arc::clone(&trigger));

        let notify = Arc::new(Notify::new());
        let notify_clone = Arc::clone(&notify);
        subscription_manager
            .subscribe(
                TriggerSubscriber::MetricsConfigStart,
                Box::new(move |_, _, _| {
                    let trigger_clone = trigger_clone.take().unwrap();
                    let notify_clone = Arc::clone(&notify_clone);
                    tokio::spawn(async move {
                        trigger_clone.deactivate().await;
                        notify_clone.notify_one();
                    });
                }),
            )
            .await;

        trigger.activate(ACTIVATION_ID).await;

        // Verify that there's no deadlock.
        notify.notified().await;
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn parent_fire_triggers_sequence() {
        let parent_trigger = Arc::new(MockTrigger::new_for_subscriber(
            PARENT_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::PeriodicTrigger { name: TRIGGER_NAME.to_owned() },
        ));
        let (trigger, subscription_manager) =
            create_periodic_trigger_with_mock_subscription_manager_and_params(
                vec![Arc::clone(&parent_trigger) as Arc<dyn Trigger>],
                NonZero::new(1),
            );
        let callback_listener = Arc::new(MockCallbackListener::new());
        subscription_manager
            .subscribe_for_test(
                TriggerSubscriber::MetricsConfigStart,
                callback_listener.create_callback(),
            )
            .await;

        Arc::clone(&trigger).activate(ACTIVATION_ID).await;
        parent_trigger.fire().await;

        let (activation_id, _context) = callback_listener.wait_for_callback_fired().await;
        assert_eq!(activation_id, ACTIVATION_ID);
        assert_eq!(callback_listener.get_fired_count(), 1);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn sequence_respects_count() {
        let parent_trigger = Arc::new(MockTrigger::new_for_subscriber(
            PARENT_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::PeriodicTrigger { name: TRIGGER_NAME.to_owned() },
        ));
        let (trigger, subscription_manager) =
            create_periodic_trigger_with_mock_subscription_manager_and_params(
                vec![Arc::clone(&parent_trigger) as Arc<dyn Trigger>],
                NonZero::new(2),
            );
        let callback_listener = Arc::new(MockCallbackListener::new());
        subscription_manager
            .subscribe_for_test(
                TriggerSubscriber::MetricsConfigStart,
                callback_listener.create_callback(),
            )
            .await;

        Arc::clone(&trigger).activate(ACTIVATION_ID).await;
        parent_trigger.fire().await;

        callback_listener.wait_for_callback_fired().await;
        callback_listener.wait_for_callback_fired().await;

        // Sleep to make sure no extra firings happen
        tokio::time::sleep(INTERVAL * 2).await;
        assert_eq!(callback_listener.get_fired_count(), 2);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn new_parent_fire_spawns_parallel_sequence() {
        let parent_trigger = Arc::new(MockTrigger::new_for_subscriber(
            PARENT_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::PeriodicTrigger { name: TRIGGER_NAME.to_owned() },
        ));
        let (trigger, subscription_manager) =
            create_periodic_trigger_with_mock_subscription_manager_and_params(
                vec![Arc::clone(&parent_trigger) as Arc<dyn Trigger>],
                NonZero::new(2),
            );
        let callback_listener = Arc::new(MockCallbackListener::new());
        subscription_manager
            .subscribe_for_test(
                TriggerSubscriber::MetricsConfigStart,
                callback_listener.create_callback(),
            )
            .await;

        Arc::clone(&trigger).activate(ACTIVATION_ID).await;
        parent_trigger.fire().await;

        // Wait for the first fire event
        callback_listener.wait_for_callback_fired().await;

        // Fire parent again
        parent_trigger.fire().await;

        // Wait for three more fire events
        callback_listener.wait_for_callback_fired().await;
        callback_listener.wait_for_callback_fired().await;
        callback_listener.wait_for_callback_fired().await;

        // Sleep to make sure no extra firings happen
        tokio::time::sleep(INTERVAL * 2).await;
        assert_eq!(callback_listener.get_fired_count(), 4);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn sequence_creates_new_context_on_each_fire() {
        let parent_trigger = Arc::new(MockTrigger::new_for_subscriber(
            PARENT_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::PeriodicTrigger { name: TRIGGER_NAME.to_owned() },
        ));
        let (trigger, subscription_manager) =
            create_periodic_trigger_with_mock_subscription_manager_and_params(
                vec![Arc::clone(&parent_trigger) as Arc<dyn Trigger>],
                NonZero::new(2),
            );
        let callback_listener = Arc::new(MockCallbackListener::new());
        subscription_manager
            .subscribe_for_test(
                TriggerSubscriber::MetricsConfigStart,
                callback_listener.create_callback(),
            )
            .await;

        Arc::clone(&trigger).activate(ACTIVATION_ID).await;
        parent_trigger.fire().await;

        let (_, context1) = callback_listener.wait_for_callback_fired().await;
        let (_, context2) = callback_listener.wait_for_callback_fired().await;

        assert!(!Arc::ptr_eq(&context1, &context2), "Contexts should be different instances");
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn sequence_without_count_fires_until_deactivated() {
        let parent_trigger = Arc::new(MockTrigger::new_for_subscriber(
            PARENT_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::PeriodicTrigger { name: TRIGGER_NAME.to_owned() },
        ));
        let (trigger, subscription_manager) =
            create_periodic_trigger_with_mock_subscription_manager_and_params(
                vec![Arc::clone(&parent_trigger) as Arc<dyn Trigger>],
                None,
            );
        let callback_listener = Arc::new(MockCallbackListener::new());
        subscription_manager
            .subscribe_for_test(
                TriggerSubscriber::MetricsConfigStart,
                callback_listener.create_callback(),
            )
            .await;

        Arc::clone(&trigger).activate(ACTIVATION_ID).await;
        parent_trigger.fire().await;

        callback_listener.wait_for_callback_fired().await;
        callback_listener.wait_for_callback_fired().await;
        callback_listener.wait_for_callback_fired().await;

        assert_eq!(callback_listener.get_fired_count(), 3);

        // Deactivate the trigger
        trigger.deactivate().await;

        // Wait a bit to ensure no more firings happen
        tokio::time::sleep(INTERVAL * 2).await;
        assert_eq!(callback_listener.get_fired_count(), 3);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn no_parent_trigger_respects_count() {
        let (trigger, subscription_manager) =
            create_periodic_trigger_with_mock_subscription_manager_and_params(
                vec![],
                NonZero::new(2),
            );
        let callback_listener = Arc::new(MockCallbackListener::new());
        subscription_manager
            .subscribe_for_test(
                TriggerSubscriber::MetricsConfigStart,
                callback_listener.create_callback(),
            )
            .await;

        Arc::clone(&trigger).activate(ACTIVATION_ID).await;

        callback_listener.wait_for_callback_fired().await;
        callback_listener.wait_for_callback_fired().await;

        // Sleep to make sure no extra firings happen
        tokio::time::sleep(INTERVAL * 2).await;
        assert_eq!(callback_listener.get_fired_count(), 2);
    }
}
