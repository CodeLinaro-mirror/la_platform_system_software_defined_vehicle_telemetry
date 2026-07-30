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
use futures::future::BoxFuture;
use log::error;
use sdv_debug_utils::DumpStateReporter;
use sdv_telemetry_expr::node::Node;
use sdv_telemetry_expr::node_error::NodeEvaluationError;
use sdv_telemetry_expr::node_evaluation_context::NodeEvaluationContext;
use sdv_telemetry_expr::node_value::NodeValue;
use sdv_telemetry_utils::countdown_latch::Level;
use sdv_telemetry_utils::countdown_latch::MultiLevelCountdownLatch;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;

use super::Trigger;
use super::TriggerCallbackFn;
use super::TriggerSubscriber;
use super::base::BaseTrigger;
use crate::metrics_config_orchestrator::async_event_processor::AsyncEventHandler;
use crate::metrics_config_orchestrator::async_event_processor::AsyncEventProcessor;
use crate::metrics_config_orchestrator::error_status_codes::ErrorStatusCodes;
use crate::metrics_config_orchestrator::node_evaluation_context_factory::NodeEvaluationContextFactory;
use crate::metrics_config_orchestrator::subscription_manager::Activatable;
use crate::metrics_config_orchestrator::subscription_manager::ActivationId;
use crate::metrics_config_orchestrator::trigger::condition_checker::ConditionChecker;
use crate::metrics_config_orchestrator::trigger::condition_checker::ConstantConditionChecker;
use crate::metrics_config_orchestrator::trigger::condition_checker::EdgeConditionChecker;
use crate::metrics_config_orchestrator::trigger::condition_checker::EvaluatedFirstValuePolicy;
use crate::metrics_config_orchestrator::trigger::condition_checker::PreviousValueRelationalConditionChecker;
use crate::metrics_config_uuid::MetricsConfigUuid;
use crate::status_reporter::StatusReporter;

use google_sdv_telemetry::aidl::google::sdv::telemetry::status::StatusDetails::ConditionalTriggerErrorDetails::ConditionalTriggerErrorDetails;
use google_sdv_telemetry::aidl::google::sdv::telemetry::status::StatusDetails::StatusDetails;

#[derive(Clone)]
#[cfg_attr(test, derive(Debug, Default, Eq, PartialEq))]
pub(crate) struct EdgeOptions {
    pub(crate) min_duration: Duration,
    pub(crate) require_exact: bool,
}

// Represents how the very first value should be handled for condition checkers which compare two
// subsequent values.
pub(crate) enum FirstValuePolicy {
    Skip,
    FireTrigger,
    CompareTo { node: Arc<Node> },
}

#[derive(strum_macros::Display)]
#[strum(serialize_all = "title_case")]
#[cfg_attr(test, derive(Debug, Eq, PartialEq))]
pub(crate) enum ConditionType {
    /// Compares values using the LT relational operator.
    RisingEdge {
        rising_options: EdgeOptions,
        first_value_policy: FirstValuePolicy,
    },
    /// Compares values using the GT relational operator.
    FallingEdge {
        falling_options: EdgeOptions,
        first_value_policy: FirstValuePolicy,
    },
    /// Compares values using the LT and GT relational operators.
    BothEdges {
        rising_options: EdgeOptions,
        falling_options: EdgeOptions,
        first_value_policy: FirstValuePolicy,
    },
    /// Compares values using the NOT_EQ relational operator.
    AllChanges {
        first_value_policy: FirstValuePolicy,
    },
    IsTrue,
    IsFalse,
}

#[derive(strum_macros::Display)]
#[strum(serialize_all = "title_case")]
pub(super) enum ConditionalTriggerState {
    Inactive,
    Active {
        // Processor of incoming events.
        _event_processor: AsyncEventProcessor,
    },
}

pub(crate) struct ConditionalTrigger {
    base: BaseTrigger,
    state: AsyncMutex<ConditionalTriggerState>,
    condition_type: ConditionType,
    node_evaluation_context_factory: Arc<dyn NodeEvaluationContextFactory>,
    selector_expression: Arc<Node>,
    status_reporter: Arc<StatusReporter>,
    subscriber: TriggerSubscriber,
    triggers: Vec<Arc<dyn Trigger>>,
}

#[async_trait]
impl Trigger for ConditionalTrigger {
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

impl DumpStateReporter for ConditionalTrigger {
    fn dump(
        &self,
        writer: &mut dyn std::io::Write,
        _args: &[&std::ffi::CStr],
    ) -> Result<(), std::io::Error> {
        write!(
            writer,
            "[{}] '{}', conditional trigger of type {}, based on [{}] triggers",
            self.state.blocking_lock(),
            self.get_name(),
            self.condition_type,
            self.triggers
                .iter()
                .map(|t| format!("'{}'", t.get_name()))
                .collect::<Vec<_>>()
                .join(", "),
        )?;
        Ok(())
    }
}

#[async_trait]
impl Activatable<TriggerSubscriber, Arc<NodeEvaluationContext>> for ConditionalTrigger {
    async fn activate(self: Arc<Self>, activation_id: ActivationId) {
        // Lock state mutex and hold it until the state transition is complete.
        let mut state_lock = self.state.lock().await;
        assert!(
            matches!(*state_lock, ConditionalTriggerState::Inactive),
            "Unable to activate trigger {}: it's in {} state",
            self.get_name(),
            state_lock
        );

        let (sender, receiver) = mpsc::unbounded_channel();
        for trigger in &self.triggers {
            let self_reference = Arc::downgrade(&self);
            let sender_clone = sender.clone();
            Arc::clone(trigger)
                .subscribe(
                    &self.subscriber,
                    Box::new(move |context, compute_order, countdown_latch| {
                        // Synchronously evaluate selector expression and enqueue the result.
                        let Some(self_clone) = self_reference.upgrade() else {
                            return;
                        };
                        // TODO: b/426508179 - it's currently not perfectly correct that conditional
                        // triggers do not wait until aggregation publishers with the same parent
                        // trigger perform their aggregations.
                        // As we don't want to potentially block the execution by waiting for
                        // countdown_latch.wait(compute_order), conditional trigger computation
                        // should be refactored to be performed in a separate task, but still
                        // considering that AsyncEventProcessor is specifically used to avoid random
                        // order of tokio tasks execution
                        let evaluation_result =
                            self_clone.selector_expression.evaluate(Arc::clone(&context));
                        // Sending fails only if the event processor was dropped (i.e., when the trigger is deactivated); ignore the error.
                        let _: Result<(), _> = sender_clone.send((
                            evaluation_result,
                            context,
                            compute_order,
                            countdown_latch,
                        ));
                    }),
                )
                .await;
        }

        let condition_checker = match &self.condition_type {
            ConditionType::RisingEdge { rising_options, first_value_policy } => {
                let weak_conditional_trigger = Arc::downgrade(&self);
                let evaluated_policy = self.evaluate_first_value_policy(first_value_policy).await;
                Box::new(EdgeConditionChecker::new_rising_edge(
                    rising_options.clone(),
                    evaluated_policy,
                    move |context| {
                        let Some(conditional_trigger) = weak_conditional_trigger.upgrade() else {
                            return;
                        };
                        tokio::spawn(async move {
                            conditional_trigger.base.fire_trigger(activation_id, context).await;
                        });
                    },
                    Arc::clone(&self.node_evaluation_context_factory),
                )) as Box<dyn ConditionChecker>
            }
            ConditionType::FallingEdge { falling_options, first_value_policy } => {
                let weak_conditional_trigger = Arc::downgrade(&self);
                let evaluated_policy = self.evaluate_first_value_policy(first_value_policy).await;
                Box::new(EdgeConditionChecker::new_falling_edge(
                    falling_options.clone(),
                    evaluated_policy,
                    move |context| {
                        let Some(conditional_trigger) = weak_conditional_trigger.upgrade() else {
                            return;
                        };
                        tokio::spawn(async move {
                            conditional_trigger.base.fire_trigger(activation_id, context).await;
                        });
                    },
                    Arc::clone(&self.node_evaluation_context_factory),
                )) as Box<dyn ConditionChecker>
            }
            ConditionType::BothEdges { rising_options, falling_options, first_value_policy } => {
                let weak_conditional_trigger = Arc::downgrade(&self);
                let evaluated_policy = self.evaluate_first_value_policy(first_value_policy).await;
                Box::new(EdgeConditionChecker::new_both_edges(
                    rising_options.clone(),
                    falling_options.clone(),
                    evaluated_policy,
                    move |context| {
                        let Some(conditional_trigger) = weak_conditional_trigger.upgrade() else {
                            return;
                        };
                        tokio::spawn(async move {
                            conditional_trigger.base.fire_trigger(activation_id, context).await;
                        });
                    },
                    Arc::clone(&self.node_evaluation_context_factory),
                )) as Box<dyn ConditionChecker>
            }
            ConditionType::AllChanges { first_value_policy } => {
                let policy = self.evaluate_first_value_policy(first_value_policy).await;
                Box::new(PreviousValueRelationalConditionChecker::new_all_changes(policy))
                    as Box<dyn ConditionChecker>
            }
            ConditionType::IsTrue => Box::new(ConstantConditionChecker::new_is_true_or_non_zero())
                as Box<dyn ConditionChecker>,
            ConditionType::IsFalse => Box::new(ConstantConditionChecker::new_is_false_or_zero())
                as Box<dyn ConditionChecker>,
        };

        struct ConditionalTriggerHandler {
            activation_id: ActivationId,
            conditional_trigger: Weak<ConditionalTrigger>,
            condition_checker: Box<dyn ConditionChecker>,
        }

        #[async_trait]
        impl
            AsyncEventHandler<(
                BoxFuture<'static, Result<NodeValue, NodeEvaluationError>>,
                Arc<NodeEvaluationContext>,
                Level,
                MultiLevelCountdownLatch,
            )> for ConditionalTriggerHandler
        {
            async fn handle(
                &mut self,
                (evaluation_result, context, compute_order, countdown_latch): (
                    BoxFuture<'static, Result<NodeValue, NodeEvaluationError>>,
                    Arc<NodeEvaluationContext>,
                    Level,
                    MultiLevelCountdownLatch,
                ),
            ) {
                if let Some(conditional_trigger) = self.conditional_trigger.upgrade() {
                    conditional_trigger
                        .on_new_message(
                            self.activation_id,
                            evaluation_result,
                            context,
                            self.condition_checker.as_mut(),
                        )
                        .await;
                };
                countdown_latch.count_down(compute_order).await;
            }
        }

        let event_processor = AsyncEventProcessor::new(
            UnboundedReceiverStream::new(receiver),
            ConditionalTriggerHandler {
                activation_id,
                conditional_trigger: Arc::downgrade(&self),
                condition_checker,
            },
        );

        // Set the new state and release the mutex.
        *state_lock = ConditionalTriggerState::Active { _event_processor: event_processor };
    }

    async fn deactivate(&self) {
        // Lock state mutex and hold it until the state transition is complete.
        let mut state_lock = self.state.lock().await;
        assert!(
            matches!(*state_lock, ConditionalTriggerState::Active { .. }),
            "Unable to deactivate trigger {}: it's in {} state",
            self.get_name(),
            state_lock
        );

        for trigger in &self.triggers {
            trigger.unsubscribe(&self.subscriber).await;
        }

        // Set the new state and release the mutex.
        *state_lock = ConditionalTriggerState::Inactive;
    }
}

impl ConditionalTrigger {
    pub(crate) fn new(
        name: String,
        condition_type: ConditionType,
        metrics_config_uuid: MetricsConfigUuid,
        selector_expression: Arc<Node>,
        triggers: Vec<Arc<dyn Trigger>>,

        // Dependencies
        node_evaluation_context_factory: Arc<dyn NodeEvaluationContextFactory>,
        status_reporter: Arc<StatusReporter>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|me: &Weak<Self>| Self {
            base: BaseTrigger::new(
                name.clone(),
                metrics_config_uuid,
                Weak::clone(me) as Weak<dyn Activatable<_, _>>,
            ),
            state: ConditionalTriggerState::Inactive.into(),
            condition_type,
            node_evaluation_context_factory,
            selector_expression,
            status_reporter,
            subscriber: TriggerSubscriber::ConditionalTrigger { name },
            triggers,
        })
    }

    /// A callback to handle a new message generated from the selector expression as a result of
    /// a fire event from conditional trigger's associated parent trigger.
    async fn on_new_message(
        &self,
        activation_id: ActivationId,
        evaluation_result: BoxFuture<'static, Result<NodeValue, NodeEvaluationError>>,
        context: Arc<NodeEvaluationContext>,
        condition_checker: &mut dyn ConditionChecker,
    ) {
        let node_value = match evaluation_result.await {
            Ok(node_value) => node_value,
            Err(err) => {
                let trigger_name = self.get_name().to_owned();
                let metrics_config_uuid = self.get_metrics_config_uuid().to_owned();
                self.status_reporter.report(err.get_status_code(),
                    format!("Metrics config {metrics_config_uuid} conditional trigger '{trigger_name}' failed to evaluate condition: {err}"),
                    StatusDetails::ConditionalTriggerErrorDetails(ConditionalTriggerErrorDetails {
                        metricsConfigUUID: metrics_config_uuid.to_string(),
                        triggerName: trigger_name,
                    }));
                return;
            }
        };

        let condition_result = match condition_checker.check(node_value) {
            Ok(condition_result) => condition_result,
            Err(err) => {
                error!("Failed to perform comparison for trigger {}: {err:#}", self.get_name());
                return;
            }
        };

        if condition_result {
            self.base.fire_trigger(activation_id, context).await;
        }
    }

    async fn evaluate_first_value_policy(
        &self,
        policy: &FirstValuePolicy,
    ) -> EvaluatedFirstValuePolicy {
        match policy {
            FirstValuePolicy::Skip => EvaluatedFirstValuePolicy::Skip,
            FirstValuePolicy::FireTrigger => EvaluatedFirstValuePolicy::FireTrigger,
            FirstValuePolicy::CompareTo { node } => {
                match node.evaluate(self.node_evaluation_context_factory.create().into()).await {
                    Ok(NodeValue::None) => EvaluatedFirstValuePolicy::Skip,
                    Ok(value) => EvaluatedFirstValuePolicy::CompareTo { value },
                    Err(err) => {
                        let trigger_name = self.get_name().to_owned();
                        let metrics_config_uuid = self.get_metrics_config_uuid().to_owned();
                        self.status_reporter.report(
                            err.get_status_code(),
                            format!(
                                "Metrics config {metrics_config_uuid} conditional trigger '{trigger_name}' \
                                failed to evaluate initial expression: {err}"
                            ),
                            StatusDetails::ConditionalTriggerErrorDetails(
                                ConditionalTriggerErrorDetails {
                                    metricsConfigUUID: metrics_config_uuid.to_string(),
                                    triggerName: trigger_name,
                                },
                            ),
                        );
                        EvaluatedFirstValuePolicy::Skip
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use anyhow::anyhow;
    use futures::FutureExt;
    use google_sdv_telemetry::aidl::google::sdv::telemetry::status::TelemetryServiceStatus::TelemetryServiceStatus;
    use google_sdv_telemetry::aidl::google::sdv::telemetry::status::TelemetryServiceStatusCodes::TelemetryServiceStatusCodes as StatusCodes;
    use googletest::assert_that;
    use googletest::expect_that;
    use googletest::matchers::contains_substring;
    use googletest::matchers::eq;
    use googletest::matchers::none;
    use googletest::matchers::pat;
    use googletest::matchers::result_of;
    use googletest::matchers::some;
    use protobuf::MessageDyn;
    use protobuf::reflect::ReflectEqMode;
    use protobuf::well_known_types::wrappers::BoolValue;
    use protobuf::well_known_types::wrappers::Int32Value;
    use sdv_telemetry_expr::dynamic_message::DynamicMessage;
    use sdv_telemetry_expr::mock::MockMessageProvider;
    use sdv_telemetry_expr::node::MessageSource;
    use sdv_telemetry_expr::node::Node;
    use sdv_telemetry_expr::node_error::MessageProviderError;
    use sdv_telemetry_platform_abstraction_layer::new_stub_pal;
    use sdv_telemetry_proto_rust::expression::combination_node::Operator as OperatorProto;
    use sdv_telemetry_proto_rust::expression::combination_node::RelationalOperator;
    use sdv_telemetry_service_publisher_accessor::ServicePublisherAccessorError;
    use sdv_telemetry_test_utils::msg_dyn_eq;
    use sdv_telemetry_test_utils::oneshot_callback;
    use sdv_telemetry_test_utils::parameterized_test;
    use sdv_telemetry_utils::conversions::u32_into_usize;
    use std::collections::HashMap;
    use std::future;
    use std::sync::LazyLock;
    use tokio::time::Duration;
    use tokio::time::timeout;

    use crate::StatusReporter;
    use crate::metrics_config_orchestrator::node_evaluation_context_factory::NodeEvaluationContextFactoryImpl;
    use crate::metrics_config_orchestrator::protobuf_dynamic_message::ProtobufDynamicMessage;
    use crate::metrics_config_orchestrator::trigger::mock::MockCallbackListener;
    use crate::metrics_config_orchestrator::trigger::mock::MockSubscriptionManager;
    use crate::metrics_config_orchestrator::trigger::mock::MockTrigger;

    const TRIGGER_NAME: &str = "trigger";
    const PARENT_TRIGGER_NAME: &str = "parent_trigger";
    const PUBLISHER_NAME: &str = "publisher";
    const ACTIVATION_ID: ActivationId = ActivationId::new(3);
    const ERROR_MESSAGE: &str = "Error 42";

    static CONFIG_UUID: LazyLock<MetricsConfigUuid> =
        LazyLock::new(|| "01bf0754-df95-46bb-bb35-522b6af66600".parse().unwrap());
    static FALSE_MSG: LazyLock<Arc<dyn MessageDyn>> =
        LazyLock::new(|| Arc::new(BoolValue { value: false, ..Default::default() }));
    static TRUE_MSG: LazyLock<Arc<dyn MessageDyn>> =
        LazyLock::new(|| Arc::new(BoolValue { value: true, ..Default::default() }));
    static INT_0_MSG: LazyLock<Arc<dyn MessageDyn>> =
        LazyLock::new(|| Arc::new(Int32Value { value: 0, ..Default::default() }));
    static INT_1_MSG: LazyLock<Arc<dyn MessageDyn>> =
        LazyLock::new(|| Arc::new(Int32Value { value: 1, ..Default::default() }));
    static INT_2_MSG: LazyLock<Arc<dyn MessageDyn>> =
        LazyLock::new(|| Arc::new(Int32Value { value: 2, ..Default::default() }));

    impl std::fmt::Debug for FirstValuePolicy {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Skip => write!(f, "Skip"),
                Self::FireTrigger => write!(f, "FireTrigger"),
                Self::CompareTo { node: _ } => write!(f, "CompareTo"),
            }
        }
    }

    impl PartialEq for FirstValuePolicy {
        fn eq(&self, other: &Self) -> bool {
            match (self, other) {
                (Self::Skip, Self::Skip) => true,
                (Self::FireTrigger, Self::FireTrigger) => true,
                (Self::CompareTo { node: n1 }, Self::CompareTo { node: n2 }) => Arc::ptr_eq(n1, n2),
                _ => false,
            }
        }
    }

    impl Eq for FirstValuePolicy {}

    fn create_field_node(field_name: String, message_provider: Arc<MockMessageProvider>) -> Node {
        Node::FieldLeaf {
            source: MessageSource::Publisher {
                publisher_name: PUBLISHER_NAME.to_owned(),
                message_provider,
            },
            fields: vec![field_name],
        }
    }

    fn create_valid_conditional_trigger(
        condition_type: ConditionType,
        parent_trigger: Option<Arc<MockTrigger>>,
    ) -> (Arc<ConditionalTrigger>, Arc<MockMessageProvider>, Arc<MockTrigger>) {
        let parent_trigger = parent_trigger.unwrap_or_else(|| {
            Arc::new(MockTrigger::new_for_subscriber(
                PARENT_TRIGGER_NAME.to_owned(),
                *CONFIG_UUID,
                TriggerSubscriber::ConditionalTrigger { name: TRIGGER_NAME.to_owned() },
            ))
        });
        let message_provider = Arc::new(MockMessageProvider::new());
        let trigger = ConditionalTrigger::new(
            TRIGGER_NAME.to_owned(),
            condition_type,
            *CONFIG_UUID,
            Arc::new(create_field_node("value".to_owned(), Arc::clone(&message_provider))),
            vec![Arc::<MockTrigger>::clone(&parent_trigger)],
            Arc::new(NodeEvaluationContextFactoryImpl::new(new_stub_pal())),
            Arc::new(StatusReporter::new(|err| panic!("Unexpected error: {err:?}"))),
        );

        (trigger, message_provider, parent_trigger)
    }

    fn create_valid_conditional_trigger_with_mock_subscription_manager(
        condition_type: ConditionType,
        parent_trigger: Option<Arc<MockTrigger>>,
    ) -> (
        Arc<ConditionalTrigger>,
        Arc<MockMessageProvider>,
        Arc<MockTrigger>,
        MockSubscriptionManager,
    ) {
        let (trigger, message_provider, parent_trigger) =
            create_valid_conditional_trigger(condition_type, parent_trigger);

        let mut trigger = Arc::into_inner(trigger).unwrap();
        let subscription_manager = MockSubscriptionManager::new();
        trigger.base.subscription_manager = Box::new(subscription_manager.clone());

        (Arc::new(trigger), message_provider, parent_trigger, subscription_manager)
    }

    async fn setup_active_conditional_trigger(
        condition_type: ConditionType,
    ) -> (
        Arc<ConditionalTrigger>,
        Arc<MockMessageProvider>,
        Arc<MockTrigger>,
        Arc<MockCallbackListener<(ActivationId, Arc<NodeEvaluationContext>)>>,
    ) {
        let (trigger, message_provider, parent_trigger, subscription_manager) =
            create_valid_conditional_trigger_with_mock_subscription_manager(condition_type, None);

        let callback_listener = Arc::new(MockCallbackListener::new());
        subscription_manager
            .subscribe_for_test(
                TriggerSubscriber::MetricsConfigStart,
                callback_listener.create_callback(),
            )
            .await;

        Arc::clone(&trigger).activate(ACTIVATION_ID).await;

        (trigger, message_provider, parent_trigger, callback_listener)
    }

    #[test]
    fn default_edge_options_are_equivalent_to_no_options() {
        assert_eq!(
            EdgeOptions::default(),
            EdgeOptions { min_duration: Duration::ZERO, require_exact: false }
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn activate_subscribes_to_parents() {
        let parent_trigger1 = Arc::new(MockTrigger::new_for_subscriber(
            PARENT_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::ConditionalTrigger { name: TRIGGER_NAME.to_owned() },
        ));
        let parent_trigger2 = Arc::new(MockTrigger::new_for_subscriber(
            PARENT_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::ConditionalTrigger { name: TRIGGER_NAME.to_owned() },
        ));
        let message_provider = Arc::new(MockMessageProvider::new());
        let trigger = ConditionalTrigger::new(
            TRIGGER_NAME.to_owned(),
            ConditionType::AllChanges { first_value_policy: FirstValuePolicy::Skip },
            *CONFIG_UUID,
            Arc::new(create_field_node("value".to_owned(), Arc::clone(&message_provider))),
            vec![
                Arc::<MockTrigger>::clone(&parent_trigger1),
                Arc::<MockTrigger>::clone(&parent_trigger2),
            ],
            Arc::new(NodeEvaluationContextFactoryImpl::new(new_stub_pal())),
            Arc::new(StatusReporter::new(|err| panic!("Unexpected error: {err:?}"))),
        );
        let mut trigger = Arc::into_inner(trigger).unwrap();
        let subscription_manager = MockSubscriptionManager::new();
        trigger.base.subscription_manager = Box::new(subscription_manager.clone());
        let trigger = Arc::new(trigger);

        let callback_listener = Arc::new(MockCallbackListener::new());
        subscription_manager
            .subscribe_for_test(
                TriggerSubscriber::MetricsConfigStart,
                callback_listener.create_callback(),
            )
            .await;
        Arc::clone(&trigger).activate(ACTIVATION_ID).await;

        let msg1 = Arc::new(ProtobufDynamicMessage::new(Arc::new(Int32Value {
            value: 1,
            ..Default::default()
        })));
        let msg2 = Arc::new(ProtobufDynamicMessage::new(Arc::new(Int32Value {
            value: 2,
            ..Default::default()
        })));

        // Set the first message and fire the first parent trigger.
        message_provider
            .set_next_result(future::ready(Ok(Some(msg1 as Arc<dyn DynamicMessage>))).boxed());
        parent_trigger1.fire().await;

        // Set a different message and fire the second parent trigger.
        message_provider
            .set_next_result(future::ready(Ok(Some(msg2 as Arc<dyn DynamicMessage>))).boxed());
        parent_trigger2.fire().await;

        // Wait for trigger to fire once.
        callback_listener.wait_for_callback_fired().await;

        // Verify that the trigger fired once.
        assert_eq!(callback_listener.get_fired_count(), 1);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn fire_manually_inactive_does_nothing() {
        let (trigger, _, _, subscription_manager) =
            create_valid_conditional_trigger_with_mock_subscription_manager(
                ConditionType::IsTrue,
                None,
            );

        let context = Arc::new(NodeEvaluationContext::new(None));
        trigger.fire_manually(context).await;

        assert_eq!(subscription_manager.get_notify_count(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn fire_manually_notifies_subscriber() {
        let (trigger, _message_provider, _parent_trigger, subscription_manager) =
            create_valid_conditional_trigger_with_mock_subscription_manager(
                ConditionType::IsTrue,
                None,
            );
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
    async fn shares_context_across_subscribers() {
        let parent_trigger = Arc::new(MockTrigger::new_for_subscriber(
            PARENT_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::ConditionalTrigger { name: TRIGGER_NAME.to_owned() },
        ));
        let parent_context = Arc::new(NodeEvaluationContext::new(None));
        let message_provider = Arc::new(MockMessageProvider::new());
        let trigger = ConditionalTrigger::new(
            TRIGGER_NAME.to_owned(),
            ConditionType::IsTrue,
            *CONFIG_UUID,
            Arc::new(create_field_node("value".to_owned(), Arc::clone(&message_provider))),
            vec![Arc::<MockTrigger>::clone(&parent_trigger)],
            Arc::new(NodeEvaluationContextFactoryImpl::new(new_stub_pal())),
            Arc::new(StatusReporter::new(|err| panic!("Unexpected error: {err:?}"))),
        );

        let callback_listener1 = Arc::new(MockCallbackListener::new());
        let callback_listener2 = Arc::new(MockCallbackListener::new());

        Arc::clone(&trigger)
            .subscribe(&TriggerSubscriber::MetricsConfigStart, callback_listener1.create_callback())
            .await;
        Arc::clone(&trigger)
            .subscribe(&TriggerSubscriber::MetricsConfigEnd, callback_listener2.create_callback())
            .await;

        let msg = Arc::new(ProtobufDynamicMessage::new(Arc::new(Int32Value {
            value: 1,
            ..Default::default()
        })));
        message_provider
            .set_next_result(future::ready(Ok(Some(msg as Arc<dyn DynamicMessage>))).boxed());
        parent_trigger.fire_with_context(Arc::clone(&parent_context)).await;

        let child_context1 = callback_listener1.wait_for_callback_fired().await;
        let child_context2 = callback_listener2.wait_for_callback_fired().await;

        assert_eq!(callback_listener1.get_fired_count(), 1);
        assert_eq!(callback_listener2.get_fired_count(), 1);
        assert!(Arc::ptr_eq(&parent_context, &child_context1));
        assert!(Arc::ptr_eq(&parent_context, &child_context2));
    }

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[googletest::test]
        #[tokio::test]
        activate,

        |condition_type, messages: &[Option<&'static Arc<dyn MessageDyn>>], expected: &[&'static Arc<dyn MessageDyn>]| async move {
            let (_trigger, message_provider, parent_trigger, callback_listener) =
                setup_active_conditional_trigger(condition_type).await;

            let mut ctx_to_msg_map = HashMap::new();
            for msg in messages {
                message_provider.set_next_result(future::ready(Ok(
                    msg.map(|msg| Arc::new(ProtobufDynamicMessage::new(Arc::clone(msg))) as Arc<dyn DynamicMessage>)
                )).boxed());

                let context = NodeEvaluationContext::new(None);
                if let Some(msg) = msg {
                    assert_that!(ctx_to_msg_map.insert(context.root_id(), msg.as_ref()), none());
                }
                parent_trigger.fire_with_context(context.into()).await;
            }

            for msg in expected {
                expect_that!(
                    callback_listener.wait_for_callback_fired().await,
                    (
                        eq(&ACTIVATION_ID),
                        result_of!(
                            |context: &Arc<NodeEvaluationContext>| ctx_to_msg_map
                                .get(&context.root_id())
                                .copied(),
                            some(msg_dyn_eq(msg.as_ref(), &ReflectEqMode::default()))
                        )
                    )
                );
            }
            expect_that!(u32_into_usize(callback_listener.get_fired_count()), eq(expected.len()));
        },

        all_changes:      (ConditionType::AllChanges { first_value_policy: FirstValuePolicy::Skip }, &[Some(&INT_1_MSG), /* change */ Some(&INT_2_MSG), /* no change */ Some(&INT_2_MSG)], &[&INT_2_MSG],),
        all_changes_fire_initial: (ConditionType::AllChanges { first_value_policy: FirstValuePolicy::FireTrigger }, &[Some(&INT_1_MSG), /* change */ Some(&INT_2_MSG), /* no change */ Some(&INT_2_MSG)], &[&INT_1_MSG, &INT_2_MSG],),
        all_changes_none_first: (ConditionType::AllChanges { first_value_policy: FirstValuePolicy::Skip }, &[None], &[]),
        all_changes_none_first_fire_initial: (ConditionType::AllChanges { first_value_policy: FirstValuePolicy::FireTrigger }, &[None], &[]),
        all_changes_none_between_change: (ConditionType::AllChanges { first_value_policy: FirstValuePolicy::Skip }, &[Some(&INT_1_MSG), None, /* change */ Some(&INT_2_MSG)], &[&INT_2_MSG],),
        all_changes_none_between_change_fire_initial: (ConditionType::AllChanges { first_value_policy: FirstValuePolicy::FireTrigger }, &[Some(&INT_1_MSG), None, /* change */ Some(&INT_2_MSG)], &[&INT_1_MSG, &INT_2_MSG],),
        all_changes_none_between_no_change: (ConditionType::AllChanges { first_value_policy: FirstValuePolicy::Skip }, &[Some(&INT_1_MSG), None, /* no change */ Some(&INT_1_MSG)], &[],),
        all_changes_none_between_no_change_fire_initial: (ConditionType::AllChanges { first_value_policy: FirstValuePolicy::FireTrigger }, &[Some(&INT_1_MSG), None, /* no change */ Some(&INT_1_MSG)], &[&INT_1_MSG],),

        both_edges: (ConditionType::BothEdges { rising_options: EdgeOptions::default(), falling_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::Skip }, &[Some(&INT_2_MSG), /* falling */ Some(&INT_1_MSG), /* rising */ Some(&INT_2_MSG)], &[&INT_1_MSG, &INT_2_MSG],),

        rising_edge: (ConditionType::RisingEdge { rising_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::Skip }, &[Some(&INT_2_MSG), /* falling */ Some(&INT_1_MSG), /* rising */ Some(&INT_2_MSG)], &[&INT_2_MSG],),
        rising_edge_fire_initial: (ConditionType::RisingEdge { rising_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::FireTrigger }, &[Some(&INT_2_MSG), /* falling */ Some(&INT_1_MSG), /* rising */ Some(&INT_2_MSG)], &[&INT_2_MSG, &INT_2_MSG],),
        rising_edge_none_first: (ConditionType::RisingEdge { rising_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::Skip }, &[None], &[]),
        rising_edge_none_first_fire_initial: (ConditionType::RisingEdge { rising_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::FireTrigger }, &[None], &[]),
        rising_edge_none_between_edge: (ConditionType::RisingEdge { rising_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::Skip }, &[Some(&INT_1_MSG), None, /* change */ Some(&INT_2_MSG)], &[&INT_2_MSG],),
        rising_edge_none_between_edge_fire_initial: (ConditionType::RisingEdge { rising_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::FireTrigger }, &[Some(&INT_1_MSG), None, /* change */ Some(&INT_2_MSG)], &[&INT_1_MSG, &INT_2_MSG],),
        rising_edge_none_between_no_edge: (ConditionType::RisingEdge { rising_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::Skip }, &[Some(&INT_2_MSG), None, /* no change */ Some(&INT_1_MSG)], &[],),
        rising_edge_none_between_no_edge_fire_initial: (ConditionType::RisingEdge { rising_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::FireTrigger }, &[Some(&INT_2_MSG), None, /* no change */ Some(&INT_1_MSG)], &[&INT_2_MSG],),

        falling_edge: (ConditionType::FallingEdge { falling_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::Skip }, &[Some(&INT_1_MSG), /* rising */ Some(&INT_2_MSG), /* falling */ Some(&INT_1_MSG)], &[&INT_1_MSG],),
        falling_edge_fire_initial: (ConditionType::FallingEdge { falling_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::FireTrigger }, &[Some(&INT_1_MSG), /* rising */ Some(&INT_2_MSG), /* falling */ Some(&INT_1_MSG)], &[&INT_1_MSG, &INT_1_MSG],),
        falling_edge_none_first: (ConditionType::FallingEdge { falling_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::Skip }, &[None], &[]),
        falling_edge_none_first_fire_initial: (ConditionType::FallingEdge { falling_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::FireTrigger }, &[None], &[]),
        falling_edge_none_between_edge: (ConditionType::FallingEdge { falling_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::Skip }, &[Some(&INT_2_MSG), None, /* change */ Some(&INT_1_MSG)], &[&INT_1_MSG],),
        falling_edge_none_between_edge_fire_initial: (ConditionType::FallingEdge { falling_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::FireTrigger }, &[Some(&INT_2_MSG), None, /* change */ Some(&INT_1_MSG)], &[&INT_2_MSG, &INT_1_MSG],),
        falling_edge_none_between_no_edge: (ConditionType::FallingEdge { falling_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::Skip }, &[Some(&INT_1_MSG), None, /* no change */ Some(&INT_2_MSG)], &[],),
        falling_edge_none_between_no_edge_fire_initial: (ConditionType::FallingEdge { falling_options: EdgeOptions::default(), first_value_policy: FirstValuePolicy::FireTrigger }, &[Some(&INT_1_MSG), None, /* no change */ Some(&INT_2_MSG)], &[&INT_1_MSG],),

        is_true_bool_1:    (ConditionType::IsTrue, &[Some(&TRUE_MSG)], &[&TRUE_MSG],),
        is_true_bool_2:    (ConditionType::IsTrue, &[Some(&FALSE_MSG), Some(&TRUE_MSG), Some(&FALSE_MSG), Some(&TRUE_MSG)], &[&TRUE_MSG, &TRUE_MSG],),
        is_true_numeric_1: (ConditionType::IsTrue, &[Some(&INT_1_MSG)], &[&INT_1_MSG],),
        is_true_numeric_2: (ConditionType::IsTrue, &[Some(&INT_0_MSG), Some(&INT_1_MSG), Some(&INT_0_MSG), Some(&INT_1_MSG)], &[&INT_1_MSG, &INT_1_MSG],),
        is_true_none:      (ConditionType::IsTrue, &[None, Some(&TRUE_MSG), None, Some(&INT_1_MSG)], &[&TRUE_MSG, &INT_1_MSG],),

        is_false_bool_1:    (ConditionType::IsFalse, &[Some(&FALSE_MSG)], &[&FALSE_MSG],),
        is_false_bool_2:    (ConditionType::IsFalse, &[Some(&TRUE_MSG), Some(&FALSE_MSG), Some(&TRUE_MSG), Some(&FALSE_MSG)], &[&FALSE_MSG, &FALSE_MSG],),
        is_false_numeric_1: (ConditionType::IsFalse, &[Some(&INT_0_MSG)], &[&INT_0_MSG],),
        is_false_numeric_2: (ConditionType::IsFalse, &[Some(&INT_1_MSG), Some(&INT_0_MSG), Some(&INT_1_MSG), Some(&INT_0_MSG)], &[&INT_0_MSG, &INT_0_MSG],),
        is_false_none:      (ConditionType::IsFalse, &[None, Some(&FALSE_MSG), None, Some(&INT_0_MSG)], &[&FALSE_MSG, &INT_0_MSG],),
    );

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[googletest::test]
        #[tokio::test]
        activate_evaluates_initial_expression,

        |condition_type_factory: fn(&Arc<MockMessageProvider>) -> ConditionType,
         initial_provider_setup: fn(&Arc<MockMessageProvider>),
         message: &Arc<dyn MessageDyn>,
         fired_count: u32| async move {
            let initial_message_provider = Arc::new(MockMessageProvider::new());
            initial_provider_setup(&initial_message_provider);

            let condition_type = condition_type_factory(&initial_message_provider);

            let (trigger, message_provider, parent_trigger, subscription_manager) =
                create_valid_conditional_trigger_with_mock_subscription_manager(
                    condition_type,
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

            message_provider.set_next_result(future::ready(Ok(Some(
                Arc::new(ProtobufDynamicMessage::new(Arc::clone(message))) as Arc<dyn DynamicMessage>
            ))).boxed());
            parent_trigger.fire().await;

            // Wait up to 100ms for the callback to fire; whether it completes or times out, we verify the count below.
            let _: Result<_, _> = timeout(Duration::from_millis(100), callback_listener.wait_for_callback_fired()).await;

            assert_eq!(callback_listener.get_fired_count(), fired_count);
        },

        constant_leaf_node: (
            |_| ConditionType::RisingEdge {
                rising_options: EdgeOptions::default(),
                first_value_policy: FirstValuePolicy::CompareTo {
                    node: Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(0) }),
                }
            },
            |_| {},
            // 0 -> 1, rising edge
            &INT_1_MSG,
            1,
        ),
        constant_leaf_node_no_edge: (
            |_| ConditionType::RisingEdge {
                rising_options: EdgeOptions::default(),
                first_value_policy: FirstValuePolicy::CompareTo {
                    node: Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(2) }),
                }
            },
            |_| {},
            // 2 -> 1, no rising edge
            &INT_1_MSG,
            0,
        ),
        field_leaf_node: (
            |message_provider| ConditionType::FallingEdge {
                falling_options: EdgeOptions::default(),
                first_value_policy: FirstValuePolicy::CompareTo {
                    node: Arc::new(create_field_node("value".to_owned(), Arc::clone(message_provider))),
                }
            },
            |message_provider| {
                message_provider.set_next_result(future::ready(Ok(Some(
                    Arc::new(ProtobufDynamicMessage::new(Arc::clone(&*INT_2_MSG))) as Arc<dyn DynamicMessage>
                ))).boxed());
            },
            // 2 -> 1, falling edge
            &INT_1_MSG,
            1,
        ),
        field_leaf_node_no_edge: (
            |message_provider| ConditionType::FallingEdge {
                falling_options: EdgeOptions::default(),
                first_value_policy: FirstValuePolicy::CompareTo {
                    node: Arc::new(create_field_node("value".to_owned(), Arc::clone(message_provider))),
                }
            },
            |message_provider| {
                message_provider.set_next_result(future::ready(Ok(Some(
                    Arc::new(ProtobufDynamicMessage::new(Arc::clone(&*INT_1_MSG))) as Arc<dyn DynamicMessage>
                ))).boxed());
            },
            // 1 -> 1, no falling edge
            &INT_1_MSG,
            0,
        ),
        field_leaf_node_no_initial_message: (
            |message_provider| ConditionType::FallingEdge {
                falling_options: EdgeOptions::default(),
                first_value_policy: FirstValuePolicy::CompareTo {
                    node: Arc::new(create_field_node("value".to_owned(), Arc::clone(message_provider))),
                }
            },
            // no initial message
            |message_provider| {
                message_provider.set_next_result(future::ready(Ok(None)).boxed());
            },
            // the FirstValuePolicy should fallback to Skip
            &INT_1_MSG,
            0,
        ),
        combination_node: (
            |_| ConditionType::AllChanges {
                // evaluates to true
                first_value_policy: FirstValuePolicy::CompareTo {
                    node: Arc::new(Node::Combination {
                        operator: OperatorProto::RelationalOperator(RelationalOperator::EQ.into()),
                        left: Some(Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(5) })),
                        right: Some(Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(5) })),
                    }),
                },
            },
            |_| {},
            // true -> false, a change
            &FALSE_MSG,
            1,
        ),
        combination_node_no_change: (
            |_| ConditionType::AllChanges {
                // evaluates to false
                first_value_policy: FirstValuePolicy::CompareTo {
                    node: Arc::new(Node::Combination {
                        operator: OperatorProto::RelationalOperator(RelationalOperator::NOT_EQ.into()),
                        left: Some(Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(5) })),
                        right: Some(Arc::new(Node::ConstantLeaf { value: NodeValue::Int32(5) })),
                    }),
                },
            },
            |_| {},
            // false -> false, no change
            &FALSE_MSG,
            0,
        ),
    );

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn activate_handles_async_expression_result() {
        let (_trigger, message_provider, parent_trigger, callback_listener) =
            setup_active_conditional_trigger(ConditionType::IsTrue).await;

        let msg = Arc::new(Int32Value { value: 1, ..Default::default() });
        message_provider.set_next_result(
            future::ready(Ok(Some(
                Arc::new(ProtobufDynamicMessage::new(msg)) as Arc<dyn DynamicMessage>
            )))
            .boxed(),
        );
        parent_trigger.fire().await;
        callback_listener.wait_for_callback_fired().await;

        assert_eq!(callback_listener.get_fired_count(), 1);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    #[should_panic]
    async fn activate_active_panics() {
        let (trigger, _, _, _) = setup_active_conditional_trigger(ConditionType::AllChanges {
            first_value_policy: FirstValuePolicy::Skip,
        })
        .await;

        // Activate the trigger again.
        trigger.activate(ActivationId::new(1)).await;
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn deactivate_unsubscribes_from_parents() {
        let mut parent_trigger = MockTrigger::new_for_subscriber(
            PARENT_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::ConditionalTrigger { name: TRIGGER_NAME.to_owned() },
        );
        let callback_listener = Arc::new(MockCallbackListener::new());
        let callback_listener_clone = Arc::clone(&callback_listener);
        parent_trigger
            .set_unsubscribe_callback(move |_| callback_listener_clone.on_callback_fired(()));
        let (trigger, _, _, _) = create_valid_conditional_trigger_with_mock_subscription_manager(
            ConditionType::AllChanges { first_value_policy: FirstValuePolicy::Skip },
            Some(Arc::new(parent_trigger)),
        );

        // Activate the trigger.
        Arc::clone(&trigger).activate(ActivationId::new(1)).await;

        // Deactivate the trigger.
        trigger.deactivate().await;

        // Verify that the trigger was unsubscribed from once.
        assert_eq!(callback_listener.get_fired_count(), 1);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    #[should_panic]
    async fn deactivate_inactive_panics() {
        let (trigger, _, _, _) = create_valid_conditional_trigger_with_mock_subscription_manager(
            ConditionType::AllChanges { first_value_policy: FirstValuePolicy::Skip },
            None,
        );

        // Deactivate the trigger.
        trigger.deactivate().await;
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn on_new_message_reports_error() {
        let (trigger, message_provider, parent_trigger) = create_valid_conditional_trigger(
            ConditionType::AllChanges { first_value_policy: FirstValuePolicy::Skip },
            None,
        );

        let (tx, rx) = oneshot_callback();
        let mut trigger = Arc::into_inner(trigger).unwrap();
        trigger.status_reporter = Arc::new(StatusReporter::new(tx));
        let trigger = Arc::new(trigger);

        Arc::clone(&trigger).activate(ACTIVATION_ID).await;

        message_provider.set_next_result(
            future::ready(Err(MessageProviderError::MessageRetrievalError {
                e: ServicePublisherAccessorError::MessageRetrievalFailed(anyhow!(ERROR_MESSAGE)),
            }))
            .boxed(),
        );

        parent_trigger.fire().await;

        // Wait for error status to be delivered
        let status = rx.await;
        assert_that!(
            status,
            pat!(TelemetryServiceStatus {
                id: eq(&0),
                code: eq(&StatusCodes::METRICS_CONFIG_RUNTIME_SERVICE_MESSAGE_RETRIEVAL_ERROR),
                message: all!(
                    contains_substring("failed to evaluate condition"),
                    contains_substring(ERROR_MESSAGE)
                ),
                details: pat!(StatusDetails::ConditionalTriggerErrorDetails(pat!(
                    ConditionalTriggerErrorDetails {
                        metricsConfigUUID: eq(&CONFIG_UUID.to_string()),
                        triggerName: eq(TRIGGER_NAME),
                    }
                ))),
            })
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_node_fails_reports_error() {
        let initial_node_message_provider = Arc::new(MockMessageProvider::new());
        let (trigger, _, _) = create_valid_conditional_trigger(
            ConditionType::AllChanges {
                first_value_policy: FirstValuePolicy::CompareTo {
                    node: Arc::new(create_field_node(
                        "field".to_owned(),
                        Arc::clone(&initial_node_message_provider),
                    )),
                },
            },
            None,
        );

        initial_node_message_provider.set_next_result(
            future::ready(Err(MessageProviderError::MessageRetrievalError {
                e: ServicePublisherAccessorError::MessageRetrievalFailed(anyhow!(ERROR_MESSAGE)),
            }))
            .boxed(),
        );

        let (tx, rx) = oneshot_callback();
        let mut trigger = Arc::into_inner(trigger).unwrap();
        trigger.status_reporter = Arc::new(StatusReporter::new(tx));
        let trigger = Arc::new(trigger);

        Arc::clone(&trigger).activate(ACTIVATION_ID).await;

        // Wait for error status to be delivered
        let status = rx.await;
        assert_that!(
            status,
            pat!(TelemetryServiceStatus {
                id: eq(&0),
                code: eq(&StatusCodes::METRICS_CONFIG_RUNTIME_SERVICE_MESSAGE_RETRIEVAL_ERROR),
                message: all!(
                    contains_substring("failed to evaluate initial expression"),
                    contains_substring(ERROR_MESSAGE)
                ),
                details: pat!(StatusDetails::ConditionalTriggerErrorDetails(pat!(
                    ConditionalTriggerErrorDetails {
                        metricsConfigUUID: eq(&CONFIG_UUID.to_string()),
                        triggerName: eq(TRIGGER_NAME),
                    }
                ))),
            })
        );
    }
}
