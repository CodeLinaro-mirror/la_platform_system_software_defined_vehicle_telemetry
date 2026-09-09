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

mod async_event_processor;
mod descriptor_provider;
mod descriptor_provider_factory;
mod error_status_codes;
mod node_evaluation_context_factory;

pub(crate) mod message_builder;
mod message_builder_factory;
mod message_provider;
mod metrics_report_generator;
mod metrics_report_generator_factory;
mod node_value_dynamic_message;
mod protobuf_dynamic_message;
mod publisher;
mod publisher_factory;
mod service_adapter;
mod subscription_manager;
mod trigger;
mod trigger_factory;

use async_trait::async_trait;
use log::debug;
use parking_lot::Mutex;
use protobuf::reflect::MessageDescriptor;
use protobuf::well_known_types::timestamp::Timestamp;
use sdv_debug_utils::DumpStateReporter;
use sdv_telemetry_expr::dynamic_message::DynamicMessage;
use sdv_telemetry_expr::node_factory::NodeFactory;
use sdv_telemetry_expr::node_factory::NodeFactoryCreateContext;
use sdv_telemetry_expr::node_factory::NodeFactoryImpl;
use sdv_telemetry_expr::node_factory::NodeFactoryValidateContext;
use sdv_telemetry_expr::node_value::NodeValue;
use sdv_telemetry_expr::{
    node::Node, node_error::NodeError, node_evaluation_context::NodeEvaluationContext,
    node_value_type::NodeValueType,
};
use sdv_telemetry_platform_abstraction_layer::PlatformAbstractionLayer;
use sdv_telemetry_proto_rust::metrics_configuration::proto_message_builder::field_assignment::{
    Aggregated_field_value, AvgAggregation, CountAggregation, DeltaAggregation, MaxAggregation,
    MinAggregation, NoAggregation, StdDevAggregation, SumAggregation, VectorAggregation,
};
use sdv_telemetry_proto_rust::metrics_configuration::{
    MetricsConfig as MetricsConfigProto, MetricsReport, Source as SourceProto,
    Trigger as TriggerProto, metrics_report::ReportReason, source::Source_type as SourceTypeProto,
    trigger::Trigger_type as TriggerTypeProto,
};
use sdv_telemetry_service_publisher_accessor::ServicePublisherAccessor;
use sdv_telemetry_utils::collection_extension::HashMapExtension;
use sdv_telemetry_utils::countdown_latch::{Level, MultiLevelCountdownLatch};
use sdv_telemetry_utils::descriptor_utils::FileDescriptorsAndWkts;
use std::collections::{HashMap, HashSet};
use std::marker::Sync;
use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;

use self::descriptor_provider_factory::{
    DescriptorProviderFactory, DescriptorProviderFactoryError, DescriptorProviderFactoryImpl,
};
use self::message_builder_factory::MessageBuilderFactoryImpl;
use self::message_provider::MessageProviderImpl;
use self::metrics_report_generator::{MetricsReportGenerator, MetricsReportGeneratorImpl};
use self::metrics_report_generator_factory::{
    MetricsReportGeneratorFactory, MetricsReportGeneratorFactoryCreateContext,
    MetricsReportGeneratorFactoryError, MetricsReportGeneratorFactoryImpl,
    MetricsReportGeneratorFactoryValidateContext,
};
use self::node_evaluation_context_factory::{
    NodeEvaluationContextFactory, NodeEvaluationContextFactoryImpl,
};
use self::node_value_dynamic_message::NodeValueDynamicMessage;
use self::publisher::Publisher;
use self::publisher_factory::{
    PublisherFactory, PublisherFactoryCreateContext, PublisherFactoryError, PublisherFactoryImpl,
    PublisherFactoryValidateContext,
};
use self::service_adapter::ServiceAdapterImpl;
use self::trigger::{Trigger, TriggerSubscriber};
use self::trigger_factory::{
    TriggerFactory, TriggerFactoryCreateContext, TriggerFactoryError, TriggerFactoryImpl,
    TriggerFactoryValidateContext,
};
use crate::metrics_config_uuid::MetricsConfigUuid;
use crate::status_reporter::StatusReporter;

#[derive(Debug, Clone, PartialEq, Eq, Hash, strum_macros::Display)]
pub(crate) enum Dependency {
    #[strum(to_string = "Source({0})")]
    Source(String),
    #[strum(to_string = "Trigger({0})")]
    Trigger(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum_macros::Display)]
pub(crate) enum DependencyRef<'a> {
    #[strum(to_string = "Source({0})")]
    Source(&'a str),
    #[strum(to_string = "Trigger({0})")]
    Trigger(&'a str),
}

impl<'a> DependencyRef<'a> {
    pub(crate) fn into_owned(self) -> Dependency {
        match self {
            DependencyRef::Source(name) => Dependency::Source(name.to_owned()),
            DependencyRef::Trigger(name) => Dependency::Trigger(name.to_owned()),
        }
    }
}

/// Interface of a service that orchestrates lifecycle of Metrics Configurations.
#[async_trait]
pub trait MetricsConfigOrchestrator {
    /// get list of currently active metrics configs.
    fn get_active_metrics_config_uuids(&self) -> Vec<MetricsConfigUuid>;

    /// Initialize lifecycle of the specified Metrics Configuration.
    async fn initialize_config(
        &self,
        config: &MetricsConfigProto,
        owner_uid: Option<u32>,
    ) -> Result<(), MetricsConfigOrchestratorError>;

    /// Finish lifecycle of Metrics Configuration with the specified uuid.
    async fn finish_config(
        &self,
        config_uuid: &MetricsConfigUuid,
    ) -> Result<(), MetricsConfigOrchestratorError>;

    /// Verify that Metrics Configuration is valid.
    async fn validate_config(
        &self,
        config: &MetricsConfigProto,
    ) -> Result<(), MetricsConfigOrchestratorError>;
}

#[derive(thiserror::Error, Debug)]
pub(crate) enum MetricsConfigOrchestratorError {
    #[error("Cycle detected in the source and trigger dependency graph")]
    CycledSourcesTriggers,
    #[error("Duplicate definition of source {source_name}")]
    DuplicateSourceDefinition { source_name: String },
    #[error("Duplicate definition of trigger {trigger_name}")]
    DuplicateTriggerDefinition { trigger_name: String },
    #[error("Duplicate Metrics Config UUID: {uuid}")]
    DuplicateMetricsConfigUuid { uuid: MetricsConfigUuid },
    #[error("Duplicate definition of metrics report config {name}")]
    DuplicateMetricsReportConfigName { name: String },
    #[error("Invalid expression nodes. Reason: {e}")]
    InvalidExpressionNodes { e: NodeError },
    #[error("Invalid dependency: {dependency} doesn't exist")]
    InvalidDependency { dependency: Dependency },
    #[error("Invalid descriptor protos: {error}")]
    InvalidDescriptorProtos {
        #[from]
        error: protobuf::Error,
    },
    #[error("Invalid Metrics Config UUID format: {uuid}")]
    InvalidMetricsConfigUuid { uuid: String },
    #[error("Invalid definition for metrics report config {report_config_name}: {factory_error}")]
    InvalidMetricsReportConfig {
        report_config_name: String,
        factory_error: MetricsReportGeneratorFactoryError,
    },
    #[error("Unable to create DescriptorProvider because of an invalid source: {error}")]
    InvalidSourceAndDescriptorCombination {
        #[from]
        error: DescriptorProviderFactoryError,
    },
    #[error("Invalid definition for source {source_name}: {factory_error}")]
    InvalidSourceDefinition { source_name: String, factory_error: PublisherFactoryError },
    #[error("Invalid definition for trigger {trigger_name}: {factory_error}")]
    InvalidTriggerDefinition { trigger_name: String, factory_error: TriggerFactoryError },
    #[error("Metrics Config with UUID {uuid} not found")]
    MetricsConfigNotFound { uuid: MetricsConfigUuid },
    #[error("End trigger cannot be set if start trigger is not set")]
    NoStartTriggerDefined,
}

/// Struct for default implementation of MetricsConfigOrchestrator.
pub(super) struct MetricsConfigOrchestratorImpl {
    configs: Mutex<HashMap<MetricsConfigUuid, Arc<MetricsConfig>>>,
    descriptor_provider_factory: Box<dyn DescriptorProviderFactory>,
    metrics_report_generator_factory: Box<dyn MetricsReportGeneratorFactory>,
    node_factory: Box<dyn NodeFactory>,
    publisher_factory: Box<dyn PublisherFactory>,
    trigger_factory: Box<dyn TriggerFactory>,
    dump_manager: Arc<sdv_debug_utils::DebugManager>,

    /// Used to fetch data from service publishers
    service_publisher_manager: Arc<dyn ServicePublisherAccessor>,

    /// The function that is called when finish trigger of a Metrics Config is fired.
    finish_trigger_fired_callback: Arc<
        dyn Fn(MetricsConfigUuid, Arc<NodeEvaluationContext>, Level, MultiLevelCountdownLatch)
            + Send
            + Sync,
    >,

    /// The function that is called when a new Metrics Report is ready.
    report_ready_callback: Arc<dyn Fn(MetricsReport) + Send + Sync>,
}

pub(super) struct MetricsConfig {
    uuid: MetricsConfigUuid,
    state: AsyncMutex<MetricsConfigState>,
    metrics_report_generators: Vec<Arc<dyn MetricsReportGenerator>>,
    ordered_publisher_names: OrderedPublisherNames,
    publishers: HashMap<String, Arc<dyn Publisher>>,
    start_trigger: Option<Arc<dyn Trigger>>,
    end_trigger: Option<Arc<dyn Trigger>>,
    finish_trigger: Option<Arc<dyn Trigger>>,
    retain_aggregations_on_stop: bool,
}

impl DumpStateReporter for MetricsConfig {
    fn dump(
        &self,
        writer: &mut dyn std::io::Write,
        args: &[&std::ffi::CStr],
    ) -> Result<(), std::io::Error> {
        writeln!(writer, "UUID: {}", self.uuid)?;
        writeln!(writer, "State: {:?}", *self.state.blocking_lock())?;
        writeln!(writer, "Number of report generators: {}", self.metrics_report_generators.len())?;
        writeln!(writer, "Number of publishers: {}", self.publishers.len())?;
        for publisher in self.publishers.values() {
            publisher.dump(writer, args)?;
        }
        if let Some(start_trigger) = &self.start_trigger {
            write!(writer, "Start trigger: ")?;
            start_trigger.dump(writer, args)?;
            writeln!(writer)?;
        }
        if let Some(end_trigger) = &self.end_trigger {
            write!(writer, "End trigger: ")?;
            end_trigger.dump(writer, args)?;
            writeln!(writer)?;
        }
        if let Some(finish_trigger) = &self.finish_trigger {
            write!(writer, "Finish trigger: ")?;
            finish_trigger.dump(writer, args)?;
            writeln!(writer)?;
        }
        Ok(())
    }
}

/// Lifecycle state of the metrics config.
#[derive(Debug)]
pub(super) enum MetricsConfigState {
    /// Config is active and waiting for start trigger to fire.
    /// This is the initial state.
    NotStarted,
    /// Performing data collection and listening to end trigger.
    Running,
    /// Data collection finished and won't restart.
    /// This is the terminal state.
    Finished,
}

// Topologically sorted publisher names grouped by their required time of starting data collection
pub(super) struct OrderedPublisherNames {
    // Publishers that start data collection on config initialization. This includes publishers
    // that the start trigger depends on, or all publishers if no start trigger is defined.
    start_collection_on_init: Vec<String>,
    // Publishers that start data collection only after the start trigger fires.
    start_collection_on_start_trigger: Vec<String>,
}

enum DependencyContainer<'a> {
    Publisher { source_proto: &'a SourceProto },
    Trigger { trigger_proto: &'a TriggerProto },
}

#[async_trait]
impl MetricsConfigOrchestrator for MetricsConfigOrchestratorImpl {
    fn get_active_metrics_config_uuids(&self) -> Vec<MetricsConfigUuid> {
        self.configs.lock().keys().copied().collect()
    }

    async fn initialize_config(
        &self,
        config_proto: &MetricsConfigProto,
        _owner_uid: Option<u32>,
    ) -> Result<(), MetricsConfigOrchestratorError> {
        let activation_timestamp = Timestamp::now();

        let uuid = config_proto.uuid.parse().map_err(|_err| {
            MetricsConfigOrchestratorError::InvalidMetricsConfigUuid {
                uuid: config_proto.uuid.to_owned(),
            }
        })?;

        // Build the provided proto file descriptors
        let file_descriptors =
            FileDescriptorsAndWkts::try_from(config_proto.descriptor_protos.to_vec())?;

        // Create expression nodes.
        let message_provider = Arc::new(MessageProviderImpl::new());
        let descriptor_provider = self
            .descriptor_provider_factory
            .create(&file_descriptors, &config_proto.sources, &self.service_publisher_manager)
            .await?;
        let node_factory_context = NodeFactoryCreateContext {
            message_provider: Arc::<MessageProviderImpl>::clone(&message_provider),
            descriptor_provider: descriptor_provider.as_ref(),
            file_descriptors: &file_descriptors,
            dynamic_message_builder: |descriptor: MessageDescriptor,
                                      values: HashMap<String, NodeValue>|
             -> Box<dyn DynamicMessage> {
                Box::new(NodeValueDynamicMessage::new(descriptor, values))
            },
        };

        let (expression_nodes, node_types) =
            self.create_expression_nodes(config_proto, &node_factory_context)?;

        // Build graph of triggers and publishers dependencies for sorting them topologically
        let dependency_map = Self::build_dependency_map(config_proto)?;

        // A barrier used to hold incoming data until those who need to receive this data have
        // registered themselves, i.e. subscribed to the corresponding data sources. In particular,
        // a message can be received by a Service Publisher before the corresponding Data Trigger
        // has performed the subscription, which would lead to data loss.
        let subscription_waiter =
            MultiLevelCountdownLatch::builder().with_level(Level(0), 1).build();

        // Sort publisher and triggers topologically, iterate over sorted vector and create encapsulated objects.
        // Sorted order ensures that all dependencies of the entity are met by the time iterator reaches it.
        // Store topologically sorted list of publisher names in order to activate them in the topological order.
        let mut ordered_publisher_names = vec![];
        let (publishers, triggers) = Self::try_fold_topoligically_sorted_publishers_triggers(
            &dependency_map,
            // Create a rust Publisher object using already created Trigger objects to resolve dependencies.
            |source_proto, triggers| {
                let context = PublisherFactoryCreateContext {
                    file_descriptors: &file_descriptors,
                    nodes: &expression_nodes,
                    node_types: &node_types,
                    triggers,
                };
                ordered_publisher_names.push(source_proto.name.clone());
                self.publisher_factory
                    .create(uuid, source_proto, subscription_waiter.clone(), &context)
                    .map_err(|factory_error| {
                        MetricsConfigOrchestratorError::InvalidSourceDefinition {
                            source_name: source_proto.name.clone(),
                            factory_error,
                        }
                    })
            },
            // Create a rust Trigger object using already created Publisher and Trigger objects to resolve dependencies.
            |trigger_proto, publishers, triggers| {
                let context = TriggerFactoryCreateContext {
                    expression_nodes: &expression_nodes,
                    node_types: &node_types,
                    publishers,
                    triggers,
                };
                self.trigger_factory.create(uuid, trigger_proto, &context).map_err(
                    |factory_error| MetricsConfigOrchestratorError::InvalidTriggerDefinition {
                        trigger_name: trigger_proto.name.clone(),
                        factory_error,
                    },
                )
            },
        )?;

        // Create metrics report generators.
        let context = MetricsReportGeneratorFactoryCreateContext {
            config_activation_timestamp: &activation_timestamp,
            config_uuid: &uuid,
            config_version: config_proto.version,
            file_descriptors: &file_descriptors,
            nodes: &expression_nodes,
            node_types: &node_types,
            report_ready_callback: &self.report_ready_callback,
            triggers: &triggers,
        };
        let metrics_report_configs = config_proto.metrics_report_configs.iter().try_fold(
            HashMap::new(),
            |mut acc, proto| {
                let report_generator =
                    self.metrics_report_generator_factory.create(proto, &context).map_or_else(
                        |err| {
                            Err(MetricsConfigOrchestratorError::InvalidMetricsReportConfig {
                                report_config_name: proto.name.clone(),
                                factory_error: err,
                            })
                        },
                        Ok,
                    )?;
                match acc.try_insert_value(&proto.name, report_generator) {
                    Ok(_) => Ok(acc),
                    Err(_) => {
                        Err(MetricsConfigOrchestratorError::DuplicateMetricsReportConfigName {
                            name: proto.name.clone(),
                        })
                    }
                }
            },
        )?;

        // Find start trigger dependencies.
        let start_trigger_publisher_names =
            Self::get_start_trigger_dependencies(config_proto, dependency_map, &expression_nodes);

        // Partition publishers into two groups
        let (start_collection_on_init, start_collection_on_start_trigger) =
            match start_trigger_publisher_names {
                // No start_trigger is set, so all publishers should be activated and start data
                // collection immediately
                None => (ordered_publisher_names, vec![]),
                // Start trigger is set. All service publishers, as well as aggregation publisher that
                // start trigger depends on, should be fully activated immediately. Other aggregation
                // publishers must start data collection only after start trigger fires.
                Some(start_trigger_publisher_names) => {
                    let service_publisher_names = config_proto
                        .sources
                        .iter()
                        .filter(|source| {
                            matches!(source.source_type, Some(SourceTypeProto::DataSource(_)))
                        })
                        .map(|source| source.name.to_owned())
                        .collect::<HashSet<_>>();

                    ordered_publisher_names.into_iter().partition(|name| {
                        service_publisher_names.contains(name)
                            || start_trigger_publisher_names.contains(name)
                    })
                }
            };

        // Create MetricsConfig.
        let (start_trigger, end_trigger, finish_trigger) =
            Self::get_lifecycle_triggers(&triggers, config_proto)?;
        let config = Arc::new(MetricsConfig {
            uuid,
            state: MetricsConfigState::NotStarted.into(),
            metrics_report_generators: metrics_report_configs.into_values().collect(),
            ordered_publisher_names: OrderedPublisherNames {
                start_collection_on_init,
                start_collection_on_start_trigger,
            },
            publishers,
            start_trigger: start_trigger.cloned(),
            end_trigger: end_trigger.cloned(),
            finish_trigger: finish_trigger.cloned(),
            retain_aggregations_on_stop: config_proto.retain_aggregations_on_stop,
        });
        self.dump_manager.add_reporter("MetricsConfig", Arc::downgrade(&config));

        // Store MetricsConfig with encapsulated objects.
        {
            let mut configs = self.configs.lock();
            match configs.try_insert_value(uuid, Arc::clone(&config)) {
                Ok(val) => val,
                Err(_) => {
                    return Err(MetricsConfigOrchestratorError::DuplicateMetricsConfigUuid {
                        uuid,
                    });
                }
            };
        };

        // Set real MetricsConfig in MessageProvider so that Publishers are discoverable by Nodes.
        message_provider
            .set_metrics_config(Arc::downgrade(&config))
            .unwrap_or_else(|_| panic!("Provider shouldn't have metrics config set"));

        // Activate publishers which should be activated immediately one by one
        // in topologically sorted order.
        for publisher_name in &config.ordered_publisher_names.start_collection_on_init {
            Arc::clone(&config.publishers[publisher_name]).activate().await;
        }

        // Once publishers are activated, it's unsafe to return errors without rolling back all state changes,
        // which in turn may not be safe either. Because of that, the rest of the logic is performed in a block
        // that returns nothing to enforce the policy not to return any errors.
        async {
            // Activate start trigger or start data collection immediately if start trigger is not set.
            if let Some(start_trigger) = &config.start_trigger {
                Self::subscribe_to_start_trigger(start_trigger, &config).await;
            } else {
                // Lock state mutex and hold it mutex until transition is complete.
                let mut config_state = config.state.lock().await;

                Self::start_data_collection(&config).await;

                // Change state to Running and release the mutex.
                *config_state = MetricsConfigState::Running;
            }

            // Subscribe to finish trigger if it's set.
            if let Some(finish_trigger) = &config.finish_trigger {
                let mut maybe_parameters =
                    Some((Arc::clone(&self.finish_trigger_fired_callback), uuid));
                Arc::clone(finish_trigger)
                    .subscribe(
                        &TriggerSubscriber::MetricsConfigFinish,
                        Box::new(move |context, compute_order, countdown_latch| {
                            if let Some((callback, uuid)) = maybe_parameters.take() {
                                debug!("MetricsConfig {uuid} finish trigger fired");
                                callback(uuid, context, compute_order, countdown_latch);
                            }
                        }),
                    )
                    .await;
            }

            subscription_waiter.count_down(Level(0)).await;
        }
        .await;

        Ok(())
    }

    async fn finish_config(
        &self,
        config_uuid: &MetricsConfigUuid,
    ) -> Result<(), MetricsConfigOrchestratorError> {
        let config = self.configs.lock().remove(config_uuid).ok_or_else(|| {
            MetricsConfigOrchestratorError::MetricsConfigNotFound { uuid: config_uuid.to_owned() }
        })?;

        // Lock state mutex and hold it mutex until transition is complete.
        let mut config_state = config.state.lock().await;

        // Unsubscribe from finish trigger if it's set.
        if let Some(finish_trigger) = &config.finish_trigger {
            finish_trigger.unsubscribe(&TriggerSubscriber::MetricsConfigFinish).await;
        }

        // Perform finishing logic based on the current state.
        match &*config_state {
            MetricsConfigState::NotStarted => {
                // Unsubscribe from start trigger if it's set.
                if let Some(start_trigger) = &config.start_trigger {
                    start_trigger.unsubscribe(&TriggerSubscriber::MetricsConfigStart).await;
                }
            }
            MetricsConfigState::Running => {
                // Unsubscribe from end trigger if it's set.
                if let Some(end_trigger) = &config.end_trigger {
                    end_trigger.unsubscribe(&TriggerSubscriber::MetricsConfigEnd).await;
                }

                Self::end_data_collection(&config, ReportReason::INCOMPLETE_DEACTIVATED).await;
            }
            state => {
                panic!(
                    "Attempted to finish Metrics Configuration with unexpected state: {state:?}"
                );
            }
        };

        // Deactivate publishers in reverse topologically sorted order.
        for publisher_name in config.ordered_publisher_names.start_collection_on_init.iter().rev() {
            config.publishers[publisher_name].deactivate().await;
        }

        // Change state to Finished and release the mutex.
        *config_state = MetricsConfigState::Finished;
        Ok(())
    }

    async fn validate_config(
        &self,
        config_proto: &MetricsConfigProto,
    ) -> Result<(), MetricsConfigOrchestratorError> {
        let uuid = config_proto.uuid.parse().map_err(|_| {
            MetricsConfigOrchestratorError::InvalidMetricsConfigUuid {
                uuid: config_proto.uuid.to_owned(),
            }
        })?;

        {
            let configs = self.configs.lock();
            if configs.contains_key(&uuid) {
                return Err(MetricsConfigOrchestratorError::DuplicateMetricsConfigUuid { uuid });
            }
        }

        // Build the provided proto file descriptors
        let file_descriptors =
            FileDescriptorsAndWkts::try_from(config_proto.descriptor_protos.to_vec())?;
        let descriptor_provider = self
            .descriptor_provider_factory
            .create(&file_descriptors, &config_proto.sources, &self.service_publisher_manager)
            .await?;
        let node_factory_context = NodeFactoryValidateContext {
            descriptor_provider: descriptor_provider.as_ref(),
            file_descriptors: &file_descriptors,
        };

        let node_types = self
            .node_factory
            .validate(&config_proto.expression_nodes, &node_factory_context)
            .map_err(|e| MetricsConfigOrchestratorError::InvalidExpressionNodes { e })?;

        let dependency_map = Self::build_dependency_map(config_proto)?;

        // Topologically sort publishers and triggers to ensure dependencies exist and there are no cycles.
        let (_publishers, triggers) = Self::try_fold_topoligically_sorted_publishers_triggers(
            &dependency_map,
            |source_proto, _triggers| {
                let context = PublisherFactoryValidateContext {
                    node_types: &node_types,
                    file_descriptors: &file_descriptors,
                };
                self.publisher_factory.validate(source_proto, &context).map_err(|e| {
                    MetricsConfigOrchestratorError::InvalidSourceDefinition {
                        source_name: source_proto.name.clone(),
                        factory_error: e,
                    }
                })?;
                Ok(source_proto)
            },
            |trigger_proto, publishers, _triggers| {
                let context = TriggerFactoryValidateContext { node_types: &node_types, publishers };
                self.trigger_factory.validate(trigger_proto, &context).map_err(|e| {
                    MetricsConfigOrchestratorError::InvalidTriggerDefinition {
                        trigger_name: trigger_proto.name.clone(),
                        factory_error: e,
                    }
                })?;
                Ok(())
            },
        )?;

        // Validate metrics report configs.
        let context = MetricsReportGeneratorFactoryValidateContext {
            trigger_protos: &triggers,
            file_descriptors: &file_descriptors,
            node_types: &node_types,
        };
        config_proto.metrics_report_configs.iter().try_fold(HashSet::new(), |mut acc, proto| {
            if !acc.insert(&proto.name) {
                return Err(MetricsConfigOrchestratorError::DuplicateMetricsReportConfigName {
                    name: proto.name.clone(),
                });
            }
            self.metrics_report_generator_factory.validate(proto, &context).map_err(|err| {
                MetricsConfigOrchestratorError::InvalidMetricsReportConfig {
                    report_config_name: proto.name.clone(),
                    factory_error: err,
                }
            })?;
            Ok(acc)
        })?;

        // Validate lifecycle triggers.
        Self::get_lifecycle_triggers(&triggers, config_proto)?;

        Ok(())
    }
}

impl MetricsConfigOrchestratorImpl {
    pub(super) fn new(
        service_publisher_manager: Arc<dyn ServicePublisherAccessor>,
        pal: Arc<dyn PlatformAbstractionLayer>,
        finish_trigger_fired_callback: impl Fn(
            MetricsConfigUuid,
            Arc<NodeEvaluationContext>,
            Level,
            MultiLevelCountdownLatch,
        ) + Send
        + Sync
        + 'static,
        report_ready_callback: Arc<dyn Fn(MetricsReport) + Send + Sync>,
        status_reporter: Arc<StatusReporter>,
        dump_manager: Arc<sdv_debug_utils::DebugManager>,
    ) -> Self {
        let message_builder_factory = Arc::new(MessageBuilderFactoryImpl::new());
        let service_adapter = Arc::new(ServiceAdapterImpl::new(
            Arc::clone(&service_publisher_manager),
            Arc::clone(&status_reporter),
        ));
        let node_evaluation_context_factory = Arc::new(NodeEvaluationContextFactoryImpl::new(pal))
            as Arc<dyn NodeEvaluationContextFactory>;
        Self {
            configs: Mutex::new(HashMap::new()),
            descriptor_provider_factory: Box::new(DescriptorProviderFactoryImpl),
            metrics_report_generator_factory: Box::new(MetricsReportGeneratorFactoryImpl::new(
                Arc::<MessageBuilderFactoryImpl>::clone(&message_builder_factory),
                Arc::clone(&node_evaluation_context_factory),
                Arc::clone(&status_reporter),
            )),
            node_factory: Box::new(NodeFactoryImpl::new()),
            publisher_factory: Box::new(PublisherFactoryImpl::new(
                message_builder_factory,
                service_adapter,
                Arc::clone(&node_evaluation_context_factory),
                Arc::clone(&status_reporter),
            )),
            trigger_factory: Box::new(TriggerFactoryImpl::new(
                node_evaluation_context_factory,
                Arc::clone(&status_reporter),
            )),
            dump_manager,
            finish_trigger_fired_callback: Arc::new(finish_trigger_fired_callback),
            report_ready_callback,
            service_publisher_manager,
        }
    }
}

impl MetricsConfigOrchestratorImpl {
    // Private functions.

    fn create_expression_nodes(
        &self,
        config_proto: &MetricsConfigProto,
        context: &NodeFactoryCreateContext,
    ) -> Result<(Vec<Arc<Node>>, Vec<Option<NodeValueType>>), MetricsConfigOrchestratorError> {
        self.node_factory
            .create_nodes(&config_proto.expression_nodes, context)
            .map_err(|e| MetricsConfigOrchestratorError::InvalidExpressionNodes { e })
    }

    fn get_lifecycle_triggers<'a, TTrig>(
        triggers: &'a HashMap<String, TTrig>,
        config_proto: &MetricsConfigProto,
    ) -> Result<
        (Option<&'a TTrig>, Option<&'a TTrig>, Option<&'a TTrig>),
        MetricsConfigOrchestratorError,
    > {
        let start_trigger = Self::maybe_get_trigger(triggers, &config_proto.start_trigger_name)?;
        let end_trigger = Self::maybe_get_trigger(triggers, &config_proto.stop_trigger_name)?;
        let finish_trigger =
            Self::maybe_get_trigger(triggers, &config_proto.deactivate_trigger_name)?;

        if start_trigger.is_none() && end_trigger.is_some() {
            return Err(MetricsConfigOrchestratorError::NoStartTriggerDefined);
        }

        Ok((start_trigger, end_trigger, finish_trigger))
    }

    fn maybe_get_trigger<'a, TTrig>(
        triggers: &'a HashMap<String, TTrig>,
        trigger_name: &str,
    ) -> Result<Option<&'a TTrig>, MetricsConfigOrchestratorError> {
        if trigger_name.is_empty() {
            return Ok(None);
        }
        Ok(Some(triggers.get(trigger_name).ok_or(
            MetricsConfigOrchestratorError::InvalidDependency {
                dependency: Dependency::Trigger(trigger_name.to_owned()),
            },
        )?))
    }

    async fn start_data_collection(config: &Arc<MetricsConfig>) {
        // If start trigger is set and has fired, activate publishers used only for data collection
        // in topologically sorted order
        for publisher_name in &config.ordered_publisher_names.start_collection_on_start_trigger {
            let publisher = &config.publishers[publisher_name];
            Arc::clone(publisher).activate().await;
        }
        // Activate metrics report generators.
        for generator in &config.metrics_report_generators {
            Arc::clone(generator).activate().await;
        }
    }

    async fn end_data_collection(config: &Arc<MetricsConfig>, reason: ReportReason) {
        // Deactivate metrics report generators.
        for generator in &config.metrics_report_generators {
            Arc::clone(generator).deactivate(reason).await;
        }
        // Deactivate publishers used only for data collection
        // in reversed topologically sorted order
        for publisher_name in
            config.ordered_publisher_names.start_collection_on_start_trigger.iter().rev()
        {
            let publisher = &config.publishers[publisher_name];
            Arc::clone(publisher).deactivate().await;
        }
    }

    async fn subscribe_to_start_trigger(
        start_trigger: &Arc<dyn Trigger>,
        config: &Arc<MetricsConfig>,
    ) {
        let mut config_clone = Some(Arc::clone(config));
        Arc::clone(start_trigger)
            .subscribe(
                &TriggerSubscriber::MetricsConfigStart,
                Box::new(move |context, compute_order, countdown_latch| {
                    Self::on_start_trigger_fired(
                        config_clone.take(),
                        context,
                        compute_order,
                        countdown_latch,
                    );
                }),
            )
            .await;
    }

    fn build_dependency_map(
        config_proto: &MetricsConfigProto,
    ) -> Result<
        HashMap<DependencyRef<'_>, (DependencyContainer<'_>, Vec<DependencyRef<'_>>)>,
        MetricsConfigOrchestratorError,
    > {
        let dependency_map = config_proto.sources.iter().try_fold(
            HashMap::new(),
            |mut acc, source_proto| match acc.try_insert_value(
                DependencyRef::Source(source_proto.name.as_str()),
                (
                    DependencyContainer::Publisher { source_proto },
                    if let Some(SourceTypeProto::Aggregator(aggregator)) = &source_proto.source_type
                    {
                        aggregator
                            .trigger_names
                            .iter()
                            .map(|name| DependencyRef::Trigger(name.as_str()))
                            .collect()
                    } else {
                        vec![]
                    },
                ),
            ) {
                Ok(_) => Ok(acc),
                Err(_) => Err(MetricsConfigOrchestratorError::DuplicateSourceDefinition {
                    source_name: source_proto.name.clone(),
                }),
            },
        )?;

        let dependency_map =
            config_proto.triggers.iter().try_fold(dependency_map, |mut acc, trigger_proto| {
                // Not a typo: Check whether a source with the same name as this trigger already exists.
                if acc.contains_key(&DependencyRef::Source(trigger_proto.name.as_str())) {
                    return Err(MetricsConfigOrchestratorError::DuplicateTriggerDefinition {
                        trigger_name: trigger_proto.name.clone(),
                    });
                }
                match acc.try_insert_value(
                    DependencyRef::Trigger(trigger_proto.name.as_str()),
                    (
                        DependencyContainer::Trigger { trigger_proto },
                        match &trigger_proto.trigger_type {
                            Some(TriggerTypeProto::PeriodicTrigger(periodic_trigger)) => {
                                periodic_trigger
                                    .trigger_names
                                    .iter()
                                    .map(|name| DependencyRef::Trigger(name.as_str()))
                                    .collect()
                            }
                            Some(TriggerTypeProto::DataTrigger(data_trigger)) => {
                                vec![DependencyRef::Source(data_trigger.source_name.as_str())]
                            }
                            Some(TriggerTypeProto::ConditionalTrigger(conditional_trigger)) => {
                                conditional_trigger
                                    .trigger_names
                                    .iter()
                                    .map(|name| DependencyRef::Trigger(name.as_str()))
                                    .collect()
                            }
                            _ => vec![],
                        },
                    ),
                ) {
                    Ok(_) => Ok(acc),
                    Err(_) => Err(MetricsConfigOrchestratorError::DuplicateTriggerDefinition {
                        trigger_name: trigger_proto.name.clone(),
                    }),
                }
            })?;
        Ok(dependency_map)
    }

    /// Topologically sort publishers and triggers declared in the protobuf message
    /// and try to fold the sorted list using provided functions.
    fn try_fold_topoligically_sorted_publishers_triggers<'a, TTrig, TPub>(
        dependency_map: &'a HashMap<
            DependencyRef<'_>,
            (DependencyContainer<'_>, Vec<DependencyRef<'_>>),
        >,
        mut publisher_func: impl FnMut(
            &'a SourceProto,
            &HashMap<String, TTrig>,
        ) -> Result<TPub, MetricsConfigOrchestratorError>,
        mut trigger_func: impl FnMut(
            &'a TriggerProto,
            &HashMap<String, TPub>,
            &HashMap<String, TTrig>,
        ) -> Result<TTrig, MetricsConfigOrchestratorError>,
    ) -> Result<(HashMap<String, TPub>, HashMap<String, TTrig>), MetricsConfigOrchestratorError>
    {
        // Retrieve topologically sorted vector of keys.
        let sorted_vector = dependency_map
            .to_topological_sorted_vec(|(_, dependencies)| dependencies)
            .ok_or(MetricsConfigOrchestratorError::CycledSourcesTriggers)?;

        // Create publishers and triggers in the topologically sorted order to make sure
        // the dependencies are created before those that reference them.
        sorted_vector.iter().rev().try_fold(
            (HashMap::new(), HashMap::new()),
            |(mut publishers, mut triggers), container_key| {
                match dependency_map.get(container_key) {
                    Some((DependencyContainer::Publisher { source_proto, .. }, _)) => {
                        let publisher = publisher_func(source_proto, &triggers)?;
                        publishers.insert(source_proto.name.clone(), publisher);
                    }
                    Some((DependencyContainer::Trigger { trigger_proto, .. }, _)) => {
                        let trigger = trigger_func(trigger_proto, &publishers, &mut triggers)?;
                        triggers.insert(trigger_proto.name.clone(), trigger);
                    }
                    None => {
                        return Err(MetricsConfigOrchestratorError::InvalidDependency {
                            dependency: container_key.into_owned(),
                        });
                    }
                };
                Ok((publishers, triggers))
            },
        )
    }

    fn get_start_trigger_dependencies(
        config_proto: &MetricsConfigProto,
        dependency_map: HashMap<
            DependencyRef<'_>,
            (DependencyContainer<'_>, Vec<DependencyRef<'_>>),
        >,
        expression_nodes: &[Arc<Node>],
    ) -> Option<HashSet<String>> {
        if config_proto.start_trigger_name.is_empty() {
            return None;
        }

        // DependencyContainer holds object's proto which is no longer needed since the object is
        // already created
        let mut dependency_map =
            dependency_map.into_iter().map(|(k, v)| (k, v.1)).collect::<HashMap<_, _>>();

        let mut add_node_dependencies = |key, node_index: usize| {
            let mut node_publishers = HashSet::new();
            expression_nodes[node_index].get_node_publishers(&mut node_publishers);
            for publisher_name in node_publishers {
                let entry = dependency_map.entry(key).or_insert(vec![]);
                entry.push(DependencyRef::Source(publisher_name));
            }
        };

        // Add conditional trigger dependencies on expression node publishers
        for trigger_proto in &config_proto.triggers {
            let Some(TriggerTypeProto::ConditionalTrigger(conditional_trigger)) =
                &trigger_proto.trigger_type
            else {
                continue;
            };
            let index = conditional_trigger
                .selector_node_index
                .expect("Selector node index should be set") as usize;
            add_node_dependencies(DependencyRef::Trigger(trigger_proto.name.as_ref()), index);
        }

        // Add aggregation publisher dependencies on expression node publishers
        for publisher_proto in &config_proto.sources {
            let Some(SourceTypeProto::Aggregator(aggregation_publisher)) =
                &publisher_proto.source_type
            else {
                continue;
            };
            for field_assignment in &aggregation_publisher.message_builder.field_assignments {
                let Some(ref aggregated_field_value) = field_assignment.aggregated_field_value
                else {
                    continue;
                };

                match aggregated_field_value {
                    Aggregated_field_value::CountAggregation(CountAggregation { .. }) => {}
                    Aggregated_field_value::NoAggregation(NoAggregation {
                        expression_node_index,
                        ..
                    })
                    | Aggregated_field_value::VectorAggregation(VectorAggregation {
                        expression_node_index,
                        ..
                    })
                    | Aggregated_field_value::MaxAggregation(MaxAggregation {
                        expression_node_index,
                        ..
                    })
                    | Aggregated_field_value::MinAggregation(MinAggregation {
                        expression_node_index,
                        ..
                    })
                    | Aggregated_field_value::AvgAggregation(AvgAggregation {
                        expression_node_index,
                        ..
                    })
                    | Aggregated_field_value::SumAggregation(SumAggregation {
                        expression_node_index,
                        ..
                    })
                    | Aggregated_field_value::StdDevAggregation(StdDevAggregation {
                        expression_node_index,
                        ..
                    })
                    | Aggregated_field_value::DeltaAggregation(DeltaAggregation {
                        expression_node_index,
                        ..
                    }) => {
                        let index = expression_node_index
                            .expect("Expression node index should be set")
                            as usize;

                        add_node_dependencies(
                            DependencyRef::Source(publisher_proto.name.as_ref()),
                            index,
                        );
                    }
                    _ => panic!("Unexpected aggregation type"),
                };
            }
        }

        let start_trigger = DependencyRef::Trigger(config_proto.start_trigger_name.as_str());
        let dependencies =
            dependency_map.get_key_dependencies(&start_trigger, |dependencies| dependencies);
        let source_names = dependencies
            .into_iter()
            .filter_map(|k| match k {
                DependencyRef::Source(name) => Some((*name).to_owned()),
                DependencyRef::Trigger(_) => None,
            })
            .collect::<HashSet<_>>();
        Some(source_names)
    }

    // Lifecycle event handlers.

    fn on_start_trigger_fired(
        maybe_config: Option<Arc<MetricsConfig>>,
        context: Arc<NodeEvaluationContext>,
        compute_order: Level,
        countdown_latch: MultiLevelCountdownLatch,
    ) {
        tokio::spawn(async move {
            let Some(config) = maybe_config else {
                // Let other TriggerSubscribers of start_trigger know that MetricsConfigStart
                // subscriber has finished its job
                countdown_latch.count_down(compute_order).await;
                return;
            };
            debug!("MetricsConfig {} start trigger fired", config.uuid);

            // Lock state mutex, verify state and hold the mutex until transition is complete.
            let mut config_state = config.state.lock().await;
            match &*config_state {
                MetricsConfigState::NotStarted => {} // Proceed with transition
                MetricsConfigState::Finished => return, // No need to handle trigger fire when finished.
                state => panic!(
                    "Start trigger fired handler called for config in unexpected state: {state:?}"
                ),
            }

            // Start data collection.
            Self::start_data_collection(&config).await;

            // Subscribe to end trigger if it's set.
            if let Some(end_trigger) = &config.end_trigger {
                let mut config_clone = Some(Arc::clone(&config));
                Arc::clone(end_trigger)
                    .subscribe(
                        &TriggerSubscriber::MetricsConfigEnd,
                        Box::new(move |_, compute_order, countdown_latch| {
                            if let Some(config) = config_clone.take() {
                                Self::on_end_trigger_fired(config, compute_order, countdown_latch);
                            }
                        }),
                    )
                    .await;
            }

            // The Self::start_data_collection call above might have introduced new subscribers of
            // the `start_trigger`. These subscribers also have to be notified that the trigger has
            // fired, so we fire the trigger manually one more time.
            //
            // TODO: b/460078057: the `fire_manually` usage is a workaround and it should never be
            // called. Ideally, the architecture over object activations should be different so that
            // it supports such a scenario.
            config
                .start_trigger
                .as_ref()
                .expect("Start trigger is expected to exist in the start trigger fired handler")
                .fire_manually(context)
                .await;

            // Unsubscribe from start trigger.
            config
                .start_trigger
                .as_ref()
                .expect("Start trigger is expected to exist in the start trigger fired handler")
                .unsubscribe(&TriggerSubscriber::MetricsConfigStart)
                .await;

            // Let other TriggerSubscribers of start_trigger know that MetricsConfigStart
            // subscriber has finished its job
            countdown_latch.count_down(compute_order).await;

            // Change state to Running and release the mutex.
            *config_state = MetricsConfigState::Running;
        });
    }

    fn on_end_trigger_fired(
        config: Arc<MetricsConfig>,
        compute_order: Level,
        countdown_latch: MultiLevelCountdownLatch,
    ) {
        debug!("MetricsConfig {} end trigger fired", config.uuid);

        tokio::spawn(async move {
            // Wait until all computations on end_trigger are done before deactivating the config
            countdown_latch.wait(compute_order).await;

            // Lock state mutex, verify state and hold the mutex until transition is complete.
            let mut config_state = config.state.lock().await;
            match &*config_state {
                MetricsConfigState::Running => {}       // Proceed with transition
                MetricsConfigState::Finished => return, // No need to handle trigger fire when finished.
                state => panic!(
                    "End trigger fired handler called for config in unexpected state: {state:?}"
                ),
            }

            // Unsubscribe from end trigger.
            config
                .end_trigger
                .as_ref()
                .expect("End trigger is expected to exist in the end trigger fired handler")
                .unsubscribe(&TriggerSubscriber::MetricsConfigEnd)
                .await;

            Self::end_data_collection(&config, ReportReason::INCOMPLETE_STOPPED).await;

            if !config.retain_aggregations_on_stop {
                config
                    .publishers
                    .values()
                    .filter_map(|p| p.as_aggregation_publisher())
                    .for_each(|aggregation_publisher| aggregation_publisher.reset());
            }

            // Subscribe to start trigger.
            Self::subscribe_to_start_trigger(
                config
                    .start_trigger
                    .as_ref()
                    .expect("Start trigger must be set if end trigger is set"),
                &config,
            )
            .await;

            // Change state to NotStarted and release the mutex.
            *config_state = MetricsConfigState::NotStarted;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use futures::FutureExt;
    use googletest::assert_that;
    use googletest::matchers::{eq, err, len, pat, unordered_elements_are};
    use parking_lot::Mutex;
    use protobuf::EnumFull;
    use protobuf::descriptor::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, field_descriptor_proto,
    };
    use protobuf::reflect::ReflectEqMode;
    use protobuf::well_known_types::{empty::Empty, wrappers::Int32Value};
    use protobuf::{MessageFull, well_known_types};
    use sdv_telemetry_expr::{
        node_error::NodeEvaluationError, node_factory::MessageProvider, node_value::NodeValue,
        node_value_type::NodeValueType,
    };
    use sdv_telemetry_proto_rust::expression::{FieldLeafNode, Node as NodeProto};
    use sdv_telemetry_proto_rust::metrics_configuration::{
        Aggregator, ConditionalTrigger as ConditionalTriggerProto, DataSource as DataSourceProto,
        DataTrigger as DataTriggerProto, MetricsConfig as MetricsConfigProto, MetricsReportConfig,
        PeriodicTrigger as PeriodicTriggerProto, ProtoMessageBuilder, Source as SourceProto,
        Trigger as TriggerProto, proto_message_builder,
    };
    use sdv_telemetry_test_proto::test_message;
    use sdv_telemetry_test_utils::derefs_to;
    use sdv_telemetry_test_utils::match_unwrap;
    use sdv_telemetry_test_utils::msg_dyn_eq;
    use sdv_telemetry_test_utils::oneshot_callback;
    use sdv_telemetry_test_utils::parameterized_test;
    use std::assert_matches;
    use std::collections::HashMap;
    use std::sync::LazyLock;
    use std::sync::atomic::{AtomicU32, Ordering};
    use vehicle_hal_property_protos::VehiclePropValue::VehiclePropValue as VehiclePropValueProto;
    use vehicle_hal_property_protos::VehiclePropertyStatus::VehiclePropertyStatus as VehiclePropertyStatusProto;

    use crate::StatusReporter;
    use crate::metrics_config_orchestrator::MetricsConfigOrchestratorImpl;
    use crate::metrics_config_orchestrator::descriptor_provider_factory::mock::MockDescriptorProviderFactory;
    use crate::metrics_config_orchestrator::message_builder::mock::MockMessageBuilder;
    use crate::metrics_config_orchestrator::message_builder_factory::mock::MockMessageBuilderFactory;
    use crate::metrics_config_orchestrator::protobuf_dynamic_message::ProtobufDynamicMessage;
    use crate::metrics_config_orchestrator::publisher::mock::MockPublisher;
    use crate::metrics_config_orchestrator::publisher_factory::{
        PublisherFactory, PublisherFactoryError,
    };
    use crate::metrics_config_orchestrator::trigger::mock::MockTrigger;
    use crate::metrics_config_orchestrator::trigger_factory::TriggerFactory;
    use crate::mock_service_publisher_accessor::MockServicePublisherAccessor;

    type MockedMetricsConfigOrchestratorImpl = MetricsConfigOrchestratorImpl;

    const AGGREGATION_PUBLISHER_NAME: &str = "AggregationPublisher1";
    const PARENT_TRIGGER_NAME: &str = "ParentTrigger1";
    const CONDITIONAL_TRIGGER_NAME: &str = "ConditionalTrigger1";
    const DATA_TRIGGER_NAME: &str = "DataTrigger1";
    const END_TRIGGER_NAME: &str = "end_trigger";
    const FINISH_TRIGGER_NAME: &str = "finish_trigger";
    const INVALID_PUBLISHER_NAME: &str = "Publisher~0";
    const INVALID_TRIGGER_NAME: &str = "Trigger~0";
    const METRICS_REPORT_CONFIG_NAME: &str = "MetricsReportConfig1";
    const REPORT_GENERATOR_NAME: &str = "report_generator";
    const SERVICE_PUBLISHER_NAME: &str = "ServicePublisher1";
    const SOME_PUBLISHER_NAME: &str = "Publisher1";
    const SOME_TRIGGER_NAME: &str = "Trigger1";
    const START_TRIGGER_NAME: &str = "start_trigger";
    const START_AGGREGATION_PUBLISHER_NAME: &str = "StartAggregationPublisher";
    const COLLECT_AGGREGATION_PUBLISHER_NAME: &str = "CollectAggregationPublisher";
    const TEST_MESSAGE_TYPE_NAME: &str = ".google.sdv.telemetry.test.TestMessage";
    const FIELD_NAME: &str = "field_name";
    const INVALID_UUID: &str = "../01bf0754-df95-46bb-bb35-522b6af66600";

    static CONFIG_UUID: LazyLock<MetricsConfigUuid> =
        LazyLock::new(|| "01bf0754-df95-46bb-bb35-522b6af66600".parse().unwrap());

    struct MockMetricsReportGenerator {
        name: String,
        expected_reason: Option<ReportReason>,

        activate_callback: Option<Box<dyn Fn(&str) + Send + Sync>>,
        deactivate_callback: Option<Box<dyn Fn(&str) + Send + Sync>>,
    }

    impl MockMetricsReportGenerator {
        fn new(name: String) -> Self {
            Self { name, expected_reason: None, activate_callback: None, deactivate_callback: None }
        }

        fn set_activate_callback(&mut self, callback: impl Fn(&str) + Send + Sync + 'static) {
            self.activate_callback.replace(Box::new(callback));
        }

        fn set_deactivate_callback(&mut self, callback: impl Fn(&str) + Send + Sync + 'static) {
            self.deactivate_callback.replace(Box::new(callback));
        }
    }

    #[async_trait]
    impl MetricsReportGenerator for MockMetricsReportGenerator {
        async fn activate(self: Arc<Self>) {
            if let Some(callback) = &self.activate_callback {
                callback(&self.name);
            }
        }

        async fn deactivate(&self, reason: ReportReason) {
            if let Some(expected_reason) = &self.expected_reason {
                assert_eq!(&reason, expected_reason);
            }

            if let Some(callback) = &self.deactivate_callback {
                callback(&self.name);
            }
        }
    }

    struct MockMetricsReportGeneratorFactory {
        report_generators: Mutex<HashMap<String, Arc<MockMetricsReportGenerator>>>,
        /// When set, the factory will return this error once.
        error: Mutex<Option<MetricsReportGeneratorFactoryError>>,
    }

    impl MockMetricsReportGeneratorFactory {
        fn new() -> Self {
            Self { report_generators: HashMap::new().into(), error: None.into() }
        }

        fn add_report_generators(&self, report_generators: Vec<Arc<MockMetricsReportGenerator>>) {
            self.report_generators.lock().extend(
                report_generators.into_iter().map(|generator| (generator.name.clone(), generator)),
            );
        }
    }

    impl MetricsReportGeneratorFactory for MockMetricsReportGeneratorFactory {
        fn create(
            &self,
            config: &MetricsReportConfig,
            _context: &MetricsReportGeneratorFactoryCreateContext,
        ) -> Result<Arc<dyn MetricsReportGenerator>, MetricsReportGeneratorFactoryError> {
            if let Some(error) = self.error.lock().take() {
                return Err(error);
            }

            let report_generator =
                self.report_generators.lock().remove(&config.name).unwrap_or_else(|| {
                    Arc::new(MockMetricsReportGenerator::new(config.name.clone()))
                });
            Ok(report_generator)
        }

        fn validate(
            &self,
            _config: &MetricsReportConfig,
            _context: &MetricsReportGeneratorFactoryValidateContext,
        ) -> Result<(), MetricsReportGeneratorFactoryError> {
            self.error.lock().take().map_or_else(|| Ok(()), Err)
        }
    }

    struct MockNodeFactory {
        fail_create_nodes: bool,
        fail_validate: bool,
        num_nodes: Mutex<usize>,
        message_providers: Mutex<Vec<Arc<dyn MessageProvider>>>,
    }

    impl MockNodeFactory {
        fn new() -> Self {
            Self {
                fail_create_nodes: false,
                fail_validate: false,
                num_nodes: Mutex::new(0),
                message_providers: Mutex::new(vec![]),
            }
        }

        /// Cause `validate` method to return an error.
        fn fail_validate(&mut self) {
            self.fail_validate = true;
        }

        /// Cause `create_nodes` method to return an error.
        fn fail_create_nodes(&mut self) {
            self.fail_create_nodes = true;
        }
    }

    impl NodeFactory for MockNodeFactory {
        fn validate(
            &self,
            proto_nodes: &[NodeProto],
            _context: &NodeFactoryValidateContext<'_>,
        ) -> Result<Vec<Option<NodeValueType>>, NodeError> {
            if self.fail_validate {
                return Err(NodeError {
                    index: 0,
                    err: NodeEvaluationError::InternalError {
                        msg: "Simulated failure".to_string(),
                    },
                });
            }
            Ok(vec![None; proto_nodes.len()])
        }

        fn create_nodes(
            &self,
            proto_nodes: &[NodeProto],
            context: &NodeFactoryCreateContext<'_>,
        ) -> Result<(Vec<Arc<Node>>, Vec<Option<NodeValueType>>), NodeError> {
            if self.fail_create_nodes {
                return Err(NodeError {
                    index: 0,
                    err: NodeEvaluationError::InternalError {
                        msg: "Simulated failure".to_string(),
                    },
                });
            }

            *self.num_nodes.lock() = proto_nodes.len();
            self.message_providers.lock().push(Arc::clone(&context.message_provider));

            let size = proto_nodes.len();
            let empty_node = Arc::new(Node::ConstantLeaf { value: NodeValue::None });
            Ok((vec![empty_node; size], vec![None; size]))
        }
    }

    struct MockPublisherFactory {
        publishers: Mutex<HashMap<String, Arc<MockPublisher>>>,
        create_callback:
            Option<Box<dyn Fn(&SourceProto) -> Option<PublisherFactoryError> + Send + Sync>>,
        validate_callback:
            Option<Box<dyn Fn(&SourceProto) -> Option<PublisherFactoryError> + Send + Sync>>,
    }

    impl MockPublisherFactory {
        fn new() -> Self {
            Self {
                publishers: HashMap::new().into(),
                create_callback: None,
                validate_callback: None,
            }
        }

        fn add_publishers(&mut self, publishers: Vec<Arc<MockPublisher>>) {
            self.publishers.lock().extend(
                publishers
                    .into_iter()
                    .map(|publisher| (publisher.get_name().to_owned(), publisher)),
            );
        }

        fn set_create_callback(
            &mut self,
            callback: impl Fn(&SourceProto) -> Option<PublisherFactoryError> + Send + Sync + 'static,
        ) {
            self.create_callback.replace(Box::new(callback));
        }

        fn set_validate_callback(
            &mut self,
            callback: impl Fn(&SourceProto) -> Option<PublisherFactoryError> + Send + Sync + 'static,
        ) {
            self.validate_callback.replace(Box::new(callback));
        }
    }

    impl PublisherFactory for MockPublisherFactory {
        fn create(
            &self,
            metrics_config_uuid: MetricsConfigUuid,
            publisher_proto: &SourceProto,
            _subscription_waiter: MultiLevelCountdownLatch,
            _context: &PublisherFactoryCreateContext,
        ) -> Result<Arc<dyn Publisher>, PublisherFactoryError> {
            if let Some(callback) = &self.create_callback {
                if let Some(res) = callback(publisher_proto) {
                    return Err(res);
                }
            }

            let publisher =
                self.publishers.lock().remove(publisher_proto.name.as_str()).unwrap_or_else(|| {
                    Arc::new(MockPublisher::new(publisher_proto.name.clone(), metrics_config_uuid))
                });
            Ok(publisher)
        }

        fn validate(
            &self,
            publisher_proto: &SourceProto,
            _context: &PublisherFactoryValidateContext,
        ) -> Result<(), PublisherFactoryError> {
            if let Some(callback) = &self.validate_callback {
                if let Some(res) = callback(publisher_proto) {
                    return Err(res);
                }
            }

            Ok(())
        }
    }

    struct MockTriggerFactory {
        triggers: Mutex<HashMap<String, Arc<MockTrigger>>>,
        create_callback:
            Option<Box<dyn Fn(&TriggerProto) -> Option<TriggerFactoryError> + Send + Sync>>,
        validate_callback:
            Option<Box<dyn Fn(&TriggerProto) -> Option<TriggerFactoryError> + Send + Sync>>,
    }

    impl MockTriggerFactory {
        fn new() -> Self {
            Self { triggers: HashMap::new().into(), create_callback: None, validate_callback: None }
        }

        fn add_triggers(&mut self, triggers: Vec<Arc<MockTrigger>>) {
            self.triggers.lock().extend(
                triggers.into_iter().map(|trigger| (trigger.get_name().to_owned(), trigger)),
            );
        }

        fn set_create_callback(
            &mut self,
            callback: impl Fn(&TriggerProto) -> Option<TriggerFactoryError> + Send + Sync + 'static,
        ) {
            self.create_callback.replace(Box::new(callback));
        }

        fn set_validate_callback(
            &mut self,
            callback: impl Fn(&TriggerProto) -> Option<TriggerFactoryError> + Send + Sync + 'static,
        ) {
            self.validate_callback.replace(Box::new(callback));
        }
    }

    impl TriggerFactory for MockTriggerFactory {
        fn create(
            &self,
            metrics_config_uuid: MetricsConfigUuid,
            trigger_proto: &TriggerProto,
            _context: &TriggerFactoryCreateContext,
        ) -> Result<Arc<dyn Trigger>, TriggerFactoryError> {
            if let Some(callback) = &self.create_callback {
                if let Some(res) = callback(trigger_proto) {
                    return Err(res);
                }
            }

            let trigger =
                self.triggers.lock().remove(trigger_proto.name.as_str()).unwrap_or_else(|| {
                    Arc::new(MockTrigger::new(trigger_proto.name.clone(), metrics_config_uuid))
                });
            Ok(trigger)
        }

        fn validate(
            &self,
            trigger_proto: &TriggerProto,
            _context: &TriggerFactoryValidateContext,
        ) -> Result<(), TriggerFactoryError> {
            if let Some(callback) = &self.validate_callback {
                if let Some(res) = callback(trigger_proto) {
                    return Err(res);
                }
            }

            Ok(())
        }
    }

    impl MockedMetricsConfigOrchestratorImpl {
        fn new_mocked() -> Self {
            Self {
                configs: Mutex::new(HashMap::new()),
                descriptor_provider_factory: Box::new(MockDescriptorProviderFactory::new()),
                metrics_report_generator_factory: Box::new(MockMetricsReportGeneratorFactory::new()),
                node_factory: Box::new(MockNodeFactory::new()),
                publisher_factory: Box::new(MockPublisherFactory::new()),
                trigger_factory: Box::new(MockTriggerFactory::new()),
                finish_trigger_fired_callback: Arc::new(|_, _, _, _| {}),
                report_ready_callback: Arc::new(|_| {}),
                service_publisher_manager: Arc::new(
                    MockServicePublisherAccessor::new().with_next_descriptor(Empty::descriptor()),
                ),
                dump_manager: Arc::new(sdv_debug_utils::DebugManager::new("Mocked Dump Manager")),
            }
        }

        fn metrics_report_generator_factory(&self) -> &MockMetricsReportGeneratorFactory {
            self.metrics_report_generator_factory
                .as_ref()
                .downcast_ref::<MockMetricsReportGeneratorFactory>()
                .unwrap()
        }

        fn node_factory(&mut self) -> &mut MockNodeFactory {
            self.node_factory.as_mut().downcast_mut::<MockNodeFactory>().unwrap()
        }

        fn publisher_factory(&mut self) -> &mut MockPublisherFactory {
            self.publisher_factory.as_mut().downcast_mut::<MockPublisherFactory>().unwrap()
        }

        fn trigger_factory(&mut self) -> &mut MockTriggerFactory {
            self.trigger_factory.as_mut().downcast_mut::<MockTriggerFactory>().unwrap()
        }
    }

    fn create_test_file_descriptor_protos() -> Vec<FileDescriptorProto> {
        vec![test_message::file_descriptor().proto().to_owned()]
    }

    fn create_valid_config_with_publisher() -> MetricsConfigProto {
        let mut publisher = SourceProto::new();
        SOME_PUBLISHER_NAME.clone_into(&mut publisher.name);
        publisher.set_data_source(DataSourceProto::new());

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.sources.push(publisher);
        config
    }

    fn create_valid_config_with_trigger() -> MetricsConfigProto {
        let mut trigger = TriggerProto::new();
        SOME_TRIGGER_NAME.clone_into(&mut trigger.name);
        trigger.set_periodic_trigger(PeriodicTriggerProto::new());

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.triggers.push(trigger);
        config
    }

    fn create_valid_config_with_metrics_report_config() -> MetricsConfigProto {
        let mut report_config = MetricsReportConfig::new();
        METRICS_REPORT_CONFIG_NAME.clone_into(&mut report_config.name);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.metrics_report_configs.push(report_config);
        config
    }

    fn create_config_with_duplicate_publisher_name() -> MetricsConfigProto {
        let mut publisher1 = SourceProto::new();
        SOME_PUBLISHER_NAME.clone_into(&mut publisher1.name);
        publisher1.mut_aggregator();

        let mut publisher2 = SourceProto::new();
        publisher2.name.clone_from(&publisher1.name);
        publisher2.mut_aggregator();

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.sources.push(publisher1);
        config.sources.push(publisher2);
        config
    }

    fn create_config_with_duplicate_trigger_name() -> MetricsConfigProto {
        let mut trigger1 = TriggerProto::new();
        SOME_TRIGGER_NAME.clone_into(&mut trigger1.name);
        trigger1.set_periodic_trigger(PeriodicTriggerProto::new());

        let mut trigger2 = TriggerProto::new();
        trigger2.name.clone_from(&trigger1.name);
        trigger2.set_periodic_trigger(PeriodicTriggerProto::new());

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.triggers.push(trigger1);
        config.triggers.push(trigger2);
        config
    }

    fn create_config_with_duplicate_publisher_trigger_name() -> MetricsConfigProto {
        let mut publisher = SourceProto::new();
        SOME_PUBLISHER_NAME.clone_into(&mut publisher.name);
        publisher.set_data_source(DataSourceProto::new());

        let mut trigger = TriggerProto::new();
        trigger.name.clone_from(&publisher.name);
        trigger.set_periodic_trigger(PeriodicTriggerProto::new());

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.sources.push(publisher);
        config.triggers.push(trigger);
        config
    }

    fn create_config_with_publisher_trigger_cycle() -> MetricsConfigProto {
        // The cycle is:
        // DataTrigger <- ConditionalTrigger <- AggregationPublisher
        //       L_______________________________________^
        let mut trigger1 = TriggerProto::new();
        DATA_TRIGGER_NAME.clone_into(&mut trigger1.name);
        let mut trigger2 = TriggerProto::new();
        CONDITIONAL_TRIGGER_NAME.clone_into(&mut trigger2.name);
        let mut publisher = SourceProto::new();
        AGGREGATION_PUBLISHER_NAME.clone_into(&mut publisher.name);

        let mut data_trigger = DataTriggerProto::new();
        data_trigger.source_name.clone_from(&publisher.name);
        trigger1.set_data_trigger(data_trigger);
        let mut conditional_trigger = ConditionalTriggerProto::new();
        conditional_trigger.trigger_names.push(trigger1.name.clone());
        trigger2.set_conditional_trigger(conditional_trigger);
        let mut aggregation_publisher = Aggregator::new();
        aggregation_publisher.trigger_names.push(trigger2.name.clone());
        let mut proto_message_builder = ProtoMessageBuilder::new();
        proto_message_builder.message_type = TEST_MESSAGE_TYPE_NAME.to_string();
        aggregation_publisher.message_builder = protobuf::MessageField::some(proto_message_builder);
        publisher.set_aggregator(aggregation_publisher);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.descriptor_protos = create_test_file_descriptor_protos();
        config.sources.push(publisher);
        config.triggers.push(trigger1);
        config.triggers.push(trigger2);
        config
    }

    fn create_config_with_periodic_trigger_cycle() -> MetricsConfigProto {
        // The cycle is:
        // DataTrigger <- PeriodicTrigger <- AggregationPublisher
        //       L_______________________________________^
        let mut trigger1 = TriggerProto::new();
        DATA_TRIGGER_NAME.clone_into(&mut trigger1.name);
        let mut trigger2 = TriggerProto::new();
        SOME_TRIGGER_NAME.clone_into(&mut trigger2.name);
        let mut publisher = SourceProto::new();
        AGGREGATION_PUBLISHER_NAME.clone_into(&mut publisher.name);

        let mut data_trigger = DataTriggerProto::new();
        data_trigger.source_name.clone_from(&publisher.name);
        trigger1.set_data_trigger(data_trigger);

        let mut periodic_trigger = PeriodicTriggerProto::new();
        periodic_trigger.trigger_names.push(trigger1.name.clone());
        trigger2.set_periodic_trigger(periodic_trigger);

        let mut aggregation_publisher = Aggregator::new();
        aggregation_publisher.trigger_names.push(trigger2.name.clone());
        let mut proto_message_builder = ProtoMessageBuilder::new();
        proto_message_builder.message_type = TEST_MESSAGE_TYPE_NAME.to_string();
        aggregation_publisher.message_builder = protobuf::MessageField::some(proto_message_builder);
        publisher.set_aggregator(aggregation_publisher);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.descriptor_protos = create_test_file_descriptor_protos();
        config.sources.push(publisher);
        config.triggers.push(trigger1);
        config.triggers.push(trigger2);
        config
    }

    fn create_config_with_invalid_aggregation_publisher_trigger() -> MetricsConfigProto {
        let mut publisher = SourceProto::new();
        AGGREGATION_PUBLISHER_NAME.clone_into(&mut publisher.name);

        let mut aggregation_publisher = Aggregator::new();
        aggregation_publisher.trigger_names.push(INVALID_TRIGGER_NAME.to_owned());
        let mut proto_message_builder = ProtoMessageBuilder::new();
        proto_message_builder.message_type = TEST_MESSAGE_TYPE_NAME.to_string();
        aggregation_publisher.message_builder = protobuf::MessageField::some(proto_message_builder);
        publisher.set_aggregator(aggregation_publisher);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.descriptor_protos = create_test_file_descriptor_protos();
        config.sources.push(publisher);
        config
    }

    fn create_config_with_invalid_data_trigger_publisher() -> MetricsConfigProto {
        let mut trigger = TriggerProto::new();
        DATA_TRIGGER_NAME.clone_into(&mut trigger.name);

        let mut data_trigger = DataTriggerProto::new();
        INVALID_PUBLISHER_NAME.clone_into(&mut data_trigger.source_name);
        trigger.set_data_trigger(data_trigger);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.triggers.push(trigger);
        config
    }

    fn create_config_with_invalid_conditional_trigger_parent_trigger() -> MetricsConfigProto {
        let mut trigger = TriggerProto::new();
        CONDITIONAL_TRIGGER_NAME.clone_into(&mut trigger.name);

        let mut conditional_trigger = ConditionalTriggerProto::new();
        conditional_trigger.trigger_names.push(INVALID_TRIGGER_NAME.to_owned());
        trigger.set_conditional_trigger(conditional_trigger);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.triggers.push(trigger);
        config
    }

    fn create_config_with_duplicate_metrics_report_config_name() -> MetricsConfigProto {
        let mut metrics_report1 = MetricsReportConfig::new();
        METRICS_REPORT_CONFIG_NAME.clone_into(&mut metrics_report1.name);

        let mut metrics_report2 = MetricsReportConfig::new();
        METRICS_REPORT_CONFIG_NAME.clone_into(&mut metrics_report2.name);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.metrics_report_configs.push(metrics_report1);
        config.metrics_report_configs.push(metrics_report2);
        config
    }

    fn create_config_with_end_trigger_only() -> MetricsConfigProto {
        let mut trigger = TriggerProto::new();
        SOME_TRIGGER_NAME.clone_into(&mut trigger.name);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.stop_trigger_name.clone_from(&trigger.name);
        config.triggers.push(trigger);
        config
    }

    fn create_configs_with_duplicate_uuid() -> (MetricsConfigProto, MetricsConfigProto) {
        let mut config1 = MetricsConfigProto::new();
        config1.uuid = CONFIG_UUID.to_string();
        let mut config2 = MetricsConfigProto::new();
        config2.uuid.clone_from(&config1.uuid);
        (config1, config2)
    }

    fn create_valid_config_with_dependencies() -> MetricsConfigProto {
        let mut trigger1 = TriggerProto::new();
        DATA_TRIGGER_NAME.clone_into(&mut trigger1.name);
        let mut trigger2 = TriggerProto::new();
        CONDITIONAL_TRIGGER_NAME.clone_into(&mut trigger2.name);
        let mut publisher1 = SourceProto::new();
        SERVICE_PUBLISHER_NAME.clone_into(&mut publisher1.name);
        let mut publisher2 = SourceProto::new();
        AGGREGATION_PUBLISHER_NAME.clone_into(&mut publisher2.name);

        let mut data_trigger = DataTriggerProto::new();
        data_trigger.source_name.clone_from(&publisher1.name);
        trigger1.set_data_trigger(data_trigger);
        let mut conditional_trigger = ConditionalTriggerProto::new();
        conditional_trigger.trigger_names.push(trigger1.name.clone());
        trigger2.set_conditional_trigger(conditional_trigger);
        publisher1.set_data_source(DataSourceProto::new());

        let mut aggregation_publisher = Aggregator::new();
        aggregation_publisher.trigger_names.push(trigger2.name.clone());
        let mut proto_message_builder = ProtoMessageBuilder::new();
        proto_message_builder.message_type = TEST_MESSAGE_TYPE_NAME.to_string();
        aggregation_publisher.message_builder = protobuf::MessageField::some(proto_message_builder);
        publisher2.set_aggregator(aggregation_publisher);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.descriptor_protos = create_test_file_descriptor_protos();
        config.sources.push(publisher1);
        config.sources.push(publisher2);
        config.triggers.push(trigger1);
        config.triggers.push(trigger2);
        config.expression_nodes.push(NodeProto::new());
        config
    }

    fn create_valid_config_with_known_protobuf_type() -> MetricsConfigProto {
        let mut descriptor_proto = DescriptorProto::new();
        descriptor_proto.set_name("WellKnownTypeMessage".to_owned());

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto
            .set_type_name(".".to_owned() + well_known_types::any::Any::descriptor().full_name());
        field_descriptor_proto.set_name("any".to_owned());
        field_descriptor_proto.set_number(1);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto
            .set_type_name(".".to_owned() + well_known_types::api::Api::descriptor().full_name());
        field_descriptor_proto.set_name("api".to_owned());
        field_descriptor_proto.set_number(2);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto.set_type_name(
            ".".to_owned() + well_known_types::duration::Duration::descriptor().full_name(),
        );
        field_descriptor_proto.set_name("duration".to_owned());
        field_descriptor_proto.set_number(3);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto.set_type_name(
            ".".to_owned() + well_known_types::empty::Empty::descriptor().full_name(),
        );
        field_descriptor_proto.set_name("empty".to_owned());
        field_descriptor_proto.set_number(4);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto.set_type_name(
            ".".to_owned() + well_known_types::field_mask::FieldMask::descriptor().full_name(),
        );
        field_descriptor_proto.set_name("field_mask".to_owned());
        field_descriptor_proto.set_number(5);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto.set_type_name(
            ".".to_owned()
                + well_known_types::source_context::SourceContext::descriptor().full_name(),
        );
        field_descriptor_proto.set_name("source_context".to_owned());
        field_descriptor_proto.set_number(6);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto.set_type_name(
            ".".to_owned() + well_known_types::struct_::Struct::descriptor().full_name(),
        );
        field_descriptor_proto.set_name("struct".to_owned());
        field_descriptor_proto.set_number(7);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto.set_type_name(
            ".".to_owned() + well_known_types::timestamp::Timestamp::descriptor().full_name(),
        );
        field_descriptor_proto.set_name("timestamp".to_owned());
        field_descriptor_proto.set_number(8);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto.set_type_name(
            ".".to_owned() + well_known_types::type_::Type::descriptor().full_name(),
        );
        field_descriptor_proto.set_name("type".to_owned());
        field_descriptor_proto.set_number(9);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto.set_type_name(
            ".".to_owned() + well_known_types::wrappers::Int32Value::descriptor().full_name(),
        );
        field_descriptor_proto.set_name("int32_value".to_owned());
        field_descriptor_proto.set_number(10);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_MESSAGE);
        field_descriptor_proto
            .set_type_name(".".to_owned() + VehiclePropValueProto::descriptor().full_name());
        field_descriptor_proto.set_name("vehicle_prop_value".to_owned());
        field_descriptor_proto.set_number(11);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut field_descriptor_proto = FieldDescriptorProto::new();
        field_descriptor_proto.set_type(field_descriptor_proto::Type::TYPE_ENUM);
        field_descriptor_proto.set_type_name(
            ".".to_owned() + VehiclePropertyStatusProto::enum_descriptor().full_name(),
        );
        field_descriptor_proto.set_name("vehicle_property_status".to_owned());
        field_descriptor_proto.set_number(12);
        descriptor_proto.field.push(field_descriptor_proto);

        let mut file_descriptor_proto = FileDescriptorProto::new();
        file_descriptor_proto
            .dependency
            .push(well_known_types::any::file_descriptor().name().to_owned());
        file_descriptor_proto
            .dependency
            .push(well_known_types::api::file_descriptor().name().to_owned());
        file_descriptor_proto
            .dependency
            .push(well_known_types::duration::file_descriptor().name().to_owned());
        file_descriptor_proto
            .dependency
            .push(well_known_types::empty::file_descriptor().name().to_owned());
        file_descriptor_proto
            .dependency
            .push(well_known_types::field_mask::file_descriptor().name().to_owned());
        file_descriptor_proto
            .dependency
            .push(well_known_types::source_context::file_descriptor().name().to_owned());
        file_descriptor_proto
            .dependency
            .push(well_known_types::struct_::file_descriptor().name().to_owned());
        file_descriptor_proto
            .dependency
            .push(well_known_types::timestamp::file_descriptor().name().to_owned());
        file_descriptor_proto
            .dependency
            .push(well_known_types::type_::file_descriptor().name().to_owned());
        file_descriptor_proto
            .dependency
            .push(well_known_types::wrappers::file_descriptor().name().to_owned());
        file_descriptor_proto
            .dependency
            .push(VehiclePropValueProto::descriptor().file_descriptor().name().to_owned());
        file_descriptor_proto.dependency.push(
            vehicle_hal_property_protos::VehiclePropertyStatus::file_descriptor().name().to_owned(),
        );
        file_descriptor_proto.set_name("well_known_type_message.proto".to_owned());
        file_descriptor_proto.message_type.push(descriptor_proto);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.descriptor_protos = vec![file_descriptor_proto];
        config.metrics_report_configs.push(MetricsReportConfig::new());
        config
    }

    // Creates a config with start_trigger dependency on service_publisher through
    // aggregation_publisher expression nodes
    fn create_config_with_aggregation_publisher_expression_nodes() -> MetricsConfigProto {
        // Create trigger protos
        let mut start_trigger_proto = TriggerProto::new();
        START_TRIGGER_NAME.clone_into(&mut start_trigger_proto.name);
        let mut end_trigger_proto = TriggerProto::new();
        END_TRIGGER_NAME.clone_into(&mut end_trigger_proto.name);
        let mut finish_trigger_proto = TriggerProto::new();
        FINISH_TRIGGER_NAME.clone_into(&mut finish_trigger_proto.name);

        // Create publisher protos
        let mut service_publisher_proto = SourceProto::new();
        SERVICE_PUBLISHER_NAME.clone_into(&mut service_publisher_proto.name);
        service_publisher_proto.mut_data_source();

        // Create message builder for start_aggregation_publisher
        let mut proto_field_assignment = proto_message_builder::FieldAssignment::new();
        proto_field_assignment.field_name = FIELD_NAME.to_string();
        proto_field_assignment.set_no_aggregation(NoAggregation {
            expression_node_index: Some(0),
            ..Default::default()
        });
        let mut proto_message_builder = ProtoMessageBuilder::new();
        proto_message_builder.message_type = TEST_MESSAGE_TYPE_NAME.to_string();
        proto_message_builder.field_assignments.push(proto_field_assignment);

        // Create aggregation_publisher which is used only for determining when to start data
        // collection. Publisher's expression node is a field leaf node accessing service publisher.
        // The publisher starts its own data collection immediately on config initialization.
        let mut start_aggregation_publisher_proto = SourceProto::new();
        START_AGGREGATION_PUBLISHER_NAME.clone_into(&mut start_aggregation_publisher_proto.name);
        let start_aggregation_publisher = start_aggregation_publisher_proto.mut_aggregator();
        start_aggregation_publisher.message_builder =
            protobuf::MessageField::some(proto_message_builder);

        // Create message builder for collect_aggregation_publisher
        let mut proto_message_builder = ProtoMessageBuilder::new();
        proto_message_builder.message_type = TEST_MESSAGE_TYPE_NAME.to_string();

        // Create aggregation_publisher which is used only for data collection.
        // This publisher starts data collection after start_trigger fires
        let mut collect_aggregation_publisher_proto = SourceProto::new();
        COLLECT_AGGREGATION_PUBLISHER_NAME
            .clone_into(&mut collect_aggregation_publisher_proto.name);
        let collect_aggregation_publisher = collect_aggregation_publisher_proto.mut_aggregator();
        collect_aggregation_publisher.message_builder =
            protobuf::MessageField::some(proto_message_builder);

        // Set start_trigger to fire when aggregation publisher publishes a message.
        // This indirectly creates start_trigger's dependency on service publisher which is only a
        // part of expression node, making service_publisher be activated before start trigger fires
        let data_trigger = start_trigger_proto.mut_data_trigger();
        data_trigger.source_name.clone_from(&start_aggregation_publisher_proto.name);

        // Setup expression field leaf node
        let mut node_proto = NodeProto::new();
        node_proto.set_field_leaf_node(FieldLeafNode {
            source_name: SERVICE_PUBLISHER_NAME.to_owned(),
            ..Default::default()
        });

        // Build metrics config
        let mut config = MetricsConfigProto::new();

        config.uuid = CONFIG_UUID.to_string();
        config.start_trigger_name.clone_from(&start_trigger_proto.name);
        config.stop_trigger_name.clone_from(&end_trigger_proto.name);
        config.deactivate_trigger_name.clone_from(&finish_trigger_proto.name);
        config.descriptor_protos = create_test_file_descriptor_protos();
        config.sources.extend([
            service_publisher_proto,
            start_aggregation_publisher_proto,
            collect_aggregation_publisher_proto,
        ]);
        config.triggers.extend([start_trigger_proto, end_trigger_proto, finish_trigger_proto]);
        config.expression_nodes.extend([node_proto]);

        config
    }

    // Create a config with a service publisher, two aggregation publishers, and a conditional start
    // trigger. One of the aggregation publishers is used to determine when to start data collection
    // (i.e. start_trigger depends on it through the conditional trigger selector node index). The
    // second aggregation publisher is used only for data collection
    fn create_config_with_conditional_trigger_expression_nodes() -> MetricsConfigProto {
        // Create trigger protos
        let mut parent_trigger_proto = TriggerProto::new();
        PARENT_TRIGGER_NAME.clone_into(&mut parent_trigger_proto.name);
        let mut start_trigger_proto = TriggerProto::new();
        START_TRIGGER_NAME.clone_into(&mut start_trigger_proto.name);
        let mut end_trigger_proto = TriggerProto::new();
        END_TRIGGER_NAME.clone_into(&mut end_trigger_proto.name);
        let mut finish_trigger_proto = TriggerProto::new();
        FINISH_TRIGGER_NAME.clone_into(&mut finish_trigger_proto.name);

        // Create publisher protos
        let mut service_publisher_proto = SourceProto::new();
        SERVICE_PUBLISHER_NAME.clone_into(&mut service_publisher_proto.name);
        service_publisher_proto.mut_data_source();

        // Create message builder for aggregation publishers
        let mut proto_message_builder = ProtoMessageBuilder::new();
        proto_message_builder.message_type = TEST_MESSAGE_TYPE_NAME.to_string();

        // Create aggregation_publisher which is used only for determining when to
        // start data collection.
        let mut start_aggregation_publisher_proto = SourceProto::new();
        START_AGGREGATION_PUBLISHER_NAME.clone_into(&mut start_aggregation_publisher_proto.name);
        let aggregation_publisher = start_aggregation_publisher_proto.mut_aggregator();
        aggregation_publisher.message_builder =
            protobuf::MessageField::some(proto_message_builder.clone());

        // Create aggregation_publisher which is used only for data collection.
        let mut collect_aggregation_publisher_proto = SourceProto::new();
        COLLECT_AGGREGATION_PUBLISHER_NAME
            .clone_into(&mut collect_aggregation_publisher_proto.name);
        let aggregation_publisher = collect_aggregation_publisher_proto.mut_aggregator();
        aggregation_publisher.message_builder = protobuf::MessageField::some(proto_message_builder);

        // Setup expression field lead node
        let mut node_proto = NodeProto::new();
        node_proto.set_field_leaf_node(FieldLeafNode {
            source_name: START_AGGREGATION_PUBLISHER_NAME.to_owned(),
            ..Default::default()
        });

        // Setup start_trigger as a conditional which depends on aggregation publisher
        let conditional_trigger = start_trigger_proto.mut_conditional_trigger();
        conditional_trigger.trigger_names.push(parent_trigger_proto.name.clone());
        conditional_trigger.selector_node_index = Some(0);

        // Build metrics config
        let mut config = MetricsConfigProto::new();

        config.uuid = CONFIG_UUID.to_string();
        config.start_trigger_name.clone_from(&start_trigger_proto.name);
        config.stop_trigger_name.clone_from(&end_trigger_proto.name);
        config.deactivate_trigger_name.clone_from(&finish_trigger_proto.name);
        config.descriptor_protos = create_test_file_descriptor_protos();
        config.sources.extend([
            service_publisher_proto,
            start_aggregation_publisher_proto,
            collect_aggregation_publisher_proto,
        ]);
        config.triggers.extend([
            parent_trigger_proto,
            start_trigger_proto,
            end_trigger_proto,
            finish_trigger_proto,
        ]);
        config.expression_nodes.extend([node_proto]);

        config
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_with_invalid_uuid_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = MetricsConfigProto { uuid: INVALID_UUID.to_owned(), ..Default::default() };

        let result = orchestrator.initialize_config(&config, None).await;

        assert_that!(
            result,
            err(pat!(MetricsConfigOrchestratorError::InvalidMetricsConfigUuid {
                uuid: eq(INVALID_UUID)
            }))
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_duplicate_publisher_name_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_duplicate_publisher_name();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::DuplicateSourceDefinition { source_name }
            if source_name == SOME_PUBLISHER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_duplicate_trigger_name_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_duplicate_trigger_name();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::DuplicateTriggerDefinition { trigger_name }
            if trigger_name == SOME_TRIGGER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_duplicate_publisher_trigger_name_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_duplicate_publisher_trigger_name();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::DuplicateTriggerDefinition { trigger_name }
            if trigger_name == SOME_PUBLISHER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_publisher_trigger_cycle_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_publisher_trigger_cycle();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(&err, MetricsConfigOrchestratorError::CycledSourcesTriggers);
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_periodic_trigger_cycle_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_periodic_trigger_cycle();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(&err, MetricsConfigOrchestratorError::CycledSourcesTriggers);
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_aggregation_publisher_invalid_trigger_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_invalid_aggregation_publisher_trigger();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Trigger(name) } if name == INVALID_TRIGGER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_data_trigger_invalid_publisher_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_invalid_data_trigger_publisher();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Source(name) } if name == INVALID_PUBLISHER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_conditional_trigger_invalid_parent_trigger_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_invalid_conditional_trigger_parent_trigger();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Trigger(name) } if name == INVALID_TRIGGER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_duplicate_metrics_report_config_name_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_duplicate_metrics_report_config_name();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::DuplicateMetricsReportConfigName { name }
            if name == METRICS_REPORT_CONFIG_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_duplicate_uuid_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let (config1, config2) = create_configs_with_duplicate_uuid();
        orchestrator.initialize_config(&config1, None).await.unwrap();

        let err = orchestrator.initialize_config(&config2, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::DuplicateMetricsConfigUuid { uuid }
            if uuid == &*CONFIG_UUID
        );
        assert_eq!(orchestrator.configs.lock().len(), 1);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_invalid_expression_nodes_fails() {
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator.node_factory().fail_create_nodes();

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.expression_nodes.push(NodeProto::new());

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(&err, MetricsConfigOrchestratorError::InvalidExpressionNodes { .. });
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_publisher_factory_error_fails() {
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator
            .publisher_factory()
            .set_create_callback(|_| Some(PublisherFactoryError::UnknownPublisherType));
        let config = create_valid_config_with_publisher();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidSourceDefinition {
                factory_error: PublisherFactoryError::UnknownPublisherType,
                source_name
            } if source_name == SOME_PUBLISHER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_trigger_factory_error_fails() {
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator
            .trigger_factory()
            .set_create_callback(|_| Some(TriggerFactoryError::UnknownTriggerType));

        let config = create_valid_config_with_trigger();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidTriggerDefinition {
                        factory_error: TriggerFactoryError::UnknownTriggerType,
                        trigger_name
            } if trigger_name == SOME_TRIGGER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_metrics_report_config_factory_error_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator.metrics_report_generator_factory().error.lock().replace(
            MetricsReportGeneratorFactoryError::InvalidTriggerName {
                trigger_name: SOME_TRIGGER_NAME.to_owned(),
            },
        );
        let config = create_valid_config_with_metrics_report_config();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        let (report_config_name, factory_error) = match_unwrap!(
            err,
            MetricsConfigOrchestratorError::InvalidMetricsReportConfig {
                report_config_name,
                factory_error,
            } => (report_config_name, factory_error)
        );
        assert_eq!(report_config_name, METRICS_REPORT_CONFIG_NAME);
        assert_matches!(
            &factory_error,
            MetricsReportGeneratorFactoryError::InvalidTriggerName { trigger_name }
                if trigger_name == SOME_TRIGGER_NAME
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_with_dependencies_success() {
        let value1 = Arc::new(Int32Value { value: 101, ..Default::default() });
        let value2 = Arc::new(Int32Value { value: 10101, ..Default::default() });

        let mut service_publisher_mock =
            MockPublisher::new(SERVICE_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        service_publisher_mock
            .latest_message
            .replace(Arc::new(ProtobufDynamicMessage::new(Arc::<Int32Value>::clone(&value1))));

        let mut aggregation_publisher_mock =
            MockPublisher::new(AGGREGATION_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        aggregation_publisher_mock
            .latest_message
            .replace(Arc::new(ProtobufDynamicMessage::new(Arc::<Int32Value>::clone(&value2))));

        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let factory_calls = Arc::new(Mutex::new(Vec::new()));
        let factory_calls_clone1 = Arc::clone(&factory_calls);
        let factory_calls_clone2 = Arc::clone(&factory_calls);
        orchestrator.publisher_factory().add_publishers(vec![
            Arc::new(service_publisher_mock),
            Arc::new(aggregation_publisher_mock),
        ]);
        orchestrator.publisher_factory().set_create_callback(move |publisher_proto| {
            factory_calls_clone1.lock().push(publisher_proto.name.clone());
            None
        });
        orchestrator.trigger_factory().set_create_callback(move |trigger_proto| {
            factory_calls_clone2.lock().push(trigger_proto.name.clone());
            None
        });

        let config = create_valid_config_with_dependencies();

        orchestrator.initialize_config(&config, None).await.unwrap();

        let expected_calls = vec![
            SERVICE_PUBLISHER_NAME,
            DATA_TRIGGER_NAME,
            CONDITIONAL_TRIGGER_NAME,
            AGGREGATION_PUBLISHER_NAME,
        ];
        assert_eq!(*factory_calls.lock(), expected_calls);
        assert_eq!(*orchestrator.node_factory().num_nodes.lock(), 1);
        {
            let message_providers = orchestrator.node_factory().message_providers.lock();
            assert_eq!(message_providers.len(), 1);
            let message = message_providers[0]
                .get_message(SERVICE_PUBLISHER_NAME)
                .now_or_never()
                .unwrap()
                .unwrap()
                .unwrap()
                .to_protobuf()
                .unwrap();
            assert_that!(
                message,
                derefs_to(msg_dyn_eq(value1.as_ref(), &ReflectEqMode::default()))
            );
            let message = message_providers[0]
                .get_message(AGGREGATION_PUBLISHER_NAME)
                .now_or_never()
                .unwrap()
                .unwrap()
                .unwrap()
                .to_protobuf()
                .unwrap();
            assert_that!(
                message,
                derefs_to(msg_dyn_eq(value2.as_ref(), &ReflectEqMode::default()))
            );
        }
        let config = {
            let configs = orchestrator.configs.lock();
            assert_eq!(configs.len(), 1);
            Arc::clone(&configs[&*CONFIG_UUID])
        };
        assert_eq!(config.publishers.len(), 2);
        let config_state = config.state.lock().await;
        assert_matches!(&*config_state, MetricsConfigState::Running);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_invalid_start_trigger_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        SOME_TRIGGER_NAME.clone_into(&mut config.start_trigger_name);

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Trigger(name) } if name == SOME_TRIGGER_NAME
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_invalid_end_trigger_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        SOME_TRIGGER_NAME.clone_into(&mut config.stop_trigger_name);

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Trigger(name) } if name == SOME_TRIGGER_NAME
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_invalid_finish_trigger_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        SOME_TRIGGER_NAME.clone_into(&mut config.deactivate_trigger_name);

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Trigger(name) } if name == SOME_TRIGGER_NAME
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_only_end_trigger_set_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();

        let config = create_config_with_end_trigger_only();

        let err = orchestrator.initialize_config(&config, None).await.unwrap_err();

        assert_matches!(&err, MetricsConfigOrchestratorError::NoStartTriggerDefined);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_with_lifecycle_triggers_success() {
        const ACTIVATE: &str = "activate";
        const DEACTIVATE: &str = "deactivate";
        const SUBSCRIBE: &str = "subscribe";
        const UNSUBSCRIBE: &str = "unsubscribe";

        // Setup callbacks that log actions and current MetricsConfig state.
        let factory_calls = Arc::new(Mutex::new(Vec::new()));

        let factory_calls_clone = Arc::clone(&factory_calls);
        let subscribe_callback = move |name: &str| {
            factory_calls_clone.lock().push((SUBSCRIBE.to_owned(), name.to_owned()))
        };
        let factory_calls_clone = Arc::clone(&factory_calls);
        let unsubscribe_callback = move |name: &str| {
            factory_calls_clone.lock().push((UNSUBSCRIBE.to_owned(), name.to_owned()))
        };

        // Create start, end and finish mock triggers that use callbacks.
        let mut start_trigger_mock = MockTrigger::new_for_subscriber(
            START_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigStart,
        );
        start_trigger_mock.set_subscribe_callback(subscribe_callback.clone());
        start_trigger_mock.set_unsubscribe_callback(unsubscribe_callback.clone());

        let mut end_trigger_mock = MockTrigger::new_for_subscriber(
            END_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigEnd,
        );
        end_trigger_mock.set_subscribe_callback(subscribe_callback.clone());
        end_trigger_mock.set_unsubscribe_callback(unsubscribe_callback);

        let mut finish_trigger_mock = MockTrigger::new_for_subscriber(
            FINISH_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigFinish,
        );
        finish_trigger_mock.set_subscribe_callback(subscribe_callback);

        // Create and setup mock publisher.
        let mut publisher_mock = MockPublisher::new(SOME_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);

        let factory_calls_clone = Arc::clone(&factory_calls);
        publisher_mock.set_activate_callback(move |name| {
            factory_calls_clone.lock().push((ACTIVATE.to_owned(), name.to_owned()));
        });

        // Create and setup mock report generator.
        let mut report_generator_mock =
            MockMetricsReportGenerator::new(REPORT_GENERATOR_NAME.to_owned());
        report_generator_mock.expected_reason = Some(ReportReason::INCOMPLETE_STOPPED);
        let factory_calls_clone = Arc::clone(&factory_calls);
        report_generator_mock.set_activate_callback(move |name| {
            factory_calls_clone.lock().push((ACTIVATE.to_owned(), name.to_owned()))
        });
        let factory_calls_clone = Arc::clone(&factory_calls);
        report_generator_mock.set_deactivate_callback(move |name| {
            factory_calls_clone.lock().push((DEACTIVATE.to_owned(), name.to_owned()))
        });

        // Create and setup orchestrator.
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let start_trigger_mock = Arc::new(start_trigger_mock);
        let end_trigger_mock = Arc::new(end_trigger_mock);
        orchestrator
            .metrics_report_generator_factory()
            .add_report_generators(vec![report_generator_mock.into()]);
        orchestrator.publisher_factory().add_publishers(vec![publisher_mock.into()]);
        orchestrator.trigger_factory().add_triggers(vec![
            Arc::clone(&start_trigger_mock),
            Arc::clone(&end_trigger_mock),
            finish_trigger_mock.into(),
        ]);

        // Create metrics config.
        let mut start_trigger = TriggerProto::new();
        START_TRIGGER_NAME.clone_into(&mut start_trigger.name);
        let mut end_trigger = TriggerProto::new();
        END_TRIGGER_NAME.clone_into(&mut end_trigger.name);
        let mut finish_trigger = TriggerProto::new();
        FINISH_TRIGGER_NAME.clone_into(&mut finish_trigger.name);
        let mut publisher = SourceProto::new();
        SOME_PUBLISHER_NAME.clone_into(&mut publisher.name);
        let mut metrics_report_config = MetricsReportConfig::new();
        REPORT_GENERATOR_NAME.clone_into(&mut metrics_report_config.name);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.start_trigger_name.clone_from(&start_trigger.name);
        config.stop_trigger_name.clone_from(&end_trigger.name);
        config.deactivate_trigger_name.clone_from(&finish_trigger.name);
        config.metrics_report_configs.push(metrics_report_config);
        config.triggers.extend([start_trigger, end_trigger, finish_trigger]);
        config.sources.push(publisher);

        // Initialize config.
        orchestrator.initialize_config(&config, None).await.unwrap();

        // Fire twice to verify that the second fire event is ignored.
        start_trigger_mock.fire().await;
        start_trigger_mock.fire().await;

        // Yield to make sure trigger handler task is processed.
        tokio::task::yield_now().await;

        // Fire twice to verify that the second fire event is ignored.
        end_trigger_mock.fire().await;
        end_trigger_mock.fire().await;

        // Yield to make sure trigger handler task is processed.
        tokio::task::yield_now().await;

        let expected_calls = vec![
            (SUBSCRIBE.to_owned(), START_TRIGGER_NAME.to_owned()),
            (SUBSCRIBE.to_owned(), FINISH_TRIGGER_NAME.to_owned()),
            (ACTIVATE.to_owned(), SOME_PUBLISHER_NAME.to_owned()),
            (ACTIVATE.to_owned(), REPORT_GENERATOR_NAME.to_owned()),
            (SUBSCRIBE.to_owned(), END_TRIGGER_NAME.to_owned()),
            (UNSUBSCRIBE.to_owned(), START_TRIGGER_NAME.to_owned()),
            (UNSUBSCRIBE.to_owned(), END_TRIGGER_NAME.to_owned()),
            (DEACTIVATE.to_owned(), REPORT_GENERATOR_NAME.to_owned()),
            (SUBSCRIBE.to_owned(), START_TRIGGER_NAME.to_owned()),
        ];
        assert_eq!(*factory_calls.lock(), expected_calls);
        let config = { Arc::clone(&orchestrator.configs.lock()[&*CONFIG_UUID]) };
        let config_state = config.state.lock().await;
        assert_matches!(&*config_state, MetricsConfigState::NotStarted);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_no_start_trigger_starts_data_collection() {
        // Create and setup mock report generator.
        let mut report_generator_mock =
            MockMetricsReportGenerator::new(REPORT_GENERATOR_NAME.to_owned());

        let num_calls = Arc::new(AtomicU32::new(0));
        let num_calls_clone = Arc::clone(&num_calls);
        report_generator_mock.set_activate_callback(move |_| {
            num_calls_clone.fetch_add(1, Ordering::AcqRel);
        });

        // Create and setup orchestrator.
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator
            .metrics_report_generator_factory()
            .add_report_generators(vec![report_generator_mock.into()]);

        // Create metrics config.
        let mut metrics_report_config = MetricsReportConfig::new();
        REPORT_GENERATOR_NAME.clone_into(&mut metrics_report_config.name);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.metrics_report_configs.push(metrics_report_config);

        // Initialize config.
        orchestrator.initialize_config(&config, None).await.unwrap();

        // Verify that the report generator was activated.
        assert_eq!(num_calls.load(Ordering::Acquire), 1);
        let config = { Arc::clone(&orchestrator.configs.lock()[&*CONFIG_UUID]) };
        let config_state = config.state.lock().await;
        assert_matches!(&*config_state, MetricsConfigState::Running);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_activates_publishers_topologically() {
        // The names of the publishers set up in a way that alphabetic sorting
        // will never sort them topologically.
        const AGGREGATION_PUBLISHER_NAME_2: &str = "000_publisher";
        const AGGREGATION_DATA_TRIGGER_NAME: &str = "aggregation_data_trigger";
        const SERVICE_DATA_TRIGGER_NAME: &str = "service_data_trigger_name";

        // Setup mocks and call tracker.
        let activate_calls = Arc::new(Mutex::new(vec![]));

        let mut aggregation_publisher1_mock =
            MockPublisher::new(AGGREGATION_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        let activate_calls_clone = Arc::clone(&activate_calls);
        aggregation_publisher1_mock.set_activate_callback(move |name| {
            activate_calls_clone.lock().push(name.to_owned());
        });

        let mut service_publisher_mock =
            MockPublisher::new(SERVICE_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        let activate_calls_clone = Arc::clone(&activate_calls);
        service_publisher_mock.set_activate_callback(move |name| {
            activate_calls_clone.lock().push(name.to_owned());
        });

        let mut aggregation_publisher2_mock =
            MockPublisher::new(AGGREGATION_PUBLISHER_NAME_2.to_owned(), *CONFIG_UUID);
        let activate_calls_clone = Arc::clone(&activate_calls);
        aggregation_publisher2_mock.set_activate_callback(move |name| {
            activate_calls_clone.lock().push(name.to_owned());
        });

        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator.publisher_factory().add_publishers(vec![
            Arc::new(aggregation_publisher1_mock),
            Arc::new(service_publisher_mock),
            Arc::new(aggregation_publisher2_mock),
        ]);

        // Setup config protobuf messages with the following dependencies:
        // Aggregation publisher 2 -> Aggregation data trigger -> Aggregation publisher 1 ->
        // Service data trigger -> Service publisher.
        let mut service_publisher = SourceProto::new();
        SERVICE_PUBLISHER_NAME.clone_into(&mut service_publisher.name);
        service_publisher.mut_data_source();

        let mut service_data_trigger = TriggerProto::new();
        SERVICE_DATA_TRIGGER_NAME.clone_into(&mut service_data_trigger.name);
        service_data_trigger.mut_data_trigger().source_name.clone_from(&service_publisher.name);

        let mut aggregation_publisher1 = SourceProto::new();
        AGGREGATION_PUBLISHER_NAME.clone_into(&mut aggregation_publisher1.name);
        let aggregation_publisher = aggregation_publisher1.mut_aggregator();
        aggregation_publisher.message_builder.mut_or_insert_default().message_type =
            TEST_MESSAGE_TYPE_NAME.to_string();
        aggregation_publisher.trigger_names.push(service_data_trigger.name.clone());

        let mut aggregation_data_trigger = TriggerProto::new();
        AGGREGATION_DATA_TRIGGER_NAME.clone_into(&mut aggregation_data_trigger.name);
        aggregation_data_trigger
            .mut_data_trigger()
            .source_name
            .clone_from(&aggregation_publisher1.name);

        let mut aggregation_publisher2 = SourceProto::new();
        AGGREGATION_PUBLISHER_NAME_2.clone_into(&mut aggregation_publisher2.name);
        let aggregation_publisher = aggregation_publisher2.mut_aggregator();
        aggregation_publisher.message_builder.mut_or_insert_default().message_type =
            TEST_MESSAGE_TYPE_NAME.to_string();
        aggregation_publisher.trigger_names.push(aggregation_data_trigger.name.clone());

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.descriptor_protos = create_test_file_descriptor_protos();
        config.sources.push(aggregation_publisher2);
        config.sources.push(aggregation_publisher1);
        config.sources.push(service_publisher);
        config.triggers.push(aggregation_data_trigger);
        config.triggers.push(service_data_trigger);

        // Initialize config.
        orchestrator.initialize_config(&config, None).await.unwrap();

        // Verify that service publisher was activated first.
        let expected_activations = vec![
            SERVICE_PUBLISHER_NAME.to_owned(),
            AGGREGATION_PUBLISHER_NAME.to_owned(),
            AGGREGATION_PUBLISHER_NAME_2.to_owned(),
        ];
        assert_eq!(*activate_calls.lock(), expected_activations);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_with_known_protobuf_type_success() {
        sdv_telemetry_flags::set_vehicle_properties_enabled(true);
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_valid_config_with_known_protobuf_type();

        orchestrator.initialize_config(&config, None).await.unwrap();
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_callback_triggered_when_finish_trigger_fires() {
        // Setup orchestrator.
        let finish_trigger_mock = Arc::new(MockTrigger::new_for_subscriber(
            FINISH_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigFinish,
        ));
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let (tx, rx) = oneshot_callback();
        orchestrator.finish_trigger_fired_callback =
            Arc::new(move |uuid, _context, _compute_order, _countdown_latch| tx(uuid));
        orchestrator.trigger_factory().add_triggers(vec![Arc::clone(&finish_trigger_mock)]);

        // Setup Metrics Config.
        let mut finish_trigger_proto = TriggerProto::new();
        FINISH_TRIGGER_NAME.clone_into(&mut finish_trigger_proto.name);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.deactivate_trigger_name.clone_from(&finish_trigger_proto.name);
        config.triggers.push(finish_trigger_proto);

        // Initialize config.
        orchestrator.initialize_config(&config, None).await.unwrap();

        // Fire finish trigger. This should finish the config.
        finish_trigger_mock.fire().await;

        // Verify uuid that was received by the callback.
        assert_eq!(&rx.await, &*CONFIG_UUID);
    }

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        initialize_config_considers_start_trigger_dependencies,

        |config: MetricsConfigProto, parent_trigger: Option<Arc<MockTrigger>>| async move {
            let start_trigger_mock = Arc::new(MockTrigger::new_for_subscriber(
                START_TRIGGER_NAME.to_owned(),
                *CONFIG_UUID,
                TriggerSubscriber::MetricsConfigStart,
            ));
            let end_trigger_mock = Arc::new(MockTrigger::new_for_subscriber(
                END_TRIGGER_NAME.to_owned(),
                *CONFIG_UUID,
                TriggerSubscriber::MetricsConfigEnd,
            ));
            let finish_trigger_mock = Arc::new(MockTrigger::new_for_subscriber(
                FINISH_TRIGGER_NAME.to_owned(),
                *CONFIG_UUID,
                TriggerSubscriber::MetricsConfigFinish,
            ));

            // Set up activation and start_data_collection callbacks
            let actions_container = Arc::new(Mutex::new(Vec::new()));

            let actions_container_clone = Arc::clone(&actions_container);
            let activate_callback = move |name: &str| {
                actions_container_clone.lock().push(("activate", name.to_owned()));
            };

            // Setup mock publishers.
            let mut service_publisher_mock =
                MockPublisher::new(SERVICE_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
            service_publisher_mock.set_activate_callback(activate_callback.clone());

            let mut start_aggregation_publisher_mock =
                MockPublisher::new(START_AGGREGATION_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
            start_aggregation_publisher_mock.set_activate_callback(activate_callback.clone());

            let mut collect_aggregation_publisher_mock =
                MockPublisher::new(COLLECT_AGGREGATION_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
            collect_aggregation_publisher_mock.set_activate_callback(activate_callback.clone());

            // Setup orchestrator with a real (non-mocked) node factory
            let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
            orchestrator.node_factory = Box::new(NodeFactoryImpl::new());

            orchestrator.publisher_factory().add_publishers(vec![
                Arc::new(service_publisher_mock),
                Arc::new(start_aggregation_publisher_mock),
                Arc::new(collect_aggregation_publisher_mock),
            ]);

            // Include parent trigger if set
            if let Some(parent_trigger) = parent_trigger {
                orchestrator.trigger_factory().add_triggers(vec![parent_trigger]);
            }
            orchestrator.trigger_factory().add_triggers(vec![
                Arc::clone(&start_trigger_mock),
                end_trigger_mock,
                finish_trigger_mock,
            ]);

            // Initialize config.
            orchestrator.initialize_config(&config, None).await.unwrap();

            // Verify that publishers were activated and data collection has been started for
            // those which start trigger depends on. Activation order of start aggregation and
            // service publishers can be any because expressions do not impact topological sorting
            assert_that!(
                *actions_container.lock(),
                unordered_elements_are!(
                    eq(&("activate", START_AGGREGATION_PUBLISHER_NAME.to_owned())),
                    eq(&("activate", SERVICE_PUBLISHER_NAME.to_owned())),
                )
            );

            // Start data collection
            start_trigger_mock.fire().await;
            // Yield to make sure trigger handler task is processed.
            tokio::task::yield_now().await;

            // Verify that data collection has been started for collection publisher
            assert_that!(*actions_container.lock(), len(eq(3)));
            assert_that!(
                *actions_container.lock().last().unwrap(),
                eq(&("activate", COLLECT_AGGREGATION_PUBLISHER_NAME.to_owned())),
            );
        },

        // This test verifies that aggregation publishers are considered in resolving dependencies
        // of a start trigger. For example, start trigger might be a conditional trigger firing when
        // a certain aggregation satisfies some condition. In that case, such aggregation publishers
        // should start data collection immediately when metrics config is initialized, while
        // other aggregation publishers must start their data collection after start trigger fires.
        on_aggregation_publisher: (
            create_config_with_aggregation_publisher_expression_nodes(),
            None
        ),

        // This test verifies that conditional triggers are considered in resolving dependencies of
        // a start trigger. This includes start trigger itself being a conditional trigger, or
        // having an indirect dependency on another conditional trigger through the other objects it
        // depends on. Even though triggers are never activated on its own but only when a
        // subscribed object is activated, they still might use aggregation publishers for their
        // expression evaluation, and in that case such publishers should start data collection
        // immediately when the metrics config is initialized, while other aggregation publishers
        // have to start their own data collection only after start trigger fires.
        on_conditional_trigger: (
            create_config_with_conditional_trigger_expression_nodes(),
            Some(Arc::new(MockTrigger::new_for_subscriber(
                PARENT_TRIGGER_NAME.to_owned(),
                *CONFIG_UUID,
                TriggerSubscriber::ConditionalTrigger { name: START_TRIGGER_NAME.to_owned() },
            )))
        ),
    );

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn initialize_config_aggregation_publisher_acts_on_start_trigger() {
        // Create orchestrator
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();

        // Create start trigger
        let mut start_trigger_mock = MockTrigger::new(START_TRIGGER_NAME.to_owned(), *CONFIG_UUID);
        start_trigger_mock.expected_subscribers.push(TriggerSubscriber::MetricsConfigStart);
        start_trigger_mock.expected_subscribers.push(TriggerSubscriber::AggregationPublisher {
            name: AGGREGATION_PUBLISHER_NAME.to_owned(),
        });
        let start_trigger_mock = Arc::new(start_trigger_mock);

        // Create trigger factory
        let mut trigger_factory = MockTriggerFactory::new();
        trigger_factory.add_triggers(vec![Arc::clone(&start_trigger_mock)]);
        orchestrator.trigger_factory = Box::new(trigger_factory);

        // Create message builder
        let message_builder = Arc::new(MockMessageBuilder::new());
        let message_builder_factory = MockMessageBuilderFactory::new();
        message_builder_factory.set_next_builder(Arc::clone(&message_builder));

        // Create components of publisher factory
        let service_adapter = Arc::new(ServiceAdapterImpl::new(
            Arc::new(MockServicePublisherAccessor::new()),
            Arc::new(StatusReporter::new(|_| {})),
        ));
        let node_evaluation_context_factory = Arc::new(NodeEvaluationContextFactoryImpl::new(
            sdv_telemetry_platform_abstraction_layer::new_stub_pal(),
        ));
        let status_reporter = Arc::new(StatusReporter::new(|_| {}));

        // Create publisher factory
        orchestrator.publisher_factory = Box::new(PublisherFactoryImpl::new(
            Arc::new(message_builder_factory),
            service_adapter,
            node_evaluation_context_factory,
            status_reporter,
        ));

        // Create start trigger proto
        let mut start_trigger_proto = TriggerProto::new();
        start_trigger_proto.name = START_TRIGGER_NAME.to_owned();

        // Create aggregation publisher proto
        let mut publisher_proto = SourceProto::new();
        publisher_proto.name = AGGREGATION_PUBLISHER_NAME.to_owned();
        let publisher = publisher_proto.mut_aggregator();
        publisher.trigger_names.push(START_TRIGGER_NAME.to_owned());
        let mut message_builder_proto = ProtoMessageBuilder::new();
        message_builder_proto.message_type = TEST_MESSAGE_TYPE_NAME.to_string();
        publisher.message_builder = protobuf::MessageField::some(message_builder_proto);

        // Create Metrics Config
        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.start_trigger_name = START_TRIGGER_NAME.to_owned();
        config.sources.push(publisher_proto);
        config.triggers.push(start_trigger_proto);
        config.descriptor_protos = create_test_file_descriptor_protos();

        // Initialize config
        orchestrator.initialize_config(&config, None).await.unwrap();

        // Start data collection
        start_trigger_mock.fire().await;
        // Yield to make sure trigger handler task is processed.
        tokio::task::yield_now().await;

        // The aggregation publisher should be triggered by the start trigger, which in turn
        // calls the message builder.
        assert_eq!(message_builder.get_num_build_calls(), 1);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn finish_config_non_existing_uuid_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();

        let err = orchestrator.finish_config(&CONFIG_UUID).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::MetricsConfigNotFound { uuid } if uuid == &*CONFIG_UUID
        )
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn finish_config_not_started_unsubscribes() {
        // Setup trigger mocks.
        let name_container = Arc::new(Mutex::new(vec![]));
        let mut start_trigger_mock = MockTrigger::new_for_subscriber(
            START_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigStart,
        );
        let name_container_clone = Arc::clone(&name_container);
        start_trigger_mock.set_unsubscribe_callback(move |name| {
            name_container_clone.lock().push(name.to_owned())
        });

        let mut end_trigger_mock = MockTrigger::new_for_subscriber(
            END_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigEnd,
        );
        let name_container_clone = Arc::clone(&name_container);
        end_trigger_mock.set_unsubscribe_callback(move |name| {
            name_container_clone.lock().push(name.to_owned())
        });

        let mut finish_trigger_mock = MockTrigger::new_for_subscriber(
            FINISH_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigFinish,
        );
        let name_container_clone = Arc::clone(&name_container);
        finish_trigger_mock.set_unsubscribe_callback(move |name| {
            name_container_clone.lock().push(name.to_owned())
        });

        // Setup mock publishers.
        let mut service_publisher_mock =
            MockPublisher::new(SERVICE_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        let name_container_clone = Arc::clone(&name_container);
        service_publisher_mock.set_deactivate_callback(move |name| {
            name_container_clone.lock().push(name.to_owned());
        });

        let mut aggregation_publisher_mock =
            MockPublisher::new(AGGREGATION_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        let name_container_clone = Arc::clone(&name_container);
        aggregation_publisher_mock.set_deactivate_callback(move |name| {
            name_container_clone.lock().push(name.to_owned());
        });

        // Setup orchestrator.
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let start_trigger_mock = Arc::new(start_trigger_mock);
        let end_trigger_mock = Arc::new(end_trigger_mock);
        let finish_trigger_mock = Arc::new(finish_trigger_mock);
        orchestrator.publisher_factory().add_publishers(vec![
            Arc::new(service_publisher_mock),
            Arc::new(aggregation_publisher_mock),
        ]);
        orchestrator.trigger_factory().add_triggers(vec![
            Arc::clone(&start_trigger_mock),
            Arc::clone(&end_trigger_mock),
            Arc::clone(&finish_trigger_mock),
        ]);

        // Setup Metrics Config.
        let mut service_publisher_proto = SourceProto::new();
        SERVICE_PUBLISHER_NAME.clone_into(&mut service_publisher_proto.name);
        let mut aggregation_publisher_proto = SourceProto::new();
        AGGREGATION_PUBLISHER_NAME.clone_into(&mut aggregation_publisher_proto.name);
        let mut start_trigger_proto = TriggerProto::new();
        START_TRIGGER_NAME.clone_into(&mut start_trigger_proto.name);
        let mut end_trigger_proto = TriggerProto::new();
        END_TRIGGER_NAME.clone_into(&mut end_trigger_proto.name);
        let mut finish_trigger_proto = TriggerProto::new();
        FINISH_TRIGGER_NAME.clone_into(&mut finish_trigger_proto.name);

        let aggregation_publisher = aggregation_publisher_proto.mut_aggregator();
        aggregation_publisher.trigger_names.push(start_trigger_proto.name.clone());
        let mut proto_message_builder = ProtoMessageBuilder::new();
        proto_message_builder.message_type = TEST_MESSAGE_TYPE_NAME.to_string();
        aggregation_publisher.message_builder = protobuf::MessageField::some(proto_message_builder);

        let data_trigger = start_trigger_proto.mut_data_trigger();
        data_trigger.source_name.clone_from(&service_publisher_proto.name);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.start_trigger_name.clone_from(&start_trigger_proto.name);
        config.stop_trigger_name.clone_from(&end_trigger_proto.name);
        config.deactivate_trigger_name.clone_from(&finish_trigger_proto.name);
        config.descriptor_protos = create_test_file_descriptor_protos();
        config.sources.extend([service_publisher_proto, aggregation_publisher_proto]);
        config.triggers.extend([start_trigger_proto, end_trigger_proto, finish_trigger_proto]);

        // Initialize config.
        orchestrator.initialize_config(&config, None).await.unwrap();

        // Store metrics config Rust object.
        let metrics_config = Arc::clone(&orchestrator.configs.lock()[&CONFIG_UUID]);

        // Finish config.
        orchestrator.finish_config(&CONFIG_UUID).await.unwrap();

        // Fire start trigger. This should be ignored.
        start_trigger_mock.fire().await;

        // Verify config state.
        {
            let config_state = metrics_config.state.lock().await;
            assert_matches!(*config_state, MetricsConfigState::Finished);
        }

        // Verify that the config was removed from the map.
        assert!(
            !orchestrator.configs.lock().contains_key(&*CONFIG_UUID),
            "Config was not removed from the map"
        );

        // Verify the order of calls.
        // Note: aggregation publisher depends on start_trigger which doesn't fire before the config
        // is finished, so no activation and deactivation happens for it
        assert_eq!(
            *name_container.lock(),
            [FINISH_TRIGGER_NAME, START_TRIGGER_NAME, SERVICE_PUBLISHER_NAME]
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn finish_config_running_unsubscribes_and_deactivates() {
        // Setup trigger mocks.
        let name_container = Arc::new(Mutex::new(vec![]));

        let mut end_trigger_mock = MockTrigger::new_for_subscriber(
            END_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigEnd,
        );
        let name_container_clone = Arc::clone(&name_container);
        end_trigger_mock.set_unsubscribe_callback(move |name| {
            name_container_clone.lock().push(name.to_owned())
        });

        let mut finish_trigger_mock = MockTrigger::new_for_subscriber(
            FINISH_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigFinish,
        );
        let name_container_clone = Arc::clone(&name_container);
        finish_trigger_mock.set_unsubscribe_callback(move |name| {
            name_container_clone.lock().push(name.to_owned())
        });

        // Setup mock publishers.
        let mut service_publisher_mock =
            MockPublisher::new(SERVICE_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        let name_container_clone = Arc::clone(&name_container);
        service_publisher_mock.set_deactivate_callback(move |name| {
            name_container_clone.lock().push(name.to_owned());
        });

        let mut aggregation_publisher_mock =
            MockPublisher::new(AGGREGATION_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        let name_container_clone = Arc::clone(&name_container);
        aggregation_publisher_mock.set_deactivate_callback(move |name| {
            name_container_clone.lock().push(name.to_owned());
        });

        // Setup mock report generator.
        let mut report_generator_mock =
            MockMetricsReportGenerator::new(REPORT_GENERATOR_NAME.to_owned());
        report_generator_mock.expected_reason = Some(ReportReason::INCOMPLETE_DEACTIVATED);
        let name_container_clone = Arc::clone(&name_container);
        report_generator_mock
            .set_deactivate_callback(move |name| name_container_clone.lock().push(name.to_owned()));

        // Setup orchestrator.
        let start_trigger_mock = Arc::new(MockTrigger::new_for_subscriber(
            START_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigStart,
        ));
        let end_trigger_mock = Arc::new(end_trigger_mock);
        let finish_trigger_mock = Arc::new(finish_trigger_mock);
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator.publisher_factory().add_publishers(vec![
            Arc::new(service_publisher_mock),
            Arc::new(aggregation_publisher_mock),
        ]);
        orchestrator.trigger_factory().add_triggers(vec![
            Arc::clone(&start_trigger_mock),
            Arc::clone(&end_trigger_mock),
            Arc::clone(&finish_trigger_mock),
        ]);
        orchestrator
            .metrics_report_generator_factory()
            .add_report_generators(vec![report_generator_mock.into()]);

        // Setup Metrics Config.
        let mut service_publisher_proto = SourceProto::new();
        SERVICE_PUBLISHER_NAME.clone_into(&mut service_publisher_proto.name);
        let mut aggregation_publisher_proto = SourceProto::new();
        AGGREGATION_PUBLISHER_NAME.clone_into(&mut aggregation_publisher_proto.name);
        let mut start_trigger_proto = TriggerProto::new();
        START_TRIGGER_NAME.clone_into(&mut start_trigger_proto.name);
        let mut end_trigger_proto = TriggerProto::new();
        END_TRIGGER_NAME.clone_into(&mut end_trigger_proto.name);
        let mut finish_trigger_proto = TriggerProto::new();
        FINISH_TRIGGER_NAME.clone_into(&mut finish_trigger_proto.name);
        let mut metrics_report_config = MetricsReportConfig::new();
        REPORT_GENERATOR_NAME.clone_into(&mut metrics_report_config.name);

        let aggregation_publisher = aggregation_publisher_proto.mut_aggregator();
        aggregation_publisher.trigger_names.push(start_trigger_proto.name.clone());
        let mut proto_message_builder = ProtoMessageBuilder::new();
        proto_message_builder.message_type = TEST_MESSAGE_TYPE_NAME.to_string();
        aggregation_publisher.message_builder = protobuf::MessageField::some(proto_message_builder);

        let data_trigger = start_trigger_proto.mut_data_trigger();
        data_trigger.source_name.clone_from(&service_publisher_proto.name);

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.start_trigger_name.clone_from(&start_trigger_proto.name);
        config.stop_trigger_name.clone_from(&end_trigger_proto.name);
        config.deactivate_trigger_name.clone_from(&finish_trigger_proto.name);
        config.descriptor_protos = create_test_file_descriptor_protos();
        config.metrics_report_configs.push(metrics_report_config);
        config.sources.extend([service_publisher_proto, aggregation_publisher_proto]);
        config.triggers.extend([start_trigger_proto, end_trigger_proto, finish_trigger_proto]);

        // Initialize config.
        orchestrator.initialize_config(&config, None).await.unwrap();

        // Store metrics config Rust object.
        let metrics_config = Arc::clone(&orchestrator.configs.lock()[&*CONFIG_UUID]);

        // Fire start trigger. This should start data collection.
        start_trigger_mock.fire().await;

        // Yield to make sure trigger handler task is processed.
        tokio::task::yield_now().await;

        // Finish config.
        orchestrator.finish_config(&CONFIG_UUID).await.unwrap();

        // Fire end and finish triggers. This should be ignored.
        end_trigger_mock.fire().await;
        finish_trigger_mock.fire().await;

        // Verify config state.
        {
            let config_state = metrics_config.state.lock().await;
            assert_matches!(*config_state, MetricsConfigState::Finished);
        }

        // Verify that the config was removed from the map.
        assert!(
            !orchestrator.configs.lock().contains_key(&*CONFIG_UUID),
            "Config was not removed from the map"
        );

        // Verify that there was exactly one unsubscribe call.
        assert_eq!(
            *name_container.lock(),
            [
                FINISH_TRIGGER_NAME,
                END_TRIGGER_NAME,
                REPORT_GENERATOR_NAME,
                AGGREGATION_PUBLISHER_NAME,
                SERVICE_PUBLISHER_NAME
            ]
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn finish_config_publishers_deactivated_on_usage() {
        // Setup trigger mocks.
        let start_trigger_mock = Arc::new(MockTrigger::new_for_subscriber(
            START_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigStart,
        ));
        let end_trigger_mock = Arc::new(MockTrigger::new_for_subscriber(
            END_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigEnd,
        ));

        let finish_trigger_mock = Arc::new(MockTrigger::new_for_subscriber(
            FINISH_TRIGGER_NAME.to_owned(),
            *CONFIG_UUID,
            TriggerSubscriber::MetricsConfigFinish,
        ));

        // Create deactivation callback
        let deactivation_container = Arc::new(Mutex::new(HashSet::new()));
        let set_deactivation_callback = |publisher_mock: &mut MockPublisher| {
            let deactivation_container_clone = Arc::clone(&deactivation_container);
            publisher_mock.set_deactivate_callback(move |name| {
                deactivation_container_clone.lock().insert(name.to_owned());
            });
        };

        // Setup mock publishers.
        let mut service_publisher_mock =
            MockPublisher::new(SERVICE_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        set_deactivation_callback(&mut service_publisher_mock);

        let mut start_aggregation_publisher_mock =
            MockPublisher::new(START_AGGREGATION_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        set_deactivation_callback(&mut start_aggregation_publisher_mock);

        let mut collect_aggregation_publisher_mock =
            MockPublisher::new(COLLECT_AGGREGATION_PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        set_deactivation_callback(&mut collect_aggregation_publisher_mock);

        // Setup orchestrator with real node factory (not mocked)
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator.node_factory = Box::new(NodeFactoryImpl::new());

        orchestrator.publisher_factory().add_publishers(vec![
            Arc::new(service_publisher_mock),
            Arc::new(start_aggregation_publisher_mock),
            Arc::new(collect_aggregation_publisher_mock),
        ]);
        orchestrator.trigger_factory().add_triggers(vec![
            Arc::clone(&start_trigger_mock),
            Arc::clone(&end_trigger_mock),
            Arc::clone(&finish_trigger_mock),
        ]);

        // Create metrics config with publisher and trigger protos
        let config = create_config_with_aggregation_publisher_expression_nodes();

        // Initialize config.
        orchestrator.initialize_config(&config, None).await.unwrap();

        // Start data collection
        start_trigger_mock.fire().await;
        // Yield to make sure trigger handler task is processed.
        tokio::task::yield_now().await;

        // Stop data collection and verify data collection publisher was deactivated after end trigger fired.
        end_trigger_mock.fire().await;
        // Yield to make sure trigger handler task is processed.
        tokio::task::yield_now().await;
        assert_eq!(
            *deactivation_container.lock(),
            [COLLECT_AGGREGATION_PUBLISHER_NAME.to_owned()].into_iter().collect()
        );

        // Finish config and verify all publishers are deactivated
        orchestrator.finish_config(&CONFIG_UUID).await.unwrap();
        assert_eq!(
            *deactivation_container.lock(),
            [
                COLLECT_AGGREGATION_PUBLISHER_NAME.to_owned(),
                SERVICE_PUBLISHER_NAME.to_owned(),
                START_AGGREGATION_PUBLISHER_NAME.to_owned()
            ]
            .into_iter()
            .collect()
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_with_invalid_uuid_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = MetricsConfigProto { uuid: INVALID_UUID.to_owned(), ..Default::default() };

        let result = orchestrator.validate_config(&config).await;

        assert_that!(
            result,
            err(pat!(MetricsConfigOrchestratorError::InvalidMetricsConfigUuid {
                uuid: eq(INVALID_UUID)
            }))
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_with_invalid_expression_nodes_fails() {
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator.node_factory().fail_validate();
        let config = create_valid_config_with_dependencies();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(&err, MetricsConfigOrchestratorError::InvalidExpressionNodes { .. });
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_duplicate_publisher_name_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_duplicate_publisher_name();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::DuplicateSourceDefinition { source_name }
            if source_name == SOME_PUBLISHER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_duplicate_trigger_name_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_duplicate_trigger_name();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::DuplicateTriggerDefinition { trigger_name }
            if trigger_name == SOME_TRIGGER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_duplicate_publisher_trigger_name_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_duplicate_publisher_trigger_name();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::DuplicateTriggerDefinition { trigger_name }
            if trigger_name == SOME_PUBLISHER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_publisher_trigger_cycle_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_publisher_trigger_cycle();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(&err, MetricsConfigOrchestratorError::CycledSourcesTriggers);
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_aggregation_publisher_invalid_trigger_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_invalid_aggregation_publisher_trigger();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Trigger(name) } if name == INVALID_TRIGGER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_data_trigger_invalid_publisher_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_invalid_data_trigger_publisher();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Source(name) } if name == INVALID_PUBLISHER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_conditional_trigger_invalid_parent_trigger_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_invalid_conditional_trigger_parent_trigger();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Trigger(name) } if name == INVALID_TRIGGER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_duplicate_metrics_report_config_name_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_config_with_duplicate_metrics_report_config_name();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::DuplicateMetricsReportConfigName { name }
                if name == METRICS_REPORT_CONFIG_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_duplicate_uuid_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let (config1, config2) = create_configs_with_duplicate_uuid();
        orchestrator.initialize_config(&config1, None).await.unwrap();

        let err = orchestrator.validate_config(&config2).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::DuplicateMetricsConfigUuid { uuid }
                if uuid == &*CONFIG_UUID
        );
        assert_eq!(orchestrator.configs.lock().len(), 1);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_invalid_expression_nodes_fails() {
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator.node_factory().fail_validate();

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        config.expression_nodes.push(NodeProto::new());

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(&err, MetricsConfigOrchestratorError::InvalidExpressionNodes { .. });
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_publisher_factory_error_fails() {
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator
            .publisher_factory()
            .set_validate_callback(|_| Some(PublisherFactoryError::UnknownPublisherType));
        let config = create_valid_config_with_publisher();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidSourceDefinition {
                factory_error: PublisherFactoryError::UnknownPublisherType,
                source_name
            } if source_name == SOME_PUBLISHER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_trigger_factory_error_fails() {
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator
            .trigger_factory()
            .set_validate_callback(|_| Some(TriggerFactoryError::UnknownTriggerType));
        let config = create_valid_config_with_trigger();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidTriggerDefinition {
                factory_error: TriggerFactoryError::UnknownTriggerType,
                trigger_name
            } if trigger_name == SOME_TRIGGER_NAME
        );
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_metrics_report_config_factory_error_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        orchestrator.metrics_report_generator_factory().error.lock().replace(
            MetricsReportGeneratorFactoryError::InvalidTriggerName {
                trigger_name: SOME_TRIGGER_NAME.to_owned(),
            },
        );
        let config = create_valid_config_with_metrics_report_config();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        let (report_config_name, factory_error) = match_unwrap!(
            err,
            MetricsConfigOrchestratorError::InvalidMetricsReportConfig {
                report_config_name,
                factory_error,
            } => (report_config_name, factory_error)
        );
        assert_eq!(report_config_name, METRICS_REPORT_CONFIG_NAME);
        assert_matches!(
            &factory_error,
            MetricsReportGeneratorFactoryError::InvalidTriggerName { trigger_name }
            if trigger_name == SOME_TRIGGER_NAME
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_with_dependencies_success() {
        let mut orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let factory_calls = Arc::new(Mutex::new(Vec::new()));
        let factory_calls_clone1 = Arc::clone(&factory_calls);
        let factory_calls_clone2 = Arc::clone(&factory_calls);
        orchestrator.publisher_factory().set_validate_callback(move |publisher_proto| {
            factory_calls_clone1.lock().push(publisher_proto.name.clone());
            None
        });
        orchestrator.trigger_factory().set_validate_callback(move |trigger_proto| {
            factory_calls_clone2.lock().push(trigger_proto.name.clone());
            None
        });
        let config = create_valid_config_with_dependencies();

        orchestrator.validate_config(&config).await.unwrap();

        let expected_calls = vec![
            SERVICE_PUBLISHER_NAME,
            DATA_TRIGGER_NAME,
            CONDITIONAL_TRIGGER_NAME,
            AGGREGATION_PUBLISHER_NAME,
        ];
        assert_eq!(*factory_calls.lock(), expected_calls);
        assert_eq!(orchestrator.configs.lock().len(), 0);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_with_known_protobuf_type_success() {
        sdv_telemetry_flags::set_vehicle_properties_enabled(true);
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();
        let config = create_valid_config_with_known_protobuf_type();

        orchestrator.validate_config(&config).await.unwrap();
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_invalid_start_trigger_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        SOME_TRIGGER_NAME.clone_into(&mut config.start_trigger_name);

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Trigger(name) } if name == SOME_TRIGGER_NAME
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_invalid_end_trigger_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        SOME_TRIGGER_NAME.clone_into(&mut config.stop_trigger_name);

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Trigger(name) } if name == SOME_TRIGGER_NAME
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_invalid_finish_trigger_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();

        let mut config = MetricsConfigProto::new();
        config.uuid = CONFIG_UUID.to_string();
        SOME_TRIGGER_NAME.clone_into(&mut config.deactivate_trigger_name);

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(
            &err,
            MetricsConfigOrchestratorError::InvalidDependency { dependency: Dependency::Trigger(name) } if name == SOME_TRIGGER_NAME
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn validate_config_only_end_trigger_set_fails() {
        let orchestrator = MockedMetricsConfigOrchestratorImpl::new_mocked();

        let config = create_config_with_end_trigger_only();

        let err = orchestrator.validate_config(&config).await.unwrap_err();

        assert_matches!(&err, MetricsConfigOrchestratorError::NoStartTriggerDefined);
    }
}
