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

#![cfg(test)]

use protobuf::EnumOrUnknown;
use protobuf::MessageField;
use protobuf::MessageFull;
use protobuf::reflect::MessageDescriptor;
use sdv_telemetry_proto_rust::expression::CombinationNode;
use sdv_telemetry_proto_rust::expression::ConstantLeafNode;
use sdv_telemetry_proto_rust::expression::FieldLeafNode;
use sdv_telemetry_proto_rust::expression::MessageBuilderNode;
use sdv_telemetry_proto_rust::expression::Node;
use sdv_telemetry_proto_rust::expression::combination_node::ArithmeticOperator;
use sdv_telemetry_proto_rust::expression::combination_node::LogicalOperator;
use sdv_telemetry_proto_rust::expression::combination_node::Operator;
use sdv_telemetry_proto_rust::expression::combination_node::RelationalOperator;
use sdv_telemetry_proto_rust::expression::constant_leaf_node::Node_value;
use sdv_telemetry_proto_rust::expression::message_builder_node::FieldAssignment as MessageBuilderFieldAssignment;
use sdv_telemetry_proto_rust::expression::node::Node_type;
use sdv_telemetry_proto_rust::metrics_configuration::Aggregator;
use sdv_telemetry_proto_rust::metrics_configuration::DataSource;
use sdv_telemetry_proto_rust::metrics_configuration::DataTrigger;
use sdv_telemetry_proto_rust::metrics_configuration::MetricsConfig;
use sdv_telemetry_proto_rust::metrics_configuration::MetricsReportConfig;
use sdv_telemetry_proto_rust::metrics_configuration::PeriodicTrigger;
use sdv_telemetry_proto_rust::metrics_configuration::ProtoMessageBuilder;
use sdv_telemetry_proto_rust::metrics_configuration::Source;
use sdv_telemetry_proto_rust::metrics_configuration::Trigger;
use sdv_telemetry_proto_rust::metrics_configuration::data_source::ConnectionType;
use sdv_telemetry_proto_rust::metrics_configuration::proto_message_builder::FieldAssignment;
use sdv_telemetry_proto_rust::metrics_configuration::proto_message_builder::field_assignment::Aggregated_field_value;
use sdv_telemetry_proto_rust::metrics_configuration::proto_message_builder::field_assignment::CountAggregation;
use sdv_telemetry_proto_rust::metrics_configuration::proto_message_builder::field_assignment::NoAggregation;
use sdv_telemetry_proto_rust::metrics_configuration::proto_message_builder::field_assignment::VectorAggregation;
use sdv_telemetry_proto_rust::metrics_configuration::source::Source_type;
use sdv_telemetry_proto_rust::metrics_configuration::trigger::Trigger_type;
use sdv_telemetry_test_proto::test_message::TestMessage;
use sdv_telemetry_utils::duration_utils::try_into_proto_duration;
use std::assert_matches;
use std::iter;
use std::time::Duration;

pub(crate) fn make_data_source(name: &str) -> Source {
    Source {
        name: name.to_owned(),
        source_type: Some(Source_type::DataSource(DataSource {
            source_identifier: name.to_owned(),
            connection_type: ConnectionType::SUBSCRIPTION.into(),
            fetch_last_message: false,
            ..Default::default()
        })),
        ..Default::default()
    }
}

pub(crate) fn make_aggregator(
    name: &str,
    trigger_names: &[&str],
    reset_on_get: bool,
    message_builder: ProtoMessageBuilder,
) -> Source {
    Source {
        name: name.to_owned(),
        source_type: Some(Source_type::Aggregator(Aggregator {
            trigger_names: trigger_names.iter().map(|n| (*n).to_owned()).collect(),
            message_builder: Some(message_builder).into(),
            reset_on_get,
            ..Default::default()
        })),
        ..Default::default()
    }
}

pub(crate) fn make_data_trigger_name(source_name: &str) -> String {
    format!("{source_name}_trigger")
}

pub(crate) fn make_data_trigger(source_name: &str) -> Trigger {
    Trigger {
        name: make_data_trigger_name(source_name),
        trigger_type: Some(Trigger_type::DataTrigger(DataTrigger {
            source_name: source_name.to_owned(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

pub(crate) fn make_periodic_trigger(name: &str, interval: Duration, count: Option<u32>) -> Trigger {
    Trigger {
        name: name.to_owned(),
        trigger_type: Some(Trigger_type::PeriodicTrigger(PeriodicTrigger {
            interval: MessageField::some(try_into_proto_duration(&interval).unwrap()),
            count,
            ..Default::default()
        })),
        ..Default::default()
    }
}

pub(crate) fn make_field_leaf_expression_node(source_name: &str, field_name: &str) -> Node {
    Node {
        node_type: Some(Node_type::FieldLeafNode(FieldLeafNode {
            source_name: source_name.to_owned(),
            field_names: vec![field_name.to_owned()],
            ..Default::default()
        })),
        ..Default::default()
    }
}

pub(crate) fn make_message_builder_expression_node(
    message_descriptor: MessageDescriptor,
    field_assignments: &[(&str, u32)],
) -> Node {
    Node {
        node_type: Some(Node_type::MessageBuilderNode(MessageBuilderNode {
            message_type: Some(format!(".{}", message_descriptor.full_name())),
            field_assignments: field_assignments
                .iter()
                .map(|(field_name, index)| MessageBuilderFieldAssignment {
                    field_name: Some((*field_name).to_owned()),
                    expression_node_index: Some(*index),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

pub(crate) fn make_constant_expression_node(value: Node_value) -> Node {
    Node {
        node_type: Some(Node_type::ConstantLeafNode(ConstantLeafNode {
            node_value: Some(value),
            ..Default::default()
        })),
        ..Default::default()
    }
}

pub(crate) fn make_relational_combination_node(
    operator: RelationalOperator,
    left_index: u32,
    right_index: u32,
) -> Node {
    Node {
        node_type: Some(Node_type::CombinationNode(CombinationNode {
            operator: Some(Operator::RelationalOperator(EnumOrUnknown::new(operator))),
            left_index: Some(left_index),
            right_index: Some(right_index),
            ..Default::default()
        })),
        ..Default::default()
    }
}

pub(crate) fn make_logical_combination_node(
    operator: LogicalOperator,
    left_index: u32,
    right_index: u32,
) -> Node {
    Node {
        node_type: Some(Node_type::CombinationNode(CombinationNode {
            operator: Some(Operator::LogicalOperator(EnumOrUnknown::new(operator))),
            left_index: Some(left_index),
            right_index: Some(right_index),
            ..Default::default()
        })),
        ..Default::default()
    }
}

pub(crate) fn make_arithmetic_combination_node(
    operator: ArithmeticOperator,
    left_index: u32,
    right_index: u32,
) -> Node {
    Node {
        node_type: Some(Node_type::CombinationNode(CombinationNode {
            operator: Some(Operator::ArithmeticOperator(EnumOrUnknown::new(operator))),
            left_index: Some(left_index),
            right_index: Some(right_index),
            ..Default::default()
        })),
        ..Default::default()
    }
}

pub(crate) enum Aggregation {
    Count,
    Passthrough(u32),
    Vector { node_index: u32, max_length: Option<u32> },
}

pub(crate) fn make_message_builder(
    message_descriptor: MessageDescriptor,
    fields: &[(&str, Aggregation)],
) -> ProtoMessageBuilder {
    for (field_name, _) in fields {
        assert!(
            message_descriptor.field_by_name(field_name).is_some(),
            "Message descriptor {} should contain field {field_name}",
            message_descriptor.full_name(),
        );
    }
    ProtoMessageBuilder {
        message_type: format!(".{}", message_descriptor.full_name()),
        field_assignments: fields
            .iter()
            .map(|(field_name, agg_type)| FieldAssignment {
                field_name: (*field_name).to_owned(),
                aggregated_field_value: Some(match agg_type {
                    Aggregation::Count => {
                        Aggregated_field_value::CountAggregation(CountAggregation::new())
                    }
                    Aggregation::Passthrough(node_index) => {
                        Aggregated_field_value::NoAggregation(NoAggregation {
                            expression_node_index: Some(*node_index),
                            ..Default::default()
                        })
                    }
                    Aggregation::Vector { node_index, max_length } => {
                        Aggregated_field_value::VectorAggregation(VectorAggregation {
                            expression_node_index: Some(*node_index),
                            max_length: *max_length,
                            ..Default::default()
                        })
                    }
                }),
                ..Default::default()
            })
            .collect::<Vec<_>>(),
        ..Default::default()
    }
}

pub(crate) fn make_report_config(
    name: &str,
    trigger_names: &[&str],
    message_builder: ProtoMessageBuilder,
) -> MetricsReportConfig {
    MetricsReportConfig {
        name: name.to_owned(),
        trigger_names: trigger_names.iter().map(|n| (*n).to_owned()).collect(),
        message_builder: Some(message_builder).into(),
        ..Default::default()
    }
}

pub(crate) fn make_metrics_config(
    config_uuid: &str,
    data_source_names: &[&str],
    aggregators: Vec<Source>,
    metrics_report_configs: Vec<MetricsReportConfig>,
    expression_nodes: Vec<Node>,
) -> MetricsConfig {
    for agg in &aggregators {
        assert_matches!(agg.source_type, Some(Source_type::Aggregator(_)));
    }

    MetricsConfig {
        uuid: config_uuid.to_owned(),
        sources: iter::chain(
            data_source_names.iter().map(|name| make_data_source(name)),
            aggregators.iter().cloned(),
        )
        .collect::<Vec<_>>(),
        triggers: iter::chain(
            data_source_names.iter().map(|source_name| make_data_trigger(source_name)),
            aggregators.iter().map(|agg| make_data_trigger(&agg.name)),
        )
        .collect::<Vec<_>>(),
        expression_nodes,
        metrics_report_configs,
        descriptor_protos: vec![TestMessage::descriptor().file_descriptor().proto().to_owned()],
        ..Default::default()
    }
}
