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

use futures::StreamExt;
use googletest::expect_that;
use googletest::matchers::elements_are;
use googletest::matchers::eq;
use googletest::matchers::pat;
use mockall::predicate as m;
use protobuf::Message;
use protobuf::MessageField;
use protobuf::MessageFull;
use protobuf::descriptor::DescriptorProto;
use protobuf::descriptor::FieldDescriptorProto;
use protobuf::descriptor::FileDescriptorProto;
use protobuf::descriptor::field_descriptor_proto::Type;
use protobuf::reflect::FileDescriptor;
use protobuf::well_known_types::any::Any;
use sdv_telemetry_proto_rust::expression::FieldLeafNode;
use sdv_telemetry_proto_rust::expression::Node;
use sdv_telemetry_proto_rust::expression::node::Node_type;
use sdv_telemetry_proto_rust::metrics_configuration::DataSource;
use sdv_telemetry_proto_rust::metrics_configuration::DataTrigger;
use sdv_telemetry_proto_rust::metrics_configuration::MetricsConfig as MetricsConfigProto;
use sdv_telemetry_proto_rust::metrics_configuration::MetricsReport;
use sdv_telemetry_proto_rust::metrics_configuration::MetricsReportConfig;
use sdv_telemetry_proto_rust::metrics_configuration::ProtoMessageBuilder;
use sdv_telemetry_proto_rust::metrics_configuration::Source;
use sdv_telemetry_proto_rust::metrics_configuration::Trigger;
use sdv_telemetry_proto_rust::metrics_configuration::data_source::ConnectionType;
use sdv_telemetry_proto_rust::metrics_configuration::proto_message_builder::FieldAssignment;
use sdv_telemetry_proto_rust::metrics_configuration::proto_message_builder::field_assignment::Aggregated_field_value;
use sdv_telemetry_proto_rust::metrics_configuration::proto_message_builder::field_assignment::NoAggregation;
use sdv_telemetry_proto_rust::metrics_configuration::source::Source_type;
use sdv_telemetry_proto_rust::metrics_configuration::trigger::Trigger_type;
use sdv_telemetry_service_publisher_accessor::CreateSubscriptionOutcome;
use sdv_telemetry_service_publisher_accessor::FetchLastMessageOutcome;
use sdv_telemetry_service_publisher_accessor::MockServicePublisherAccessor;
use sdv_telemetry_service_publisher_accessor::MockServicePublisherSubscription;
use sdv_telemetry_service_publisher_accessor::ServicePublisherMetadata;
use sdv_telemetry_service_publisher_accessor::SubSamplingInterval;
use sdv_telemetry_test_proto_bool_value::test_bool_value_1::BoolValue as TestBoolValue1;
use sdv_telemetry_test_proto_bool_value::test_bool_value_2::BoolValue as TestBoolValue2;
use std::sync::Arc;

use crate::metrics_config_manager::MetricsConfigManager;

const CONFIG_UUID: &str = "c9e9e36c-e8b9-4524-86f4-168551b57103";
const SERVICE_NAME: &str = "service_name";
const TRIGGER_NAME: &str = "service_name_trigger";

fn make_report_file_descriptor() -> FileDescriptor {
    let proto = FileDescriptorProto {
        name: Some("my_report.proto".to_owned()),
        package: Some("google.sdv.telemetry.test".to_owned()),
        dependency: vec![TestBoolValue2::descriptor().file_descriptor().name().to_owned()],
        message_type: vec![DescriptorProto {
            name: Some("MyReport".to_owned()),
            field: vec![FieldDescriptorProto {
                name: Some("bool_val_field".to_owned()),
                number: Some(1),
                type_: Some(Type::TYPE_MESSAGE.into()),
                type_name: Some(format!(".{}", TestBoolValue2::descriptor().full_name())),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    FileDescriptor::new_dynamic(proto, &[TestBoolValue2::descriptor().file_descriptor().to_owned()])
        .unwrap()
}

fn make_metrics_config(report_file_descriptor_proto: FileDescriptorProto) -> MetricsConfigProto {
    MetricsConfigProto {
        uuid: CONFIG_UUID.to_owned(),
        sources: vec![Source {
            name: SERVICE_NAME.to_owned(),
            source_type: Some(Source_type::DataSource(DataSource {
                source_identifier: SERVICE_NAME.to_owned(),
                connection_type: ConnectionType::SUBSCRIPTION.into(),
                fetch_last_message: false,
                ..Default::default()
            })),
            ..Default::default()
        }],
        triggers: vec![Trigger {
            name: TRIGGER_NAME.to_owned(),
            trigger_type: Some(Trigger_type::DataTrigger(DataTrigger {
                source_name: SERVICE_NAME.to_owned(),
                ..Default::default()
            })),
            ..Default::default()
        }],
        expression_nodes: vec![Node {
            node_type: Some(Node_type::FieldLeafNode(FieldLeafNode {
                source_name: SERVICE_NAME.to_owned(),
                field_names: vec![], // Access the whole message
                ..Default::default()
            })),
            ..Default::default()
        }],
        metrics_report_configs: vec![MetricsReportConfig {
            name: "report".to_owned(),
            report_incomplete: false,
            trigger_names: vec![TRIGGER_NAME.to_owned()],
            message_builder: Some(ProtoMessageBuilder {
                message_type: ".google.sdv.telemetry.test.MyReport".to_owned(),
                field_assignments: vec![FieldAssignment {
                    field_name: "bool_val_field".to_owned(),
                    aggregated_field_value: Some(Aggregated_field_value::NoAggregation(
                        NoAggregation { expression_node_index: Some(0), ..Default::default() },
                    )),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }],
        descriptor_protos: vec![
            report_file_descriptor_proto,
            TestBoolValue2::descriptor().file_descriptor().proto().clone(),
        ],
        ..Default::default()
    }
}

#[sdv_telemetry_test_utils::timeout(5_000)]
#[googletest::test]
#[tokio::test]
async fn message_descriptor_assignment_works_in_reports() {
    let mut service_publisher_accessor = MockServicePublisherAccessor::new();
    service_publisher_accessor.expect_get_metadata().times(2).with(m::eq(SERVICE_NAME)).returning(
        |_service_name| {
            Ok(Some(ServicePublisherMetadata { message_descriptor: TestBoolValue1::descriptor() }))
        },
    );
    service_publisher_accessor
        .expect_create_subscription()
        .once()
        .with(
            /* service_name */ m::eq(SERVICE_NAME),
            /* configuration */ m::always(),
            /* fetch_last_message */ m::always(),
            /* sub_sampling_interval */ m::eq(SubSamplingInterval::ZERO),
            /* new_message_callback */ m::always(),
            /* cancellation_callback */ m::always(),
        )
        .returning(
            |_service_name,
             _configuration,
             _fetch_last_message,
             _sub_sampling_interval,
             mut new_message_callback,
             _cancellation_callback| {
                // Publish a message immediately.
                new_message_callback(Ok((
                    Box::new(TestBoolValue1 { value: true, ..Default::default() }),
                    None,
                )));

                let mut subscription = MockServicePublisherSubscription::new();
                subscription.expect_unsubscribe().once().return_const(());

                Ok(CreateSubscriptionOutcome::Subscribed {
                    subscription: Box::new(subscription),
                    fetch_last_message_outcome: FetchLastMessageOutcome::NotSupported,
                })
            },
        );
    service_publisher_accessor.expect_get_message_provider().never();
    service_publisher_accessor.expect_register_availability_callback().never();

    let (manager, metrics_report_rx, _status_rx, _temp_dirs) =
        super::create_manager(vec![Arc::new(service_publisher_accessor)]).await;

    let report_file_descriptor = make_report_file_descriptor();
    let config = make_metrics_config(report_file_descriptor.proto().to_owned());
    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

    let metrics_reports = metrics_report_rx.take(1).collect::<Vec<_>>().await;

    manager.remove_all_metrics_configs().await.unwrap();
    drop(manager);

    let report_descriptor =
        report_file_descriptor.message_by_package_relative_name("MyReport").unwrap();
    let report_field_descriptor = report_descriptor.field_by_name("bool_val_field").unwrap();

    expect_that!(
        metrics_reports,
        elements_are![pat!(MetricsReport {
            metrics_config_uuid: eq(CONFIG_UUID),
            report_config_name: eq("report"),
            report_data: eq(&MessageField::some({
                let mut expected_report = report_descriptor.new_instance();
                report_field_descriptor.set_singular_field(
                    expected_report.as_mut(),
                    protobuf::reflect::ReflectValueBox::Message(Box::new(TestBoolValue2 {
                        value: true,
                        ..Default::default()
                    })),
                );
                Any::pack_dyn(expected_report.as_ref()).unwrap()
            })),
            ..
        })]
    );
}
