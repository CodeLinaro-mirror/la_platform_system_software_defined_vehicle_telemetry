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
use googletest::matchers::ok;
use googletest::matchers::pat;
use googletest::matchers::result_of_ref;
use googletest::matchers::some;
use mockall::predicate as m;
use protobuf::Message;
use protobuf::MessageField;
use protobuf::MessageFull;
use protobuf::well_known_types::any::Any;
use sdv_telemetry_proto_rust::expression::constant_leaf_node::Node_value as ConstantNodeValue;
use sdv_telemetry_proto_rust::metrics_configuration::MetricsConfig as MetricsConfigProto;
use sdv_telemetry_proto_rust::metrics_configuration::MetricsReport as MetricsReportProto;
use sdv_telemetry_service_publisher_accessor::CreateSubscriptionOutcome;
use sdv_telemetry_service_publisher_accessor::FetchLastMessageOutcome;
use sdv_telemetry_service_publisher_accessor::MockServicePublisherAccessor;
use sdv_telemetry_service_publisher_accessor::MockServicePublisherSubscription;
use sdv_telemetry_service_publisher_accessor::ServicePublisherMetadata;
use sdv_telemetry_service_publisher_accessor::SubSamplingInterval;
use sdv_telemetry_test_proto::test_message::TestMessage;
use sdv_telemetry_test_proto::test_message::TestNestedMessage;
use std::sync::Arc;

use crate::component_tests::test_support::metrics_config::Aggregation;
use crate::component_tests::test_support::metrics_config::make_constant_expression_node;
use crate::component_tests::test_support::metrics_config::make_field_leaf_expression_node;
use crate::component_tests::test_support::metrics_config::make_message_builder;
use crate::component_tests::test_support::metrics_config::make_message_builder_expression_node;
use crate::component_tests::test_support::metrics_config::make_metrics_config as make_metrics_config_proto;
use crate::component_tests::test_support::metrics_config::make_report_config;
use crate::metrics_config_manager::MetricsConfigManager;

const CONFIG_UUID: &str = "7d8e9f0a-1b2c-3d4e-5f6a-7b8c9d0e1f2a";
const SERVICE_NAME_1: &str = "service_publisher_1";

fn make_metrics_config() -> MetricsConfigProto {
    let report_1 = make_report_config(
        "report_1",
        &[SERVICE_NAME_1],
        make_message_builder(
            TestMessage::descriptor(),
            &[
                ("int_field", Aggregation::Passthrough(2)),
                ("message_field", Aggregation::Passthrough(4)),
                ("any_field", Aggregation::Passthrough(6)),
            ],
        ),
    );
    let report_2 = make_report_config(
        "report_2",
        &[SERVICE_NAME_1],
        make_message_builder(
            TestMessage::descriptor(),
            &[
                ("int_field", Aggregation::Passthrough(1)),
                ("message_field", Aggregation::Passthrough(5)),
                ("any_field", Aggregation::Passthrough(7)),
            ],
        ),
    );

    let expression_nodes = vec![
        // Node 0: ConstantLeafNode (bool true)
        make_constant_expression_node(ConstantNodeValue::BoolValue(true)),
        // Node 1: ConstantLeafNode (int32 99)
        make_constant_expression_node(ConstantNodeValue::Int32Value(99)),
        // Node 2: FieldLeafNode accessing publisher's int_field
        make_field_leaf_expression_node(SERVICE_NAME_1, "int_field"),
        // Node 3: FieldLeafNode accessing publisher's float_field
        make_field_leaf_expression_node(SERVICE_NAME_1, "float_field"),
        // Node 4: Nested MessageBuilderNode constructing TestNestedMessage
        make_message_builder_expression_node(
            ".google.sdv.telemetry.test.TestNestedMessage",
            &[("bool_field", 0)],
        ),
        // Node 5: Second nested MessageBuilderNode constructing TestNestedMessage
        make_message_builder_expression_node(
            ".google.sdv.telemetry.test.TestNestedMessage",
            &[("bool_field", 0)],
        ),
        // Node 6: Parent MessageBuilderNode constructing TestMessage
        // referencing ConstantLeafNode (Node 0), FieldLeafNodes (Nodes 2 & 3),
        // and nested MessageBuilderNode (Node 4).
        make_message_builder_expression_node(
            ".google.sdv.telemetry.test.TestMessage",
            &[("bool_field", 0), ("int_field", 2), ("float_field", 3), ("message_field", 4)],
        ),
        // Node 7: Second parent MessageBuilderNode constructing TestMessage
        // referencing ConstantLeafNodes (Nodes 0 & 1) and nested MessageBuilderNode (Node 5).
        make_message_builder_expression_node(
            ".google.sdv.telemetry.test.TestMessage",
            &[("bool_field", 0), ("int_field", 1), ("message_field", 5)],
        ),
    ];

    make_metrics_config_proto(
        CONFIG_UUID,
        &[SERVICE_NAME_1],
        vec![],
        vec![report_1, report_2],
        expression_nodes,
    )
}

#[sdv_telemetry_test_utils::timeout(5_000)]
#[googletest::test]
#[tokio::test]
async fn message_builder_nodes_construct_complex_messages_in_report() {
    sdv_telemetry_flags::set_message_builder_node_enabled(true);

    let mut service_publisher_accessor = MockServicePublisherAccessor::new();
    service_publisher_accessor
        .expect_get_metadata()
        .times(2)
        .with(m::eq(SERVICE_NAME_1))
        .returning(|_| {
            Ok(Some(ServicePublisherMetadata { message_descriptor: TestMessage::descriptor() }))
        });

    service_publisher_accessor
        .expect_create_subscription()
        .once()
        .with(
            m::eq(SERVICE_NAME_1),
            m::always(),
            m::always(),
            m::eq(SubSamplingInterval::ZERO),
            m::always(),
            m::always(),
        )
        .returning(
            |_service_name,
             _configuration,
             _fetch_last_message,
             _sub_sampling_interval,
             mut new_message_callback,
             _cancellation_callback| {
                new_message_callback(Ok((
                    Box::new(TestMessage {
                        bool_field: false,
                        int_field: 42,
                        float_field: 3.5,
                        ..Default::default()
                    }),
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

    let config = make_metrics_config();
    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

    let mut metrics_reports = metrics_report_rx.take(2).collect::<Vec<_>>().await;
    metrics_reports.sort_by_key(|report| report.report_config_name.clone());

    manager.remove_all_metrics_configs().await.unwrap();
    drop(manager);

    let expected_nested = TestNestedMessage { bool_field: true, ..Default::default() };

    expect_that!(
        metrics_reports,
        elements_are![
            pat!(MetricsReportProto {
                metrics_config_uuid: eq(CONFIG_UUID),
                report_config_name: eq("report_1"),
                report_data: result_of_ref!(
                    |report_data: &MessageField<Any>| report_data
                        .as_ref()
                        .map(|any| any.unpack::<TestMessage>()),
                    some(ok(some(pat!(TestMessage {
                        int_field: eq(&42),
                        message_field: eq(&MessageField::some(expected_nested.clone())),
                        any_field: result_of_ref!(
                            |any_field: &MessageField<Any>| any_field
                                .as_ref()
                                .map(|any| any.unpack::<TestMessage>()),
                            some(ok(some(pat!(TestMessage {
                                bool_field: eq(&true),
                                int_field: eq(&42),
                                float_field: eq(&3.5),
                                message_field: eq(&MessageField::some(expected_nested.clone())),
                                ..
                            }))))
                        ),
                        ..
                    }))))
                ),
                ..
            }),
            pat!(MetricsReportProto {
                metrics_config_uuid: eq(CONFIG_UUID),
                report_config_name: eq("report_2"),
                report_data: result_of_ref!(
                    |report_data: &MessageField<Any>| report_data
                        .as_ref()
                        .map(|any| any.unpack::<TestMessage>()),
                    some(ok(some(pat!(TestMessage {
                        int_field: eq(&99),
                        message_field: eq(&MessageField::some(expected_nested.clone())),
                        any_field: result_of_ref!(
                            |any_field: &MessageField<Any>| any_field
                                .as_ref()
                                .map(|any| any.unpack::<TestMessage>()),
                            some(ok(some(pat!(TestMessage {
                                bool_field: eq(&true),
                                int_field: eq(&99),
                                message_field: eq(&MessageField::some(expected_nested)),
                                ..
                            }))))
                        ),
                        ..
                    }))))
                ),
                ..
            }),
        ]
    );
}
