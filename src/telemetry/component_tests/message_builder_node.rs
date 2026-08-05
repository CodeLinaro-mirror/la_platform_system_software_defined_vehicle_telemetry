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
use sdv_telemetry_test_proto::nested_array_test_message::Approach1Result;
use sdv_telemetry_test_proto::nested_array_test_message::Approach2Result;
use sdv_telemetry_test_proto::nested_array_test_message::CellVoltagesAndTirePressuresSeries;
use sdv_telemetry_test_proto::nested_array_test_message::DoubleSeries;
use sdv_telemetry_test_proto::nested_array_test_message::FloatSeries;
use sdv_telemetry_test_proto::test_message::TestMessage;
use sdv_telemetry_test_proto::test_message::TestNestedMessage;
use std::sync::Arc;
use std::time::Duration;
use tokio::spawn;
use tokio::time::sleep;

use crate::component_tests::test_support::metrics_config::Aggregation;
use crate::component_tests::test_support::metrics_config::make_aggregator;
use crate::component_tests::test_support::metrics_config::make_constant_expression_node;
use crate::component_tests::test_support::metrics_config::make_data_trigger_name;
use crate::component_tests::test_support::metrics_config::make_field_leaf_expression_node;
use crate::component_tests::test_support::metrics_config::make_message_builder;
use crate::component_tests::test_support::metrics_config::make_message_builder_expression_node;
use crate::component_tests::test_support::metrics_config::make_metrics_config as make_metrics_config_proto;
use crate::component_tests::test_support::metrics_config::make_periodic_trigger;
use crate::component_tests::test_support::metrics_config::make_report_config;
use crate::metrics_config_manager::MetricsConfigManager;

const CONFIG_UUID: &str = "7d8e9f0a-1b2c-3d4e-5f6a-7b8c9d0e1f2a";
const SERVICE_NAME_1: &str = "service_publisher_1";
const SERVICE_NAME_2: &str = "service_publisher_2";

fn make_metrics_config() -> MetricsConfigProto {
    let report_1 = make_report_config(
        "report_1",
        &[&make_data_trigger_name(SERVICE_NAME_1)],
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
        &[&make_data_trigger_name(SERVICE_NAME_1)],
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
        make_message_builder_expression_node(TestNestedMessage::descriptor(), &[("bool_field", 0)]),
        // Node 5: Second nested MessageBuilderNode constructing TestNestedMessage
        make_message_builder_expression_node(TestNestedMessage::descriptor(), &[("bool_field", 0)]),
        // Node 6: Parent MessageBuilderNode constructing TestMessage
        // referencing ConstantLeafNode (Node 0), FieldLeafNodes (Nodes 2 & 3),
        // and nested MessageBuilderNode (Node 4).
        make_message_builder_expression_node(
            TestMessage::descriptor(),
            &[("bool_field", 0), ("int_field", 2), ("float_field", 3), ("message_field", 4)],
        ),
        // Node 7: Second parent MessageBuilderNode constructing TestMessage
        // referencing ConstantLeafNodes (Nodes 0 & 1) and nested MessageBuilderNode (Node 5).
        make_message_builder_expression_node(
            TestMessage::descriptor(),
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
    sdv_telemetry_flags::set_message_builder_node_enabled2(true);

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

fn create_service_publisher_accessor_for_array_aggregation() -> MockServicePublisherAccessor {
    let mut service_publisher_accessor = MockServicePublisherAccessor::new();
    service_publisher_accessor
        .expect_get_metadata()
        .withf(|service_name| service_name == SERVICE_NAME_1 || service_name == SERVICE_NAME_2)
        .returning(|_| {
            Ok(Some(ServicePublisherMetadata { message_descriptor: TestMessage::descriptor() }))
        });

    service_publisher_accessor.expect_create_subscription().times(2).returning(
        |service_name,
         _configuration,
         _fetch_last_message,
         _sub_sampling_interval,
         mut new_message_callback,
         _cancellation_callback| {
            let schedule = if service_name == SERVICE_NAME_1 {
                vec![
                    (50, TestMessage { repeated_floats: vec![1.5, 2.5], ..Default::default() }),
                    (100, TestMessage { repeated_floats: vec![3.5, 4.5], ..Default::default() }),
                ]
            } else {
                vec![
                    (50, TestMessage { repeated_doubles: vec![10.0, 20.0], ..Default::default() }),
                    (100, TestMessage { repeated_doubles: vec![30.0, 40.0], ..Default::default() }),
                ]
            };

            spawn(async move {
                for (delay_ms, msg) in schedule {
                    sleep(Duration::from_millis(delay_ms)).await;
                    new_message_callback(Ok((Box::new(msg), None)));
                }
            });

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

    service_publisher_accessor
}

#[sdv_telemetry_test_utils::timeout(5_000)]
#[googletest::test]
#[tokio::test]
async fn message_builder_nodes_array_aggregation_approach_1() {
    sdv_telemetry_flags::set_message_builder_node_enabled2(true);

    let (manager, mut metrics_report_rx, _status_rx, _temp_dirs) =
        super::create_manager(vec![Arc::new(
            create_service_publisher_accessor_for_array_aggregation(),
        )])
        .await;

    // Approach 1: Separate vector fields in report message (Approach1Result) referencing
    // individual MessageBuilderNodes for FloatSeries and DoubleSeries.
    // Node 0: FieldLeaf for 1D array repeated_floats from SERVICE_NAME_1
    // Node 1: FieldLeaf for 1D array repeated_doubles from SERVICE_NAME_2
    // Node 2: MessageBuilderNode constructing FloatSeries: values from Node 0
    // Node 3: MessageBuilderNode constructing DoubleSeries: values from Node 1
    // Aggregator constructs Approach1Result over history (twice)
    let agg_periodic =
        make_periodic_trigger("aggregator_trigger", Duration::from_millis(100), Some(2));
    let report_periodic =
        make_periodic_trigger("report_trigger", Duration::from_millis(250), Some(1));

    let aggregator_source = make_aggregator(
        "approach_1_aggregator",
        &["aggregator_trigger"],
        false,
        make_message_builder(
            Approach1Result::descriptor(),
            &[
                ("cell_voltages", Aggregation::Vector { node_index: 2, max_length: None }),
                ("tire_pressures", Aggregation::Vector { node_index: 3, max_length: None }),
            ],
        ),
    );

    let report = make_report_config(
        "report_approach_1",
        &["report_trigger"],
        make_message_builder(
            Approach1Result::descriptor(),
            &[
                ("cell_voltages", Aggregation::Passthrough(4)),
                ("tire_pressures", Aggregation::Passthrough(5)),
            ],
        ),
    );

    let mut config = make_metrics_config_proto(
        CONFIG_UUID,
        &[SERVICE_NAME_1, SERVICE_NAME_2],
        vec![aggregator_source],
        vec![report],
        vec![
            make_field_leaf_expression_node(SERVICE_NAME_1, "repeated_floats"),
            make_field_leaf_expression_node(SERVICE_NAME_2, "repeated_doubles"),
            make_message_builder_expression_node(FloatSeries::descriptor(), &[("values", 0)]),
            make_message_builder_expression_node(DoubleSeries::descriptor(), &[("values", 1)]),
            make_field_leaf_expression_node("approach_1_aggregator", "cell_voltages"),
            make_field_leaf_expression_node("approach_1_aggregator", "tire_pressures"),
        ],
    );
    config.triggers.extend([agg_periodic, report_periodic]);
    config.deactivate_trigger_name = "report_trigger".to_owned();
    config.descriptor_protos.push(Approach1Result::descriptor().file_descriptor().proto().clone());

    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

    let report = metrics_report_rx.next().await.unwrap();

    manager.remove_all_metrics_configs().await.unwrap();
    drop(manager);

    expect_that!(
        report,
        pat!(MetricsReportProto {
            metrics_config_uuid: eq(CONFIG_UUID),
            report_config_name: eq("report_approach_1"),
            report_data: result_of_ref!(
                |report_data: &MessageField<Any>| report_data
                    .as_ref()
                    .map(|any| any.unpack::<Approach1Result>()),
                some(ok(some(pat!(Approach1Result {
                    cell_voltages: eq(&vec![
                        FloatSeries { values: vec![1.5, 2.5], ..Default::default() },
                        FloatSeries { values: vec![3.5, 4.5], ..Default::default() }
                    ]),
                    tire_pressures: eq(&vec![
                        DoubleSeries { values: vec![10.0, 20.0], ..Default::default() },
                        DoubleSeries { values: vec![30.0, 40.0], ..Default::default() }
                    ]),
                    ..
                }))))
            ),
            ..
        })
    );
}

#[sdv_telemetry_test_utils::timeout(5_000)]
#[googletest::test]
#[tokio::test]
async fn message_builder_nodes_array_aggregation_approach_2() {
    sdv_telemetry_flags::set_message_builder_node_enabled2(true);

    let (manager, mut metrics_report_rx, _status_rx, _temp_dirs) =
        super::create_manager(vec![Arc::new(
            create_service_publisher_accessor_for_array_aggregation(),
        )])
        .await;

    // Approach 2: Composite wrapper message (CellVoltagesAndTirePressuresSeries) combining
    // MULTIPLE 1D vector fields sourced from DIFFERENT publishers (SERVICE_NAME_1 and SERVICE_NAME_2).
    // Node 0: FieldLeaf for 1D array repeated_floats from SERVICE_NAME_1
    // Node 1: FieldLeaf for 1D array repeated_doubles from SERVICE_NAME_2
    // Node 2: MessageBuilderNode constructing CellVoltagesAndTirePressuresSeries:
    //         cell_voltages from Node 0 AND tire_pressures from Node 1
    let agg_periodic =
        make_periodic_trigger("aggregator_trigger", Duration::from_millis(100), Some(2));
    let report_periodic =
        make_periodic_trigger("report_trigger", Duration::from_millis(250), Some(1));

    let aggregator_source = make_aggregator(
        "approach_2_aggregator",
        &["aggregator_trigger"],
        false,
        make_message_builder(
            Approach2Result::descriptor(),
            &[("values", Aggregation::Vector { node_index: 2, max_length: None })],
        ),
    );

    let report = make_report_config(
        "report_approach_2",
        &["report_trigger"],
        make_message_builder(
            Approach2Result::descriptor(),
            &[("values", Aggregation::Passthrough(3))],
        ),
    );

    let mut config = make_metrics_config_proto(
        CONFIG_UUID,
        &[SERVICE_NAME_1, SERVICE_NAME_2],
        vec![aggregator_source],
        vec![report],
        vec![
            make_field_leaf_expression_node(SERVICE_NAME_1, "repeated_floats"),
            make_field_leaf_expression_node(SERVICE_NAME_2, "repeated_doubles"),
            make_message_builder_expression_node(
                CellVoltagesAndTirePressuresSeries::descriptor(),
                &[("cell_voltages", 0), ("tire_pressures", 1)],
            ),
            make_field_leaf_expression_node("approach_2_aggregator", "values"),
        ],
    );
    config.triggers.extend([agg_periodic, report_periodic]);
    config.deactivate_trigger_name = "report_trigger".to_owned();
    config.descriptor_protos.push(Approach2Result::descriptor().file_descriptor().proto().clone());

    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

    let report = metrics_report_rx.next().await.unwrap();

    manager.remove_all_metrics_configs().await.unwrap();
    drop(manager);

    expect_that!(
        report,
        pat!(MetricsReportProto {
            metrics_config_uuid: eq(CONFIG_UUID),
            report_config_name: eq("report_approach_2"),
            report_data: result_of_ref!(
                |report_data: &MessageField<Any>| report_data
                    .as_ref()
                    .map(|any| any.unpack::<Approach2Result>()),
                some(ok(some(pat!(Approach2Result {
                    values: eq(&vec![
                        CellVoltagesAndTirePressuresSeries {
                            cell_voltages: vec![1.5, 2.5],
                            tire_pressures: vec![10.0, 20.0],
                            ..Default::default()
                        },
                        CellVoltagesAndTirePressuresSeries {
                            cell_voltages: vec![3.5, 4.5],
                            tire_pressures: vec![30.0, 40.0],
                            ..Default::default()
                        }
                    ]),
                    ..
                }))))
            ),
            ..
        })
    );
}
