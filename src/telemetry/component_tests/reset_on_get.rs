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

use futures::FutureExt;
use futures::StreamExt;
use futures::future::BoxFuture;
use googletest::expect_that;
use googletest::matchers::eq;
use googletest::matchers::pat;
use googletest::matchers::some;
use googletest::matchers::unordered_elements_are;
use protobuf::Message;
use protobuf::MessageFull;
use protobuf::well_known_types::wrappers::Int64Value;
use sdv_telemetry_proto_rust::expression::combination_node::ArithmeticOperator;
use sdv_telemetry_proto_rust::expression::combination_node::LogicalOperator;
use sdv_telemetry_proto_rust::expression::combination_node::RelationalOperator;
use sdv_telemetry_proto_rust::expression::constant_leaf_node::Node_value;
use sdv_telemetry_proto_rust::metrics_configuration::MetricsReport;
use sdv_telemetry_service_publisher_accessor::CreateSubscriptionOutcome;
use sdv_telemetry_service_publisher_accessor::FetchLastMessageOutcome;
use sdv_telemetry_service_publisher_accessor::MockServicePublisherAccessor;
use sdv_telemetry_service_publisher_accessor::MockServicePublisherSubscription;
use sdv_telemetry_service_publisher_accessor::ServicePublisherMetadata;
use sdv_telemetry_test_proto::test_message::TestMessage;
use sdv_telemetry_test_utils::oneshot_callback;
use sdv_telemetry_test_utils::parameterized_test;
use std::array;
use std::fmt;
use std::sync::Arc;
use tokio::time::Duration;
use tokio::time::sleep;

use super::test_support::metrics_config::Aggregation;
use super::test_support::metrics_config::make_aggregator;
use super::test_support::metrics_config::make_arithmetic_combination_node;
use super::test_support::metrics_config::make_constant_expression_node;
use super::test_support::metrics_config::make_data_trigger_name;
use super::test_support::metrics_config::make_field_leaf_expression_node;
use super::test_support::metrics_config::make_logical_combination_node;
use super::test_support::metrics_config::make_message_builder;
use super::test_support::metrics_config::make_metrics_config;
use super::test_support::metrics_config::make_relational_combination_node;
use super::test_support::metrics_config::make_report_config;
use crate::metrics_config_manager::MetricsConfigManager;

const CONFIG_UUID: &str = "b9e9e36c-e8b9-4524-86f4-768551b57103";
const DS_A: &str = "ds_a";
const DS_B: &str = "ds_b";
const DS_C: &str = "ds_c";
const AGG_A: &str = "agg_a";
const AGG_B: &str = "agg_b";
const REPORT_A: &str = "report_a";
const REPORT_B: &str = "report_b";

/// Wrapper around `sdv_telemetry_service_publisher_accessor::NewMessageCallback` that makes it
/// implement `Debug` and exposes a simpler way to send a message.
struct NewMessageCallback(sdv_telemetry_service_publisher_accessor::NewMessageCallback);

impl NewMessageCallback {
    fn send<T: MessageFull>(&mut self, message: T) {
        self.0(Ok((Box::new(message), None)))
    }

    async fn send_and_pause50ms<T: MessageFull>(&mut self, message: T) {
        self.send(message);
        sleep(Duration::from_millis(50)).await;
    }
}

impl fmt::Debug for NewMessageCallback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NewMessageCallback").finish_non_exhaustive()
    }
}

fn get_report_data<T: MessageFull>(report: &MetricsReport) -> T {
    report.report_data.as_ref().unwrap().unpack::<T>().unwrap().unwrap()
}

/// Creates a mock accessor that handles subscription for multiple source names. Returns a future
/// per source name that resolves to the `new_message_callback` for that source.
fn make_mock_accessor<const N: usize>(
    source_names: [&'static str; N],
) -> (MockServicePublisherAccessor, [BoxFuture<'static, NewMessageCallback>; N]) {
    let mut accessor = MockServicePublisherAccessor::new();

    accessor.expect_get_metadata().withf(move |name| source_names.contains(&name)).returning(
        move |_name| {
            Ok(Some(ServicePublisherMetadata { message_descriptor: Int64Value::descriptor() }))
        },
    );
    accessor.expect_register_availability_callback().never();

    let receivers = array::from_fn(|i| {
        let source = source_names[i];
        let (tx, rx) = oneshot_callback();

        accessor
            .expect_create_subscription()
            .withf(move |name, _, _, _, _, _| name == source)
            .times(1)
            .returning(move |_, _, _, _, new_message_callback, _| {
                tx(NewMessageCallback(new_message_callback));
                let mut subscription = MockServicePublisherSubscription::new();
                subscription.expect_unsubscribe().return_const(());
                Ok(CreateSubscriptionOutcome::Subscribed {
                    subscription: Box::new(subscription),
                    fetch_last_message_outcome: FetchLastMessageOutcome::NotSupported,
                })
            });

        rx.boxed()
    });

    (accessor, receivers)
}

parameterized_test!(
    #[sdv_telemetry_test_utils::timeout]
    #[googletest::test]
    #[tokio::test]
    reset_on_get_works_when_aggregator_triggers_reading,

    |reset_on_get| async move {
        //     DS_A
        //      ↓ triggers
        //    AGG_A <═════╗count_agg
        //      |  value ═╝ <═╗
        //      ↓ triggers    ║read
        // REPORT_A           ║
        //         value ═════╝
        let config = make_metrics_config(CONFIG_UUID,
            &[DS_A],
            vec![make_aggregator(
                AGG_A,
                &[&make_data_trigger_name(DS_A)],
                reset_on_get,
                make_message_builder(Int64Value::descriptor(), &[("value", Aggregation::Count)]),
            )],
            vec![make_report_config(
                REPORT_A,
                &[&make_data_trigger_name(AGG_A)],
                make_message_builder(Int64Value::descriptor(), &[("value", Aggregation::Passthrough(0))]),
            )],
            vec![make_field_leaf_expression_node(AGG_A, "value")],
        );
        let (accessor, [ds_a]) = make_mock_accessor([DS_A]);

        let (manager, mut metrics_report_rx, _status_rx, _temp_dirs) =
            super::create_manager(vec![Arc::new(accessor)]).await;

        manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
        manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

        let mut ds_a = ds_a.await;
        ds_a.send_and_pause50ms(Int64Value::default()).await;
        ds_a.send_and_pause50ms(Int64Value::default()).await;

        let [report1, report2] =
            metrics_report_rx.by_ref().take(2).collect::<Vec<_>>().await.try_into().unwrap();

        manager.remove_all_metrics_configs().await.unwrap();
        drop(manager);

        expect_that!(get_report_data::<Int64Value>(&report1).value, eq(1));
        expect_that!(get_report_data::<Int64Value>(&report2).value, eq(if reset_on_get { 1 } else { 2 }));
    },

    reset_on_get_true: (true),
    reset_on_get_false: (false),
);

#[sdv_telemetry_test_utils::timeout]
#[googletest::test]
#[tokio::test]
async fn reset_on_get_works_when_reading_is_triggered_independently() {
    //  DS_A
    //   ↓ triggers
    // AGG_A <═════╗count_agg
    //      value ═╝ <═╗
    //                 ║      DS_B
    //             read║       ↓ triggers
    //                 ║   REPORT_A
    //                 ╚════════ value
    let config = make_metrics_config(
        CONFIG_UUID,
        &[DS_A, DS_B],
        vec![make_aggregator(
            AGG_A,
            &[&make_data_trigger_name(DS_A)],
            true,
            make_message_builder(Int64Value::descriptor(), &[("value", Aggregation::Count)]),
        )],
        vec![make_report_config(
            REPORT_A,
            &[&make_data_trigger_name(DS_B)],
            make_message_builder(
                Int64Value::descriptor(),
                &[("value", Aggregation::Passthrough(0))],
            ),
        )],
        vec![make_field_leaf_expression_node(AGG_A, "value")],
    );
    let (accessor, [ds_a, ds_b]) = make_mock_accessor([DS_A, DS_B]);

    let (manager, mut metrics_report_rx, _status_rx, _temp_dirs) =
        super::create_manager(vec![Arc::new(accessor)]).await;

    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

    let (mut ds_a, mut ds_b) = (ds_a.await, ds_b.await);

    ds_a.send_and_pause50ms(Int64Value::default()).await;
    ds_b.send_and_pause50ms(Int64Value::default()).await;

    ds_a.send_and_pause50ms(Int64Value::default()).await;
    ds_a.send_and_pause50ms(Int64Value::default()).await;
    ds_b.send_and_pause50ms(Int64Value::default()).await;

    ds_b.send_and_pause50ms(Int64Value::default()).await;

    ds_a.send_and_pause50ms(Int64Value::default()).await;
    ds_b.send_and_pause50ms(Int64Value::default()).await;

    ds_b.send_and_pause50ms(Int64Value::default()).await;

    let [report1, report2, report3, report4, report5] =
        metrics_report_rx.by_ref().take(5).collect::<Vec<_>>().await.try_into().unwrap();

    manager.remove_all_metrics_configs().await.unwrap();
    drop(manager);

    expect_that!(get_report_data::<Int64Value>(&report1).value, eq(1));
    expect_that!(get_report_data::<Int64Value>(&report2).value, eq(2));
    expect_that!(get_report_data::<Int64Value>(&report3).value, eq(0));
    expect_that!(get_report_data::<Int64Value>(&report4).value, eq(1));
    expect_that!(get_report_data::<Int64Value>(&report5).value, eq(0));
}

#[sdv_telemetry_test_utils::timeout]
#[googletest::test]
#[tokio::test]
async fn reset_on_get_works_when_aggregator_chain_triggers_reading() {
    //     DS_A
    //      ↓ triggers
    //    AGG_A <═════╗count_agg
    //      |  value ═╝ <════════╗
    //      ↓ triggers           ║
    //    AGG_B <═════╗count_agg ║
    //      |  value ═╝          ║read
    //      ↓ triggers           ║
    //   REPORT_A                ║
    //         value ════════════╝
    let config = make_metrics_config(
        CONFIG_UUID,
        &[DS_A],
        vec![
            make_aggregator(
                AGG_A,
                &[&make_data_trigger_name(DS_A)],
                true,
                make_message_builder(Int64Value::descriptor(), &[("value", Aggregation::Count)]),
            ),
            make_aggregator(
                AGG_B,
                &[&make_data_trigger_name(AGG_A)],
                true,
                make_message_builder(Int64Value::descriptor(), &[("value", Aggregation::Count)]),
            ),
        ],
        vec![make_report_config(
            REPORT_A,
            &[&make_data_trigger_name(AGG_B)],
            make_message_builder(
                Int64Value::descriptor(),
                &[("value", Aggregation::Passthrough(0))],
            ),
        )],
        vec![
            make_field_leaf_expression_node(AGG_A, "value"),
            make_field_leaf_expression_node(AGG_B, "value"),
        ],
    );

    let (accessor, [ds_a]) = make_mock_accessor([DS_A]);

    let (manager, mut metrics_report_rx, _status_rx, _temp_dirs) =
        super::create_manager(vec![Arc::new(accessor)]).await;

    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

    let mut ds_a = ds_a.await;

    ds_a.send_and_pause50ms(Int64Value::default()).await;
    ds_a.send_and_pause50ms(Int64Value::default()).await;
    ds_a.send_and_pause50ms(Int64Value::default()).await;

    let [report1, report2, report3] =
        metrics_report_rx.by_ref().take(3).collect::<Vec<_>>().await.try_into().unwrap();

    manager.remove_all_metrics_configs().await.unwrap();
    drop(manager);

    expect_that!(get_report_data::<Int64Value>(&report1).value, eq(1));
    expect_that!(get_report_data::<Int64Value>(&report2).value, eq(1));
    expect_that!(get_report_data::<Int64Value>(&report3).value, eq(1));
}

#[sdv_telemetry_test_utils::timeout]
#[googletest::test]
#[tokio::test]
async fn reset_on_get_with_two_reports_in_different_trigger_chains_causes_race_condition() {
    //   DS_A
    //    ↓ triggers
    //  AGG_A <═════╗count_agg
    //       value ═╝ <═╦══════╗
    //                  ║      ║
    //                  ║      ║
    //   DS_B           ║read  ║read
    //    ↓ triggers    ║      ║
    // REPORT_A         ║      ║
    //      value ══════╝      ║
    //                         ║
    //   DS_C                  ║
    //    ↓ triggers           ║
    // REPORT_B                ║
    //      value ═════════════╝
    let config = make_metrics_config(
        CONFIG_UUID,
        &[DS_A, DS_B, DS_C],
        vec![make_aggregator(
            AGG_A,
            &[&make_data_trigger_name(DS_A)],
            true,
            make_message_builder(Int64Value::descriptor(), &[("value", Aggregation::Count)]),
        )],
        vec![
            make_report_config(
                REPORT_A,
                &[&make_data_trigger_name(DS_B)],
                make_message_builder(
                    Int64Value::descriptor(),
                    &[("value", Aggregation::Passthrough(0))],
                ),
            ),
            make_report_config(
                REPORT_B,
                &[&make_data_trigger_name(DS_C)],
                make_message_builder(
                    Int64Value::descriptor(),
                    &[("value", Aggregation::Passthrough(0))],
                ),
            ),
        ],
        vec![make_field_leaf_expression_node(AGG_A, "value")],
    );

    let (accessor, [ds_a, ds_b, ds_c]) = make_mock_accessor([DS_A, DS_B, DS_C]);

    let (manager, mut metrics_report_rx, _status_rx, _temp_dirs) =
        super::create_manager(vec![Arc::new(accessor)]).await;

    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

    let (mut ds_a, mut ds_b, mut ds_c) = (ds_a.await, ds_b.await, ds_c.await);

    ds_a.send_and_pause50ms(Int64Value::default()).await;
    // Trigger both metrics reports.
    ds_b.send(Int64Value::default());
    ds_c.send(Int64Value::default());

    let [report_1, report_2] =
        metrics_report_rx.by_ref().take(2).collect::<Vec<_>>().await.try_into().unwrap();

    manager.remove_all_metrics_configs().await.unwrap();
    drop(manager);

    expect_that!(
        [
            get_report_data::<Int64Value>(&report_1).value,
            get_report_data::<Int64Value>(&report_2).value
        ],
        unordered_elements_are![eq(0), eq(1)]
    );
}

#[sdv_telemetry_test_utils::timeout]
#[googletest::test]
#[tokio::test]
async fn reset_on_get_with_two_reports_in_same_trigger_chain_causes_race_condition() {
    //     DS_A
    //      ↓ triggers
    //    AGG_A <═════╗ count_agg
    //         value ═╝ <═╦═════╗
    //                    ║     ║
    //     DS_B           ║read ║read
    //      ↓ triggers    ║     ║
    //  REPORT_A ═════════╝     ║
    //  REPORT_B ═══════════════╝
    // (Both reports triggered by DS_B)

    let config = make_metrics_config(
        CONFIG_UUID,
        &[DS_A, DS_B],
        vec![make_aggregator(
            AGG_A,
            &[&make_data_trigger_name(DS_A)],
            true,
            make_message_builder(Int64Value::descriptor(), &[("value", Aggregation::Count)]),
        )],
        vec![
            make_report_config(
                REPORT_A,
                &[&make_data_trigger_name(DS_B)],
                make_message_builder(
                    Int64Value::descriptor(),
                    &[("value", Aggregation::Passthrough(0))],
                ),
            ),
            make_report_config(
                REPORT_B,
                &[&make_data_trigger_name(DS_B)],
                make_message_builder(
                    Int64Value::descriptor(),
                    &[("value", Aggregation::Passthrough(0))],
                ),
            ),
        ],
        vec![make_field_leaf_expression_node(AGG_A, "value")],
    );

    let (accessor, [ds_a, ds_b]) = make_mock_accessor([DS_A, DS_B]);

    let (manager, mut metrics_report_rx, _status_rx, _temp_dirs) =
        super::create_manager(vec![Arc::new(accessor)]).await;

    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

    let (mut ds_a, mut ds_b) = (ds_a.await, ds_b.await);

    ds_a.send_and_pause50ms(Int64Value::default()).await;
    ds_b.send_and_pause50ms(Int64Value::default()).await;

    let [report_1, report_2] =
        metrics_report_rx.by_ref().take(2).collect::<Vec<_>>().await.try_into().unwrap();

    manager.remove_all_metrics_configs().await.unwrap();
    drop(manager);

    expect_that!(
        [
            get_report_data::<Int64Value>(&report_1).value,
            get_report_data::<Int64Value>(&report_2).value
        ],
        unordered_elements_are![eq(0), eq(1)]
    );
}

#[sdv_telemetry_test_utils::timeout]
#[googletest::test]
#[tokio::test]
async fn reset_on_get_shares_value_in_same_report() {
    //                  DS_A
    //                   ↓ triggers
    //    count_agg╔═> AGG_A
    //             ╚═══ value <═╗ <═══╗
    //                          ║     ║
    //                          ║     ║
    //     DS_B                 ║read ║read and multiply by 2
    //      ↓ triggers          ║     ║
    //   REPORT_A               ║     ║
    //        int_field ════════╝     ║
    //        optional_int64_field ═══╝
    let config = make_metrics_config(
        CONFIG_UUID,
        &[DS_A, DS_B],
        vec![make_aggregator(
            AGG_A,
            &[&make_data_trigger_name(DS_A)],
            true,
            make_message_builder(Int64Value::descriptor(), &[("value", Aggregation::Count)]),
        )],
        vec![make_report_config(
            REPORT_A,
            &[&make_data_trigger_name(DS_B)],
            make_message_builder(
                TestMessage::descriptor(),
                &[
                    ("int_field", Aggregation::Passthrough(0)),
                    ("optional_int64_field", Aggregation::Passthrough(2)),
                ],
            ),
        )],
        vec![
            make_field_leaf_expression_node(AGG_A, "value"), // Node 0: read agg
            make_constant_expression_node(Node_value::Int32Value(2)),
            make_arithmetic_combination_node(ArithmeticOperator::MULTIPLY, 0, 1),
        ],
    );

    let (accessor, [ds_a, ds_b]) = make_mock_accessor([DS_A, DS_B]);
    let (manager, mut metrics_report_rx, _status_rx, _temp_dirs) =
        super::create_manager(vec![Arc::new(accessor)]).await;

    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

    let (mut ds_a, mut ds_b) = (ds_a.await, ds_b.await);

    ds_a.send_and_pause50ms(Int64Value::default()).await;
    ds_b.send_and_pause50ms(Int64Value::default()).await;

    let report = metrics_report_rx.next().await.unwrap();

    manager.remove_all_metrics_configs().await.unwrap();
    drop(manager);

    let test_message = get_report_data::<TestMessage>(&report);
    expect_that!(test_message.int_field, eq(1));
    expect_that!(test_message.optional_int64_field, eq(Some(2)));
}

parameterized_test!(
    #[sdv_telemetry_test_utils::timeout]
    #[googletest::test]
    #[tokio::test]
    reset_on_get_shares_value_in_same_expression,

    |value: i64, expected_bool: bool| async move {
        //                         DS_A
        //                ╔═> value |
        //                ║         ↓ triggers
        // passthrough_agg║      AGG_A
        //                ╚══ value <═╗ <══════╗
        //                            ║        ║
        //                            ║read    ║read
        //                            ║        ║
        //     DS_B                  <=7?     >=2?
        //      ↓ triggers            ║        ║
        //   REPORT_A                 ╚══ && ══╝
        //      bool_field ═══════════════╝
        let config = make_metrics_config(CONFIG_UUID,
            &[DS_A, DS_B],
            vec![make_aggregator(
                AGG_A,
                &[&make_data_trigger_name(DS_A)],
                true,
                make_message_builder(Int64Value::descriptor(), &[("value", Aggregation::Passthrough(6))]),
            )],
            vec![make_report_config(
                REPORT_A,
                &[&make_data_trigger_name(DS_B)],
                make_message_builder(
                    TestMessage::descriptor(),
                    &[("bool_field", Aggregation::Passthrough(5))],
                ),
            )],
            vec![
                make_field_leaf_expression_node(AGG_A, "value"),
                make_constant_expression_node(Node_value::Int32Value(7)),
                make_constant_expression_node(Node_value::Int32Value(2)),
                make_relational_combination_node(RelationalOperator::LT_OR_EQ, 0, 1),
                make_relational_combination_node(RelationalOperator::GT_OR_EQ, 0, 2),
                make_logical_combination_node(LogicalOperator::AND, 3, 4),
                make_field_leaf_expression_node(DS_A, "value"),
            ],
        );

        let (accessor, [ds_a, ds_b]) = make_mock_accessor([DS_A, DS_B]);
        let (manager, mut metrics_report_rx, _status_rx, _temp_dirs) =
            super::create_manager(vec![Arc::new(accessor)]).await;

        manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
        manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

        let (mut ds_a, mut ds_b) = (ds_a.await, ds_b.await);

        ds_a.send_and_pause50ms(Int64Value { value, ..Default::default() }).await;
        ds_b.send_and_pause50ms(Int64Value::default()).await;

        let report = metrics_report_rx.next().await.unwrap();

        manager.remove_all_metrics_configs().await.unwrap();
        drop(manager);

        expect_that!(get_report_data::<TestMessage>(&report).bool_field, eq(expected_bool));
    },

    in_range: (3, true),
    less_than_2: (1, false),
    more_than_7: (8, false),
);

#[sdv_telemetry_test_utils::timeout(30_000)]
#[googletest::test]
#[tokio::test]
async fn reset_on_get_shares_all_values_of_aggregator_in_same_report() {
    //                                         DS_A
    //                ╔══════════════> ╔═> value |
    //                ║                ║         ↓ triggers
    // passthrough_agg║ passthrough_agg║      AGG_A
    //                ║                ╚═ fieldA <═╗
    //                ╚══════════════════ fieldB <═ ═════╗
    //                                             ║     ║
    //                                             ║     ║
    //   DS_B                                      ║read ║read
    //    ↓ triggers                               ║     ║
    // REPORT_A                                    ║     ║
    //     fieldA ═════════════════════════════════╝     ║
    //     fieldB ═══════════════════════════════════════╝
    let config = make_metrics_config(
        CONFIG_UUID,
        &[DS_A, DS_B],
        vec![make_aggregator(
            AGG_A,
            &[&make_data_trigger_name(DS_A)],
            true,
            make_message_builder(
                TestMessage::descriptor(),
                &[
                    ("int_field", Aggregation::Passthrough(0)),
                    ("optional_int64_field", Aggregation::Passthrough(0)),
                ],
            ),
        )],
        vec![make_report_config(
            REPORT_A,
            &[&make_data_trigger_name(DS_B)],
            make_message_builder(
                TestMessage::descriptor(),
                &[
                    ("int_field", Aggregation::Passthrough(1)),
                    ("optional_int64_field", Aggregation::Passthrough(2)),
                ],
            ),
        )],
        vec![
            make_field_leaf_expression_node(DS_A, "value"),
            make_field_leaf_expression_node(AGG_A, "int_field"),
            make_field_leaf_expression_node(AGG_A, "optional_int64_field"),
        ],
    );

    let (accessor, [ds_a, ds_b]) = make_mock_accessor([DS_A, DS_B]);
    let (manager, mut metrics_report_rx, _status_rx, _temp_dirs) =
        super::create_manager(vec![Arc::new(accessor)]).await;

    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(CONFIG_UUID).await.unwrap();

    let (mut ds_a, mut ds_b) = (ds_a.await, ds_b.await);

    ds_a.send_and_pause50ms(Int64Value { value: 3, ..Default::default() }).await;
    ds_b.send_and_pause50ms(Int64Value::default()).await;

    ds_a.send_and_pause50ms(Int64Value { value: 2, ..Default::default() }).await;
    ds_b.send_and_pause50ms(Int64Value::default()).await;

    let [report_1, report_2] =
        metrics_report_rx.by_ref().take(2).collect::<Vec<_>>().await.try_into().unwrap();

    manager.remove_all_metrics_configs().await.unwrap();
    drop(manager);

    expect_that!(
        get_report_data::<TestMessage>(&report_1),
        pat!(TestMessage { int_field: eq(&3), optional_int64_field: some(eq(&3)), .. })
    );
    expect_that!(
        get_report_data::<TestMessage>(&report_2),
        pat!(TestMessage { int_field: eq(&2), optional_int64_field: some(eq(&2)), .. })
    );
}
