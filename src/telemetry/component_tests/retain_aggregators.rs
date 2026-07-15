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
use googletest::matchers::eq;
use mockall::predicate as m;
use protobuf::well_known_types::wrappers::{BoolValue, Int32Value};
use protobuf::{Message, MessageFull, text_format};
use sdv_telemetry_proto_rust::metrics_configuration::MetricsConfig as MetricsConfigProto;
use sdv_telemetry_service_publisher_accessor::{
    CreateSubscriptionOutcome, FetchLastMessageOutcome, MockServicePublisherAccessor,
    MockServicePublisherSubscription, ServicePublisherMetadata, SubSamplingInterval,
};
use std::str::FromStr;
use std::sync::{Arc, LazyLock};
use tokio::sync::mpsc;
use tokio::task;
use tokio::time::{Duration, sleep};
use tokio_stream::wrappers::UnboundedReceiverStream;

use crate::metrics_config_manager::MetricsConfigManager;
use crate::metrics_config_uuid::MetricsConfigUuid;

const DATA_SOURCE_IDENTIFIER: &str = "data_service";
const SESSION_SOURCE_IDENTIFIER: &str = "session_service";

static CONFIG_UUID: LazyLock<MetricsConfigUuid> =
    LazyLock::new(|| MetricsConfigUuid::from_str("41bf0754-df95-46bb-bb35-522b6af66600").unwrap());

fn create_metrics_config(retain_state: bool) -> MetricsConfigProto {
    // "retain_aggregations_on_stop: false" is the default value.
    let retain_flag = if retain_state { "retain_aggregations_on_stop: true" } else { "" };

    text_format::parse_from_str::<MetricsConfigProto>(&format!(
        r#"
uuid: "{config_uuid}"
version: 1

sources {{
  name: "data_source"
  data_source {{
    source_identifier: "{DATA_SOURCE_IDENTIFIER}"
    connection_type: SUBSCRIPTION
  }}
}}

sources {{
  name: "session_source"
  data_source {{
    source_identifier: "{SESSION_SOURCE_IDENTIFIER}"
    connection_type: SUBSCRIPTION
  }}
}}

triggers {{
  name: "data_trigger"
  data_trigger {{ source_name: "data_source" }}
}}

triggers {{
  name: "session_trigger"
  data_trigger {{ source_name: "session_source" }}
}}

triggers {{
  name: "start_trigger"
  conditional_trigger {{
    trigger_names: "session_trigger"
    selector_node_index: 1
    is_true {{}}
  }}
}}

triggers {{
  name: "stop_trigger"
  conditional_trigger {{
    trigger_names: "session_trigger"
    selector_node_index: 1
    is_false {{}}
  }}
}}

sources {{
  name: "aggregator"
  aggregator {{
    trigger_names: "data_trigger"
    message_builder {{
      message_type: ".google.protobuf.Int32Value"
      field_assignments {{
        field_name: "value"
        sum_aggregation {{ expression_node_index: 0 }}
      }}
    }}
  }}
}}

# Expression Node 0
expression_nodes {{ field_leaf_node {{ source_name: "data_source" field_names: "value" }} }}

# Expression Node 1
expression_nodes {{ field_leaf_node {{ source_name: "session_source" field_names: "value" }} }}

# Expression Node 2
expression_nodes {{ field_leaf_node {{ source_name: "aggregator" field_names: "value" }} }}

start_trigger_name: "start_trigger"
stop_trigger_name: "stop_trigger"

metrics_report_configs {{
  name: "report"
  trigger_names: "stop_trigger"
  message_builder {{
    message_type: ".google.protobuf.Int32Value"
    field_assignments {{
      field_name: "value"
      no_aggregation {{ expression_node_index: 2 }}
    }}
  }}
}}

{retain_flag}
"#,
        config_uuid = *CONFIG_UUID,
        DATA_SOURCE_IDENTIFIER = DATA_SOURCE_IDENTIFIER,
        SESSION_SOURCE_IDENTIFIER = SESSION_SOURCE_IDENTIFIER,
        retain_flag = retain_flag
    ))
    .unwrap()
}

async fn run_test(retain_state: bool) -> Vec<i32> {
    let config = create_metrics_config(retain_state);
    let mut service_publisher_accessor = MockServicePublisherAccessor::new();
    service_publisher_accessor.expect_get_message_provider().never();
    service_publisher_accessor.expect_register_availability_callback().never();

    service_publisher_accessor.expect_get_metadata().with(m::eq(DATA_SOURCE_IDENTIFIER)).returning(
        |_| Ok(Some(ServicePublisherMetadata { message_descriptor: Int32Value::descriptor() })),
    );

    service_publisher_accessor
        .expect_get_metadata()
        .with(m::eq(SESSION_SOURCE_IDENTIFIER))
        .returning(|_| {
            Ok(Some(ServicePublisherMetadata { message_descriptor: BoolValue::descriptor() }))
        });

    let (data_tx, rx) = mpsc::unbounded_channel();
    let mut rx = UnboundedReceiverStream::new(rx);
    service_publisher_accessor
        .expect_create_subscription()
        .once()
        .with(
            m::eq(DATA_SOURCE_IDENTIFIER),
            m::always(),
            m::eq(false),
            m::eq(SubSamplingInterval::ZERO),
            m::always(),
            m::always(),
        )
        .return_once(move |_, _, _, _, mut new_message_callback, _| {
            task::spawn(async move {
                while let Some(value) = rx.next().await {
                    new_message_callback(Ok((
                        Box::new(Int32Value { value, ..Default::default() }),
                        None,
                    )));
                }
            });
            Ok(CreateSubscriptionOutcome::Subscribed {
                subscription: Box::new(MockServicePublisherSubscription::new()),
                fetch_last_message_outcome: FetchLastMessageOutcome::NotSupported,
            })
        });

    let (session_tx, rx) = mpsc::unbounded_channel();
    let mut rx = UnboundedReceiverStream::new(rx);
    service_publisher_accessor
        .expect_create_subscription()
        .once()
        .with(
            m::eq(SESSION_SOURCE_IDENTIFIER),
            m::always(),
            m::eq(false),
            m::eq(SubSamplingInterval::ZERO),
            m::always(),
            m::always(),
        )
        .return_once(move |_, _, _, _, mut new_message_callback, _| {
            task::spawn(async move {
                while let Some(value) = rx.next().await {
                    new_message_callback(Ok((
                        Box::new(BoolValue { value, ..Default::default() }),
                        None,
                    )));
                }
            });
            Ok(CreateSubscriptionOutcome::Subscribed {
                subscription: Box::new(MockServicePublisherSubscription::new()),
                fetch_last_message_outcome: FetchLastMessageOutcome::NotSupported,
            })
        });

    let (manager, metrics_report_rx, _status_rx, _temp_dirs) =
        super::create_manager(vec![Arc::new(service_publisher_accessor)]).await;

    manager.add_metrics_config(config.write_to_bytes().unwrap().as_ref(), 0).await.unwrap();
    manager.activate_metrics_config(&config.uuid).await.unwrap();

    // 1. Start data collection
    session_tx.send(true).unwrap();
    sleep(Duration::from_millis(50)).await;

    // 2. Send data
    data_tx.send(1).unwrap();
    data_tx.send(2).unwrap();
    sleep(Duration::from_millis(50)).await;

    // 3. Stop data collection and generate report 1
    session_tx.send(false).unwrap();
    sleep(Duration::from_millis(50)).await;

    // 4. Start data collection again
    session_tx.send(true).unwrap();
    sleep(Duration::from_millis(50)).await;

    // 5. Send data
    data_tx.send(4).unwrap();
    sleep(Duration::from_millis(50)).await;

    // 6. Stop data collection and generate report 2
    session_tx.send(false).unwrap();
    sleep(Duration::from_millis(50)).await;

    let metrics_reports = metrics_report_rx.take(2).collect::<Vec<_>>().await;

    let mut results = Vec::new();
    for report in metrics_reports {
        let value = report
            .report_data
            .into_option()
            .map(|any| any.unpack::<Int32Value>().unwrap().unwrap().value)
            .unwrap_or(0);
        results.push(value);
    }
    results
}

#[sdv_telemetry_test_utils::timeout]
#[googletest::test]
#[tokio::test]
async fn test_aggregators_reset_by_default() {
    let results = run_test(false).await;
    expect_that!(results, eq(&vec![3, 4]));
}

#[sdv_telemetry_test_utils::timeout]
#[googletest::test]
#[tokio::test]
async fn test_aggregators_retained() {
    let results = run_test(true).await;
    expect_that!(results, eq(&vec![3, 7]));
}
