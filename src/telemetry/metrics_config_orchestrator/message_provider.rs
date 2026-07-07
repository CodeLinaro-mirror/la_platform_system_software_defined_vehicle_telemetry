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

use futures::FutureExt;
use futures::TryFutureExt;
use futures::future;
use futures::future::BoxFuture;
use sdv_telemetry_expr::node_factory::MessageProvider;
use sdv_telemetry_expr::{dynamic_message::DynamicMessage, node_error::MessageProviderError};
use std::sync::{Arc, OnceLock, Weak};

use crate::metrics_config_orchestrator::MetricsConfig;

pub(super) struct MessageProviderImpl {
    metrics_config: OnceLock<Weak<MetricsConfig>>,
}

impl MessageProvider for MessageProviderImpl {
    fn get_message(
        &self,
        publisher_name: &str,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn DynamicMessage>>, MessageProviderError>> {
        let metrics_config = self.metrics_config.get().expect("Metrics Config should be set");
        let Some(metrics_config) = metrics_config.upgrade() else {
            return future::ready(Ok(None)).boxed();
        };
        metrics_config.publishers.get(publisher_name).map_or_else(
            move || future::ready(Err(MessageProviderError::InvalidPublisherName)).boxed(),
            move |publisher| Arc::clone(publisher).get_latest_message().err_into().boxed(),
        )
    }
}

impl MessageProviderImpl {
    pub(super) fn new() -> Self {
        Self { metrics_config: OnceLock::new() }
    }

    pub(super) fn set_metrics_config(
        &self,
        metrics_config: Weak<MetricsConfig>,
    ) -> Result<(), Weak<MetricsConfig>> {
        self.metrics_config.set(metrics_config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use anyhow::anyhow;
    use protobuf::well_known_types::wrappers::Int32Value;
    use sdv_telemetry_service_publisher_accessor::ServicePublisherAccessorError;
    use sdv_telemetry_test_utils::assert_matches;
    use std::collections::HashMap;
    use std::sync::LazyLock;

    use crate::metrics_config_orchestrator::protobuf_dynamic_message::ProtobufDynamicMessage;
    use crate::metrics_config_orchestrator::publisher::mock::MockPublisher;
    use crate::metrics_config_orchestrator::{MetricsConfigState, OrderedPublisherNames};
    use crate::metrics_config_uuid::MetricsConfigUuid;

    const ERROR_MESSAGE: &str = "error message";
    const PUBLISHER_NAME: &str = "publisher";

    static CONFIG_UUID: LazyLock<MetricsConfigUuid> =
        LazyLock::new(|| "01bf0754-df95-46bb-bb35-522b6af66600".parse().unwrap());

    fn create_message_provider(metrics_config: Weak<MetricsConfig>) -> MessageProviderImpl {
        let provider = MessageProviderImpl::new();
        provider.set_metrics_config(metrics_config).unwrap();
        provider
    }

    fn create_metrics_config() -> MetricsConfig {
        MetricsConfig {
            uuid: *CONFIG_UUID,
            state: MetricsConfigState::NotStarted.into(),
            metrics_report_generators: vec![],
            ordered_publisher_names: OrderedPublisherNames {
                start_collection_on_init: vec![],
                start_collection_on_start_trigger: vec![],
            },
            publishers: HashMap::new(),
            start_trigger: None,
            end_trigger: None,
            finish_trigger: None,
            retain_aggregations_on_stop: false,
        }
    }

    #[test]
    fn get_message_publisher_returns_message() {
        let msg = Arc::new(ProtobufDynamicMessage::new(Arc::new(Int32Value {
            value: 42,
            ..Default::default()
        }))) as Arc<dyn DynamicMessage>;
        let mut publisher = MockPublisher::new(PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        publisher.latest_message.replace(Arc::clone(&msg));
        let mut metrics_config = create_metrics_config();
        metrics_config.publishers.insert(PUBLISHER_NAME.to_owned(), Arc::new(publisher));
        let metrics_config = Arc::new(metrics_config);
        let message_provider = create_message_provider(Arc::downgrade(&metrics_config));

        let res =
            message_provider.get_message(PUBLISHER_NAME).now_or_never().unwrap().unwrap().unwrap();

        assert!(Arc::ptr_eq(&res, &msg), "Expected {res:?} to equal {msg:?}");
    }

    #[test]
    fn get_message_publisher_returns_none() {
        let publisher = MockPublisher::new(PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        let mut metrics_config = create_metrics_config();
        metrics_config.publishers.insert(PUBLISHER_NAME.to_owned(), Arc::new(publisher));
        let metrics_config = Arc::new(metrics_config);
        let message_provider = create_message_provider(Arc::downgrade(&metrics_config));

        let res = message_provider.get_message(PUBLISHER_NAME).now_or_never().unwrap().unwrap();

        assert!(res.is_none());
    }

    #[test]
    fn get_message_publisher_not_found_returns_error() {
        let metrics_config = Arc::new(create_metrics_config());
        let message_provider = create_message_provider(Arc::downgrade(&metrics_config));
        let err =
            message_provider.get_message(PUBLISHER_NAME).now_or_never().unwrap().err().unwrap();

        assert_matches!(&err, MessageProviderError::InvalidPublisherName);
    }

    #[test]
    fn get_message_propagates_publisher_error() {
        let publisher = MockPublisher::new(PUBLISHER_NAME.to_owned(), *CONFIG_UUID);
        publisher.set_latest_message_error(ServicePublisherAccessorError::MessageParsingFailed(
            anyhow!(ERROR_MESSAGE),
        ));
        let mut metrics_config = create_metrics_config();
        metrics_config.publishers.insert(PUBLISHER_NAME.to_owned(), Arc::new(publisher));
        let metrics_config = Arc::new(metrics_config);
        let message_provider = create_message_provider(Arc::downgrade(&metrics_config));

        let err =
            message_provider.get_message(PUBLISHER_NAME).now_or_never().unwrap().err().unwrap();

        assert_eq!(
            err.to_string(),
            format!(
                "Error when trying to retrieve latest message: Failed to parse message: {ERROR_MESSAGE}"
            ),
            "Unexpected error: {err:?}"
        );
    }
}
