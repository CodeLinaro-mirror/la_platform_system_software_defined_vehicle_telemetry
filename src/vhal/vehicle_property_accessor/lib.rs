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

//! Service Publisher Accessor that provides dynamic access to VHAL properties on IVI.

pub mod cxx_bridge;
pub mod vehicle_property_id;
pub mod vhal_client;

use anyhow::anyhow;
use async_trait::async_trait;
use parking_lot::Mutex;
use protobuf::EnumOrUnknown;
use protobuf::MessageDyn;
use protobuf::MessageFull;
use protobuf::well_known_types::any::Any;
use sdv_telemetry_service_publisher_accessor::AvailabilityCallback;
use sdv_telemetry_service_publisher_accessor::AvailabilityCallbackRegistration;
use sdv_telemetry_service_publisher_accessor::CancellationCallback;
use sdv_telemetry_service_publisher_accessor::CreateSubscriptionOutcome;
use sdv_telemetry_service_publisher_accessor::GetMessageProviderOutcome;
use sdv_telemetry_service_publisher_accessor::NewMessageCallback;
use sdv_telemetry_service_publisher_accessor::ServicePublisherAccessor;
use sdv_telemetry_service_publisher_accessor::ServicePublisherAccessorError;
use sdv_telemetry_service_publisher_accessor::ServicePublisherMessageProvider;
use sdv_telemetry_service_publisher_accessor::ServicePublisherMetadata;
use sdv_telemetry_service_publisher_accessor::SubSamplingInterval;
use std::sync::Arc;
use vehicle_hal_property_protos::VehiclePropValue::VehiclePropValue as VehiclePropValueProto;
use vehicle_property_id::VehiclePropertyId;
use vhal_client::VhalClient;

/// Accessor for VHAL properties on IVI.
pub struct VehiclePropertyAccessor<T: VhalClient + 'static> {
    client: Arc<Mutex<Option<T>>>,
}

impl<T: VhalClient + 'static> VehiclePropertyAccessor<T> {
    /// Creates a new instance of `VehiclePropertyAccessor`.
    pub fn new() -> Self {
        Self { client: Arc::new(Mutex::new(T::try_create())) }
    }
}

impl<T: VhalClient + 'static> Default for VehiclePropertyAccessor<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl<T: VhalClient + 'static> ServicePublisherAccessor for VehiclePropertyAccessor<T> {
    async fn get_metadata(
        &self,
        service_name: &str,
    ) -> Result<Option<ServicePublisherMetadata>, ServicePublisherAccessorError> {
        if vehicle_property_id::parse(service_name).is_err() {
            return Ok(None);
        }

        Ok(Some(ServicePublisherMetadata {
            message_descriptor: VehiclePropValueProto::descriptor(),
        }))
    }

    async fn get_message_provider(
        &self,
        service_name: &str,
    ) -> Result<GetMessageProviderOutcome, ServicePublisherAccessorError> {
        let property_id = match vehicle_property_id::parse(service_name) {
            Ok(property_id) => property_id,
            Err(_) => return Ok(GetMessageProviderOutcome::NotRegistered),
        };

        {
            let client_guard = self.client.lock();
            if client_guard.is_none() {
                return Ok(GetMessageProviderOutcome::NotRegistered);
            }
        }

        struct VhalMessageProvider<T: VhalClient + 'static> {
            client: Arc<Mutex<Option<T>>>,
            property_id: VehiclePropertyId,
        }

        #[async_trait]
        impl<T: VhalClient + 'static> ServicePublisherMessageProvider for VhalMessageProvider<T> {
            async fn get_latest_message(
                &self,
                _configuration: Option<&Any>,
            ) -> Result<Option<Box<dyn MessageDyn>>, ServicePublisherAccessorError> {
                let mut client_guard = self.client.lock();
                let client = client_guard.as_mut().ok_or_else(|| {
                    ServicePublisherAccessorError::MessageRetrievalFailed(anyhow!(
                        "VHAL client is not initialized"
                    ))
                })?;

                let ffi_val =
                    client.get_value_sync(self.property_id.prop_id, self.property_id.area_id);
                if ffi_val.status != 0 {
                    return Err(ServicePublisherAccessorError::MessageRetrievalFailed(anyhow!(
                        "VHAL client getValueSync failed with status {}",
                        ffi_val.status
                    )));
                }

                let mut msg = VehiclePropValueProto::new();
                msg.timestamp = ffi_val.timestamp;
                msg.area_id = ffi_val.area_id;
                msg.prop = ffi_val.prop_id;
                msg.status = EnumOrUnknown::from_i32(ffi_val.status);
                msg.int32_values = ffi_val.int32_values;
                msg.int64_values = ffi_val.int64_values;
                msg.float_values = ffi_val.float_values;
                msg.byte_values = ffi_val.byte_values;
                msg.string_value = ffi_val.string_value;

                Ok(Some(Box::new(msg) as Box<dyn MessageDyn>))
            }
        }

        Ok(GetMessageProviderOutcome::Success(Box::new(VhalMessageProvider {
            client: Arc::clone(&self.client),
            property_id,
        })))
    }

    async fn create_subscription<'a>(
        &'a self,
        service_name: &'a str,
        _configuration: Option<&'a Any>,
        _fetch_last_message: bool,
        _sub_sampling_interval: &'a SubSamplingInterval,
        new_message_callback: NewMessageCallback,
        cancellation_callback: CancellationCallback,
    ) -> Result<CreateSubscriptionOutcome, ServicePublisherAccessorError> {
        if vehicle_property_id::parse(service_name).is_err() {
            return Ok(CreateSubscriptionOutcome::NotRegistered {
                new_message_callback,
                cancellation_callback,
            });
        }

        // TODO: b/511135070 - Support subscription to vehicle properties.
        unimplemented!("Subscription to vehicle properties is not yet supported");
    }

    async fn register_availability_callback(
        &self,
        _service_name: &str,
        _callback: &AvailabilityCallback,
    ) -> anyhow::Result<Option<Box<dyn AvailabilityCallbackRegistration>>> {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::assert_that;
    use googletest::matchers::eq;
    use googletest::matchers::err;
    use googletest::matchers::none;
    use googletest::matchers::ok;
    use googletest::matchers::pat;
    use googletest::matchers::some;
    use mockall::predicate as m;
    use protobuf::reflect::MessageDescriptor;
    use sdv_telemetry_test_utils::match_unwrap;
    use sdv_telemetry_test_utils::parameterized_test;

    use crate::cxx_bridge::ffi::VhalPropertyValue;
    use crate::vhal_client::MockVhalClient;

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        test_get_metadata_invalid_service_name,

        |service_name, client| async move {
            let ctx = MockVhalClient::try_create_context();
            ctx.expect().return_once(move || client);

            let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
            let result = accessor.get_metadata(service_name).await;

            assert_that!(result, ok(none()));
        },

        no_client: ("invalid", None),
        with_client: ("invalid", Some(MockVhalClient::new())),
    );

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        test_get_metadata_valid_service_name,

        |service_name, client| async move {
            let ctx = MockVhalClient::try_create_context();
            ctx.expect().return_once(move || client);

            let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
            let result = accessor.get_metadata(service_name).await;

            assert_that!(result, ok(some(pat!(ServicePublisherMetadata {
                message_descriptor: pat!(&MessageDescriptor {
                    name(): eq("VehiclePropValue")
                })
            }))));
        },

        no_client: ("vhal://0x11600205", None),
        with_client: ("vhal://0x11600205", Some(MockVhalClient::new())),
    );

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        test_get_message_provider,

        |service_name, client, expected| async move {
            let ctx = MockVhalClient::try_create_context();
            ctx.expect().return_once(move || client);

            let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
            let result = accessor.get_message_provider(service_name).await;

            assert_that!(result, expected);
        },

        invalid_service_name_no_client: ("invalid", None, ok(pat!(GetMessageProviderOutcome::NotRegistered))),
        invalid_service_name_with_client: ("invalid", Some(MockVhalClient::new()), ok(pat!(GetMessageProviderOutcome::NotRegistered))),
        valid_service_name_no_client: ("vhal://0x11600205", None, ok(pat!(GetMessageProviderOutcome::NotRegistered))),
        valid_service_name_with_client: ("vhal://0x11600205", Some(MockVhalClient::new()), ok(pat!(GetMessageProviderOutcome::Success(_))))
    );

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_get_latest_message_success() {
        let ctx = MockVhalClient::try_create_context();
        ctx.expect().once().returning(|| {
            let mut mock_client = MockVhalClient::new();
            mock_client.expect_get_value_sync().once().with(m::eq(0x11600205), m::eq(1)).returning(
                |prop_id, area_id| VhalPropertyValue {
                    prop_id,
                    area_id,
                    status: 0,
                    timestamp: 987654321,
                    int32_values: vec![123],
                    int64_values: vec![456],
                    float_values: vec![1.23],
                    string_value: "test_value".to_string(),
                    byte_values: vec![7, 8, 9],
                },
            );
            Some(mock_client)
        });

        let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
        let outcome = accessor.get_message_provider("vhal://0x11600205/1").await;
        let message_provider =
            match_unwrap!(outcome, Ok(GetMessageProviderOutcome::Success(p)) => p);

        let result = message_provider.get_latest_message(None).await;

        let msg = match_unwrap!(result, Ok(Some(msg)) => msg);
        let msg = <dyn MessageDyn>::downcast_ref::<VehiclePropValueProto>(msg.as_ref())
            .expect("Expected VehiclePropValue type");

        assert_that!(
            msg,
            pat!(VehiclePropValueProto {
                prop: eq(&0x11600205),
                area_id: eq(&1),
                timestamp: eq(&987654321),
                int32_values: eq(&vec![123]),
                int64_values: eq(&vec![456]),
                float_values: eq(&vec![1.23]),
                string_value: eq("test_value"),
                byte_values: eq(&vec![7, 8, 9]),
                ..
            })
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_get_latest_message_vhal_get_value_fails() {
        let ctx = MockVhalClient::try_create_context();
        ctx.expect().once().returning(|| {
            let mut mock_client = MockVhalClient::new();
            mock_client.expect_get_value_sync().once().with(m::eq(0x11600205), m::eq(0)).returning(
                |prop_id, area_id| VhalPropertyValue {
                    prop_id,
                    area_id,
                    status: -1,
                    timestamp: 0,
                    int32_values: vec![],
                    int64_values: vec![],
                    float_values: vec![],
                    string_value: String::new(),
                    byte_values: vec![],
                },
            );
            Some(mock_client)
        });

        let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
        let provider_outcome = accessor.get_message_provider("vhal://0x11600205").await;
        let message_provider =
            match_unwrap!(provider_outcome, Ok(GetMessageProviderOutcome::Success(p)) => p);

        let result = message_provider.get_latest_message(None).await;

        assert_that!(result, err(pat!(ServicePublisherAccessorError::MessageRetrievalFailed(_))));
    }
}
