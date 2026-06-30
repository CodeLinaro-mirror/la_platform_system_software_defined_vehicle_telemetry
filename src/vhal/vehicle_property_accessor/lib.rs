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
use futures::FutureExt;
use futures::TryFutureExt;
use futures::future::BoxFuture;
use futures::future::Shared;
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
use tokio_util::sync::CancellationToken;
use tokio_util::sync::DropGuard;
use vehicle_hal_property_protos::VehiclePropValue::VehiclePropValue as VehiclePropValueProto;

use crate::vehicle_property_id::VehiclePropertyId;
use crate::vhal_client::VhalClient;

/// Accessor for VHAL properties on IVI.
pub struct VehiclePropertyAccessor<T: VhalClient + 'static> {
    // Shared future that resolves to the VHAL client
    client_future: Shared<BoxFuture<'static, Arc<Mutex<Option<T>>>>>,
}

impl<T: VhalClient + 'static> VehiclePropertyAccessor<T> {
    /// Creates a new instance of `VehiclePropertyAccessor`
    pub fn new() -> Self {
        let join_handle = tokio::task::spawn_blocking(move || Arc::new(Mutex::new(T::create())));

        let client_future =
            join_handle.unwrap_or_else(|_| Arc::new(Mutex::new(None))).boxed().shared();
        Self { client_future }
    }
}

impl<T: VhalClient + 'static> Default for VehiclePropertyAccessor<T> {
    fn default() -> Self {
        Self::new()
    }
}

struct AvailabilityCallbackRegistrationImpl {
    _drop_guard: DropGuard,
}

#[async_trait]
impl AvailabilityCallbackRegistration for AvailabilityCallbackRegistrationImpl {
    async fn unregister(self: Box<Self>) {}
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

        let Some(client) = self.client_future.clone().now_or_never() else {
            // Connection to VHAL service is still in progress
            return Ok(GetMessageProviderOutcome::NotRegistered);
        };

        if client.lock().is_none() {
            // Connection to VHAL service failed
            return Ok(GetMessageProviderOutcome::NotRegistered);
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
            client,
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
        service_name: &str,
        callback: &AvailabilityCallback,
    ) -> anyhow::Result<Option<Box<dyn AvailabilityCallbackRegistration>>> {
        if vehicle_property_id::parse(service_name).is_err() {
            return Ok(None);
        }

        let callback_clone = Arc::clone(callback);
        let cancellation_token = CancellationToken::new();
        let cancellation_token_clone = cancellation_token.clone();

        let client_future = self.client_future.clone();
        tokio::spawn(async move {
            // Wait until connection to the VHAL client is finished or the registration is dropped
            if let Some(client) = cancellation_token_clone.run_until_cancelled(client_future).await
            {
                // Call the callback only if the VHAL client was initialized successfully
                if client.lock().is_some() {
                    callback_clone();
                }
            }
        });

        Ok(Some(Box::new(AvailabilityCallbackRegistrationImpl {
            _drop_guard: cancellation_token.drop_guard(),
        })))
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
    use sdv_telemetry_test_utils::oneshot_callback;
    use sdv_telemetry_test_utils::parameterized_test;
    use std::time::Duration;
    use tokio::sync::oneshot;

    use crate::cxx_bridge::ffi::VhalPropertyValue;
    use crate::vhal_client::MockVhalClient;

    const VALID_SERVICE_NAME: &str = "vhal://0x11600205";
    const VALID_SERVICE_NAME_WITH_AREA: &str = "vhal://0x11600205/1";
    const INVALID_SERVICE_NAME: &str = "invalid";

    impl<T: VhalClient + 'static> VehiclePropertyAccessor<T> {
        async fn wait_for_connection(&self) {
            self.client_future.clone().await;
        }
    }

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        test_get_metadata_invalid_service_name,

        |client| async move {
            let ctx = MockVhalClient::create_context();
            ctx.expect().return_once(move || client);

            let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
            accessor.wait_for_connection().await;

            let result = accessor.get_metadata(INVALID_SERVICE_NAME).await;
            assert_that!(result, ok(none()));
        },

        no_client: (None),
        with_client: (Some(MockVhalClient::new())),
    );

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        test_get_metadata_valid_service_name,

        |client| async move {
            let ctx = MockVhalClient::create_context();
            ctx.expect().return_once(move || client);

            let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
            accessor.wait_for_connection().await;

            let result = accessor.get_metadata(VALID_SERVICE_NAME).await;
            assert_that!(result, ok(some(pat!(ServicePublisherMetadata {
                message_descriptor: pat!(&MessageDescriptor {
                    name(): eq("VehiclePropValue")
                })
            }))));
        },

        no_client: (None),
        with_client: (Some(MockVhalClient::new())),
    );

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        test_get_message_provider,

        |service_name, client, expected| async move {
            let ctx = MockVhalClient::create_context();
            ctx.expect().return_once(move || client);

            let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
            accessor.wait_for_connection().await;

            let result = accessor.get_message_provider(service_name).await;
            assert_that!(result, expected);
        },

        invalid_service_name_no_client: (INVALID_SERVICE_NAME, None, ok(pat!(GetMessageProviderOutcome::NotRegistered))),
        invalid_service_name_with_client: (INVALID_SERVICE_NAME, Some(MockVhalClient::new()), ok(pat!(GetMessageProviderOutcome::NotRegistered))),
        valid_service_name_no_client: (VALID_SERVICE_NAME, None, ok(pat!(GetMessageProviderOutcome::NotRegistered))),
        valid_service_name_with_client: (VALID_SERVICE_NAME, Some(MockVhalClient::new()), ok(pat!(GetMessageProviderOutcome::Success(_))))
    );

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_get_latest_message_success() {
        let ctx = MockVhalClient::create_context();
        ctx.expect().return_once(|| {
            let mut mock_client = MockVhalClient::new();
            mock_client.expect_get_value_sync().with(m::eq(0x11600205), m::eq(1)).return_once(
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
        accessor.wait_for_connection().await;

        let outcome = accessor.get_message_provider(VALID_SERVICE_NAME_WITH_AREA).await;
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
        let ctx = MockVhalClient::create_context();
        ctx.expect().return_once(|| {
            let mut mock_client = MockVhalClient::new();
            mock_client.expect_get_value_sync().with(m::eq(0x11600205), m::eq(0)).return_once(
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
        accessor.wait_for_connection().await;

        let provider_outcome = accessor.get_message_provider(VALID_SERVICE_NAME).await;
        let message_provider =
            match_unwrap!(provider_outcome, Ok(GetMessageProviderOutcome::Success(p)) => p);

        let result = message_provider.get_latest_message(None).await;

        assert_that!(result, err(pat!(ServicePublisherAccessorError::MessageRetrievalFailed(_))));
    }

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        test_register_availability_callback_invalid_service_name,

        |client| async move {
            let ctx = MockVhalClient::create_context();
            ctx.expect().return_once(move || client);

            let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
            accessor.wait_for_connection().await;

            let callback = Arc::new(move || {
                panic!("Callback should not be called");
            }) as AvailabilityCallback;

            let result = accessor
                .register_availability_callback(INVALID_SERVICE_NAME, &callback)
                .await
                .unwrap();
            assert!(result.is_none());

        },

        no_client: (None),
        with_client: (Some(MockVhalClient::new())),
    );

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_register_availability_callback_after_connection_failed() {
        let ctx = MockVhalClient::create_context();
        ctx.expect().return_once(|| None);

        let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
        // Wait for the connection to complete and return None.
        accessor.wait_for_connection().await;

        let callback = Arc::new(move || {
            panic!("Callback should not be called");
        }) as AvailabilityCallback;

        let _registration = accessor
            .register_availability_callback(VALID_SERVICE_NAME, &callback)
            .await
            .unwrap()
            .unwrap();

        // Sleep for a short amount of time to verify the callback is not called.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_register_availability_callback_connect_fails_after_registration() {
        // A channel used to control that connection to the VHAL service only takes place after
        // calling `register_availability_callback`.
        let (tx_connect, rx_connect) = oneshot::channel();
        let ctx = MockVhalClient::create_context();
        ctx.expect().return_once(move || {
            rx_connect.blocking_recv().unwrap();
            None
        });

        let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
        let callback = Arc::new(move || {
            panic!("Callback should not be called when connection fails");
        }) as AvailabilityCallback;

        let _registration = accessor
            .register_availability_callback(VALID_SERVICE_NAME, &callback)
            .await
            .unwrap()
            .unwrap();

        // Unblock connection to the VHAL service.
        tx_connect.send(()).unwrap();

        // Wait for the connection to complete and return None.
        accessor.wait_for_connection().await;

        // Sleep for a short amount of time to verify the callback is not called.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_register_availability_callback_already_connected() {
        let ctx = MockVhalClient::create_context();
        ctx.expect().return_once(|| Some(MockVhalClient::new()));

        let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
        accessor.wait_for_connection().await;

        let (tx, rx) = oneshot_callback();
        let callback = Arc::new(move || tx(())) as AvailabilityCallback;

        let _registration = accessor
            .register_availability_callback(VALID_SERVICE_NAME, &callback)
            .await
            .unwrap()
            .unwrap();
        rx.await;

        let client = accessor.client_future.clone().now_or_never().unwrap();
        assert!(client.lock().is_some());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_register_availability_callback_connect_after_registration() {
        // A channel used to control that connection to the VHAL service only takes place after
        // calling `register_availablilty_callback`
        let (tx_connect, rx_connect) = oneshot::channel();
        let ctx = MockVhalClient::create_context();
        ctx.expect().return_once(move || {
            // Block until `register_availablilty_callback` is called
            rx_connect.blocking_recv().unwrap();
            Some(MockVhalClient::new())
        });

        let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();

        // Availability callback
        let (tx, rx) = oneshot_callback();
        let callback = Arc::new(move || tx(())) as AvailabilityCallback;

        let _registration = accessor
            .register_availability_callback(VALID_SERVICE_NAME, &callback)
            .await
            .unwrap()
            .unwrap();

        // Should not be connected until `register_availablilty_callback` is called
        assert!(accessor.client_future.clone().now_or_never().is_none());

        // Unblock connection
        tx_connect.send(()).unwrap();

        // Wait for availability callback to be called
        rx.await;

        let client = accessor.client_future.clone().now_or_never().unwrap();
        assert!(client.lock().is_some());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_register_availability_callback_registration_dropped() {
        // A channel used to control that connection to the VHAL service only takes place after
        // the registration created with `register_availablilty_callback` is dropped.
        let (tx_connect, rx_connect) = oneshot::channel();
        let ctx = MockVhalClient::create_context();
        ctx.expect().return_once(move || {
            rx_connect.blocking_recv().unwrap();
            Some(MockVhalClient::new())
        });

        let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();
        let callback = Arc::new(move || {
            // Even though the VHAL service is successfully connected to, the registration is
            // dropped before it happens, so the callback should never be called.
            panic!("Callback should not be called");
        }) as AvailabilityCallback;

        let registration = accessor
            .register_availability_callback(VALID_SERVICE_NAME, &callback)
            .await
            .unwrap()
            .unwrap();

        drop(registration);

        // Unblock connection to the VHAL service.
        tx_connect.send(()).unwrap();

        // Wait for the VHAL service to be connected.
        accessor.wait_for_connection().await;

        // Sleep for a short amount of time to make sure the callback is not called.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_get_message_provider_after_connection_success() {
        // A channel used to control that connection to the VHAL service only takes place after
        // calling `register_availablilty_callback`.
        let (tx_connect, rx_connect) = oneshot::channel();
        let ctx = MockVhalClient::create_context();
        ctx.expect().return_once(move || {
            rx_connect.blocking_recv().unwrap();
            Some(MockVhalClient::new())
        });

        let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();

        // Attempt to receive message provider before connecting to the VHAL service.
        let outcome = accessor.get_message_provider(VALID_SERVICE_NAME).await;
        assert_that!(outcome, ok(pat!(GetMessageProviderOutcome::NotRegistered)));

        // Subscribe to availability notifications.
        let (tx, rx) = oneshot_callback();
        let callback = Arc::new(move || tx(())) as AvailabilityCallback;
        let _registration = accessor
            .register_availability_callback(VALID_SERVICE_NAME, &callback)
            .await
            .unwrap()
            .unwrap();

        // Unblock connection to the VHAL service.
        tx_connect.send(()).unwrap();

        // Wait for availability callback to be called.
        rx.await;

        // Attempt to receive message provider again.
        let outcome = accessor.get_message_provider(VALID_SERVICE_NAME).await;
        assert_that!(outcome, ok(pat!(GetMessageProviderOutcome::Success(_))));
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_register_availability_callback_two_registrations() {
        // A channel used to control that connection to the VHAL service only takes place after
        // calling `register_availablilty_callback` twice.
        let (tx_connect, rx_connect) = oneshot::channel();
        let ctx = MockVhalClient::create_context();
        ctx.expect().return_once(move || {
            rx_connect.blocking_recv().unwrap();
            Some(MockVhalClient::new())
        });

        let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();

        let (tx1, rx1) = oneshot_callback();
        let callback1 = Arc::new(move || tx1(())) as AvailabilityCallback;
        let (tx2, rx2) = oneshot_callback();
        let callback2 = Arc::new(move || tx2(())) as AvailabilityCallback;

        let _registration1 = accessor
            .register_availability_callback(VALID_SERVICE_NAME, &callback1)
            .await
            .unwrap()
            .unwrap();

        let _registration2 = accessor
            .register_availability_callback(VALID_SERVICE_NAME_WITH_AREA, &callback2)
            .await
            .unwrap()
            .unwrap();

        // Unblock connection to the VHAL service.
        tx_connect.send(()).unwrap();

        // Wait for both availability callbacks to be called.
        rx1.await;
        rx2.await;
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn test_register_availability_callback_two_registrations_one_dropped() {
        // A channel used to control that connection to the VHAL service only takes place after
        // one of the registrations is dropped.
        let (tx_connect, rx_connect) = oneshot::channel();
        let ctx = MockVhalClient::create_context();
        ctx.expect().return_once(move || {
            rx_connect.blocking_recv().unwrap();
            Some(MockVhalClient::new())
        });

        let accessor = VehiclePropertyAccessor::<MockVhalClient>::new();

        let (tx, rx) = oneshot_callback();
        let callback1 = Arc::new(move || tx(())) as AvailabilityCallback;
        let callback2 = Arc::new(move || {
            // Even though the VHAL service is successfully connected to, the registration is
            // dropped before it happens, so the callback should never be called.
            panic!("Callback 2 should not be called");
        }) as AvailabilityCallback;

        let _registration1 = accessor
            .register_availability_callback(VALID_SERVICE_NAME, &callback1)
            .await
            .unwrap()
            .unwrap();

        let registration2 = accessor
            .register_availability_callback(VALID_SERVICE_NAME_WITH_AREA, &callback2)
            .await
            .unwrap()
            .unwrap();
        drop(registration2);

        // Unblock connection to the VHAL service.
        tx_connect.send(()).unwrap();

        // Wait until connection
        rx.await;

        // Wait to make sure callback2 is not called
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
