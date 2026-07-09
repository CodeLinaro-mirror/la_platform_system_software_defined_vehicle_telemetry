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

use google_sdv_telemetry::aidl::google::sdv::telemetry::{
    ITelemetryApiStatusListener::ITelemetryApiStatusListener,
    ITelemetryMiscStatusListener::ITelemetryMiscStatusListener,
    status::TelemetryServiceStatus::TelemetryServiceStatus,
    status::TelemetryServiceStatusCodes::TelemetryServiceStatusCodes as StatusCodes,
};
use log::warn;
use parking_lot::Mutex;
use sdv_telemetry_binder_utils::{BinderAdapter, BinderAdapterImpl};
use std::collections::VecDeque;
use std::sync::Arc;

const MAX_MISC_ERROR_STORE_SIZE: usize = 128;

pub(super) trait StatusListener: Send + Sync {
    fn send_api_status(&self, api_call_id: i32, status_code: StatusCodes, status_message: &str);
    fn send_misc_status(&self, status: TelemetryServiceStatus);

    fn clear_api_status_listener(&self);
    fn clear_misc_status_listener(&self);

    fn set_api_status_listener(
        self: Arc<Self>,
        new_listener: &binder::Strong<dyn ITelemetryApiStatusListener>,
    ) -> binder::Result<()>;

    fn set_misc_status_listener(
        self: Arc<Self>,
        new_listener: binder::Strong<dyn ITelemetryMiscStatusListener>,
    ) -> Result<(), SetMiscStatusListenerError>;
}

#[derive(thiserror::Error, Debug)]
pub(super) enum SetMiscStatusListenerError {
    #[error("Binder Error: {code}")]
    BinderError {
        #[from]
        code: binder::StatusCode,
    },
    #[error("Misc Status Listener is already set")]
    ListenerAlreadySet,
}

pub(super) struct StatusListenerImpl {
    /// Status Listener to send back status to client.
    api_status_listener:
        Mutex<Option<(binder::Strong<dyn ITelemetryApiStatusListener>, binder::DeathRecipient)>>,
    /// Adapter to perform operations on binders.
    api_status_binder_adapter: Box<dyn BinderAdapter<dyn ITelemetryApiStatusListener>>,
    /// Misc Status Listener to send back status to client.
    misc_status_listener:
        Mutex<Option<(binder::Strong<dyn ITelemetryMiscStatusListener>, binder::DeathRecipient)>>,
    /// Adapter to perform operations on binders.
    misc_status_binder_adapter: Box<dyn BinderAdapter<dyn ITelemetryMiscStatusListener>>,
    /// Store for miscellaneous errors.
    misc_error_store: Mutex<VecDeque<TelemetryServiceStatus>>,
}

impl StatusListener for StatusListenerImpl {
    /// Uses the listener object set by the telemetry service cpp client to send back status codes
    /// and error messages for API calls
    fn send_api_status(&self, api_call_id: i32, status_code: StatusCodes, status_message: &str) {
        if let Some((listener_ref, _)) = self.api_status_listener.lock().as_ref() {
            if let Err(e) = listener_ref.sendStatus(api_call_id, status_code, status_message) {
                warn!(
                    "Error when sending status code {status_code:?} for API call {api_call_id} to the client: {e:?}"
                );
            }
        }
    }

    /// Uses the global listener object set by the client to send back statuses for API calls
    fn send_misc_status(&self, status: TelemetryServiceStatus) {
        if let Some((listener_ref, _)) = self.misc_status_listener.lock().as_ref() {
            if let Err(e) = listener_ref.sendStatus(&status) {
                warn!("Error when sending status code {:?} to the client: {:?}", status.code, e);
            }
        } else {
            let mut guard = self.misc_error_store.lock();
            guard.push_back(status);
            while guard.len() > MAX_MISC_ERROR_STORE_SIZE {
                guard.pop_front();
            }
        }
    }

    fn clear_api_status_listener(&self) {
        *self.api_status_listener.lock() = None;
    }

    fn clear_misc_status_listener(&self) {
        *self.misc_status_listener.lock() = None;
    }

    fn set_api_status_listener(
        self: Arc<Self>,
        new_listener: &binder::Strong<dyn ITelemetryApiStatusListener>,
    ) -> binder::Result<()> {
        let mut guard = self.api_status_listener.lock();
        if guard.is_some() {
            Err(binder::Status::new_exception_str(
                binder::ExceptionCode::ILLEGAL_STATE,
                Some("API Status Listener is already set"),
            ))
        } else {
            let self_reference = Arc::downgrade(&self);
            let death_recipient = self.api_status_binder_adapter.link_to_death(
                new_listener,
                Box::new(move || {
                    // Clear the API status listener when the client process dies.
                    if let Some(self_reference) = self_reference.upgrade() {
                        self_reference.clear_api_status_listener();
                    }
                }),
            )?;
            guard.replace((new_listener.clone(), death_recipient));
            Ok(())
        }
    }

    fn set_misc_status_listener(
        self: Arc<Self>,
        new_listener: binder::Strong<dyn ITelemetryMiscStatusListener>,
    ) -> Result<(), SetMiscStatusListenerError> {
        {
            let mut guard = self.misc_status_listener.lock();
            if guard.is_some() {
                return Err(SetMiscStatusListenerError::ListenerAlreadySet);
            }

            let self_reference = Arc::downgrade(&self);
            let death_recipient = self.misc_status_binder_adapter.link_to_death(
                &new_listener,
                Box::new(move || {
                    // Clear the misc status listener when the client process dies.
                    if let Some(self_reference) = self_reference.upgrade() {
                        self_reference.clear_misc_status_listener();
                    }
                }),
            )?;
            guard.replace((new_listener.clone(), death_recipient));
        }

        let mut misc_errors = self.misc_error_store.lock();
        while let Some(status) = misc_errors.pop_front() {
            self.send_misc_status(status);
        }

        Ok(())
    }
}

impl StatusListenerImpl {
    pub(super) fn new() -> Self {
        Self {
            api_status_listener: None.into(),
            api_status_binder_adapter: Box::new(BinderAdapterImpl {}),
            misc_status_listener: None.into(),
            misc_status_binder_adapter: Box::new(BinderAdapterImpl {}),
            misc_error_store: VecDeque::new().into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use binder::BinderFeatures;
    use google_sdv_telemetry::aidl::google::sdv::telemetry::ITelemetryApiStatusListener::BnTelemetryApiStatusListener;
    use google_sdv_telemetry::aidl::google::sdv::telemetry::ITelemetryApiStatusListener::MockITelemetryApiStatusListener;
    use google_sdv_telemetry::aidl::google::sdv::telemetry::ITelemetryMiscStatusListener::BnTelemetryMiscStatusListener;
    use google_sdv_telemetry::aidl::google::sdv::telemetry::ITelemetryMiscStatusListener::MockITelemetryMiscStatusListener;
    use google_sdv_telemetry::aidl::google::sdv::telemetry::status::{
        StatusDetails::AggregationPublisherErrorDetails::AggregationPublisherErrorDetails,
        StatusDetails::StatusDetails,
    };
    use mockall::predicate as m;
    use sdv_telemetry_binder_utils::MockBinderAdapter;
    use sdv_telemetry_test_utils::oneshot_callback_opaque;

    use std::assert_matches;
    use std::sync::Arc;

    fn create_status_listener(
        api_status_binder_adapter: Option<MockBinderAdapter<dyn ITelemetryApiStatusListener>>,
        misc_status_binder_adapter: Option<MockBinderAdapter<dyn ITelemetryMiscStatusListener>>,
    ) -> StatusListenerImpl {
        let mut status_listener = StatusListenerImpl::new();
        status_listener.api_status_binder_adapter =
            Box::new(api_status_binder_adapter.unwrap_or_else(|| {
                let mut mock = MockBinderAdapter::<dyn ITelemetryApiStatusListener>::new();
                mock.expect_link_to_death()
                    .returning(|_, _| Ok(binder::DeathRecipient::new(|| {})));
                mock
            }));
        status_listener.misc_status_binder_adapter =
            Box::new(misc_status_binder_adapter.unwrap_or_else(|| {
                let mut mock = MockBinderAdapter::<dyn ITelemetryMiscStatusListener>::new();
                mock.expect_link_to_death()
                    .returning(|_, _| Ok(binder::DeathRecipient::new(|| {})));
                mock
            }));
        status_listener
    }

    fn create_status(code: StatusCodes, message: &str) -> TelemetryServiceStatus {
        TelemetryServiceStatus {
            id: 42,
            code,
            message: message.to_owned(),
            details: StatusDetails::AggregationPublisherErrorDetails(
                AggregationPublisherErrorDetails {
                    metricsConfigUUID: "uuid".to_owned(),
                    publisherName: "publisher".to_owned(),
                    fieldName: "field".to_owned(),
                },
            ),
        }
    }

    #[test]
    fn send_api_status_with_listener_success() {
        let status_listener = Arc::new(create_status_listener(None, None));
        let mut mock_listener = MockITelemetryApiStatusListener::new();
        mock_listener
            .expect_sendStatus()
            .with(
                m::eq(1),
                m::eq(StatusCodes::TELEMETRY_SERVICE_UNKNOWN_ERROR),
                m::eq("Error message"),
            )
            .times(1)
            .returning(|_, _, _| Ok(()));
        let binder_listener =
            BnTelemetryApiStatusListener::new_binder(mock_listener, BinderFeatures::default());
        Arc::clone(&status_listener).set_api_status_listener(&binder_listener).unwrap();

        status_listener.send_api_status(
            1,
            StatusCodes::TELEMETRY_SERVICE_UNKNOWN_ERROR,
            "Error message",
        );
    }

    #[test]
    fn send_api_status_without_listener_success() {
        let status_listener = StatusListenerImpl::new();
        status_listener.send_api_status(
            1,
            StatusCodes::TELEMETRY_SERVICE_UNKNOWN_ERROR,
            "Error message",
        );
    }

    #[test]
    fn send_misc_status_with_listener_success() {
        let status_listener = Arc::new(create_status_listener(None, None));
        let mut mock_listener = MockITelemetryMiscStatusListener::new();
        mock_listener
            .expect_sendStatus()
            .withf(|status| status.code == StatusCodes::TELEMETRY_SERVICE_UNKNOWN_ERROR)
            .times(1)
            .returning(|_| Ok(()));
        let binder_listener =
            BnTelemetryMiscStatusListener::new_binder(mock_listener, BinderFeatures::default());
        Arc::clone(&status_listener).set_misc_status_listener(binder_listener).unwrap();

        let status = create_status(StatusCodes::TELEMETRY_SERVICE_UNKNOWN_ERROR, "Error message");
        status_listener.send_misc_status(status);
    }

    #[test]
    fn send_misc_status_without_listener_success() {
        let status_listener = StatusListenerImpl::new();

        let status = create_status(StatusCodes::TELEMETRY_SERVICE_UNKNOWN_ERROR, "Error message");
        status_listener.send_misc_status(status);

        let misc_errors = status_listener.misc_error_store.lock();
        assert_eq!(misc_errors.len(), 1);
        assert_eq!(misc_errors[0].code, StatusCodes::TELEMETRY_SERVICE_UNKNOWN_ERROR);
        assert_eq!(misc_errors[0].message, "Error message");
    }

    #[test]
    fn send_misc_status_overflow() {
        let status_listener = StatusListenerImpl::new();
        for i in 0..MAX_MISC_ERROR_STORE_SIZE + 1 {
            let status =
                create_status(StatusCodes::TELEMETRY_SERVICE_UNKNOWN_ERROR, &format!("Error {i}"));
            status_listener.send_misc_status(status);
        }
        let misc_errors = status_listener.misc_error_store.lock();
        assert_eq!(misc_errors.len(), MAX_MISC_ERROR_STORE_SIZE);

        // Check that the oldest error ("Error 0") was removed.
        assert!(!misc_errors.iter().any(|status| status.message == "Error 0"));
    }

    #[test]
    fn set_api_status_listener_twice_fails() {
        let status_listener = Arc::new(create_status_listener(None, None));
        let binder_listener = BnTelemetryApiStatusListener::new_binder(
            MockITelemetryApiStatusListener::new(),
            BinderFeatures::default(),
        );
        Arc::clone(&status_listener).set_api_status_listener(&binder_listener).unwrap();

        let result = status_listener.set_api_status_listener(&binder_listener);
        assert!(result.is_err());
        assert_eq!(result.err().unwrap().exception_code(), binder::ExceptionCode::ILLEGAL_STATE);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn set_api_status_listener_cleared_on_client_death() {
        let mut binder_adapter = MockBinderAdapter::<dyn ITelemetryApiStatusListener>::new();
        let (tx, rx) = oneshot_callback_opaque();

        binder_adapter.expect_link_to_death().times(1).returning(move |_, callback| {
            tx(callback);
            Ok(binder::DeathRecipient::new(|| {}))
        });

        let status_listener = Arc::new(create_status_listener(Some(binder_adapter), None));
        let binder_listener = BnTelemetryApiStatusListener::new_binder(
            MockITelemetryApiStatusListener::new(),
            BinderFeatures::default(),
        );
        Arc::clone(&status_listener)
            .set_api_status_listener(&binder_listener)
            .expect("Setting API status listener failed");

        // Trigger client death
        let callback = rx.await;
        callback();

        assert!(status_listener.api_status_listener.lock().is_none());
    }

    #[test]
    fn set_misc_status_listener_twice_fails() {
        let status_listener = Arc::new(create_status_listener(None, None));

        let binder_api_status_listener = BnTelemetryApiStatusListener::new_binder(
            MockITelemetryApiStatusListener::new(),
            BinderFeatures::default(),
        );
        let binder_misc_status_listener = BnTelemetryMiscStatusListener::new_binder(
            MockITelemetryMiscStatusListener::new(),
            BinderFeatures::default(),
        );

        Arc::clone(&status_listener)
            .set_misc_status_listener(binder_misc_status_listener.clone())
            .unwrap();

        Arc::clone(&status_listener).set_api_status_listener(&binder_api_status_listener).unwrap();

        let err = Arc::clone(&status_listener)
            .set_misc_status_listener(binder_misc_status_listener)
            .unwrap_err();

        assert_matches!(&err, SetMiscStatusListenerError::ListenerAlreadySet);
    }

    #[test]
    fn set_misc_status_listener_sends_error_store() {
        let status_listener = Arc::new(create_status_listener(None, None));
        let status = create_status(StatusCodes::TELEMETRY_SERVICE_UNKNOWN_ERROR, "Error");
        status_listener.send_misc_status(status);

        let mut mock_listener = MockITelemetryMiscStatusListener::new();
        mock_listener
            .expect_sendStatus()
            .withf(|status| status.code == StatusCodes::TELEMETRY_SERVICE_UNKNOWN_ERROR)
            .times(1)
            .returning(|_| Ok(()));

        let binder_listener =
            BnTelemetryMiscStatusListener::new_binder(mock_listener, BinderFeatures::default());

        Arc::clone(&status_listener).set_misc_status_listener(binder_listener).unwrap();
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn set_misc_status_listener_cleared_on_client_death() {
        let mut binder_adapter = MockBinderAdapter::<dyn ITelemetryMiscStatusListener>::new();
        let (tx, rx) = oneshot_callback_opaque();
        binder_adapter.expect_link_to_death().times(1).returning(move |_, callback| {
            tx(callback);
            Ok(binder::DeathRecipient::new(|| {}))
        });

        let status_listener = Arc::new(create_status_listener(None, Some(binder_adapter)));
        let binder_listener = BnTelemetryMiscStatusListener::new_binder(
            MockITelemetryMiscStatusListener::new(),
            BinderFeatures::default(),
        );
        Arc::clone(&status_listener).set_misc_status_listener(binder_listener).unwrap();

        // Trigger client death
        let callback = rx.await;
        callback();

        assert!(status_listener.misc_status_listener.lock().is_none());
    }

    #[test]
    fn clear_api_status_listener_success() {
        let status_listener = Arc::new(create_status_listener(None, None));
        let binder_listener = BnTelemetryApiStatusListener::new_binder(
            MockITelemetryApiStatusListener::new(),
            BinderFeatures::default(),
        );
        Arc::clone(&status_listener).set_api_status_listener(&binder_listener).unwrap();

        status_listener.clear_api_status_listener();

        assert!(status_listener.api_status_listener.lock().is_none());
    }

    #[test]
    fn clear_misc_status_listener_success() {
        let status_listener = Arc::new(create_status_listener(None, None));
        let binder_listener = BnTelemetryMiscStatusListener::new_binder(
            MockITelemetryMiscStatusListener::new(),
            BinderFeatures::default(),
        );
        Arc::clone(&status_listener).set_misc_status_listener(binder_listener).unwrap();

        status_listener.clear_misc_status_listener();

        assert!(status_listener.misc_status_listener.lock().is_none());
    }
}
