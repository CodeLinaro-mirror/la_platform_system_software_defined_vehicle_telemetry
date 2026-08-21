// Copyright (C) 2026 The Android Open Source Project
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Provides a utility and trait to verify Android permissions over Binder.

use android_os_permissions_aidl::aidl::android::os::IPermissionController::IPermissionController;
use binder::IBinder;
use binder::Strong;
use parking_lot::Mutex;
use std::sync::Arc;

/// Trait for verifying Android permissions.
#[mockall::automock]
pub trait PermissionChecker: Send + Sync {
    /// Checks if the application with the given UID holds the specified permission.
    fn check_by_uid(&self, permission: &str, uid: u32) -> bool;
}

struct PermissionService {
    controller: Strong<dyn IPermissionController>,
    _death_recipient: binder::DeathRecipient,
}

const PERMISSION_SERVICE_NAME: &str = "permission";

/// A PermissionChecker implementation communicating with the IPermissionController service.
pub struct PermissionCheckerImpl {
    permission_service: Arc<Mutex<Option<PermissionService>>>,
}

impl std::fmt::Debug for PermissionCheckerImpl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PermissionCheckerImpl").finish_non_exhaustive()
    }
}

impl Default for PermissionCheckerImpl {
    fn default() -> Self {
        Self::new()
    }
}

impl PermissionCheckerImpl {
    /// Creates a new `PermissionCheckerImpl`.
    /// The connection to the `permission` service is established lazily on the first request.
    pub fn new() -> Self {
        Self { permission_service: Arc::new(Mutex::new(None)) }
    }

    /// Sets the permission service and registers a death recipient
    fn set_service(&self, controller: Strong<dyn IPermissionController>) {
        let service_weak = Arc::downgrade(&self.permission_service);

        let mut recipient = binder::DeathRecipient::new(move || {
            log::warn!("'{PERMISSION_SERVICE_NAME}' service died. Dropping service.");
            if let Some(service) = service_weak.upgrade() {
                *service.lock() = None;
            }
        });

        if let Err(e) = controller.as_binder().link_to_death(&mut recipient) {
            log::error!("Failed to link to death of '{PERMISSION_SERVICE_NAME}' service: {e:?}");
        }

        *self.permission_service.lock() =
            Some(PermissionService { controller, _death_recipient: recipient });
    }

    /// Fetches the stored controller, or attempts a lazy reconnect if it was dropped
    fn get_or_reconnect_controller(&self) -> Option<Strong<dyn IPermissionController>> {
        if let Some(ref service) = *self.permission_service.lock() {
            return Some(service.controller.clone());
        }

        log::info!("Attempting to reconnect to '{PERMISSION_SERVICE_NAME}' service...");
        match binder::get_interface::<dyn IPermissionController>(PERMISSION_SERVICE_NAME) {
            Ok(controller) => {
                log::info!("Successfully reconnected to '{PERMISSION_SERVICE_NAME}' service.");
                self.set_service(controller.clone());
                Some(controller)
            }
            Err(e) => {
                log::error!("Failed to reconnect to '{PERMISSION_SERVICE_NAME}' service: {e:?}");
                None
            }
        }
    }
}

impl PermissionChecker for PermissionCheckerImpl {
    fn check_by_uid(&self, permission: &str, uid: u32) -> bool {
        let Some(controller) = self.get_or_reconnect_controller() else {
            return false;
        };

        let uid = match i32::try_from(uid) {
            Ok(uid) => uid,
            Err(err) => {
                log::error!("Failed to check permission '{permission}' for UID {uid}: {err:?}");
                return false;
            }
        };

        match controller.checkPermission(permission, -1, uid) {
            Ok(granted) => granted,
            Err(err) => {
                log::error!("Failed to check permission '{permission}' for UID {uid}: {err:?}");
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_PERMISSION: &str = "android.permission.DUMP";

    #[test]
    fn test_check_by_uid_granted() {
        binder::ProcessState::start_thread_pool();

        let checker = PermissionCheckerImpl::new();

        // UID 0 (root) should have all permissions.
        let granted = checker.check_by_uid(TEST_PERMISSION, 0);
        assert!(granted, "Expected UID 0 to hold {TEST_PERMISSION}");
    }

    #[test]
    fn test_check_by_uid_denied() {
        binder::ProcessState::start_thread_pool();

        let checker = PermissionCheckerImpl::new();

        // Dummy UID 99999 should not have the permission.
        let granted = checker.check_by_uid(TEST_PERMISSION, 99999);
        assert!(!granted, "Expected UID 99999 to not hold {TEST_PERMISSION}");
    }

    #[test]
    fn test_check_uid_overflow() {
        let checker = PermissionCheckerImpl::new();

        let granted = checker.check_by_uid(TEST_PERMISSION, u32::MAX);
        assert!(!granted, "Expected UID u32::MAX to fail to convert to i32");
    }
}
