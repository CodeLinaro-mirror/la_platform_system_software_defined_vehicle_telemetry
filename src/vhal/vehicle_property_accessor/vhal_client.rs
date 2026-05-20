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

//! A Rust client for interacting with the Vehicle Hardware Abstraction Layer (VHAL).

use cxx::UniquePtr;

use crate::cxx_bridge;

/// A trait representing the operations on a VHAL client.
#[mockall::automock]
pub trait VhalClient: Send + Sync
where
    Self: std::marker::Sized,
{
    /// Creates a new `VhalClient` by synchronously waiting for the VHAL service.
    fn create() -> Option<Self>;

    /// Retrieves a vehicle property value synchronously.
    ///
    /// # Arguments
    ///
    /// * `prop_id` - The integer ID of the vehicle property to get.
    /// * `area_id` - The area ID (e.g. specific seat or zone), or 0 for global.
    fn get_value_sync(
        &mut self,
        prop_id: i32,
        area_id: i32,
    ) -> crate::cxx_bridge::ffi::VhalPropertyValue;
}

/// A Rust client for interacting with the VHAL via the cxx bridge.
pub struct VhalClientImpl {
    wrapper: UniquePtr<cxx_bridge::ffi::VhalClientWrapper>,
}

// SAFETY: The underlying VHAL client and C++ wrapper are designed to be thread-safe.
// Allowing Send lets us hold and use VhalClient within threads and across await boundaries.
unsafe impl Send for VhalClientImpl {}

// SAFETY: The underlying VHAL client and C++ wrapper are designed to be thread-safe.
// Allowing Sync lets us hold and share VhalClient within threads and across await boundaries.
unsafe impl Sync for VhalClientImpl {}

impl VhalClient for VhalClientImpl {
    /// Creates a new `VhalClient` by waiting for the VHAL service. Returns `Some(VhalClient)` if
    /// successful, or `None` if failed to connect to the underlying VHAL service.
    fn create() -> Option<Self> {
        let wrapper = cxx_bridge::ffi::create_vhal_client_wrapper();
        if wrapper.is_null() {
            return None;
        }
        Some(Self { wrapper })
    }

    /// Retrieves a vehicle property value synchronously.
    fn get_value_sync(&mut self, prop_id: i32, area_id: i32) -> cxx_bridge::ffi::VhalPropertyValue {
        self.wrapper.pin_mut().getValueSync(prop_id, area_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vhal_client_create_does_not_crash() {
        // Verifies that the FFI bridge and wrapper can be successfully loaded and created
        // (either returning Some(client) or None depending on Binder service availability).
        let _client = VhalClientImpl::create();
    }
}
