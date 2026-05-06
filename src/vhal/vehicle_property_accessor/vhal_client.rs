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

/// A Rust client for interacting with the VHAL via the cxx bridge.
pub struct VhalClient {
    wrapper: UniquePtr<cxx_bridge::ffi::VhalClientWrapper>,
}

impl VhalClient {
    /// Attempts to create a new `VhalClient`.
    ///
    /// Returns `Some(VhalClient)` if successful, or `None` if the C++ wrapper
    /// could not be created (e.g., if the underlying VHAL service is unavailable).
    pub fn try_create() -> Option<Self> {
        let wrapper = cxx_bridge::ffi::create_vhal_client_wrapper();
        if wrapper.is_null() {
            return None;
        }
        Some(Self { wrapper })
    }

    /// Retrieves a VHAL property value synchronously.
    ///
    /// # Arguments
    ///
    /// * `prop_id` - The integer ID of the vehicle property to get.
    /// * `area_id` - The area ID (e.g. specific seat or zone), or 0 for global.
    pub fn get_value_sync(
        &mut self,
        prop_id: i32,
        area_id: i32,
    ) -> cxx_bridge::ffi::VhalPropertyValue {
        self.wrapper.pin_mut().getValueSync(prop_id, area_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vhal_client_creation_does_not_crash() {
        // Verifies that the FFI bridge and wrapper can be successfully loaded and created
        // (either returning Some(client) or None depending on Binder service availability).
        let _client = VhalClient::try_create();
    }
}
