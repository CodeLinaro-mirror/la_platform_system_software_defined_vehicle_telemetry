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

//! Rust FFI bridge for VHAL client wrapper using `cxx`.

#[cxx::bridge(namespace = "google::sdv::telemetry")]
/// FFI module containing the shared types and C++ declarations.
pub mod ffi {
    /// Rust representation of the C++ `VhalPropertyValue` structure.
    struct VhalPropertyValue {
        /// The property ID.
        prop_id: i32,
        /// The area ID.
        area_id: i32,
        /// The status of the property.
        status: i32,
        /// The timestamp when the property was updated.
        timestamp: i64,
        /// List of 32-bit integer values.
        int32_values: Vec<i32>,
        /// List of 64-bit integer values.
        int64_values: Vec<i64>,
        /// List of float values.
        float_values: Vec<f32>,
        /// String value.
        string_value: String,
        /// List of byte values.
        byte_values: Vec<u8>,
    }

    unsafe extern "C++" {
        include!("vhal_client_wrapper.h");

        /// C++ class `VhalClientWrapper` exposed to Rust.
        type VhalClientWrapper;

        /// Creates a new instance of `VhalClientWrapper` by communicating with the C++ client
        /// wrapper which waits for the underlying VHAL service. May return a null pointer if
        /// connection to the service fails.
        fn create_vhal_client_wrapper() -> UniquePtr<VhalClientWrapper>;

        /// Gets a vehicle property value synchronously.
        fn getValueSync(
            self: Pin<&mut VhalClientWrapper>,
            prop_id: i32,
            area_id: i32,
        ) -> VhalPropertyValue;
    }
}
