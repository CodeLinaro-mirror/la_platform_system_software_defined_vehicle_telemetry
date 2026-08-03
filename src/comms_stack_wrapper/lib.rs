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

//! Telemetry Service Wrapper for Comms Stack.

use sdv_comms::id::UnitIdentifier;
use sdv_comms::sd::UnitMetadata;
use sdv_telemetry_comms_utils::SdvSourceType;

pub mod comms_stack_accessor;
pub mod data_tunnel_publisher;

mod data_tunnel_message_stream;
mod data_tunnel_subscriber;
mod metadata;
mod sdv_rpc_client;

#[cfg(all(test, integration_tests))]
mod test_utils;

use sdv_comms::sd::ServiceUnitDefinition;

/// Checks if a `ServiceUnitDefinition` matches a given unit or topic name.
///
/// If `source_type` is `PubSub` and the `service_unit` is a `Publisher`, it compares the
/// `unit_name_to_match` against the topic name from the publisher's metadata.
/// If `source_type` is `Rpc` and the `service_unit` is a `Server`, it compares the
/// `unit_name_to_match` against the unit name from the `service_unit`'s identifier.
/// Otherwise, it compares `unit_name_to_match` against the unit name from the
/// `service_unit`'s identifier.
pub(crate) fn is_matching_unit(
    service_unit: &ServiceUnitDefinition,
    unit_name_to_match: &str,
    source_type: Option<&SdvSourceType>,
) -> bool {
    if !sdv_telemetry_flags::topic_support_enabled() {
        return service_unit.get_unit_identifier().get_unit_name() == unit_name_to_match;
    }
    match (source_type, service_unit.get_unit_metadata()) {
        (Some(SdvSourceType::PubSub), UnitMetadata::Publisher(pub_meta)) => {
            pub_meta.get_topic() == unit_name_to_match
        }
        (Some(SdvSourceType::Rpc), UnitMetadata::Server(_)) | (None, _) => {
            service_unit.get_unit_identifier().get_unit_name() == unit_name_to_match
        }
        _ => false,
    }
}

pub(crate) fn unit_identifier_to_string(unit_identifier: &UnitIdentifier) -> String {
    format!("{}|{}", unit_identifier.get_sid(), unit_identifier.get_unit_name())
}
