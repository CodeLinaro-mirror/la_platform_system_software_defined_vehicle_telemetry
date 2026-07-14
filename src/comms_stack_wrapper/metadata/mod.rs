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

use protobuf::MessageFull;
use protobuf::reflect::MessageDescriptor;
use protobuf::well_known_types::any::Any;
use sdv_telemetry_utils::descriptor_utils::message_descriptor_eq;
use sdv_telemetry_utils::option_extension::OptionExtension;

mod cache;
mod fetch;
mod generation;
mod generations;

pub(crate) use self::cache::MetadataCache;
pub(crate) use self::fetch::fetch_metadata;
pub(crate) use self::generation::MetadataGeneration;
pub(crate) use self::generation::MetadataGenerationId;
pub(crate) use self::generation::MetadataServiceType;
pub(crate) use self::generations::CurrentMetadataGenerations;
pub(crate) use self::generations::MetadataGenerationEvent;

/// The metadata retrieved for a service, containing the necessary descriptors.
#[derive(Clone, Debug)]
pub(crate) struct Metadata {
    pub(crate) config_descriptor: Option<MessageDescriptor>,
    pub(crate) message_descriptor: MessageDescriptor,
}

impl Metadata {
    /// Returns the config descriptor if it exists, otherwise returns the descriptor for `Any`.
    pub(crate) fn get_config_descriptor_or_any(&self) -> MessageDescriptor {
        self.config_descriptor.clone().unwrap_or(Any::descriptor())
    }
}

impl PartialEq for Metadata {
    fn eq(&self, other: &Self) -> bool {
        self.config_descriptor.eq_by(other.config_descriptor.as_ref(), message_descriptor_eq)
            && message_descriptor_eq(&self.message_descriptor, &other.message_descriptor)
    }
}

#[cfg(all(test, unit_tests))]
mod tests {
    use super::*;

    use googletest::expect_that;
    use googletest::matchers::eq;
    use googletest::matchers::not;
    use protobuf::MessageFull;
    use protobuf::well_known_types::any::Any;
    use protobuf::well_known_types::empty::Empty;
    use protobuf::well_known_types::timestamp::Timestamp;
    use sdv_telemetry_test_proto_bool_value::test_bool_value_1::BoolValue as TestBoolValue1;
    use sdv_telemetry_test_proto_bool_value::test_bool_value_2::BoolValue as TestBoolValue2;
    use sdv_telemetry_test_utils::parameterized_test;

    #[googletest::test]
    fn test_get_config_descriptor_or_any_with_config_descriptor() {
        let metadata = Metadata {
            config_descriptor: Some(Timestamp::descriptor()),
            message_descriptor: Empty::descriptor(),
        };
        expect_that!(metadata.get_config_descriptor_or_any(), eq(&Timestamp::descriptor()));
    }

    #[googletest::test]
    fn test_get_config_descriptor_or_any_without_config_descriptor() {
        let metadata =
            Metadata { config_descriptor: None, message_descriptor: Empty::descriptor() };
        expect_that!(metadata.get_config_descriptor_or_any(), eq(&Any::descriptor()));
    }

    parameterized_test!(
        #[googletest::test]
        test_metadata_eq,

        |a: Metadata, b: Metadata| {
            expect_that!(a, eq(&b));
        },

        same_descriptors: (
            Metadata {
                config_descriptor: Some(Timestamp::descriptor()),
                message_descriptor: Empty::descriptor(),
            },
            Metadata {
                config_descriptor: Some(Timestamp::descriptor()),
                message_descriptor: Empty::descriptor(),
            },
        ),
        same_descriptors_no_config: (
            Metadata {
                config_descriptor: None,
                message_descriptor: Empty::descriptor(),
            },
            Metadata {
                config_descriptor: None,
                message_descriptor: Empty::descriptor(),
            },
        ),
        same_descriptors_different_files: (
            Metadata {
                config_descriptor: Some(TestBoolValue1::descriptor()),
                message_descriptor: TestBoolValue1::descriptor(),
            },
            Metadata {
                config_descriptor: Some(TestBoolValue2::descriptor()),
                message_descriptor: TestBoolValue2::descriptor(),
            },
        ),
    );

    parameterized_test!(
        #[googletest::test]
        test_metadata_not_eq,

        |a: Metadata, b: Metadata| {
            expect_that!(a, not(eq(&b)));
        },

        different_message_descriptor: (
            Metadata {
                config_descriptor: Some(Timestamp::descriptor()),
                message_descriptor: Empty::descriptor(),
            },
            Metadata {
                config_descriptor: Some(Timestamp::descriptor()),
                message_descriptor: Any::descriptor(),
            },
        ),
        different_config_descriptor: (
            Metadata {
                config_descriptor: Some(Timestamp::descriptor()),
                message_descriptor: Empty::descriptor(),
            },
            Metadata {
                config_descriptor: Some(Any::descriptor()),
                message_descriptor: Empty::descriptor(),
            },
        ),
        missing_config_descriptor: (
            Metadata {
                config_descriptor: Some(Timestamp::descriptor()),
                message_descriptor: Empty::descriptor(),
            },
            Metadata { config_descriptor: None, message_descriptor: Empty::descriptor() },
        ),
    );
}
