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

//! This module contains descriptors for well known protobuf types.

use log::warn;
use protobuf::descriptor::FileDescriptorProto;
use protobuf::reflect::{FileDescriptor, MessageDescriptor};
use protobuf::well_known_types;
use std::borrow::Cow;
use std::sync::LazyLock;
use vehicle_hal_property_protos::VehiclePropValue;
use vehicle_hal_property_protos::VehiclePropertyStatus;

/// An array of file descriptors for well known protobuf types.
static WELL_KNOWN_FILE_DESCRIPTORS: LazyLock<Vec<FileDescriptor>> = LazyLock::new(|| {
    let mut file_descriptors = vec![
        protobuf::descriptor::file_descriptor().to_owned(),
        well_known_types::any::file_descriptor().to_owned(),
        well_known_types::api::file_descriptor().to_owned(),
        well_known_types::duration::file_descriptor().to_owned(),
        well_known_types::empty::file_descriptor().to_owned(),
        well_known_types::field_mask::file_descriptor().to_owned(),
        well_known_types::source_context::file_descriptor().to_owned(),
        well_known_types::struct_::file_descriptor().to_owned(),
        well_known_types::timestamp::file_descriptor().to_owned(),
        well_known_types::type_::file_descriptor().to_owned(),
        well_known_types::wrappers::file_descriptor().to_owned(),
    ];
    if sdv_telemetry_flags::vehicle_properties_enabled() {
        file_descriptors.extend([
            VehiclePropValue::file_descriptor().to_owned(),
            VehiclePropertyStatus::file_descriptor().to_owned(),
        ]);
    }
    file_descriptors
});

/// `FileDescriptorsAndWkts` (File Descriptors And Well Known Types) is a collection of
/// `FileDescriptor`s, which can be queried by message name. It always implicitly contains all
/// `WELL_KNOWN_FILE_DESCRIPTORS`.
#[derive(Debug)]
pub struct FileDescriptorsAndWkts {
    file_descriptors: Vec<FileDescriptor>,
}

impl TryFrom<Vec<FileDescriptorProto>> for FileDescriptorsAndWkts {
    type Error = protobuf::Error;

    /// Tries to convert the provided `FileDescriptorProto`s into `FileDescriptor`s. The provided
    /// file descriptor protos may depend on any of the `WELL_KNOWN_FILE_DESCRIPTORS`, which are
    /// automatically added as dependencies. Well-known types inside of the provided file descriptor
    /// protos are dropped, and a warning is logged.
    fn try_from(mut file_descriptor_protos: Vec<FileDescriptorProto>) -> Result<Self, Self::Error> {
        // Technically, this is an `O(n^2)` [1] loop, but given that there is such a low amount of
        // well known file descriptors, the overhead of converting them into a `HashSet` seems
        // unwarranted.
        //
        // [1]: `O(len(file_descriptor_protos) * len(WELL_KNOWN_FILE_DESCRIPTORS))`
        file_descriptor_protos.retain(|fd| {
            WELL_KNOWN_FILE_DESCRIPTORS
                .iter()
                .find(|well_known_fd| well_known_fd.name() == fd.name())
                .inspect(|well_known_fd| {
                    warn!(
                        "The provided file descriptor set contains a file descriptor with the filepath of a well-known type (\"{}\"). The provided file descriptor is ignored and replaced by a version of it that was compiled into the Telemetry Service. Consider dropping this file descriptor from the metrics config to conserve bandwidth and to silence this warning.",
                        well_known_fd.name()
                    );
                })
                .is_none() // Keep if no well known type was found.
        });

        let file_descriptors = FileDescriptor::new_dynamic_fds(
            file_descriptor_protos,
            // By specifying the well known file descriptors as dependencies, we allow any of the
            // `file_descriptor_protos` to refer to the well known file descriptors, without them
            // having to be explicitly specified.
            WELL_KNOWN_FILE_DESCRIPTORS.as_slice(),
        )?;

        Ok(Self { file_descriptors })
    }
}

impl FileDescriptorsAndWkts {
    /// Finds a message descriptor by its full name. If the name doesn't start with a dot, we
    /// prepend a dot to the name. If the message cannot be found inside the file descriptors, it is
    /// searched for in the well known types.
    pub fn find_message_by_full_name(&self, full_name: &str) -> Option<MessageDescriptor> {
        let full_name = if full_name.starts_with('.') {
            Cow::from(full_name)
        } else {
            Cow::from(format!(".{full_name}"))
        };

        // Iterate through all `file_descriptors` and find a `MessageDescriptor` for the given
        // `full_name`. `FileDescriptor::message_by_full_name` requires the name to start with dot.
        self.file_descriptors
            .iter()
            .chain(WELL_KNOWN_FILE_DESCRIPTORS.iter())
            .find_map(|fd| fd.message_by_full_name(&full_name))
    }
}

/// Compares two `MessageDescriptor`s for equality based on their proto definition and full name.
///
/// This is necessary because `MessageDescriptor` pointer equality only holds if they are from the
/// exact same file and position, which might not be the case for dynamic descriptors.
pub fn message_descriptor_eq(a: &MessageDescriptor, b: &MessageDescriptor) -> bool {
    // We want to ensure that both `MessageDescriptor`s describe the same message. We MUST NOT
    // compare the `MessageDescriptor`s directly, because they are only equal if the message is
    // defined in the exact same file and position within that file.
    //
    // Instead, we need to compare the `DescriptorProto`s (returned by `MessageDescriptor::proto`),
    // which describe the actual message formats, irrespective of the file they are in, as well as
    // the "full name" (= package name + message name).
    a.proto() == b.proto() && a.full_name() == b.full_name()
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::expect_that;
    use googletest::matchers::{
        anything, contains, contains_substring, eq, err, len, none, not, ok, pat, pointwise,
        result_of_ref, some,
    };
    use protobuf::MessageFull;
    use protobuf::reflect::MessageDescriptor;
    use protobuf::well_known_types::wrappers::BoolValue as WktBoolValue;
    use protobuf::well_known_types::wrappers::StringValue as WktStringValue;
    use protobuf::well_known_types::{api::Api, empty::Empty};
    use sdv_telemetry_test_proto::test_message::TestMessage;
    use sdv_telemetry_test_proto_bool_value::test_bool_value_1::BoolValue as TestBoolValue1;
    use sdv_telemetry_test_proto_bool_value::test_bool_value_2::BoolValue as TestBoolValue2;
    use sdv_telemetry_test_utils::parameterized_test;

    #[googletest::test]
    fn well_known_types_has_expected_length_when_vhal_flag_enabled() {
        sdv_telemetry_flags::set_vehicle_properties_enabled(true);
        expect_that!(WELL_KNOWN_FILE_DESCRIPTORS.as_slice(), len(eq(13)));
    }

    #[googletest::test]
    fn well_known_types_has_expected_length_when_vhal_flag_disabled() {
        sdv_telemetry_flags::set_vehicle_properties_enabled(false);
        expect_that!(WELL_KNOWN_FILE_DESCRIPTORS.as_slice(), len(eq(11)));
    }

    #[googletest::test]
    fn well_known_file_descriptors_contains_vehicle_property_status_when_vhal_flag_enabled() {
        sdv_telemetry_flags::set_vehicle_properties_enabled(true);
        expect_that!(
            WELL_KNOWN_FILE_DESCRIPTORS.as_slice(),
            contains(result_of_ref!(
                |fd: &FileDescriptor| fd.enum_by_full_name(
                    ".android.hardware.automotive.vehicle.proto.VehiclePropertyStatus"
                ),
                some(anything())
            ))
        );
    }

    #[googletest::test]
    fn well_known_file_descriptors_does_not_contain_vehicle_property_status_when_vhal_flag_disabled()
     {
        sdv_telemetry_flags::set_vehicle_properties_enabled(false);
        expect_that!(
            WELL_KNOWN_FILE_DESCRIPTORS.as_slice(),
            not(contains(result_of_ref!(
                |fd: &FileDescriptor| fd.enum_by_full_name(
                    ".android.hardware.automotive.vehicle.proto.VehiclePropertyStatus"
                ),
                some(anything())
            )))
        );
    }

    parameterized_test!(
        #[googletest::test]
        try_from,

        |file_descriptor_protos, want_file_descriptor_protos: Vec<FileDescriptorProto>| {
            let result = FileDescriptorsAndWkts::try_from(file_descriptor_protos);

            expect_that!(
                result,
                ok(pat!(&FileDescriptorsAndWkts {
                    // We cannot compare `FileDescriptor`s directly, because `FileDescriptor::eq` is
                    // defined as pointer-equality, not value-equality. Hence, we fall back to just
                    // comparing `FileDescriptorProto`s.
                    file_descriptors: ref pointwise!(
                        |want| pat!(&FileDescriptor { proto(): eq(want) }),
                        want_file_descriptor_protos.as_slice()
                    )
                }))
            );
        },

        empty: (vec![],vec![]),
        with_custom_descriptor: (
            vec![TestMessage::descriptor().file_descriptor().proto().to_owned()],
            vec![TestMessage::descriptor().file_descriptor().proto().to_owned()],
        ),
        with_well_known_descriptor: (
            vec![Api::descriptor().file_descriptor().proto().to_owned()],
            vec![],
        ),
    );

    #[googletest::test]
    fn try_from_with_well_known_types_are_filtered_and_succeeds() {
        sdv_telemetry_flags::set_vehicle_properties_enabled(true);
        let mut file_descriptor_protos =
            WELL_KNOWN_FILE_DESCRIPTORS.iter().map(|fd| fd.proto().to_owned()).collect::<Vec<_>>();
        file_descriptor_protos.push(TestMessage::descriptor().file_descriptor().proto().to_owned());

        let result = FileDescriptorsAndWkts::try_from(file_descriptor_protos);

        expect_that!(
            result,
            ok(pat!(&FileDescriptorsAndWkts {
                file_descriptors: ref pointwise!(
                    |want| pat!(&FileDescriptor { proto(): eq(want) }),
                    &[TestMessage::descriptor().file_descriptor().proto().to_owned()]
                )
            }))
        );
    }

    #[googletest::test]
    fn try_from_with_duplicate_custom_types_fails() {
        let result = FileDescriptorsAndWkts::try_from(vec![
            TestMessage::descriptor().file_descriptor().proto().to_owned(),
            TestMessage::descriptor().file_descriptor().proto().to_owned(),
        ]);

        expect_that!(
            result,
            // The error enums are private to the protobuf crate, hence, we use the error's string
            // representation here.
            err(result_of_ref!(
                |err| format!("{err:?}"),
                contains_substring("NonUniqueFileDescriptor")
            ))
        );
    }

    parameterized_test!(
        #[googletest::test]
        find_message_by_full_name,

        |file_descriptors: &[FileDescriptor], full_name, expected_full_name: Option<String>| {
            sdv_telemetry_flags::set_vehicle_properties_enabled(true);
            let file_descriptors = FileDescriptorsAndWkts { file_descriptors: file_descriptors.to_owned() };
            let message_descriptor = file_descriptors.find_message_by_full_name(full_name);

            match expected_full_name {
                Some(expected_full_name) => {
                    expect_that!(
                        message_descriptor,
                        // We cannot compare `MessageDescriptor`s directly, because
                        // `MessageDescriptor::eq` is defined as pointer-equality, including the
                        // message's file descriptor, not value-equality. Hence, we fall back to
                        // just comparing the message names.
                        some(pat!(&MessageDescriptor { full_name(): eq(&expected_full_name), .. }))
                    );
                },
                None => {
                    expect_that!(message_descriptor, none());
                }
            }
        },

        missing_message: (&[], ".foo.Bar", None),


        well_known_type: (
            &[],
            ".google.protobuf.Empty",
            Some(Empty::descriptor().full_name().to_owned())
        ),

        leading_dot: (
            &[Empty::descriptor().file_descriptor().to_owned()],
            ".google.protobuf.Empty",
            Some(Empty::descriptor().full_name().to_owned())
        ),
        no_leading_dot: (
            &[Empty::descriptor().file_descriptor().to_owned()],
            "google.protobuf.Empty",
            Some(Empty::descriptor().full_name().to_owned())
        ),

        duplicate_file_descriptor: (
            &[
                Api::descriptor().file_descriptor().to_owned(),
                Api::descriptor().file_descriptor().to_owned(),
            ],
            ".google.protobuf.Api",
            Some(Api::descriptor().full_name().to_owned()),
        ),

        vehicle_prop_value: (
            &[],
            ".android.hardware.automotive.vehicle.proto.VehiclePropValue",
            Some(VehiclePropValue::VehiclePropValue::descriptor().full_name().to_owned())
        ),
    );

    #[googletest::test]
    fn find_message_by_full_name_vehicle_prop_value_when_vhal_flag_disabled() {
        sdv_telemetry_flags::set_vehicle_properties_enabled(false);
        let file_descriptors = FileDescriptorsAndWkts { file_descriptors: vec![] };
        let message_descriptor = file_descriptors.find_message_by_full_name(
            ".android.hardware.automotive.vehicle.proto.VehiclePropValue",
        );
        expect_that!(message_descriptor, none());
    }

    parameterized_test!(
        #[googletest::test]
        message_descriptor_eq_test,

        |a: MessageDescriptor, b: MessageDescriptor, expected: bool| {
            expect_that!(message_descriptor_eq(&a, &b), eq(expected));
        },

        same_structure_same_package1: (WktStringValue::descriptor(), WktStringValue::descriptor(), true),
        same_structure_same_package2: (TestBoolValue1::descriptor(), TestBoolValue2::descriptor(), true),
        same_structure_different_package: (TestBoolValue1::descriptor(), WktBoolValue::descriptor(), false),
        different_structure_same_package: (WktBoolValue::descriptor(), WktStringValue::descriptor(), false),
    );
}
