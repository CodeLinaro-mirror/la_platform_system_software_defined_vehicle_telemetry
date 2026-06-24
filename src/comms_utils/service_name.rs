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

//! Abstraction of Comms Stack service names.

use anyhow::{Context, anyhow};
use sdv_comms::id::ServiceFqin;
use sdv_comms::sd::UnitType;
use sdv_comms_id_validator::topic_name_validation::validate_topic_name;
use std::fmt;
use std::str::FromStr;

/// A hint for service discovery.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub enum SdvSourceType {
    /// Indicates the SDV ServiceUnit is a Publisher
    PubSub,
    /// Indicates the SDV ServiceUnit is a RPC Server
    Rpc,
}

/// A `ServiceName` is the identifier of an SDV Comms service.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub enum ServiceName {
    /// The service is addressed via its unit type, and optionally unit name.
    UnitTypeBased {
        /// The service's unit type.
        unit_type: UnitType,
        /// Optionally, the service's unit name.
        unit_name: Option<String>,
        /// Type of the ServiceUnit to be matched against
        source_type: Option<SdvSourceType>,
    },
    /// The service is addressed via its FQIN and unit name.
    FqinBased {
        /// The service's FQIN.
        fqin: ServiceFqin,
        /// The service's unit name.
        unit_name: String,
    },
}

impl ServiceName {
    /// Tries to parse a string into a `ServiceName`.
    pub fn parse(input: &str) -> anyhow::Result<Self> {
        let (source_type, rest_input) = if let Some(rest) = input.strip_prefix("pubsub:") {
            (Some(SdvSourceType::PubSub), rest)
        } else if let Some(rest) = input.strip_prefix("rpc:") {
            (Some(SdvSourceType::Rpc), rest)
        } else {
            (None, input)
        };

        if source_type.is_some() {
            // If prefix is present, we REQUIRE bracket syntax: UnitType[unit_name]
            if !rest_input.ends_with(']') {
                return Err(anyhow!(
                    "The 'pubsub:' or 'rpc:' prefix requires the '[unit-name]' syntax at the end (e.g., 'pubsub:Bundle#Type[name]')."
                ));
            }
            let bracket_idx = rest_input.rfind('[').ok_or_else(|| anyhow!(
                "Missing '[' in input '{input}'. Prefixed sources must use the 'Prefix:UnitType[name]' syntax."
            ))?;

            let unit_type_str = &rest_input[..bracket_idx];
            let unit_name_str = &rest_input[bracket_idx + 1..rest_input.len() - 1];

            validate_unit_name(unit_name_str)?;

            let unit_type =
                UnitType::from_str(unit_type_str).with_context(|| "Failed to parse Unit Type.")?;

            Ok(Self::UnitTypeBased {
                unit_type,
                unit_name: Some(unit_name_str.to_owned()),
                source_type,
            })
        } else {
            // No prefix present
            if rest_input.ends_with(']') {
                return Err(anyhow!(
                    "The '[topic-name]' syntax is only supported when using the 'pubsub:' or 'rpc:' prefix."
                ));
            }

            if rest_input.contains(':') {
                // FQIN based: fqin|unit_name
                let (fqin, unit_name) = rest_input.rsplit_once("|").ok_or(anyhow!(
                    "Missing `|` in input '{rest_input}' to divide the FQIN from the Service Unit Name."
                ))?;
                ServiceFqin::from_str(fqin)
                    .with_context(|| "Failed to parse FQIN.")
                    .map(|fqin| Self::FqinBased { fqin, unit_name: unit_name.to_owned() })
            } else {
                // UnitType based without prefix: UnitType|unit_name or UnitType
                let (unit_type, unit_name) = rest_input
                    .rsplit_once("|")
                    .map(|(unit_type, unit_name)| (unit_type, Some(unit_name.to_owned())))
                    .unwrap_or((rest_input, None));

                if let Some(name) = unit_name.as_deref() {
                    validate_unit_name(name)?;
                }

                UnitType::from_str(unit_type).with_context(|| "Failed to parse Unit Type.").map(
                    |unit_type| Self::UnitTypeBased { unit_type, unit_name, source_type: None },
                )
            }
        }
    }
}

fn validate_unit_name(name: &str) -> anyhow::Result<()> {
    if name.is_empty() {
        return Err(anyhow!("Empty unit name is not allowed."));
    }
    validate_topic_name(name).with_context(|| format!("Invalid unit name '{name}'"))?;
    Ok(())
}

impl fmt::Display for ServiceName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnitTypeBased { unit_type, unit_name, source_type } => match source_type {
                Some(SdvSourceType::PubSub) | Some(SdvSourceType::Rpc) => {
                    write!(
                        f,
                        "UnitTypeBased(unit_type: {unit_type}, topic_name: {})",
                        unit_name.as_deref().unwrap_or("N/A")
                    )
                }
                None => {
                    write!(
                        f,
                        "UnitTypeBased(unit_type: {unit_type}, unit_name: {})",
                        unit_name.as_deref().unwrap_or("N/A")
                    )
                }
            },
            Self::FqinBased { fqin, unit_name } => {
                write!(f, "FqinBased(fqin: {fqin}, unit_name: {unit_name})")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::assert_that;
    use googletest::matchers::anything;
    use googletest::matchers::eq;
    use googletest::matchers::err;
    use googletest::matchers::ok;
    use sdv_comms::id::ServiceFqin;
    use sdv_comms::sd::UnitType;
    use sdv_telemetry_test_utils::parameterized_test;
    use std::str::FromStr;

    parameterized_test!(
        #[test]
        service_name_parser,

        |input, expected| {
            assert_that!(ServiceName::parse(input), expected);
        },

        unsupported_service_name_fails: (
            "hello",
            err(anything()),
        ),
        multiple_pipes_fails: (
            "vm:com.google.sdv.telemetry.tests.Blah/instance|the-unit-name|another-thing",
            err(anything()),
        ),
        fqin_fails: (
            "vm:com.google.sdv.telemetry.tests.Blah/instance",
            err(anything()),
        ),
        fqin_with_unit_name_success: (
            "vm:com.google.sdv.telemetry.tests.Blah/instance|the-unit-name",
            ok(
                eq(
                    &ServiceName::FqinBased{
                        fqin: ServiceFqin::from_str("vm:com.google.sdv.telemetry.tests.Blah/instance").unwrap(),
                        unit_name: "the-unit-name".to_owned()
                    }
                )
            ),
        ),
        unit_type_without_unit_name_success: (
            "com.google.sdv.telemetry.tests.Blah#Blubb",
            ok(
                eq(
                    &ServiceName::UnitTypeBased{
                        unit_type: UnitType::from_str("com.google.sdv.telemetry.tests.Blah#Blubb").unwrap(),
                        unit_name: None,
                        source_type: None,
                    }
                )
            ),
        ),
        unit_type_with_unit_name_success: (
            "com.google.sdv.telemetry.tests.Blah#Blubb|the-unit-name",
            ok(
                eq(
                    &ServiceName::UnitTypeBased{
                        unit_type: UnitType::from_str("com.google.sdv.telemetry.tests.Blah#Blubb").unwrap(),
                        unit_name: Some("the-unit-name".to_owned()),
                        source_type: None,
                    }
                )
            ),
        ),
        test_parse_topic_without_prefix_fails: (
            "com.google.test.Bundle#Type[mytopic]",
            err(anything()),
        ),
        test_parse_pubsub_topic_invalid: (
            "pubsub:com.google.test.Bundle#Type[My_Invalid_Topic]",
            err(anything()),
        ),
        test_parse_pubsub_topic_success: (
            "pubsub:com.google.test.Bundle#Type[mytopic]",
            ok(
                eq(
                    &ServiceName::UnitTypeBased{
                        unit_type: UnitType::from_str("com.google.test.Bundle#Type").unwrap(),
                        unit_name: Some("mytopic".to_owned()),
                        source_type: Some(SdvSourceType::PubSub),
                    }
                )
            ),
        ),
        test_parse_rpc_topic_success: (
            "rpc:com.google.test.Bundle#Type[mytopic]",
            ok(
                eq(
                    &ServiceName::UnitTypeBased{
                        unit_type: UnitType::from_str("com.google.test.Bundle#Type").unwrap(),
                        unit_name: Some("mytopic".to_owned()),
                        source_type: Some(SdvSourceType::Rpc),
                    }
                )
            ),
        ),
        test_parse_pubsub_without_brackets_fails: (
            "pubsub:com.google.test.Bundle#Type",
            err(anything()),
        ),
        test_parse_pubsub_with_pipe_fails: (
            "pubsub:com.google.test.Bundle#Type|mytopic",
            err(anything()),
        ),
        test_parse_rpc_without_brackets_fails: (
            "rpc:com.google.test.Bundle#Type",
            err(anything()),
        ),
        test_parse_rpc_with_pipe_fails: (
            "rpc:com.google.test.Bundle#Type|mytopic",
            err(anything()),
        ),
        test_parse_pubsub_empty_brackets_fails: (
            "pubsub:com.google.test.Bundle#Type[]",
            err(anything()),
        ),
        test_parse_rpc_empty_brackets_fails: (
            "rpc:com.google.test.Bundle#Type[]",
            err(anything()),
        ),
        test_parse_rpc_topic_invalid: (
            "rpc:com.google.test.Bundle#Type[My_Invalid_Topic]",
            err(anything()),
        ),
    );
}
