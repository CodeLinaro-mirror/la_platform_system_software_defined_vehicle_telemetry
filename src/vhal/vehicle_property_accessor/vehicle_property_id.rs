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

//! Parsing utility for vehicle property identifiers from service names.

use anyhow::Context;
use anyhow::bail;

/// Identifiers of a vehicle property.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VehiclePropertyId {
    /// Vehicle property ID.
    pub prop_id: i32,
    /// Property area ID (0 for global).
    pub area_id: i32,
}

/// Attempts parsing a `vhal://0x<hex_digits>[/area_id]` service name into a `VehiclePropertyId`.
pub fn parse(service_name: &str) -> anyhow::Result<VehiclePropertyId> {
    let Some(path) = service_name.strip_prefix("vhal://") else {
        bail!("Invalid URI scheme: must start with vhal://");
    };

    let parts = path.split('/').collect::<Vec<_>>();
    let (prop_id, area_id) = match parts.as_slice() {
        [prop_id] => (prop_id, None),
        [prop_id, area_id] => (prop_id, Some(area_id)),
        _ => bail!("Invalid format, expected vhal://<hex_prop_id>[/<area_id>]"),
    };

    let Some(prop_id) = prop_id.strip_prefix("0x").or_else(|| prop_id.strip_prefix("0X")) else {
        bail!("Invalid format, expected 0x or 0X prefix")
    };

    let prop_id = i32::from_str_radix(prop_id, 16)
        .with_context(|| "Failed to convert hex string to integer")?;

    let area_id = match area_id {
        Some(area_id) => area_id.parse::<i32>().with_context(|| "Invalid area ID")?,
        None => 0,
    };

    Ok(VehiclePropertyId { prop_id, area_id })
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::assert_that;
    use googletest::matchers::anything;
    use googletest::matchers::eq;
    use googletest::matchers::err;
    use googletest::matchers::ok;

    #[googletest::test]
    fn test_parse_hex_success() {
        assert_that!(
            parse("vhal://0x11600205"),
            ok(eq(&VehiclePropertyId { prop_id: 291504645, area_id: 0 }))
        );
    }

    #[googletest::test]
    fn test_parse_hex_uppercase_success() {
        assert_that!(
            parse("vhal://0X11600205/1"),
            ok(eq(&VehiclePropertyId { prop_id: 291504645, area_id: 1 }))
        );
    }

    #[googletest::test]
    fn test_parse_decimal_rejected() {
        assert_that!(parse("vhal://291504901"), err(anything()));
    }

    #[googletest::test]
    fn test_parse_invalid_scheme() {
        assert_that!(parse("http://0x11600205"), err(anything()));
    }

    #[googletest::test]
    fn test_parse_missing_digits() {
        assert_that!(parse("vhal://0x"), err(anything()));
        assert_that!(parse("vhal://0X"), err(anything()));
    }

    #[googletest::test]
    fn test_parse_invalid_hex_digits() {
        assert_that!(parse("vhal://0x11600G05"), err(anything()));
    }

    #[googletest::test]
    fn test_parse_invalid_area_id() {
        assert_that!(parse("vhal://0x11600205/abc"), err(anything()));
        assert_that!(parse("vhal://0x11600205/1/1"), err(anything()));
    }
}
