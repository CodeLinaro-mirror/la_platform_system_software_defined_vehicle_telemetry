# Copyright (C) 2026 The Android Open Source Project
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
from typing import Dict, Iterator, List
import xml.etree.ElementTree as ET

from run_e2e_test_utils.colors import DIM, NC


def format_atest_name(atest_name: str) -> str:
    """Formats an atest test name with dimmed prefix and suffix."""
    atest_match = re.match(r"^(Sdv.*?Telemetry)(.*?)(Test)$", atest_name)
    if atest_match:
        return (
            f"{DIM}{atest_match.group(1)}{NC}{atest_match.group(2)}"
            f"{DIM}{atest_match.group(3)}{NC}"
        )
    return atest_name


def format_catbox_name(catbox_name: str) -> str:
    """Formats a catbox test name with dimmed prefix and suffix."""
    catbox_match = re.match(r"^(sdv-.*?telemetry-)(.*?)(-test)$", catbox_name)
    if catbox_match:
        return (
            f"{DIM}{catbox_match.group(1)}{NC}{catbox_match.group(2)}"
            f"{DIM}{catbox_match.group(3)}{NC}"
        )
    return catbox_name


@dataclass(frozen=True)
class TestMetadata:
    """Metadata of a test."""

    atest_name: str
    catbox_name: str
    device_count: int

    @property
    def display_name(self) -> str:
        return f"{self.catbox_name} (catbox) · {self.atest_name} (atest)"

    @staticmethod
    def from_catbox_config(xml_path: Path) -> TestMetadata:
        """Parses a test's catbox XML config to instantiate a TestMetadata object."""
        if not xml_path.exists():
            raise FileNotFoundError(f"Config path {xml_path} does not exist.")

        catbox_name = xml_path.stem

        try:
            tree = ET.parse(xml_path)
        except Exception as e:
            raise Exception(f"Failed to parse XML config '{xml_path}': {e}")

        # Parse atest name
        option = tree.find(".//option[@name='mobly-host:mobly-par-file-name']")
        if option is None or not option.get("value"):
            raise Exception(
                "Missing or empty 'mobly-host:mobly-par-file-name' option in"
                f" '{xml_path}'."
            )
        atest_name = option.get("value")

        # Parse device count
        template = tree.find(".//template-include[@name='device-config']")
        if template is None:
            raise Exception(
                f"Unable to determine device count for '{xml_path.name}':"
                " unexpected XML structure."
            )
        device_config = template.get("default", "")
        if "one-device" in device_config:
            device_count = 1
        elif "two-devices" in device_config:
            device_count = 2
        elif "three-devices" in device_config:
            device_count = 3
        else:
            raise Exception(
                f"Unable to determine device count for '{xml_path.name}':"
                f" unsupported device config '{device_config}'."
            )

        return TestMetadata(
            atest_name=atest_name,
            catbox_name=catbox_name,
            device_count=device_count,
        )


@dataclass(frozen=True)
class TestMetadataSet:
    """An immutable set of TestMetadata objects with O(1) lookup by Catbox or Atest name."""

    tests: List[TestMetadata]
    _catbox_map: Dict[str, TestMetadata]
    _atest_map: Dict[str, TestMetadata]

    @staticmethod
    def from_list(tests: List[TestMetadata]) -> TestMetadataSet:
        """Creates a TestMetadataSet from a list of TestMetadata objects, asserting unique Catbox and Atest names."""
        catbox_map: Dict[str, TestMetadata] = {}
        atest_map: Dict[str, TestMetadata] = {}

        for test in tests:
            if test.catbox_name in catbox_map or test.catbox_name in atest_map:
                raise ValueError(
                    f"Duplicate test name detected: '{test.catbox_name}'"
                )
            if test.atest_name in atest_map or test.atest_name in catbox_map:
                raise ValueError(
                    f"Duplicate test name detected: '{test.atest_name}'"
                )
            catbox_map[test.catbox_name] = test
            atest_map[test.atest_name] = test

        return TestMetadataSet(
            tests=tests,
            _catbox_map=catbox_map,
            _atest_map=atest_map,
        )

    def filter_by_names(self, test_names: List[str]) -> TestMetadataSet:
        """Filters this set to match test_names (in Catbox or Atest format)."""
        tests = []
        for test_name in test_names:
            test = self._catbox_map.get(test_name) or self._atest_map.get(
                test_name
            )
            if not test:
                raise Exception(
                    f"Unknown test name '{test_name}'. Run 'run_e2e_tests.py"
                    " list' to view all available telemetry test names."
                )
            tests.append(test)
        return TestMetadataSet.from_list(tests)

    def __iter__(self) -> Iterator[TestMetadata]:
        return iter(self.tests)

    def __len__(self) -> int:
        return len(self.tests)
