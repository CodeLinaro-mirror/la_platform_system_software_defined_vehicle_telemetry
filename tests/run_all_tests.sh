#!/bin/bash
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

set -e -o pipefail

if ! command -v jq &> /dev/null; then
  echo "[ERROR] The jq command is not installed. Please install is as follows:"
  echo ""
  echo "sudo apt install -y jq"
  exit 1
fi

log() {
  echo "----------------------"
  echo "$1"
  echo "----------------------"
  echo
}

start_vm_instance() {
  local extra_bootconfig_args="$1"

  # Determine the VM config based on target product
  local config
  if [[ "${TARGET_PRODUCT}" == *"_ivi_"* ]]; then
    config="sdv_ivi_instance1"
  else
    config="sdv_core_instance1"
  fi

  local extra_args="${extra_bootconfig_args}"

  # Load the base extra_bootconfig_args from the JSON preset to avoid overwriting it
  local cvd_config_dir="${ANDROID_BUILD_TOP}/${OUT_DIR:-out}/host/linux-x86/etc/cvd_config"
  local cvd_config_file="${cvd_config_dir}/cvd_config_${config}.json"

  if [[ -f "${cvd_config_file}" ]]; then
    local base_bootconfig
    base_bootconfig=$(jq -r '.extra_bootconfig_args // ""' "${cvd_config_file}")
    if [[ -n "${base_bootconfig}" ]]; then
      extra_args="${base_bootconfig} ${extra_args}"
    fi
  else
    echo "[WARNING] Preset config file not found: ${cvd_config_file}"
  fi

  log "Starting VM instance using config ${config}..."
  cvd create --config="${config}" --extra_bootconfig_args="${extra_args}"
}

log "SDV Telemetry Test Suite"

if [[ -z "$ANDROID_BUILD_TOP" ]]; then
  log "[ERROR] ANDROID_BUILD_TOP is missing. Please, lunch the Android target."
  exit 1
fi

if [[ -z "${TARGET_PRODUCT}" ]]; then
  log "[ERROR] TARGET_PRODUCT is missing. Please, lunch the Android target."
  exit 1
fi

# shellcheck source=/dev/null
source "$ANDROID_BUILD_TOP/build/envsetup.sh"

declare -a TEST_TARGETS
TEST_TARGETS=('sdv_telemetry_*' 'sdv_mt_telemetry_*')

log "Building code..."
# Running `m` is needed to build essential tools like `cvd`.
m
# Build all tests, but do not run them yet. We do this before restarting the VM
# so that we error earlier and do not need to wait for the VM to restart.
atest --build "${TEST_TARGETS[@]}"
# In addition to building the tests, also build all other Telemetry targets.
# This is because some of our targets do not have tests (e.g., the samples), but
# we want to make sure that they at least build successfully.
(cd "${ANDROID_BUILD_TOP}" && mmm "system/software_defined_vehicle/telemetry" "system/software_defined_vehicle/samples/telemetry")

# Restart CVD for changes to take effect
log "Resetting VM instances..."
cvd reset -y
cvd clear

start_vm_instance "androidboot.sdv.someip.enable=true"

log "Waiting for VM to come online..."
adb wait-for-device

log "Running tests..."
ADB_SERIAL=$(cvd fleet | jq --raw-output ".groups[0].instances[0].adb_serial")
NOTIFY_AS_NATIVE="${ADB_SERIAL}" atest "${TEST_TARGETS[@]}"

exit 0
