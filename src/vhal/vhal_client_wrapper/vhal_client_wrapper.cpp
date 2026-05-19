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

#include "vhal_client_wrapper.h"

#include "vehicle_property_accessor/vhal_cxx_bridge.rs.h"

#include <android-base/logging.h>

namespace google::sdv::telemetry {

using namespace android::frameworks::automotive::vhal;

VhalClientWrapper::VhalClientWrapper() : mClient(nullptr) {}

VhalClientWrapper::VhalClientWrapper(
        std::shared_ptr<android::frameworks::automotive::vhal::IVhalClient> client) :
      mClient(std::move(client)) {}

bool VhalClientWrapper::init() {
    if (mClient != nullptr) {
        return true;
    }
    // set startThreadPool to false as telemetry service agent manages thread pool
    mClient = IVhalClient::tryCreate(/*startThreadPool=*/false);
    if (mClient == nullptr) {
        LOG(ERROR) << "Failed to connect to VHAL Service via IVhalClient";
        return false;
    }
    LOG(INFO) << "Connected to VHAL Service via IVhalClient";
    return true;
}

VhalPropertyValue VhalClientWrapper::getValueSync(int32_t prop_id, int32_t area_id) {
    VhalPropertyValue result{};
    result.prop_id = prop_id;
    result.area_id = area_id;

    if (mClient == nullptr) {
        LOG(ERROR) << "Failed to get value for prop_id: " << prop_id << ", area_id: " << area_id
                   << ", VHAL client is not initialized";
        result.status = -1;
        return result;
    }

    auto requestValue = mClient->createHalPropValue(prop_id, area_id);
    if (requestValue == nullptr) {
        LOG(ERROR) << "Failed to create HalPropValue for prop_id: " << prop_id
                   << ", area_id: " << area_id;
        result.status = -1;
        return result;
    }

    auto getResult = mClient->getValueSync(*requestValue);
    if (!getResult.ok()) {
        LOG(ERROR) << "Failed to get value for prop_id: " << prop_id << ", area_id: " << area_id
                   << ", error: " << getResult.error();
        result.status = std::to_underlying(getResult.error().code().value());
        return result;
    }

    const auto& value = getResult.value();
    result.status = 0;
    result.timestamp = value->getTimestamp();

    const auto& int32_vals = value->getInt32Values();
    result.int32_values.reserve(int32_vals.size());
    for (int32_t val : int32_vals) {
        result.int32_values.push_back(val);
    }

    const auto& int64_vals = value->getInt64Values();
    result.int64_values.reserve(int64_vals.size());
    for (int64_t val : int64_vals) {
        result.int64_values.push_back(val);
    }

    const auto& float_vals = value->getFloatValues();
    result.float_values.reserve(float_vals.size());
    for (float val : float_vals) {
        result.float_values.push_back(val);
    }

    result.string_value = value->getStringValue();

    const auto& byte_vals = value->getByteValues();
    result.byte_values.reserve(byte_vals.size());
    for (uint8_t val : byte_vals) {
        result.byte_values.push_back(val);
    }

    return result;
}

std::unique_ptr<VhalClientWrapper> create_vhal_client_wrapper() {
    auto wrapper = std::unique_ptr<VhalClientWrapper>(new VhalClientWrapper());
    if (!wrapper->init()) {
        return nullptr;
    }
    return wrapper;
}

}  // namespace google::sdv::telemetry
