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

#pragma once

#include <gtest/gtest.h>
#include <rust/cxx.h>

#include <IVhalClient.h>

#include <memory>

namespace google::sdv::telemetry {

struct VhalPropertyValue {
    int32_t prop_id;
    int32_t area_id;
    int32_t status;
    int64_t timestamp;
    rust::Vec<int32_t> int32_values;
    rust::Vec<int64_t> int64_values;
    rust::Vec<float> float_values;
    rust::String string_value;
    rust::Vec<uint8_t> byte_values;
};

class VhalClientWrapper {
public:
    friend std::unique_ptr<VhalClientWrapper> create_vhal_client_wrapper();

    VhalPropertyValue getValueSync(int32_t prop_id, int32_t area_id);

private:
    VhalClientWrapper();
    explicit VhalClientWrapper(
            std::shared_ptr<android::frameworks::automotive::vhal::IVhalClient> client);
    ~VhalClientWrapper() = default;

    [[nodiscard]] bool init();

    friend struct std::default_delete<VhalClientWrapper>;
    friend std::unique_ptr<VhalClientWrapper> std::make_unique<VhalClientWrapper>();

    friend class VhalClientWrapperTest;
    FRIEND_TEST(VhalClientWrapperTest, TestInitSuccess);
    FRIEND_TEST(VhalClientWrapperTest, TestGetValueSyncSuccess);
    FRIEND_TEST(VhalClientWrapperTest, TestGetValueSyncCreatePropValueFails);
    FRIEND_TEST(VhalClientWrapperTest, TestGetValueSyncVhalError);

private:
    std::shared_ptr<android::frameworks::automotive::vhal::IVhalClient> mClient;
};

std::unique_ptr<VhalClientWrapper> create_vhal_client_wrapper();

}  // namespace google::sdv::telemetry
