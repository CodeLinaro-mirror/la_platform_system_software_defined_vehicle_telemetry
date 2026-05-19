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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <AidlHalPropValue.h>

namespace google::sdv::telemetry {

template <typename T>
std::vector<T> to_std_vector(const rust::Vec<T>& rust_vec) {
    return std::vector<T>(rust_vec.begin(), rust_vec.end());
}

using namespace android::frameworks::automotive::vhal;
using ::testing::_;
using ::testing::Return;

class MockVhalClient : public IVhalClient {
public:
    MOCK_METHOD(bool, isAidlVhal, (), (override));
    MOCK_METHOD(std::unique_ptr<IHalPropValue>, createHalPropValue, (int32_t propId), (override));
    MOCK_METHOD(std::unique_ptr<IHalPropValue>, createHalPropValue,
                (int32_t propId, int32_t areaId), (override));
    MOCK_METHOD(void, getValue,
                (const IHalPropValue& requestValue, std::shared_ptr<GetValueCallbackFunc> callback),
                (override));
    MOCK_METHOD(VhalClientResult<std::unique_ptr<IHalPropValue>>, getValueSync,
                (const IHalPropValue& requestValue), (override));
    MOCK_METHOD(void, setValue,
                (const IHalPropValue& requestValue, std::shared_ptr<SetValueCallbackFunc> callback),
                (override));
    MOCK_METHOD(VhalClientResult<void>, setValueSync, (const IHalPropValue& requestValue),
                (override));
    MOCK_METHOD(VhalClientResult<void>, addOnBinderDiedCallback,
                (std::shared_ptr<OnBinderDiedCallbackFunc> callback), (override));
    MOCK_METHOD(VhalClientResult<void>, removeOnBinderDiedCallback,
                (std::shared_ptr<OnBinderDiedCallbackFunc> callback), (override));
    MOCK_METHOD(VhalClientResult<std::vector<std::unique_ptr<IHalPropConfig>>>, getAllPropConfigs,
                (), (override));
    MOCK_METHOD(VhalClientResult<std::vector<std::unique_ptr<IHalPropConfig>>>, getPropConfigs,
                (std::vector<int32_t> propIds), (override));
    MOCK_METHOD(std::unique_ptr<ISubscriptionClient>, getSubscriptionClient,
                (std::shared_ptr<ISubscriptionCallback> callback), (override));
};

class VhalClientWrapperTest : public ::testing::Test {
protected:
    void SetUp() override {
        mMockClient = std::make_shared<MockVhalClient>();
        mWrapper = std::unique_ptr<VhalClientWrapper>(new VhalClientWrapper(mMockClient));

        ON_CALL(*mMockClient, createHalPropValue(_, _))
                .WillByDefault([](int32_t propId, int32_t areaId) {
                    return std::make_unique<AidlHalPropValue>(propId, areaId);
                });
    }

    std::shared_ptr<MockVhalClient> mMockClient;
    std::unique_ptr<VhalClientWrapper> mWrapper;
};

TEST_F(VhalClientWrapperTest, TestInitSuccess) {
    ASSERT_TRUE(mWrapper->init());
}

TEST_F(VhalClientWrapperTest, TestGetValueSyncSuccess) {
    constexpr int32_t TEST_PROP_ID = 0x10234567;
    constexpr int32_t TEST_AREA_ID = 1;

    ASSERT_TRUE(mWrapper->init());

    EXPECT_CALL(*mMockClient, getValueSync(_))
            .WillOnce([&](const IHalPropValue& requestValue)
                              -> VhalClientResult<std::unique_ptr<IHalPropValue>> {
                EXPECT_EQ(requestValue.getPropId(), TEST_PROP_ID);
                EXPECT_EQ(requestValue.getAreaId(), TEST_AREA_ID);

                auto retVal = std::make_unique<AidlHalPropValue>(TEST_PROP_ID, TEST_AREA_ID);
                retVal->setInt32Values({42});
                retVal->setInt64Values({100LL});
                retVal->setFloatValues({3.14f});
                retVal->setStringValue("test_str");
                retVal->setByteValues({0x01, 0x02});
                return retVal;
            });

    VhalPropertyValue result = mWrapper->getValueSync(TEST_PROP_ID, TEST_AREA_ID);

    EXPECT_EQ(result.prop_id, TEST_PROP_ID);
    EXPECT_EQ(result.area_id, TEST_AREA_ID);
    EXPECT_EQ(result.status, 0);
    EXPECT_EQ(to_std_vector(result.int32_values), std::vector<int32_t>({42}));
    EXPECT_EQ(to_std_vector(result.int64_values), std::vector<int64_t>({100LL}));
    EXPECT_EQ(to_std_vector(result.float_values), std::vector<float>({3.14f}));
    EXPECT_EQ(result.string_value, "test_str");
    EXPECT_EQ(to_std_vector(result.byte_values), std::vector<uint8_t>({0x01, 0x02}));
}

TEST_F(VhalClientWrapperTest, TestGetValueSyncCreatePropValueFails) {
    constexpr int32_t TEST_PROP_ID = 0x10234567;
    constexpr int32_t TEST_AREA_ID = 1;

    ASSERT_TRUE(mWrapper->init());

    EXPECT_CALL(*mMockClient, createHalPropValue(TEST_PROP_ID, TEST_AREA_ID))
            .WillOnce(Return(nullptr));

    VhalPropertyValue result = mWrapper->getValueSync(TEST_PROP_ID, TEST_AREA_ID);

    EXPECT_EQ(result.prop_id, TEST_PROP_ID);
    EXPECT_EQ(result.area_id, TEST_AREA_ID);
    EXPECT_EQ(result.status, -1);
}

TEST_F(VhalClientWrapperTest, TestGetValueSyncVhalError) {
    constexpr int32_t TEST_PROP_ID = 0x10234567;
    constexpr int32_t TEST_AREA_ID = 1;

    ASSERT_TRUE(mWrapper->init());

    EXPECT_CALL(*mMockClient, getValueSync(_))
            .WillOnce([](const IHalPropValue&) -> VhalClientResult<std::unique_ptr<IHalPropValue>> {
                return ClientStatusError(ErrorCode::TIMEOUT) << "VHAL timeout";
            });

    VhalPropertyValue result = mWrapper->getValueSync(TEST_PROP_ID, TEST_AREA_ID);

    EXPECT_EQ(result.prop_id, TEST_PROP_ID);
    EXPECT_EQ(result.area_id, TEST_AREA_ID);
    EXPECT_EQ(result.status, std::to_underlying(ErrorCode::TIMEOUT));
}

}  // namespace google::sdv::telemetry
