/*
 * Copyright (C) 2026 The Android Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package google.sdv.telemetry.networkpublisher

import android.util.Log
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.Publisher
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.PublisherMetadata
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.codec.IgnoreCodec
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.codec.ProtobufCodec
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryPublisher.NetworkTelemetryData
import java.util.Optional

class NetworkPublisher(metadata: PublisherMetadata) :
    Publisher<NetworkTelemetryData, Void>(
        ProtobufCodec(NetworkTelemetryData.parser()),
        IgnoreCodec(),
        metadata
    ) {

    override fun getOnDemand(config: Optional<Void>): Optional<NetworkTelemetryData> {
        Log.i(TAG, "getOnDemand invoked, returning sample network telemetry proto")
        val data =
            NetworkTelemetryData.newBuilder()
                .setTimestamp(System.currentTimeMillis())
                .setMessage(SAMPLE_MESSAGE)
                .build()
        return Optional.of(data)
    }

    companion object {
        private const val TAG = "NetworkPublisher"
        private const val SAMPLE_MESSAGE = "Sample network telemetry message"
    }
}
