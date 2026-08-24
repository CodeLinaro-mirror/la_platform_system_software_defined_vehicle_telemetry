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

import android.app.Service
import android.app.usage.NetworkStatsManager
import android.content.Intent
import android.os.IBinder
import android.os.RemoteException
import android.util.Log
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.PublisherMetadata
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.PublisherName
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.Registration
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.Registry

class NetworkPublisherService : Service() {

    private var publisher: NetworkPublisher? = null
    private var registration: Registration? = null

    override fun onCreate() {
        super.onCreate()
        Log.i(TAG, "Starting NetworkPublisherService")

        val networkStatsManager = getSystemService(NetworkStatsManager::class.java)
        publisher = NetworkPublisher(metadata, networkStatsManager)

        try {
            val registry = Registry()
            registration = registry.register(publisher)
            Log.i(TAG, "Successfully connected and registered with Publisher Registry")
        } catch (e: RemoteException) {
            Log.e(TAG, "Failed to register network publisher", e)
        }
    }

    override fun onBind(intent: Intent?): IBinder? {
        Log.d(TAG, "onBind: $intent")
        return null
    }

    override fun onDestroy() {
        super.onDestroy()
        if (registration != null) {
            try {
                registration?.close()
                Log.i(TAG, "Successfully unregistered publisher: ${PUBLISHER_NAME.value()}")
            } catch (e: RemoteException) {
                Log.e(TAG, "Failed to unregister publisher: ${PUBLISHER_NAME.value()}", e)
            } finally {
                registration = null
            }
        }
        publisher = null
    }

    companion object {
        private const val TAG = "NetworkPublisherService"
        private val PUBLISHER_NAME = PublisherName("network_publisher")

        private val metadata =
            PublisherMetadata(
                PUBLISHER_NAME,
                NetworkTelemetryDataSchema.getFileDescriptorSet(),
                NetworkTelemetryDataSchema.getMessageFullName(),
                /* supportsOnDemandFetching= */ true
            )
    }
}
