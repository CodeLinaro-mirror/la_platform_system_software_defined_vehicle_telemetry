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

import android.app.usage.NetworkStats
import android.app.usage.NetworkStatsManager
import android.net.NetworkTemplate
import android.util.Log
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.Publisher
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.PublisherMetadata
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.codec.IgnoreCodec
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.codec.ProtobufCodec
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.DefaultNetworkStatus
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.Metered
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.NetworkStatsBucket
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.NetworkPublisherReport
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.Roaming
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.State
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.TransportType
import java.util.Optional

class NetworkPublisher(
    metadata: PublisherMetadata,
    private val networkStatsManager: NetworkStatsManager? = null,
) : Publisher<NetworkPublisherReport, Void>(
        ProtobufCodec(NetworkPublisherReport.parser()),
        IgnoreCodec(),
        metadata
    ) {

    override fun getOnDemand(config: Optional<Void>): Optional<NetworkPublisherReport> {
        val endTime = System.currentTimeMillis()
        val startTime = 0L
        Log.i(TAG, "getOnDemand invoked: querying NetworkStatsManager at $endTime")

        val networkPublisherReportBuilder =
            NetworkPublisherReport.newBuilder()
                .setTimestamp(endTime)

        if (networkStatsManager == null) {
            Log.w(TAG, "NetworkStatsManager is null, returning empty network stats")
            return Optional.of(networkPublisherReportBuilder.build())
        }

        val templates =
            listOf(
                NetworkTemplate.Builder(NetworkTemplate.MATCH_WIFI).build() to TransportType.TRANSPORT_WIFI,
                NetworkTemplate.Builder(NetworkTemplate.MATCH_MOBILE).build() to TransportType.TRANSPORT_CELLULAR,
                NetworkTemplate.Builder(NetworkTemplate.MATCH_ETHERNET).build() to TransportType.TRANSPORT_ETHERNET,
                NetworkTemplate.Builder(NetworkTemplate.MATCH_BLUETOOTH).build() to TransportType.TRANSPORT_BLUETOOTH,
            )

        for ((template, transportType) in templates) {
            try {
                val deviceBucket =
                    networkStatsManager.querySummaryForDevice(
                        template,
                        startTime,
                        endTime
                    )
                val protoBucket = deviceBucket.toProto(transportType)
                when (transportType) {
                    TransportType.TRANSPORT_WIFI ->
                        networkPublisherReportBuilder.setDeviceWifiSummary(protoBucket)
                    TransportType.TRANSPORT_CELLULAR ->
                        networkPublisherReportBuilder.setDeviceCellularSummary(protoBucket)
                    TransportType.TRANSPORT_ETHERNET ->
                        networkPublisherReportBuilder.setDeviceEthernetSummary(protoBucket)
                    TransportType.TRANSPORT_BLUETOOTH ->
                        networkPublisherReportBuilder.setDeviceBluetoothSummary(protoBucket)
                    else -> {}
                }
                networkPublisherReportBuilder.addNetworkStats(protoBucket)
            } catch (e: Exception) {
                Log.w(TAG, "Failed to query device summary for $transportType: ${e.message}")
            }

            try {
                val stats =
                    networkStatsManager.querySummary(
                        template,
                        startTime,
                        endTime
                    )
                stats?.use {
                    val bucket = NetworkStats.Bucket()
                    while (it.hasNextBucket()) {
                        if (it.getNextBucket(bucket)) {
                            networkPublisherReportBuilder.addNetworkStats(bucket.toProto(transportType))
                        }
                    }
                }
            } catch (e: Exception) {
                Log.w(TAG, "Failed to query summary for $transportType: ${e.message}")
            }
        }

        return Optional.of(networkPublisherReportBuilder.build())
    }

    private fun NetworkStats.Bucket.toProto(transportType: TransportType): NetworkStatsBucket {
        return NetworkStatsBucket.newBuilder()
            .setUid(uid)
            .setTag(tag)
            .setState(state.toProtoState())
            .setDefaultNetworkStatus(defaultNetworkStatus.toProtoDefaultNetworkStatus())
            .setMetered(metered.toProtoMetered())
            .setRoaming(roaming.toProtoRoaming())
            .setRxBytes(rxBytes)
            .setTxBytes(txBytes)
            .setRxPackets(rxPackets)
            .setTxPackets(txPackets)
            .setTransportType(transportType)
            .build()
    }

    private fun Int.toProtoState(): State = when (this) {
        NetworkStats.Bucket.STATE_ALL -> State.STATE_ALL
        NetworkStats.Bucket.STATE_DEFAULT -> State.STATE_DEFAULT
        NetworkStats.Bucket.STATE_FOREGROUND -> State.STATE_FOREGROUND
        else -> State.STATE_UNSPECIFIED
    }

    private fun Int.toProtoDefaultNetworkStatus(): DefaultNetworkStatus = when (this) {
        NetworkStats.Bucket.DEFAULT_NETWORK_ALL -> DefaultNetworkStatus.DEFAULT_NETWORK_ALL
        NetworkStats.Bucket.DEFAULT_NETWORK_NO -> DefaultNetworkStatus.DEFAULT_NETWORK_NO
        NetworkStats.Bucket.DEFAULT_NETWORK_YES -> DefaultNetworkStatus.DEFAULT_NETWORK_YES
        else -> DefaultNetworkStatus.DEFAULT_NETWORK_UNSPECIFIED
    }

    private fun Int.toProtoMetered(): Metered = when (this) {
        NetworkStats.Bucket.METERED_ALL -> Metered.METERED_ALL
        NetworkStats.Bucket.METERED_NO -> Metered.METERED_NO
        NetworkStats.Bucket.METERED_YES -> Metered.METERED_YES
        else -> Metered.METERED_UNSPECIFIED
    }

    private fun Int.toProtoRoaming(): Roaming = when (this) {
        NetworkStats.Bucket.ROAMING_ALL -> Roaming.ROAMING_ALL
        NetworkStats.Bucket.ROAMING_NO -> Roaming.ROAMING_NO
        NetworkStats.Bucket.ROAMING_YES -> Roaming.ROAMING_YES
        else -> Roaming.ROAMING_UNSPECIFIED
    }

    companion object {
        private const val TAG = "NetworkPublisher"
    }
}
