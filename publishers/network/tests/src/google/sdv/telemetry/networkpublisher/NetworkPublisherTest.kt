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
import androidx.test.ext.junit.runners.AndroidJUnit4
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.PublisherMetadata
import com.android.sdv.telemetry.sdk.configurable_publisher_registry.PublisherName
import com.google.common.truth.Truth.assertThat
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.DefaultNetworkStatus
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.Metered
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.Roaming
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.State
import google.sdv.telemetry.networkpublisher.proto.NetworkTelemetryData.TransportType
import java.util.Optional
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.anyLong
import org.mockito.ArgumentMatchers.eq
import org.mockito.Mock
import org.mockito.Mockito.atLeastOnce
import org.mockito.Mockito.doAnswer
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.`when`
import org.mockito.junit.MockitoJUnit
import org.mockito.junit.MockitoRule
import org.mockito.quality.Strictness

@RunWith(AndroidJUnit4::class)
class NetworkPublisherTest {

    @get:Rule
    val mockitoRule: MockitoRule = MockitoJUnit.rule().strictness(Strictness.WARN)

    @Mock
    private lateinit var mockNetworkStatsManager: NetworkStatsManager

    private lateinit var metadata: PublisherMetadata
    private lateinit var publisher: NetworkPublisher

    @Before
    fun setUp() {
        metadata = PublisherMetadata(
            PublisherName("test_network_publisher"),
            ByteArray(0),
            "google.sdv.telemetry.networkpublisher.NetworkTelemetryData",
            /* supportsOnDemandFetching = */ true
        )
        publisher = NetworkPublisher(metadata, mockNetworkStatsManager)
    }

    @Test
    fun getOnDemand_withNullNetworkStatsManager_returnsEmptyStatsWithTimestamp() {
        val nullManagerPublisher = NetworkPublisher(metadata, null)
        val result = nullManagerPublisher.getOnDemand(Optional.empty())

        assertThat(result.isPresent).isTrue()
        val data = result.get()
        assertThat(data.timestamp).isGreaterThan(0L)
        assertThat(data.hasDeviceWifiSummary()).isFalse()
        assertThat(data.hasDeviceCellularSummary()).isFalse()
        assertThat(data.hasDeviceEthernetSummary()).isFalse()
        assertThat(data.hasDeviceBluetoothSummary()).isFalse()
        assertThat(data.networkStatsList).isEmpty()
    }

    @Test
    fun getOnDemand_queriesAllFourTransports_populatesDeviceSummaries() {
        val wifiBucket = createMockBucket(
            uid = 1001,
            rxBytes = 1024L,
            txBytes = 512L,
            rxPackets = 10,
            txPackets = 5,
            state = NetworkStats.Bucket.STATE_DEFAULT,
            defaultNetworkStatus = NetworkStats.Bucket.DEFAULT_NETWORK_YES,
            metered = NetworkStats.Bucket.METERED_NO,
            roaming = NetworkStats.Bucket.ROAMING_NO
        )

        val cellularBucket = createMockBucket(
            uid = 1002,
            rxBytes = 2048L,
            txBytes = 1024L,
            rxPackets = 20,
            txPackets = 10,
            state = NetworkStats.Bucket.STATE_FOREGROUND,
            defaultNetworkStatus = NetworkStats.Bucket.DEFAULT_NETWORK_NO,
            metered = NetworkStats.Bucket.METERED_YES,
            roaming = NetworkStats.Bucket.ROAMING_YES
        )

        val ethernetBucket = createMockBucket(
            uid = 1003,
            rxBytes = 4096L,
            txBytes = 2048L,
            rxPackets = 40,
            txPackets = 20,
            state = NetworkStats.Bucket.STATE_DEFAULT,
            defaultNetworkStatus = NetworkStats.Bucket.DEFAULT_NETWORK_YES,
            metered = NetworkStats.Bucket.METERED_NO,
            roaming = NetworkStats.Bucket.ROAMING_NO
        )

        val bluetoothBucket = createMockBucket(
            uid = 1004,
            rxBytes = 512L,
            txBytes = 256L,
            rxPackets = 5,
            txPackets = 2,
            state = NetworkStats.Bucket.STATE_DEFAULT,
            defaultNetworkStatus = NetworkStats.Bucket.DEFAULT_NETWORK_NO,
            metered = NetworkStats.Bucket.METERED_NO,
            roaming = NetworkStats.Bucket.ROAMING_NO
        )

        `when`(mockNetworkStatsManager.querySummaryForDevice(any(NetworkTemplate::class.java), eq(0L), anyLong()))
            .thenAnswer { invocation ->
                val template = invocation.getArgument<NetworkTemplate>(0)
                when (template.matchRule) {
                    NetworkTemplate.MATCH_WIFI -> wifiBucket
                    NetworkTemplate.MATCH_MOBILE -> cellularBucket
                    NetworkTemplate.MATCH_ETHERNET -> ethernetBucket
                    NetworkTemplate.MATCH_BLUETOOTH -> bluetoothBucket
                    else -> null
                }
            }

        val result = publisher.getOnDemand(Optional.empty())

        assertThat(result.isPresent).isTrue()
        val data = result.get()
        assertThat(data.hasDeviceWifiSummary()).isTrue()
        assertThat(data.deviceWifiSummary.transportType).isEqualTo(TransportType.TRANSPORT_WIFI)
        assertThat(data.deviceWifiSummary.rxBytes).isEqualTo(1024L)
        assertThat(data.deviceWifiSummary.txBytes).isEqualTo(512L)
        assertThat(data.deviceWifiSummary.state).isEqualTo(State.STATE_DEFAULT)
        assertThat(data.deviceWifiSummary.defaultNetworkStatus).isEqualTo(DefaultNetworkStatus.DEFAULT_NETWORK_YES)
        assertThat(data.deviceWifiSummary.metered).isEqualTo(Metered.METERED_NO)
        assertThat(data.deviceWifiSummary.roaming).isEqualTo(Roaming.ROAMING_NO)

        assertThat(data.hasDeviceCellularSummary()).isTrue()
        assertThat(data.deviceCellularSummary.transportType).isEqualTo(TransportType.TRANSPORT_CELLULAR)
        assertThat(data.deviceCellularSummary.rxBytes).isEqualTo(2048L)

        assertThat(data.hasDeviceEthernetSummary()).isTrue()
        assertThat(data.deviceEthernetSummary.transportType).isEqualTo(TransportType.TRANSPORT_ETHERNET)
        assertThat(data.deviceEthernetSummary.rxBytes).isEqualTo(4096L)

        assertThat(data.hasDeviceBluetoothSummary()).isTrue()
        assertThat(data.deviceBluetoothSummary.transportType).isEqualTo(TransportType.TRANSPORT_BLUETOOTH)
        assertThat(data.deviceBluetoothSummary.rxBytes).isEqualTo(512L)

        // Device summaries should also be added to networkStatsList
        assertThat(data.networkStatsList.map { it.transportType })
            .containsExactly(
                TransportType.TRANSPORT_WIFI,
                TransportType.TRANSPORT_CELLULAR,
                TransportType.TRANSPORT_ETHERNET,
                TransportType.TRANSPORT_BLUETOOTH
            )
    }

    @Test
    fun getOnDemand_queriesSummaryBuckets_addsBucketsAndClosesStats() {
        val mockStats = mock(NetworkStats::class.java)

        var iteratorIdx = 0
        `when`(mockStats.hasNextBucket()).thenAnswer {
            iteratorIdx < 2
        }

        doAnswer { invocation ->
            val bucketArg = invocation.getArgument<NetworkStats.Bucket>(0)
            if (iteratorIdx == 0) {
                populateBucketFields(
                    bucketArg,
                    uid = 10001,
                    tag = 1,
                    rxBytes = 500L,
                    txBytes = 250L,
                    rxPackets = 5,
                    txPackets = 2,
                    state = NetworkStats.Bucket.STATE_FOREGROUND,
                    defaultNetworkStatus = NetworkStats.Bucket.DEFAULT_NETWORK_YES,
                    metered = NetworkStats.Bucket.METERED_YES,
                    roaming = NetworkStats.Bucket.ROAMING_NO
                )
            } else {
                populateBucketFields(
                    bucketArg,
                    uid = 10002,
                    tag = 0,
                    rxBytes = 100L,
                    txBytes = 50L,
                    rxPackets = 1,
                    txPackets = 1,
                    state = NetworkStats.Bucket.STATE_ALL,
                    defaultNetworkStatus = NetworkStats.Bucket.DEFAULT_NETWORK_ALL,
                    metered = NetworkStats.Bucket.METERED_ALL,
                    roaming = NetworkStats.Bucket.ROAMING_ALL
                )
            }
            iteratorIdx++
            true
        }.`when`(mockStats).getNextBucket(any(NetworkStats.Bucket::class.java))

        `when`(mockNetworkStatsManager.querySummary(any(NetworkTemplate::class.java), eq(0L), anyLong()))
            .thenReturn(mockStats)

        val result = publisher.getOnDemand(Optional.empty())

        assertThat(result.isPresent).isTrue()
        val data = result.get()
        // There are 4 transport templates queried; each template returns the 2 buckets from mockStats
        assertThat(data.networkStatsList).isNotEmpty()

        val firstBucketProto = data.networkStatsList.first { it.uid == 10001 }
        assertThat(firstBucketProto.rxBytes).isEqualTo(500L)
        assertThat(firstBucketProto.txBytes).isEqualTo(250L)
        assertThat(firstBucketProto.state).isEqualTo(State.STATE_FOREGROUND)

        val secondBucketProto = data.networkStatsList.first { it.uid == 10002 }
        assertThat(secondBucketProto.rxBytes).isEqualTo(100L)
        assertThat(secondBucketProto.state).isEqualTo(State.STATE_ALL)

        verify(mockStats, atLeastOnce()).close()
    }

    @Test
    fun toProto_convertsAllStateEnumsCorrectly() {
        val unspecifiedBucket = createMockBucket(
            uid = 1003,
            state = -999,
            defaultNetworkStatus = -999,
            metered = -999,
            roaming = -999
        )

        `when`(mockNetworkStatsManager.querySummaryForDevice(any(NetworkTemplate::class.java), eq(0L), anyLong()))
            .thenReturn(unspecifiedBucket)

        val result = publisher.getOnDemand(Optional.empty())
        assertThat(result.isPresent).isTrue()
        val summary = result.get().deviceWifiSummary
        assertThat(summary.state).isEqualTo(State.STATE_UNSPECIFIED)
        assertThat(summary.defaultNetworkStatus).isEqualTo(DefaultNetworkStatus.DEFAULT_NETWORK_UNSPECIFIED)
        assertThat(summary.metered).isEqualTo(Metered.METERED_UNSPECIFIED)
        assertThat(summary.roaming).isEqualTo(Roaming.ROAMING_UNSPECIFIED)
    }

    @Test
    fun getOnDemand_whenQueryThrowsException_handlesGracefullyAndContinues() {
        val validBucket = createMockBucket(uid = 1005, rxBytes = 100L)

        `when`(mockNetworkStatsManager.querySummaryForDevice(any(NetworkTemplate::class.java), eq(0L), anyLong()))
            .thenAnswer { invocation ->
                val template = invocation.getArgument<NetworkTemplate>(0)
                when (template.matchRule) {
                    NetworkTemplate.MATCH_WIFI -> throw SecurityException("Permission denied for WiFi stats")
                    NetworkTemplate.MATCH_MOBILE -> validBucket
                    else -> null
                }
            }

        `when`(mockNetworkStatsManager.querySummary(any(NetworkTemplate::class.java), eq(0L), anyLong()))
            .thenThrow(IllegalStateException("Simulated querySummary error"))

        val result = publisher.getOnDemand(Optional.empty())

        assertThat(result.isPresent).isTrue()
        val data = result.get()
        assertThat(data.hasDeviceWifiSummary()).isFalse()
        assertThat(data.hasDeviceCellularSummary()).isTrue()
        assertThat(data.deviceCellularSummary.uid).isEqualTo(1005)
    }

    private fun createMockBucket(
        uid: Int = 0,
        tag: Int = 0,
        rxBytes: Long = 0L,
        txBytes: Long = 0L,
        rxPackets: Long = 0L,
        txPackets: Long = 0L,
        state: Int = NetworkStats.Bucket.STATE_ALL,
        defaultNetworkStatus: Int = NetworkStats.Bucket.DEFAULT_NETWORK_ALL,
        metered: Int = NetworkStats.Bucket.METERED_ALL,
        roaming: Int = NetworkStats.Bucket.ROAMING_ALL,
    ): NetworkStats.Bucket {
        val bucket = mock(NetworkStats.Bucket::class.java)
        `when`(bucket.uid).thenReturn(uid)
        `when`(bucket.tag).thenReturn(tag)
        `when`(bucket.rxBytes).thenReturn(rxBytes)
        `when`(bucket.txBytes).thenReturn(txBytes)
        `when`(bucket.rxPackets).thenReturn(rxPackets)
        `when`(bucket.txPackets).thenReturn(txPackets)
        `when`(bucket.state).thenReturn(state)
        `when`(bucket.defaultNetworkStatus).thenReturn(defaultNetworkStatus)
        `when`(bucket.metered).thenReturn(metered)
        `when`(bucket.roaming).thenReturn(roaming)
        return bucket
    }

    private fun populateBucketFields(
        bucket: NetworkStats.Bucket,
        uid: Int = 0,
        tag: Int = 0,
        rxBytes: Long = 0L,
        txBytes: Long = 0L,
        rxPackets: Long = 0L,
        txPackets: Long = 0L,
        state: Int = NetworkStats.Bucket.STATE_ALL,
        defaultNetworkStatus: Int = NetworkStats.Bucket.DEFAULT_NETWORK_ALL,
        metered: Int = NetworkStats.Bucket.METERED_ALL,
        roaming: Int = NetworkStats.Bucket.ROAMING_ALL,
    ) {
        val clazz = NetworkStats.Bucket::class.java
        setFieldSafe(clazz, bucket, "mUid", uid)
        setFieldSafe(clazz, bucket, "mTag", tag)
        setFieldSafe(clazz, bucket, "mRxBytes", rxBytes)
        setFieldSafe(clazz, bucket, "mTxBytes", txBytes)
        setFieldSafe(clazz, bucket, "mRxPackets", rxPackets)
        setFieldSafe(clazz, bucket, "mTxPackets", txPackets)
        setFieldSafe(clazz, bucket, "mState", state)
        setFieldSafe(clazz, bucket, "mDefaultNetworkStatus", defaultNetworkStatus)
        setFieldSafe(clazz, bucket, "mMetered", metered)
        setFieldSafe(clazz, bucket, "mRoaming", roaming)
    }

    private fun setFieldSafe(
        clazz: Class<*>,
        obj: Any,
        fieldName: String,
        value: Any
    ) {
        try {
            clazz.getDeclaredField(fieldName).apply {
                isAccessible = true
                set(obj, value)
            }
        } catch (e: Exception) {
            // Ignore if field name differs across API levels
        }
    }
}
