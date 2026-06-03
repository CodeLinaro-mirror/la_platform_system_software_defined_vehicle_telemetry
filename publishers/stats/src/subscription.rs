// Copyright (C) 2026 The Android Open Source Project
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use async_stream::stream;
use binder::Strong;
use futures::StreamExt;
use futures::stream;
use futures::stream::BoxStream;
use log::debug;
use log::error;
use log::info;
use protobuf::Message;
use protobuf::well_known_types::any::Any;
use statsd_aidl::aidl::android::os::IStatsd::IStatsd;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::Duration;
use tokio_stream::wrappers::ReceiverStream;

use sdv_telemetry_stats_publisher_proto::stats_log::ConfigMetricsReportList;
use sdv_telemetry_stats_publisher_proto::statsd_config::StatsdConfig;

const POLL_INTERVAL: Duration = Duration::from_mins(3);

struct StatsdSubscriptionGuard {
    config_id: i64,
    calling_uid: i32,
    statsd: Strong<dyn IStatsd>,
}

impl Drop for StatsdSubscriptionGuard {
    fn drop(&mut self) {
        info!("StatsdSubscriptionGuard dropped, removing configuration ID: {}", self.config_id);
        if let Err(err) = self.statsd.removeConfiguration(self.config_id, self.calling_uid) {
            error!("Failed to remove StatsD configuration {}: {:?}", self.config_id, err);
        } else {
            info!("Successfully removed StatsD configuration {} from statsd", self.config_id);
        }
    }
}

pub fn subscribe(
    config: Option<Any>,
    statsd: Strong<dyn IStatsd>,
) -> BoxStream<'static, ConfigMetricsReportList> {
    let Some(any_config) = config else {
        error!("Subscription configuration is missing");
        return stream::empty().boxed();
    };

    let statsd_config = match any_config.unpack::<StatsdConfig>() {
        Ok(Some(cfg)) => cfg,
        Ok(None) => {
            error!("Any wrapper does not contain StatsdConfig");
            return stream::empty().boxed();
        }
        Err(err) => {
            error!("Failed to unpack StatsdConfig from Any: {:?}", err);
            return stream::empty().boxed();
        }
    };

    let Some(config_id) = statsd_config.id else {
        error!("StatsdConfig missing required field 'id'");
        return stream::empty().boxed();
    };
    // Safety: calling getuid is a safe standard C library function without side effects.
    let calling_uid = unsafe { libc::getuid() as i32 };

    let statsd_config_bytes = match statsd_config.write_to_bytes() {
        Ok(bytes) => bytes,
        Err(err) => {
            error!("Failed to serialize StatsdConfig to bytes: {:?}", err);
            return stream::empty().boxed();
        }
    };

    info!(
        "Registering StatsD config with id={}, calling_uid={}, poll_interval={}s",
        config_id,
        calling_uid,
        POLL_INTERVAL.as_secs()
    );
    if let Err(err) = statsd.addConfiguration(config_id, &statsd_config_bytes, calling_uid) {
        error!("Failed to call IStatsd::addConfiguration: {:?}", err);
        return stream::empty().boxed();
    }

    let (tx, rx) = mpsc::channel::<ConfigMetricsReportList>(100);

    tokio::spawn(polling_loop(config_id, calling_uid, POLL_INTERVAL, Strong::clone(&statsd), tx));

    let guard = Arc::new(StatsdSubscriptionGuard { config_id, calling_uid, statsd });

    let rx = ReceiverStream::new(rx);
    stream! {
        for await value in rx {
            yield value;
        }
        drop(guard);
    }
    .boxed()
}

async fn polling_loop(
    config_id: i64,
    calling_uid: i32,
    interval: Duration,
    statsd: Strong<dyn IStatsd>,
    tx: mpsc::Sender<ConfigMetricsReportList>,
) {
    info!("Polling loop started for config_id={}", config_id);

    loop {
        tokio::time::sleep(interval).await;

        debug!("Fetching report for config_id={}", config_id);
        match statsd.getData(config_id, calling_uid) {
            Ok(report_data) => {
                if report_data.is_empty() {
                    debug!("No data reports available for config_id={}", config_id);
                    continue;
                }
                debug!("Retrieved {} bytes from statsd", report_data.len());
                match ConfigMetricsReportList::parse_from_bytes(&report_data) {
                    Ok(converted_report) => {
                        if let Err(err) = tx.send(converted_report).await {
                            info!(
                                "Subscription receiver dropped, exiting polling loop for config_id={}: {:?}",
                                config_id, err
                            );
                            break;
                        }
                    }
                    Err(err) => {
                        error!(
                            "Failed to parse StatsD reports for config_id={}: {:?}",
                            config_id, err
                        );
                    }
                }
            }
            Err(err) => {
                error!("Error polling data from statsd: {:?}", err);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use googletest::prelude::*;
    use protobuf::Message;
    use sdv_telemetry_stats_publisher_proto::stats_log::ConfigMetricsReport;
    use sdv_telemetry_stats_publisher_proto::stats_log::ConfigMetricsReportList;
    use sdv_telemetry_stats_publisher_proto::stats_log::StatsLogReport;

    #[test]
    fn test_parse_reports_proto() {
        let report_list = ConfigMetricsReportList {
            reports: vec![ConfigMetricsReport {
                metrics: vec![StatsLogReport { metric_id: Some(99), ..Default::default() }],
                ..Default::default()
            }],
            ..Default::default()
        };

        let serialized_bytes = report_list.write_to_bytes().unwrap();
        let converted = ConfigMetricsReportList::parse_from_bytes(&serialized_bytes).unwrap();

        assert_that!(converted.reports, len(eq(1)));
        assert_that!(converted.reports[0].metrics, len(eq(1)));
        assert_that!(converted.reports[0].metrics[0].metric_id, eq(Some(99)));
    }
}
