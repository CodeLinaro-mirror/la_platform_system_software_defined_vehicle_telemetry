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

//! Service binary for StatsPublisher telemetry publisher in Rust.

mod publisher;
mod subscription;

use log::error;
use log::info;
use sdv_telemetry_sdk_configurable_publisher_registry::Registry;
use sdv_telemetry_utils::logging::validated_log_tag;

use crate::publisher::StatsPublisher;

const LOG_TAG: &str = validated_log_tag("TelemetryStatsMgrPub");

async fn run() -> anyhow::Result<()> {
    binder::ProcessState::start_thread_pool();

    info!("Connecting to 'stats' binder service...");
    let statsd = binder::wait_for_interface("stats")
        .expect("Failed to connect to 'stats' (StatsD) service. Make sure it's running.");

    let publisher = StatsPublisher::new(statsd);

    info!("Connecting to Registry");
    let mut registry = Registry::new()?;

    info!("Registering StatsPublisher publisher");
    let _registration = registry.register(publisher)?;

    info!("StatsPublisher publisher is registered. Waiting for subscription requests.");
    tokio::task::block_in_place(binder::ProcessState::join_thread_pool);

    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    sdv_log::init_logger(LOG_TAG)?;
    sdv_tracing::init_tracing();

    run().await.inspect_err(|error| {
        error!("StatsPublisher failed with error: {error:?}");
    })
}
