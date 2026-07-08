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

use binder::Strong;
use futures::stream::BoxStream;
use protobuf::Message;
use protobuf::MessageFull;
use protobuf::descriptor::FileDescriptorProto;
use protobuf::descriptor::FileDescriptorSet;
use protobuf::well_known_types::any::Any;
use sdv_telemetry_sdk_configurable_publisher_registry::Publisher;
use sdv_telemetry_sdk_configurable_publisher_registry::PublisherMetadata;
use sdv_telemetry_sdk_configurable_publisher_registry::PublisherName;
use sdv_telemetry_sdk_configurable_publisher_registry::codec::ProtobufCodec;
use sdv_telemetry_stats_publisher_proto::stats_log::ConfigMetricsReportList;
use statsd_aidl::aidl::android::os::IStatsd::IStatsd;
use std::collections::HashSet;
use std::sync::LazyLock;

use crate::subscription;

static METADATA: LazyLock<PublisherMetadata> = LazyLock::new(|| {
    let mut metadata = PublisherMetadata::new("StatsPublisher".parse::<PublisherName>().unwrap());

    let message_descriptor = ConfigMetricsReportList::descriptor();
    let mut visited = HashSet::new();
    let mut files = Vec::new();
    gather_dependencies(message_descriptor.file_descriptor(), &mut visited, &mut files);

    let file_descriptor_set = FileDescriptorSet { file: files, ..Default::default() };

    metadata.file_descriptor_set = file_descriptor_set.write_to_bytes().unwrap();
    metadata.message_full_name = format!(".{}", message_descriptor.full_name());
    metadata.supports_on_demand_fetching = false;
    metadata
});

pub(crate) struct StatsPublisher {
    statsd: Strong<dyn IStatsd>,
}

impl StatsPublisher {
    pub(crate) fn new(statsd: Strong<dyn IStatsd>) -> Self {
        Self { statsd }
    }
}

impl Publisher for StatsPublisher {
    type MessageCodec = ProtobufCodec<ConfigMetricsReportList>;
    type ConfigCodec = ProtobufCodec<Any>;

    fn get_metadata(&mut self) -> PublisherMetadata {
        METADATA.clone()
    }

    fn subscribe(&mut self, config: Option<Any>) -> BoxStream<'static, ConfigMetricsReportList> {
        subscription::subscribe(config, Strong::clone(&self.statsd))
    }
}

fn gather_dependencies(
    fd: &protobuf::reflect::FileDescriptor,
    visited: &mut HashSet<String>,
    files: &mut Vec<FileDescriptorProto>,
) {
    let name = fd.proto().name().to_string();
    if visited.insert(name) {
        for dep in fd.deps() {
            gather_dependencies(dep, visited, files);
        }
        files.push(fd.proto().to_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use protobuf::Message;
    use protobuf::descriptor::FileDescriptorSet;
    use sdv_telemetry_utils::descriptor_utils::FileDescriptorsAndWkts;

    #[test]
    fn test_metadata_file_descriptor_set() {
        let metadata = METADATA.clone();
        let fds = FileDescriptorSet::parse_from_bytes(&metadata.file_descriptor_set).unwrap();
        let _parsed =
            FileDescriptorsAndWkts::try_from(fds.file).expect("Failed to parse file descriptors");
    }
}
