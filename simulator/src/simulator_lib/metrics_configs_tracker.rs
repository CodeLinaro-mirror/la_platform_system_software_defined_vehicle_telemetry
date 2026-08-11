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

use protobuf::{MessageDyn, text_format::print_to_string_pretty};
use sdv_telemetry_proto_rust::metrics_configuration::source::Source_type as SourceTypeProto;
use sdv_telemetry_proto_rust::metrics_configuration::{MetricsConfig, MetricsReport};
use sdv_telemetry_rust_wrapper::TelemetryServiceHolder;
use sdv_telemetry_utils::proto_reader;
use std::ffi::OsStr;
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    path::PathBuf,
};

use crate::{
    SimulatorError, io,
    io::{create_report_log, write_report_to_file},
    metrics_config_info::{MetricsConfigInfo, MetricsConfigStatus, ReportConfigStatus},
    output_strings::report_log_entry,
    protobuf_parsing::{decode_report, parse_descriptor_protos},
};

pub struct MetricsConfigsTracker {
    metrics_configs: HashMap<String, MetricsConfigInfo>,
    write_report_files: bool,
    output_directory: PathBuf,
}

impl MetricsConfigsTracker {
    pub fn new(write_report_files_to_disk: bool, output_directory: PathBuf) -> Self {
        MetricsConfigsTracker {
            metrics_configs: HashMap::new(),
            write_report_files: write_report_files_to_disk,
            output_directory,
        }
    }

    /// Reads a metrics config from the provided file path, deserializes the
    /// content into a MetricsConfig object. Returns an error if the tracker
    /// already contains a metrics config with the same UUID.
    pub fn parse_metrics_config(&mut self, file_path: &Path) -> Result<(), SimulatorError> {
        let file_name = file_path
            .file_name()
            .ok_or(SimulatorError::InvalidFilePath { file_path: file_path.to_owned() })?;

        let serialized_config =
            proto_reader::read_as_bytes::<MetricsConfig>(file_path).map_err(|err| {
                SimulatorError::FailedToParseFile {
                    file_name: file_name.to_owned(),
                    error_message: err.to_string(),
                }
            })?;
        let config: MetricsConfig = protobuf::Message::parse_from_bytes(&serialized_config)
            .map_err(|error| SimulatorError::FailedToParseFile {
                file_name: file_name.to_owned(),
                error_message: error.to_string(),
            })?;

        if let Some(entry) = self.metrics_configs.get(&config.uuid) {
            let duplicate_file_name = entry.file_name.clone();
            return Err(SimulatorError::DuplicateMetricsConfigUuid {
                file_name: file_name.to_owned(),
                duplicate_file_name,
            });
        };

        let file_descriptors = parse_descriptor_protos(&config, file_name)?;

        let mut config_info =
            MetricsConfigInfo::new(file_name, serialized_config, file_descriptors);

        for report_config in &config.metrics_report_configs {
            let report_log_path = self.output_directory.join(sanitize_file_name(
                &format!("{}_all_reports_for_{}", config.uuid, report_config.name.to_lowercase()),
                "txt",
            ));
            create_report_log(&report_log_path, file_name, &config.uuid, &report_config.name)?;
            config_info.report_configs.insert(
                report_config.name.clone(),
                ReportConfigStatus::new(
                    report_config.message_builder.message_type.clone(),
                    &report_log_path,
                    self.write_report_files,
                )?,
            );
        }

        for publisher in &config.sources {
            if let Some(SourceTypeProto::DataSource(service_publisher_proto)) =
                &publisher.source_type
            {
                config_info
                    .service_publisher_names
                    .insert(service_publisher_proto.source_identifier.clone());
            }
        }

        self.metrics_configs.insert(config.uuid, config_info);
        Ok(())
    }

    pub fn get_metrics_config_uuids(&self) -> HashSet<String> {
        self.metrics_configs.keys().cloned().collect()
    }

    pub async fn add_metrics_config(
        &mut self,
        telemetry_service: &TelemetryServiceHolder,
        uuid: &str,
    ) -> Result<(), SimulatorError> {
        let config_info = self.get_metrics_config_info(uuid)?;

        let returned_uuid = telemetry_service
            .add_metrics_config(&config_info.serialized_config)
            .await
            .map_err(|error| SimulatorError::TelemetryServiceError {
                file_name: Some(config_info.file_name.clone()),
                error,
            })?;

        if uuid != returned_uuid {
            return Err(SimulatorError::Error {
                error_message: format!(
                    "Telemetry service returned different UUID from serialized metrics config than\
                    expected. Expected: \"{uuid}\", Received: \"{returned_uuid}\""
                ),
            });
        }

        config_info.status = MetricsConfigStatus::Added;
        Ok(())
    }

    pub async fn activate_metrics_config(
        &mut self,
        telemetry_service: &TelemetryServiceHolder,
        uuid: &str,
    ) -> Result<(), SimulatorError> {
        let config_info = self.get_metrics_config_info(uuid)?;

        telemetry_service.activate_metrics_config(uuid).await.map_err(|error| {
            SimulatorError::TelemetryServiceError {
                file_name: Some(config_info.file_name.clone()),
                error,
            }
        })?;

        config_info.status = MetricsConfigStatus::Activated;
        Ok(())
    }

    pub async fn deactivate_metrics_config(
        &mut self,
        telemetry_service: &TelemetryServiceHolder,
        uuid: &str,
    ) -> Result<(), SimulatorError> {
        let config_info = self.get_metrics_config_info(uuid)?;

        telemetry_service.deactivate_metrics_config(uuid).await.map_err(|error| {
            SimulatorError::TelemetryServiceError {
                file_name: Some(config_info.file_name.clone()),
                error,
            }
        })?;

        config_info.status = MetricsConfigStatus::Deactivated;
        Ok(())
    }

    pub async fn remove_metrics_config(
        &mut self,
        telemetry_service: &TelemetryServiceHolder,
        uuid: &str,
    ) -> Result<(), SimulatorError> {
        let config_info = self.get_metrics_config_info(uuid)?;

        telemetry_service.remove_metrics_config(uuid).await.map_err(|error| {
            SimulatorError::TelemetryServiceError {
                file_name: Some(config_info.file_name.clone()),
                error,
            }
        })?;

        config_info.status = MetricsConfigStatus::Removed;
        Ok(())
    }

    pub async fn remove_all_metrics_configs(
        &mut self,
        telemetry_service: &TelemetryServiceHolder,
    ) -> Result<(), SimulatorError> {
        telemetry_service
            .remove_all_metrics_configs()
            .await
            .map_err(|error| SimulatorError::TelemetryServiceError { file_name: None, error })?;

        for config_info in self.metrics_configs.values_mut() {
            config_info.status = MetricsConfigStatus::Removed;
        }
        Ok(())
    }

    /// Gets the matching MetricsConfigInfo object for the specified metrics
    /// config uuid, returns an error if the UUID is not found.
    pub fn get_metrics_config_info(
        &mut self,
        uuid: &str,
    ) -> Result<&mut MetricsConfigInfo, SimulatorError> {
        self.metrics_configs
            .get_mut(uuid)
            .ok_or_else(|| SimulatorError::MetricsConfigNotFound { config_uuid: uuid.to_owned() })
    }

    /// Appends the report number, timestamp and content to the report log
    /// in a human readable format. If set in application args, also writes
    /// binary report to a file.
    pub fn process_new_report(&mut self, report: MetricsReport) -> Result<(), SimulatorError> {
        let reports_directory = self.output_directory.join(io::REPORTS_DIR_NAME);

        let metrics_config =
            self.get_metrics_config_info(&report.metrics_config_uuid).map_err(|err| {
                SimulatorError::OrphanReport {
                    config_uuid: report.metrics_config_uuid.clone(),
                    report_uuid: report.report_uuid.clone(),
                    report_name: report.report_config_name.clone(),
                    message: err.to_string(),
                }
            })?;
        let (report_config, message_descriptor) = metrics_config.get_report_config_info(&report)?;

        if let Some(report_file_names) = &mut report_config.report_file_names {
            let output_file_name = sanitize_file_name(
                &format!(
                    "{}_{}_{}_{}",
                    report.metrics_config_uuid,
                    report.report_config_name,
                    report.report_number,
                    report.report_uuid,
                ),
                "pb",
            );
            let output_file_path = reports_directory.join(&output_file_name);
            write_report_to_file(&output_file_path, &report)?;
            report_file_names.push(output_file_name);
        }

        let report_content = decode_report(&report, &message_descriptor)?;
        let readable_report = create_readable_report(&report, report_content.clone_box())?;
        report_config.append_report_log(readable_report)?;
        report_config.num_reports += 1;
        Ok(())
    }
}

/// Formats the report data into a human-readable string with a UTC
/// timestamp and a call out if the report is incomplete.
fn create_readable_report(
    report: &MetricsReport,
    report_content: Box<dyn MessageDyn>,
) -> Result<String, SimulatorError> {
    let reason = report.report_reason.enum_value_or_default();
    let report_content = print_to_string_pretty(report_content.as_ref());
    let Some(date_time) = chrono::DateTime::from_timestamp(
        report.report_timestamp.seconds,
        report.report_timestamp.nanos.unsigned_abs(),
    ) else {
        return Err(SimulatorError::Error {
            error_message: "Failed to convert report timestamp.".to_owned(),
        });
    };

    Ok(report_log_entry(report.report_number, &date_time, reason, &report_content))
}

fn sanitize_file_name(stem: &str, extension: &str) -> String {
    let mut name = format!("{stem}.{extension}");

    name = name.replace(
        [
            // A NUL byte seems bad.
            '\0',
            // The following are forbidden characters on Windows. Let's be nice and replace them
            // even though it is not technically needed on Android.
            '/', '\\', ':', '*', '?', '"', '<', '>', '|',
        ],
        "_",
    );

    // Only replace dots if the entire filename is just `.` or `..` - we want to allow filenames
    // such as `foo.bar` or `foo..bar....baz`.
    if name == "." || name == ".." {
        name = name.replace('.', "_");
    }

    // These are just to be extra safe - the code above can never produce names that would fail
    // these assertions, but these are here in case the code above gets incorrectly refactored in
    // the future.
    assert!(!name.is_empty());
    assert_eq!(Path::new(&name).file_name(), Some(OsStr::new(&name)));

    name
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::assert_that;
    use googletest::expect_that;
    use googletest::matchers::container_eq;
    use googletest::matchers::eq;
    use sdv_telemetry_test_utils::parameterized_test;
    use tempfile::tempdir;

    #[googletest::test]
    #[test]
    fn test_sanitize_file_name() {
        // --- 1. Standard valid inputs ---
        expect_that!(sanitize_file_name("valid-uuid-1234", "txt"), eq("valid-uuid-1234.txt"));
        expect_that!(sanitize_file_name("report_config_1", "csv"), eq("report_config_1.csv"));
        expect_that!(sanitize_file_name("åøß", "pdf"), eq("åøß.pdf"));

        // If a user passes an extension that already has a dot, they get two dots.
        // This is safe and explicitly allowed by your logic.
        expect_that!(sanitize_file_name("foo", ".bar"), eq("foo..bar"));

        // --- 2. Forbidden character replacements ---
        // Includes Windows forbidden characters + NUL byte
        expect_that!(sanitize_file_name("foo\0bar", "txt"), eq("foo_bar.txt"));
        expect_that!(sanitize_file_name("dir/file", "txt"), eq("dir_file.txt"));
        expect_that!(sanitize_file_name("foo\\bar", "txt"), eq("foo_bar.txt"));
        expect_that!(sanitize_file_name("a:b*c?d\"e<f>g|h", "txt"), eq("a_b_c_d_e_f_g_h.txt"));

        // Forbidden characters in the extension
        expect_that!(sanitize_file_name("file", "t/x/t"), eq("file.t_x_t"));

        // --- 3. Path traversal attempts ---
        // Slashes get replaced by '_', neutralizing the traversal
        expect_that!(sanitize_file_name("../path_traversal", "ext"), eq(".._path_traversal.ext"));
        expect_that!(sanitize_file_name("path_traversal", "../ext"), eq("path_traversal..._ext"));
        expect_that!(sanitize_file_name("foo/../bar", "txt"), eq("foo_.._bar.txt"));

        // Starting with ".." is fine as long as there are no slashes
        expect_that!(sanitize_file_name("..", "txt"), eq("...txt"));

        // --- 4. Pure dot edge cases ---
        // "" + "" -> "." -> caught by the exact match and replaced
        expect_that!(sanitize_file_name("", ""), eq("_"));

        // "." + "" -> ".." -> caught by the exact match and replaced
        expect_that!(sanitize_file_name(".", ""), eq("__"));

        // "" + "." -> ".." -> caught by the exact match and replaced
        expect_that!(sanitize_file_name("", "."), eq("__"));

        // "." + "." -> "..." -> not an exact match for "." or "..", so it is allowed
        expect_that!(sanitize_file_name(".", "."), eq("..."));
    }

    parameterized_test!(
        #[test]
        test_read_metrics_config_from,

        |path, matcher| {
            let tmp_dir = tempdir().unwrap();
            let mut tracker = MetricsConfigsTracker::new(false, tmp_dir.path().to_owned());

            // This parameterized test runs across both valid and invalid paths; ignore the Result
            // so we can assert the final tracker UUID state for both success and error cases.
            let _: Result<(), SimulatorError> = tracker.parse_metrics_config(Path::new(path));

            let result = tracker.get_metrics_config_uuids().into_iter().collect::<Vec<_>>();
            assert_that!(result, matcher);
        },

        textproto: (
            "valid_metrics_config.textproto",
            container_eq(vec!["d3456cf0-8fde-436a-9f29-c12f16d10c10"])
        ),
        binary: (
            "valid_metrics_config.pb",
            container_eq(vec!["d3456cf0-8fde-436a-9f29-c12f16d10c10"])
        ),
        invalid_path: (
            "invalid_path/metrics_config.textproto",
            container_eq(Vec::<&str>::new())
        ),
    );
}
