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

use async_trait::async_trait;
use google_sdv_telemetry::aidl::google::sdv::telemetry::status::{
    StatusDetails::FileIOErrorDetails::FileIOErrorDetails, StatusDetails::StatusDetails,
    TelemetryServiceStatusCodes::TelemetryServiceStatusCodes as StatusCodes,
};
use log::trace;
use log::{error, info};
use parking_lot::Mutex;
use protobuf::Message;
use sdv_telemetry_internal_proto_rust::metrics_config_metadata::MetricsConfigMetadata as MetricsConfigMetadataProto;
use sdv_telemetry_proto_rust::metrics_configuration::MetricsConfig;
use sdv_telemetry_utils::file_io_utils;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::fs::{self};
use std::marker::{Send, Sync};
use std::mem;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::SystemTime;
use tokio::io;

use crate::metrics_config_orchestrator::{
    MetricsConfigOrchestrator, MetricsConfigOrchestratorError as ConfigOrchestratorError,
};
use crate::metrics_config_orchestrator_factory::MetricsConfigOrchestratorFactory;
use crate::metrics_config_uuid::MetricsConfigUuid;
use crate::status_reporter::StatusReporter;

/// Interface of a service that manages Metrics Configurations.
#[async_trait]
pub trait MetricsConfigManager {
    /// Adds/Persists metrics config in memory
    async fn add_metrics_config(
        &self,
        metrics_config: &[u8],
        owner_uid: u32,
    ) -> Result<MetricsConfigUuid, MetricsConfigManagerError>;

    /// Changes the given inactive metrics config to active
    async fn activate_metrics_config(
        &self,
        metrics_config_uuid: &str,
    ) -> Result<(), MetricsConfigManagerError>;

    /// Changes the given active metrics config to inactive
    async fn deactivate_metrics_config(
        &self,
        metrics_config_uuid: &str,
    ) -> Result<(), MetricsConfigManagerError>;

    /// Removes metrics config with the given uuid from memory
    async fn remove_metrics_config(
        &self,
        metrics_config_uuid: &str,
    ) -> Result<(), MetricsConfigManagerError>;

    /// Removes all metrics config from memory
    async fn remove_all_metrics_configs(&self) -> Result<(), MetricsConfigManagerError>;

    /// Get all metrics configs in active state
    async fn get_active_metrics_config_uuids(&self) -> Vec<MetricsConfigUuid>;

    /// Get all metrics configs in inactive state
    async fn get_inactive_metrics_config_uuids(&self) -> Vec<MetricsConfigUuid>;
}

#[derive(thiserror::Error, Debug)]
pub(crate) enum MetricsConfigManagerError {
    #[error("Config Orchestrator Error: {error}")]
    ConfigOrchestratorError {
        #[from]
        error: ConfigOrchestratorError,
    },
    #[error("Non-file entry found when reading metrics config from disk")]
    DiskNonFileEntryFound,
    #[error("Metrics config UUID doesn't match the filename when reading metrics config from disk")]
    DiskMismatchingUuid,
    #[error("File IO Error: {error}")]
    FileIOError {
        #[from]
        error: io::Error,
    },
    #[error(
        "UUID '{uuid}' is either incorrectly formatted or no matching metrics configuration exists."
    )]
    InvalidConfigUuid { uuid: String },
    #[error("Error in reading metrics config from memory: {error}")]
    ConfigReadError { error: io::Error },
    #[error("Error in removing metrics config from memory: {error}")]
    ConfigRemoveError { error: io::Error },
    #[error("Error in parsing metrics config: {error}")]
    ConfigParseError { error: protobuf::Error },
    #[error("Error in persisting metrics config to memory: {error}")]
    ConfigWriteError { error: io::Error },
    #[error("Duplicate metrics config identifier: {uuid}")]
    DuplicateMetricsConfigUuid { uuid: MetricsConfigUuid },
    #[error("Preallocated Persistence Storage Exceeded")]
    PersistentStorageLimitExceeded,
}

impl MetricsConfigManagerError {
    pub fn into_error_code_and_message(self) -> (StatusCodes, String) {
        let err_code = match self {
            Self::ConfigOrchestratorError { ref error } => match error {
                ConfigOrchestratorError::CycledSourcesTriggers
                | ConfigOrchestratorError::DuplicateSourceDefinition { .. }
                | ConfigOrchestratorError::DuplicateTriggerDefinition { .. }
                | ConfigOrchestratorError::DuplicateMetricsConfigUuid { .. }
                | ConfigOrchestratorError::DuplicateMetricsReportConfigName { .. }
                | ConfigOrchestratorError::InvalidExpressionNodes { .. }
                | ConfigOrchestratorError::InvalidDependency { .. }
                | ConfigOrchestratorError::InvalidDescriptorProtos { .. }
                | ConfigOrchestratorError::InvalidMetricsReportConfig { .. }
                | ConfigOrchestratorError::InvalidSourceAndDescriptorCombination { .. }
                | ConfigOrchestratorError::InvalidSourceDefinition { .. }
                | ConfigOrchestratorError::InvalidTriggerDefinition { .. }
                | ConfigOrchestratorError::NoStartTriggerDefined => {
                    StatusCodes::ADD_METRICS_CONFIG_FAILED
                }
                ConfigOrchestratorError::InvalidMetricsConfigUuid { .. }
                | ConfigOrchestratorError::MetricsConfigNotFound { .. } => {
                    StatusCodes::METRICS_CONFIG_INVALID_CONFIG_UUID
                }
            },
            Self::DiskNonFileEntryFound
            | Self::DiskMismatchingUuid
            | Self::ConfigReadError { .. } => StatusCodes::METRICS_CONFIG_CORRUPTED,
            Self::InvalidConfigUuid { .. } => StatusCodes::METRICS_CONFIG_INVALID_CONFIG_UUID,
            Self::DuplicateMetricsConfigUuid { .. }
            | Self::ConfigWriteError { .. }
            | Self::PersistentStorageLimitExceeded => StatusCodes::ADD_METRICS_CONFIG_FAILED,
            Self::ConfigRemoveError { .. } => StatusCodes::REMOVE_METRICS_CONFIG_FAILED,
            Self::ConfigParseError { .. } => StatusCodes::METRICS_CONFIG_PARSE_ERROR,
            Self::FileIOError { .. } => StatusCodes::FILE_IO_ERROR,
        };

        (err_code, self.to_string())
    }
}

struct MetricsConfigMetadata {
    size: usize,
    owner_uid: Option<u32>,
}

const METADATA_FILE_EXTENSION: &str = "meta";

/// Encapsulates disk operations for a metrics configuration and its metadata file.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct MetricsConfigDiskEntry {
    config_path: PathBuf,
    meta_path: PathBuf,
}

impl MetricsConfigDiskEntry {
    fn new(dir: &Path, uuid: &MetricsConfigUuid) -> Self {
        let config_path = dir.join(uuid.to_string());
        let meta_path = config_path.with_extension(METADATA_FILE_EXTENSION);
        Self { config_path, meta_path }
    }

    /// Checks if the given path has the metadata file extension.
    fn is_metadata_path(path: &Path) -> bool {
        path.extension() == Some(OsStr::new(METADATA_FILE_EXTENSION))
    }

    /// Creates a disk entry from either a config file path or a metadata file path.
    fn from_path(path: PathBuf) -> Self {
        if Self::is_metadata_path(&path) {
            let config_path = path.with_extension("");
            let meta_path = path;
            Self { config_path, meta_path }
        } else {
            let meta_path = path.with_extension(METADATA_FILE_EXTENSION);
            let config_path = path;
            Self { config_path, meta_path }
        }
    }

    fn config_path(&self) -> &Path {
        &self.config_path
    }

    fn meta_path(&self) -> &Path {
        &self.meta_path
    }

    async fn read_proto<M: Message>(path: &Path) -> Result<M, MetricsConfigManagerError> {
        if !path.is_file() {
            return Err(MetricsConfigManagerError::DiskNonFileEntryFound);
        }
        let bytes = file_io_utils::read_from_file(path)
            .await
            .map_err(|error| MetricsConfigManagerError::FileIOError { error })?;
        M::parse_from_bytes(&bytes)
            .map_err(|error| MetricsConfigManagerError::ConfigParseError { error })
    }

    /// Reads and parses the metrics config from disk.
    async fn read_config(&self) -> Result<MetricsConfig, MetricsConfigManagerError> {
        Self::read_proto(self.config_path()).await
    }

    /// Reads and parses the metadata file from disk.
    async fn read_metadata(&self) -> Result<MetricsConfigMetadataProto, MetricsConfigManagerError> {
        Self::read_proto(self.meta_path()).await
    }

    async fn write_bytes(path: &Path, bytes: &[u8]) -> Result<(), MetricsConfigManagerError> {
        if let Err(e) = file_io_utils::write_to_file(path, bytes).await {
            error!("An error occurred while writing to file {}: {e}", path.display());
            if path.is_file() {
                file_io_utils::remove_file(path)
                    .await
                    .unwrap_or_else(|e| error!("An error occurred in removing corrupt file: {e}"));
            }
            return Err(MetricsConfigManagerError::ConfigWriteError { error: e });
        }
        Ok(())
    }

    /// Writes the metrics config bytes to disk. On failure, cleans up any corrupt config file.
    async fn write_config(&self, metrics_config: &[u8]) -> Result<(), MetricsConfigManagerError> {
        Self::write_bytes(self.config_path(), metrics_config).await
    }

    /// Writes the metadata bytes to disk. On failure, cleans up any corrupt metadata file.
    async fn write_metadata(&self, metadata: &[u8]) -> Result<(), MetricsConfigManagerError> {
        Self::write_bytes(self.meta_path(), metadata).await
    }

    /// Moves (renames) both the config file and metadata file (if present) to the target entry.
    async fn move_to(&self, target: &MetricsConfigDiskEntry) {
        file_io_utils::rename_file(self.config_path(), target.config_path()).await.unwrap_or_else(
            |e| {
                error!(
                    "An error occurred in renaming config to {}: {e}",
                    target.config_path().display()
                )
            },
        );
        if self.meta_path().is_file() {
            file_io_utils::rename_file(self.meta_path(), target.meta_path()).await.unwrap_or_else(
                |e| {
                    error!(
                        "An error occurred in renaming metadata to {}: {e}",
                        target.meta_path().display()
                    )
                },
            );
        }
    }

    /// Removes both the config file and the metadata file (if present).
    /// Returns an error if removing either file fails.
    async fn remove_files(&self) -> Result<(), MetricsConfigManagerError> {
        file_io_utils::remove_file(self.config_path())
            .await
            .map_err(|e| MetricsConfigManagerError::ConfigRemoveError { error: e })?;

        if self.meta_path().is_file() {
            file_io_utils::remove_file(self.meta_path())
                .await
                .map_err(|e| MetricsConfigManagerError::ConfigRemoveError { error: e })?;
        }
        Ok(())
    }

    async fn remove_corrupt_path(path: &Path) {
        if path.is_dir() {
            file_io_utils::remove_dir(path).await.unwrap_or_else(|e| {
                error!("An error occurred while removing invalid entry {}: {e}", path.display())
            });
        } else if path.is_file() {
            file_io_utils::remove_file(path).await.unwrap_or_else(|e| {
                error!("An error occurred in removing corrupt file {}: {e}", path.display())
            });
        }
    }

    /// Removes corrupt config file or directory if it exists, logging errors without failing.
    async fn remove_corrupt_config(&self) {
        Self::remove_corrupt_path(self.config_path()).await;
    }

    /// Removes corrupt metadata file or directory if it exists, logging errors without failing.
    async fn remove_corrupt_metadata(&self) {
        Self::remove_corrupt_path(self.meta_path()).await;
    }
}

pub(super) struct MetricsConfigManagerImpl {
    active_dir_path: PathBuf,
    inactive_dir_path: PathBuf,
    cur_persistent_config_store_size: AtomicUsize,
    max_persistent_config_store_size: usize,
    metrics_config_orchestrator: Arc<dyn MetricsConfigOrchestrator + Send + Sync>,
    /// Hashmap to store the metrics config size and the UID of the owner.
    metrics_configs_store: Mutex<HashMap<MetricsConfigUuid, MetricsConfigMetadata>>,
}

/// Subscriber struct impl that encapsulates the data required for reading messages.
impl MetricsConfigManagerImpl {
    /// Creates a new instance of the struct.
    pub async fn new(
        active_dir_path: PathBuf,
        inactive_dir_path: PathBuf,
        config_store_size: usize,
        status_reporter: &StatusReporter,
        orchestrator_factory: Box<dyn MetricsConfigOrchestratorFactory>,
    ) -> Arc<Self> {
        let config_manager =
            Arc::new_cyclic(|manager_reference: &Weak<MetricsConfigManagerImpl>| {
                let config_orchestrator = orchestrator_factory
                    .create(Weak::clone(manager_reference)
                        as Weak<dyn MetricsConfigManager + Send + Sync>);

                MetricsConfigManagerImpl {
                    active_dir_path: active_dir_path.clone(),
                    inactive_dir_path: inactive_dir_path.clone(),
                    cur_persistent_config_store_size: AtomicUsize::new(0),
                    max_persistent_config_store_size: config_store_size,
                    metrics_config_orchestrator: config_orchestrator,
                    metrics_configs_store: Mutex::new(HashMap::new()),
                }
            });

        info!("Processing metrics configurations stored on disk");

        let (active_count, active_size) = config_manager
            .process_configs_directory(&config_manager.active_dir_path, true, status_reporter)
            .await;

        let (inactive_count, inactive_size) = config_manager
            .process_configs_directory(&config_manager.inactive_dir_path, false, status_reporter)
            .await;

        let total_size = active_size + inactive_size;
        config_manager.cur_persistent_config_store_size.store(total_size, Ordering::Release);

        info!(
            "Telemetry service initialized with {active_count} active configs \
            and {inactive_count} inactive configs occupying {total_size} memory",
        );

        config_manager
    }

    async fn process_config_entry(
        &self,
        entry: &MetricsConfigDiskEntry,
        activate_config: bool,
    ) -> Result<(MetricsConfigUuid, usize, Option<u32>), MetricsConfigManagerError> {
        let config = entry.read_config().await?;

        let uuid = MetricsConfigUuid::from_str(&config.uuid).map_err(|_| {
            MetricsConfigManagerError::InvalidConfigUuid { uuid: config.uuid.clone() }
        })?;

        if Some(uuid.to_os_string().as_os_str()) != entry.config_path().file_name() {
            return Err(MetricsConfigManagerError::DiskMismatchingUuid);
        }

        let owner_uid = entry.read_metadata().await.ok().and_then(|meta| meta.owner_uid);

        if activate_config {
            self.metrics_config_orchestrator.initialize_config(&config, owner_uid).await?;
        }

        Ok((uuid, config.compute_size() as usize, owner_uid))
    }

    async fn process_configs_directory(
        &self,
        dir_path: &Path,
        is_active_dir: bool,
        status_reporter: &StatusReporter,
    ) -> (usize, usize) {
        if !dir_path.is_dir() {
            match file_io_utils::create_dir(dir_path).await {
                Ok(_) => {
                    info!("Metrics config telemetry directory created: {}", dir_path.display());
                }
                Err(err) => {
                    let err = format!(
                        "Failed to create metrics config directory {}: {err}",
                        dir_path.display(),
                    );
                    Self::send_error(status_reporter, StatusCodes::FILE_IO_ERROR, &err, dir_path);
                }
            };
            return (0, 0);
        }

        // Collect all unique entries (metrics config + metadata pairs) from the directory.
        let entries_set = fs::read_dir(dir_path)
            .unwrap()
            .map(|entry| MetricsConfigDiskEntry::from_path(entry.unwrap().path()))
            .collect::<HashSet<_>>();

        let mut configs_count = 0;
        let mut configs_size = 0;
        for entry in entries_set {
            if entry.config_path().exists() {
                match self.process_config_entry(&entry, is_active_dir).await {
                    Ok((uuid, size, owner_uid)) => {
                        let mut metric_config_map = self.metrics_configs_store.lock();
                        metric_config_map.insert(uuid, MetricsConfigMetadata { size, owner_uid });
                        configs_size += size;
                        configs_count += 1;
                    }
                    Err(err) => {
                        let (code, err_msg) = err.into_error_code_and_message();
                        let err_msg = format!(
                            "Failed to process metrics config entry {}: {err_msg}",
                            entry.config_path().display()
                        );
                        Self::send_error(status_reporter, code, &err_msg, entry.config_path());
                        if code != StatusCodes::FILE_IO_ERROR {
                            // Unless there was a file I/O error when reading the file, remove it
                            // as it's corrupt, and remove the metadata file.
                            entry.remove_corrupt_config().await;
                            entry.remove_corrupt_metadata().await;
                        }
                    }
                }
            } else {
                // Only the metadata file exists, but not the metrics config.
                Self::send_error(
                    status_reporter,
                    StatusCodes::METRICS_CONFIG_CORRUPTED,
                    &format!(
                        "Metadata file found without a corresponding metrics configuration file: {}",
                        entry.meta_path().display()
                    ),
                    entry.meta_path(),
                );
                entry.remove_corrupt_metadata().await;
            }
        }

        (configs_count, configs_size)
    }

    fn send_error(
        status_reporter: &StatusReporter,
        status_code: StatusCodes,
        error_message: &str,
        path: &Path,
    ) {
        error!("{error_message}");
        let details = StatusDetails::FileIOErrorDetails(FileIOErrorDetails {
            path: path.to_string_lossy().to_string(),
        });
        status_reporter.report(status_code, error_message.to_owned(), details);
    }
}

#[async_trait]
impl MetricsConfigManager for MetricsConfigManagerImpl {
    #[tracing::instrument(skip(self, metrics_config), fields(
        await_start_timestamp = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_else(
            |e| e.duration()).as_nanos())
    )]
    async fn add_metrics_config(
        &self,
        metrics_config: &[u8],
        owner_uid: u32,
    ) -> Result<MetricsConfigUuid, MetricsConfigManagerError> {
        let config: MetricsConfig = protobuf::Message::parse_from_bytes(metrics_config)
            .map_err(|e| MetricsConfigManagerError::ConfigParseError { error: e })?;

        let Ok(uuid) = MetricsConfigUuid::from_str(&config.uuid) else {
            return Err(MetricsConfigManagerError::InvalidConfigUuid { uuid: config.uuid.clone() });
        };

        info!("Adding metrics config '{}' (size: {})", config.uuid, metrics_config.len());
        trace!("Adding metrics config: {config:?}");

        if metrics_config.len() + self.cur_persistent_config_store_size.load(Ordering::Acquire)
            > self.max_persistent_config_store_size
        {
            return Err(MetricsConfigManagerError::PersistentStorageLimitExceeded);
        }

        // Validate the metrics config and report any errors to client
        self.metrics_config_orchestrator.validate_config(&config).await?;

        let entry = MetricsConfigDiskEntry::new(&self.inactive_dir_path, &uuid);

        match self.metrics_configs_store.lock().entry(uuid) {
            Entry::Occupied(_) => {
                return Err(MetricsConfigManagerError::DuplicateMetricsConfigUuid { uuid });
            }
            Entry::Vacant(v) => {
                v.insert(MetricsConfigMetadata {
                    size: metrics_config.len(),
                    owner_uid: Some(owner_uid),
                });
            }
        }

        if let Err(e) = entry.write_config(metrics_config).await {
            self.metrics_configs_store.lock().remove(&uuid);
            return Err(e);
        }

        let metadata =
            MetricsConfigMetadataProto { owner_uid: Some(owner_uid), ..Default::default() };
        match metadata.write_to_bytes() {
            Ok(bytes) => {
                // Don't fail the metrics config if only writing metadata to disk failed
                let _: Result<(), MetricsConfigManagerError> = entry.write_metadata(&bytes).await;
            }
            Err(e) => {
                error!("An error occurred while serializing metadata: {e}");
            }
        }

        // self.cur_persistent_config_store_size needs to be updated during each API call that
        // modifies active metrics configs. Alternate to metric_config_map would be read the
        // file size from memory which constitutes an IO operation and is inefficient.
        self.cur_persistent_config_store_size.fetch_add(metrics_config.len(), Ordering::AcqRel);

        Ok(uuid)
    }

    #[tracing::instrument(skip(self, metrics_config_uuid), fields(
        await_start_timestamp = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_else(
            |e| e.duration()).as_nanos())
    )]
    async fn activate_metrics_config(
        &self,
        metrics_config_uuid: &str,
    ) -> Result<(), MetricsConfigManagerError> {
        let Ok(uuid) = MetricsConfigUuid::from_str(metrics_config_uuid) else {
            return Err(MetricsConfigManagerError::InvalidConfigUuid {
                uuid: metrics_config_uuid.to_owned(),
            });
        };

        info!("activate_metrics_config: {uuid}");
        let old_entry = MetricsConfigDiskEntry::new(&self.inactive_dir_path, &uuid);
        let new_entry = MetricsConfigDiskEntry::new(&self.active_dir_path, &uuid);
        if !old_entry.config_path().is_file() {
            return Err(MetricsConfigManagerError::InvalidConfigUuid { uuid: uuid.to_string() });
        }

        let bytes = file_io_utils::read_from_file(old_entry.config_path())
            .await
            .map_err(|e| MetricsConfigManagerError::ConfigReadError { error: e })?;

        let config: MetricsConfig = protobuf::Message::parse_from_bytes(&bytes)
            .map_err(|e| MetricsConfigManagerError::ConfigParseError { error: e })?;

        let owner_uid = {
            let store = self.metrics_configs_store.lock();
            store
                .get(&uuid)
                .ok_or_else(|| MetricsConfigManagerError::InvalidConfigUuid {
                    uuid: uuid.to_string(),
                })?
                .owner_uid
        };

        match Arc::clone(&self.metrics_config_orchestrator)
            .initialize_config(&config, owner_uid)
            .await
        {
            Ok(()) => {
                info!("Successfully initialized config {uuid}");
                old_entry.move_to(&new_entry).await;
            }
            Err(e) => {
                error!("Error {e} in initializing config {uuid}");
                old_entry.remove_corrupt_config().await;
                old_entry.remove_corrupt_metadata().await;
                return Err(MetricsConfigManagerError::ConfigOrchestratorError { error: e });
            }
        }

        Ok(())
    }

    #[tracing::instrument(skip(self, metrics_config_uuid), fields(
        await_start_timestamp = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_else(
            |e| e.duration()).as_nanos())
    )]
    async fn deactivate_metrics_config(
        &self,
        metrics_config_uuid: &str,
    ) -> Result<(), MetricsConfigManagerError> {
        let Ok(uuid) = metrics_config_uuid.parse() else {
            return Err(MetricsConfigManagerError::InvalidConfigUuid {
                uuid: metrics_config_uuid.to_owned(),
            });
        };

        info!("deactivate_metrics_config: {uuid}");

        self.metrics_config_orchestrator
            .finish_config(&uuid)
            .await
            .map_err(|_| MetricsConfigManagerError::InvalidConfigUuid { uuid: uuid.to_string() })?;

        let old_entry = MetricsConfigDiskEntry::new(&self.active_dir_path, &uuid);
        let new_entry = MetricsConfigDiskEntry::new(&self.inactive_dir_path, &uuid);

        // TODO: b/299329266: Handle file io errors gracefully
        old_entry.move_to(&new_entry).await;

        Ok(())
    }

    #[tracing::instrument(skip(self, metrics_config_uuid), fields(
        await_start_timestamp = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_else(
            |e| e.duration()).as_nanos())
    )]
    async fn remove_metrics_config(
        &self,
        metrics_config_uuid: &str,
    ) -> Result<(), MetricsConfigManagerError> {
        let Ok(uuid) = metrics_config_uuid.parse() else {
            return Err(MetricsConfigManagerError::InvalidConfigUuid {
                uuid: metrics_config_uuid.to_owned(),
            });
        };

        info!("remove_metrics_config: {uuid}");
        let config_size = {
            let mut metric_config_map = self.metrics_configs_store.lock();
            metric_config_map.remove(&uuid).map(|metadata| metadata.size).ok_or_else(|| {
                MetricsConfigManagerError::InvalidConfigUuid { uuid: uuid.to_string() }
            })?
        };

        let entry = match self.metrics_config_orchestrator.finish_config(&uuid).await {
            Ok(()) => MetricsConfigDiskEntry::new(&self.active_dir_path, &uuid),
            Err(ConfigOrchestratorError::MetricsConfigNotFound { .. }) => {
                info!("UUID {uuid} doesn't exist or is inactive");
                MetricsConfigDiskEntry::new(&self.inactive_dir_path, &uuid)
            }
            Err(err) => {
                return Err(MetricsConfigManagerError::ConfigOrchestratorError { error: err });
            }
        };

        entry.remove_files().await?;

        self.cur_persistent_config_store_size.fetch_sub(config_size, Ordering::AcqRel);

        Ok(())
    }

    #[tracing::instrument(skip(self), fields(
        await_start_timestamp = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_else(
            |e| e.duration()).as_nanos())
    )]
    async fn remove_all_metrics_configs(&self) -> Result<(), MetricsConfigManagerError> {
        info!("remove_all_metrics_configs");

        // remove all configs from active directory
        for entry in fs::read_dir(self.active_dir_path.clone()).unwrap() {
            file_io_utils::remove_file(&entry.unwrap().path())
                .await
                .unwrap_or_else(|e| error!("An error occurred in removing active config: {e}"));
        }

        // remove all configs from inactive directory
        for entry in fs::read_dir(self.inactive_dir_path.clone()).unwrap() {
            file_io_utils::remove_file(&entry.unwrap().path())
                .await
                .unwrap_or_else(|e| error!("An error occurred in removing inactive config: {e}"));
        }

        {
            let metric_config_map = mem::take(&mut *self.metrics_configs_store.lock());
            for uuid in metric_config_map.keys() {
                let res = self.metrics_config_orchestrator.finish_config(uuid).await;
                if let Err(err) = res {
                    if let ConfigOrchestratorError::MetricsConfigNotFound { .. } = err {
                        info!("UUID {uuid} doesn't exist or is not active");
                    } else {
                        error!("Error in finishing Metric Config {err:?}");
                    }
                }
            }
        }

        self.cur_persistent_config_store_size.store(0, Ordering::Release);
        Ok(())
    }

    async fn get_active_metrics_config_uuids(&self) -> Vec<MetricsConfigUuid> {
        info!("get_active_metrics_config_uuids");

        self.metrics_config_orchestrator.get_active_metrics_config_uuids()
    }

    async fn get_inactive_metrics_config_uuids(&self) -> Vec<MetricsConfigUuid> {
        info!("get_active_metrics_config_uuids");

        let all_uuids = self.metrics_configs_store.lock().keys().copied().collect::<HashSet<_>>();
        let active_uuids = self
            .metrics_config_orchestrator
            .get_active_metrics_config_uuids()
            .into_iter()
            .collect::<HashSet<_>>();

        all_uuids.difference(&active_uuids).copied().collect::<Vec<_>>()
    }
}

#[cfg(test)]
pub(crate) mod mock;

#[cfg(test)]
mod tests {
    use super::*;

    use futures::future::{self, BoxFuture, FutureExt};
    use google_sdv_telemetry::aidl::google::sdv::telemetry::status::TelemetryServiceStatus::TelemetryServiceStatus;
    use googletest::assert_that;
    use googletest::matchers::{anything, container_eq, eq, err, is_empty, ok, pat};
    use protobuf::Message;
    use rand::seq::SliceRandom;
    use sdv_telemetry_platform_abstraction_layer::new_stub_pal;
    use sdv_telemetry_proto_rust::metrics_configuration::MetricsConfig as MetricsConfigProto;
    use sdv_telemetry_test_utils::{oneshot_callback, parameterized_test};
    use std::assert_matches;
    use std::fs::{File, create_dir, create_dir_all};
    use std::io::Write;
    use std::path::Path;
    use std::sync::LazyLock;
    use tempfile::Builder;

    use crate::mock_service_publisher_accessor::MockServicePublisherAccessor;
    use crate::{MetricsConfigOrchestratorFactoryImpl, StatusReporter};

    static ACTIVE_CONFIGS_DATA_DIR: &str = "telemetry/active_configs";
    static INACTIVE_CONFIGS_DATA_DIR: &str = "telemetry/inactive_configs";
    const MAX_PERSISTENT_CONFIGURATION_SIZE_MB: usize = 10 * 1024 * 1024; // 10Mbs

    static UUID: LazyLock<MetricsConfigUuid> =
        LazyLock::new(|| "01bf0754-df95-46bb-bb35-522b6af66600".parse().unwrap());
    static UUID2: LazyLock<MetricsConfigUuid> =
        LazyLock::new(|| "f47ac10b-58cc-4372-a567-0e02b2c3d479".parse().unwrap());
    const INVALID_UUID: &str = "../01bf0754-df95-46bb-bb35-522b6af66600";

    struct MockMetricsConfigOrchestratorFactory {
        orchestrator: Arc<MockMetricsConfigOrchestratorImpl>,
    }

    impl MetricsConfigOrchestratorFactory for MockMetricsConfigOrchestratorFactory {
        fn create(
            &self,
            _manager_reference: Weak<dyn MetricsConfigManager + Send + Sync>,
        ) -> Arc<dyn MetricsConfigOrchestrator + Send + Sync> {
            Arc::clone(&self.orchestrator) as Arc<dyn MetricsConfigOrchestrator + Send + Sync>
        }
    }

    struct MockMetricsConfigOrchestratorImpl {
        num_initialize_config_calls: Arc<Mutex<i32>>,
        owner_uid: Arc<Mutex<Option<Option<u32>>>>,
        num_finish_config_calls: Arc<Mutex<i32>>,
        num_validate_config_calls: Arc<Mutex<i32>>,
        num_get_active_config_calls: Arc<Mutex<i32>>,
        active_configs: Mutex<HashSet<MetricsConfigUuid>>,
        /// When set, the error will be returned on the next api call
        pub next_error: Mutex<Option<ConfigOrchestratorError>>,
    }

    impl MockMetricsConfigOrchestratorImpl {
        fn new() -> Self {
            Self {
                num_initialize_config_calls: Arc::new(Mutex::new(0)),
                owner_uid: Arc::new(Mutex::new(None)),
                num_finish_config_calls: Arc::new(Mutex::new(0)),
                num_validate_config_calls: Arc::new(Mutex::new(0)),
                num_get_active_config_calls: Arc::new(Mutex::new(0)),
                active_configs: HashSet::new().into(),
                next_error: None.into(),
            }
        }
    }

    #[async_trait]
    impl MetricsConfigOrchestrator for MockMetricsConfigOrchestratorImpl {
        async fn initialize_config(
            &self,
            config: &MetricsConfigProto,
            owner_uid: Option<u32>,
        ) -> Result<(), ConfigOrchestratorError> {
            *self.num_initialize_config_calls.lock() += 1;
            *self.owner_uid.lock() = Some(owner_uid);

            if let Some(err) = self.next_error.lock().take() {
                return Err(err);
            }

            self.active_configs.lock().insert(config.uuid.parse().unwrap());
            Ok(())
        }

        async fn finish_config(
            &self,
            uuid: &MetricsConfigUuid,
        ) -> Result<(), ConfigOrchestratorError> {
            *self.num_finish_config_calls.lock() += 1;

            if let Some(err) = self.next_error.lock().take() {
                return Err(err);
            }

            if self.active_configs.lock().remove(uuid) {
                Ok(())
            } else {
                Err(ConfigOrchestratorError::MetricsConfigNotFound { uuid: *uuid })
            }
        }

        async fn validate_config(
            &self,
            _: &MetricsConfigProto,
        ) -> Result<(), ConfigOrchestratorError> {
            *self.num_validate_config_calls.lock() += 1;

            if let Some(err) = self.next_error.lock().take() {
                return Err(err);
            }

            Ok(())
        }

        fn get_active_metrics_config_uuids(&self) -> Vec<MetricsConfigUuid> {
            *self.num_get_active_config_calls.lock() += 1;

            self.active_configs.lock().clone().into_iter().collect()
        }
    }

    struct TestEnvironment {
        manager: Arc<dyn MetricsConfigManager>,
        error_receiver: future::Shared<BoxFuture<'static, Arc<TelemetryServiceStatus>>>,
        metrics_config_orchestrator: Arc<MockMetricsConfigOrchestratorImpl>,
    }

    impl TestEnvironment {
        // Test setup
        async fn new(
            active_dir_path: &Path,
            inactive_dir_path: &Path,
            max_persistent_config_store_size: usize,
        ) -> TestEnvironment {
            Self::new_with_orchestrator(
                active_dir_path,
                inactive_dir_path,
                max_persistent_config_store_size,
                Arc::new(MockMetricsConfigOrchestratorImpl::new()),
            )
            .await
        }

        async fn new_with_orchestrator(
            active_dir_path: &Path,
            inactive_dir_path: &Path,
            max_persistent_config_store_size: usize,
            metrics_config_orchestrator: Arc<MockMetricsConfigOrchestratorImpl>,
        ) -> TestEnvironment {
            let (tx, rx) = oneshot_callback();
            let manager = MetricsConfigManagerImpl::new(
                active_dir_path.to_path_buf(),
                inactive_dir_path.to_path_buf(),
                max_persistent_config_store_size,
                &StatusReporter::new(move |status| {
                    tx(status.into());
                }),
                Box::new(MockMetricsConfigOrchestratorFactory {
                    orchestrator: Arc::clone(&metrics_config_orchestrator),
                }),
            )
            .await;

            TestEnvironment {
                manager,
                error_receiver: rx.boxed().shared(),
                metrics_config_orchestrator,
            }
        }

        pub fn get_num_initialize_config_calls(&self) -> i32 {
            *self.metrics_config_orchestrator.num_initialize_config_calls.lock()
        }

        pub fn get_num_finish_config_calls(&self) -> i32 {
            *self.metrics_config_orchestrator.num_finish_config_calls.lock()
        }

        pub fn get_num_validate_config_calls(&self) -> i32 {
            *self.metrics_config_orchestrator.num_validate_config_calls.lock()
        }

        pub fn get_num_get_active_config_calls(&self) -> i32 {
            *self.metrics_config_orchestrator.num_get_active_config_calls.lock()
        }

        pub fn get_owner_uid(&self) -> Option<Option<u32>> {
            *self.metrics_config_orchestrator.owner_uid.lock()
        }
    }

    fn create_serialized_config(uuid: &str) -> Vec<u8> {
        let mut config = MetricsConfig::new();
        config.uuid = uuid.to_string();
        config.version = 2;

        config.write_to_bytes().unwrap()
    }

    fn create_serialized_metadata(owner_uid: Option<u32>) -> Vec<u8> {
        let mut meta = MetricsConfigMetadataProto::new();
        meta.owner_uid = owner_uid;
        meta.write_to_bytes().unwrap()
    }

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        read_valid_config_from_disk,

        |is_active: bool, metadata_bytes: Option<Vec<u8>>, expected_owner_uid: Option<u32>| async move {
            let root_dir = Builder::new().tempdir().unwrap();
            let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
            let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
            let target_dir = if is_active { &active_dir_path } else { &inactive_dir_path };

            file_io_utils::create_dir(target_dir).await.unwrap_or_else(|e| {
                panic!("An error occurred in creating config directory: {target_dir:?} {e}");
            });

            let entry = MetricsConfigDiskEntry::new(target_dir, &UUID);
            let serialized_config = create_serialized_config(&UUID.to_string());
            file_io_utils::write_to_file(entry.config_path(), &serialized_config).await.unwrap_or_else(|e| {
                panic!("An error occurred in writing serialized config: {:?} {e}", entry.config_path())
            });

            if let Some(ref bytes) = metadata_bytes {
                file_io_utils::write_to_file(entry.meta_path(), bytes).await.unwrap_or_else(|e| {
                    panic!("An error occurred in writing metadata: {:?} {e}", entry.meta_path())
                });
            }

            let test_environment = TestEnvironment::new(
                &active_dir_path,
                &inactive_dir_path,
                MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
            )
            .await;

            assert!(entry.config_path().is_file());
            assert_eq!(entry.meta_path().exists(), metadata_bytes.is_some());

            let (expected_active, expected_inactive, expected_init_calls, expected_owner_uid) =
                if is_active {
                    (vec![*UUID], vec![], 1, Some(expected_owner_uid))
                } else {
                    (vec![], vec![*UUID], 0, None)
                };

            assert_that!(
                test_environment.manager.get_active_metrics_config_uuids().await,
                container_eq(expected_active)
            );
            assert_that!(
                test_environment.manager.get_inactive_metrics_config_uuids().await,
                container_eq(expected_inactive)
            );
            assert_eq!(test_environment.get_num_initialize_config_calls(), expected_init_calls);
            assert_eq!(test_environment.get_owner_uid(), expected_owner_uid);
        },

        active_with_valid_metadata: (
            true,
            Some(create_serialized_metadata(Some(1000))),
            Some(1000),
        ),
        active_with_valid_metadata_without_owner_uid: (
            true,
            Some(create_serialized_metadata(None)),
            None,
        ),
        active_missing_metadata: (
            true,
            None,
            None,
        ),
        active_corrupted_metadata: (
            true,
            Some(vec![0xFF, 0xFF, 0xFF, 0xFF]),
            None,
        ),
        inactive_with_valid_metadata: (
            false,
            Some(create_serialized_metadata(Some(1000))),
            Some(1000),
        ),
        inactive_with_valid_metadata_without_owner_uid: (
            false,
            Some(create_serialized_metadata(None)),
            None,
        ),
        inactive_missing_metadata: (
            false,
            None,
            None,
        ),
        inactive_corrupted_metadata: (
            false,
            Some(vec![0xFF, 0xFF, 0xFF, 0xFF]),
            None,
        ),
    );

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn read_active_config_from_disk_initialize_config_fails() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
        file_io_utils::create_dir(&active_dir_path).await.unwrap_or_else(|e| {
            panic!(
                "An error occurred in creating active config directory: {active_dir_path:?} {e}"
            );
        });

        let entry = MetricsConfigDiskEntry::new(&active_dir_path, &UUID);
        let serialized_config = create_serialized_config(&UUID.to_string());
        let serialized_meta = create_serialized_metadata(Some(1000));
        file_io_utils::write_to_file(entry.config_path(), &serialized_config).await.unwrap_or_else(
            |e| {
                panic!(
                    "An error occurred in writing serialized config: {:?} {e}",
                    entry.config_path()
                )
            },
        );
        file_io_utils::write_to_file(entry.meta_path(), &serialized_meta).await.unwrap_or_else(
            |e| {
                panic!(
                    "An error occurred in writing serialized metadata: {:?} {e}",
                    entry.meta_path()
                )
            },
        );

        let orchestrator = Arc::new(MockMetricsConfigOrchestratorImpl::new());
        orchestrator.next_error.lock().replace(ConfigOrchestratorError::CycledSourcesTriggers);

        let test_environment = TestEnvironment::new_with_orchestrator(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
            orchestrator,
        )
        .await;

        assert_eq!(test_environment.get_num_initialize_config_calls(), 1);

        let status = test_environment.error_receiver.await;
        assert_eq!(status.code, StatusCodes::ADD_METRICS_CONFIG_FAILED);
        // Config which can't be activated is removed
        assert!(!entry.config_path().exists());
        assert!(!entry.meta_path().exists());
    }

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        read_invalid_active_config_from_disk,

        |create_config: Box<dyn FnOnce(PathBuf)>, expected_error_code: Option<StatusCodes>| async move {
            let root_dir = Builder::new().tempdir().unwrap();
            let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
            let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
            create_dir_all(&active_dir_path).unwrap();

            let entry = MetricsConfigDiskEntry::new(&active_dir_path, &UUID);
            create_config(entry.config_path().to_path_buf());

            let test_environment = TestEnvironment::new(
                &active_dir_path,
                &inactive_dir_path,
                MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
            )
            .await;

            if let Some(error_code) = expected_error_code {
                let status = test_environment.error_receiver.clone().await;
                assert_that!(status.as_ref(), pat!(&TelemetryServiceStatus {
                    code: eq(error_code),
                    ..
                }));
            }
            assert_eq!(test_environment.get_num_initialize_config_calls(), 0);
            assert!(!entry.config_path().exists());
            assert!(!entry.meta_path().exists());
        },

        directory: (
            Box::new(|path| {
                // Create a directory instead of a file to simulate a corrupted entry.
                create_dir(&path).unwrap();
            }),
            None,
        ),
        invalid_protobuf: (
            Box::new(|path| {
                let config = MetricsConfig {
                    uuid: UUID.to_string(),
                    version: 2,
                    ..Default::default()
                };

                let mut config = config.write_to_bytes().unwrap();
                let mut rng = rand::rng();
                config.shuffle(&mut rng);
                let entry = MetricsConfigDiskEntry::from_path(path);
                File::create(entry.config_path()).unwrap().write_all(&config).unwrap();
                File::create(entry.meta_path()).unwrap().write_all(&create_serialized_metadata(Some(1000))).unwrap();
            }),
            Some(StatusCodes::METRICS_CONFIG_PARSE_ERROR),
        ),
        invalid_uuid: (
            Box::new(|path| {
                let config = MetricsConfig {
                    uuid: INVALID_UUID.to_string(),
                    ..Default::default()
                };
                let config = config.write_to_bytes().unwrap();
                let entry = MetricsConfigDiskEntry::from_path(path);
                File::create(entry.config_path()).unwrap().write_all(&config).unwrap();
                File::create(entry.meta_path()).unwrap().write_all(&create_serialized_metadata(Some(1000))).unwrap();
            }),
            Some(StatusCodes::METRICS_CONFIG_INVALID_CONFIG_UUID),
        ),
        mismatching_uuid: (
            Box::new(|path| {
                let config = MetricsConfig {
                    uuid: UUID2.to_string(),
                    ..Default::default()
                };
                let config = config.write_to_bytes().unwrap();
                let entry = MetricsConfigDiskEntry::from_path(path);
                File::create(entry.config_path()).unwrap().write_all(&config).unwrap();
                File::create(entry.meta_path()).unwrap().write_all(&create_serialized_metadata(Some(1000))).unwrap();
            }),
            Some(StatusCodes::METRICS_CONFIG_CORRUPTED),
        ),
        orphan_meta: (
            Box::new(|path| {
                let entry = MetricsConfigDiskEntry::from_path(path);
                File::create(entry.meta_path())
                    .unwrap()
                    .write_all(&create_serialized_metadata(Some(1000)))
                    .unwrap();
            }),
            Some(StatusCodes::METRICS_CONFIG_CORRUPTED),
        ),
    );

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        read_invalid_inactive_config_from_disk,

        |create_config: Box<dyn FnOnce(PathBuf)>, expected_error_code: Option<StatusCodes>| async move {
            let root_dir = Builder::new().tempdir().unwrap();
            let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
            let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
            create_dir_all(&inactive_dir_path).unwrap();

            let entry = MetricsConfigDiskEntry::new(&inactive_dir_path, &UUID);
            create_config(entry.config_path().to_path_buf());

            let test_environment = TestEnvironment::new(
                &active_dir_path,
                &inactive_dir_path,
                MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
            )
            .await;

            if let Some(error_code) = expected_error_code {
                let status = test_environment.error_receiver.clone().await;
                assert_that!(status.as_ref(), pat!(&TelemetryServiceStatus {
                    code: eq(error_code),
                    ..
                }));
            }
            assert_eq!(test_environment.get_num_initialize_config_calls(), 0);
            assert!(!entry.config_path().exists());
            assert!(!entry.meta_path().exists());
        },

        directory: (
            Box::new(|path| {
                // Create a directory instead of a file to simulate a corrupted entry.
                create_dir(&path).unwrap();
            }),
            None,
        ),
        invalid_protobuf: (
            Box::new(|path| {
                let config = MetricsConfig {
                    uuid: UUID.to_string(),
                    version: 2,
                    ..Default::default()
                };

                let mut config = config.write_to_bytes().unwrap();
                let mut rng = rand::rng();
                config.shuffle(&mut rng);
                let entry = MetricsConfigDiskEntry::from_path(path);
                File::create(entry.config_path()).unwrap().write_all(&config).unwrap();
                File::create(entry.meta_path()).unwrap().write_all(&create_serialized_metadata(Some(1000))).unwrap();
            }),
            Some(StatusCodes::METRICS_CONFIG_PARSE_ERROR),
        ),
        invalid_uuid: (
            Box::new(|path| {
                let config = MetricsConfig {
                    uuid: INVALID_UUID.to_string(),
                    ..Default::default()
                };
                let config = config.write_to_bytes().unwrap();
                let entry = MetricsConfigDiskEntry::from_path(path);
                File::create(entry.config_path()).unwrap().write_all(&config).unwrap();
                File::create(entry.meta_path()).unwrap().write_all(&create_serialized_metadata(Some(1000))).unwrap();
            }),
            Some(StatusCodes::METRICS_CONFIG_INVALID_CONFIG_UUID),
        ),
        mismatching_uuid: (
            Box::new(|path| {
                let config = MetricsConfig {
                    uuid: UUID2.to_string(),
                    ..Default::default()
                };
                let config = config.write_to_bytes().unwrap();
                let entry = MetricsConfigDiskEntry::from_path(path);
                File::create(entry.config_path()).unwrap().write_all(&config).unwrap();
                File::create(entry.meta_path()).unwrap().write_all(&create_serialized_metadata(Some(1000))).unwrap();
            }),
            Some(StatusCodes::METRICS_CONFIG_CORRUPTED),
        ),
        orphan_meta: (
            Box::new(|path| {
                let entry = MetricsConfigDiskEntry::from_path(path);
                File::create(entry.meta_path())
                    .unwrap()
                    .write_all(&create_serialized_metadata(Some(1000)))
                    .unwrap();
            }),
            Some(StatusCodes::METRICS_CONFIG_CORRUPTED),
        ),
    );

    #[sdv_telemetry_test_utils::timeout(2_000)]
    #[tokio::test]
    async fn create_active_dir_on_file_path_fail() {
        let root_dir = Builder::new().tempdir().unwrap();
        let file = Builder::new().tempfile_in(root_dir.path()).unwrap();
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        // We provide a path to a file as a directory path
        let test_environment = TestEnvironment::new(
            file.path(),
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let status = test_environment.error_receiver.await;
        assert_eq!(status.code, StatusCodes::FILE_IO_ERROR);
    }

    #[sdv_telemetry_test_utils::timeout(2_000)]
    #[tokio::test]
    async fn create_inactive_dir_on_file_path_fail() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let file = Builder::new().tempfile_in(root_dir.path()).unwrap();

        // We provide a path to a file as a directory path
        let test_environment = TestEnvironment::new(
            &active_dir_path,
            file.path(),
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let status = test_environment.error_receiver.await;
        assert_eq!(status.code, StatusCodes::FILE_IO_ERROR);
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn add_metrics_config_validate_config_calls_received() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
        let file_path = inactive_dir_path.join(UUID.to_string());

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        info!("Serializing metric config");
        let serialized_config = create_serialized_config(&UUID.to_string());

        let res = test_environment.manager.add_metrics_config(&serialized_config, 0).await;
        assert_that!(res, ok(anything()));
        assert!(file_path.is_file());
        assert_eq!(1, test_environment.get_num_validate_config_calls());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn add_metrics_config_duplicate_config_fail() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
        let file_path = inactive_dir_path.join(UUID.to_string());

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        info!("Serializing metric config");
        let serialized_config = create_serialized_config(&UUID.to_string());

        let res = test_environment.manager.add_metrics_config(&serialized_config, 0).await;
        let err =
            test_environment.manager.add_metrics_config(&serialized_config, 0).await.unwrap_err();

        assert_that!(res, ok(anything()));
        assert!(file_path.is_file());
        assert_matches!(&err, MetricsConfigManagerError::DuplicateMetricsConfigUuid { .. });
        assert_eq!(2, test_environment.get_num_validate_config_calls());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn add_metrics_config_invalid_config_uuid_fail() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
        let file_path = inactive_dir_path.join(INVALID_UUID);

        let status_reporter = Arc::new(StatusReporter::new(move |_| {}));
        let orchestrator_factory = Box::new(MetricsConfigOrchestratorFactoryImpl::new(
            Arc::new(MockServicePublisherAccessor::new()),
            new_stub_pal(),
            move |_| {},
            Arc::clone(&status_reporter),
            Arc::new(sdv_debug_utils::DebugManager::new("Test Dump Manager")),
        ));

        let manager = MetricsConfigManagerImpl::new(
            active_dir_path.to_path_buf(),
            inactive_dir_path.to_path_buf(),
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
            &status_reporter,
            orchestrator_factory,
        )
        .await;

        info!("Serializing metric config");
        let serialized_config = create_serialized_config(INVALID_UUID);

        let result = manager.add_metrics_config(&serialized_config, 0).await;

        assert_that!(
            result,
            err(pat!(MetricsConfigManagerError::InvalidConfigUuid { uuid: eq(INVALID_UUID), .. })),
        );
        assert!(!file_path.is_file());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn add_metrics_config_validate_config_fail() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;
        test_environment
            .metrics_config_orchestrator
            .next_error
            .lock()
            .replace(ConfigOrchestratorError::DuplicateMetricsConfigUuid { uuid: *UUID });

        info!("Serializing metric config");
        let serialized_config = create_serialized_config(&UUID.to_string());

        let err =
            test_environment.manager.add_metrics_config(&serialized_config, 0).await.unwrap_err();
        assert_matches!(&err, MetricsConfigManagerError::ConfigOrchestratorError { .. });
        assert_eq!(1, test_environment.get_num_validate_config_calls());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn add_metrics_config_memory_exceeded_fail() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let test_environment = TestEnvironment::new(&active_dir_path, &inactive_dir_path, 0).await;

        info!("Serializing metric config");
        let serialized_config = create_serialized_config(&UUID.to_string());

        let err =
            test_environment.manager.add_metrics_config(&serialized_config, 0).await.unwrap_err();
        assert_matches!(&err, MetricsConfigManagerError::PersistentStorageLimitExceeded);
        assert_eq!(0, test_environment.get_num_validate_config_calls());
    }

    #[sdv_telemetry_test_utils::timeout(2_000)]
    #[tokio::test]
    async fn add_metrics_config_write_to_file_fails() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let config_path = inactive_dir_path.join(UUID.to_string());
        // Create a directory on a path corresponding to the config file
        file_io_utils::create_dir(&config_path).await.unwrap_or_else(|e| {
            panic!("An error occurred in creating a directory over {config_path:?}: {e}");
        });

        let serialized_config = create_serialized_config(&UUID.to_string());
        let result = test_environment.manager.add_metrics_config(&serialized_config, 0).await;

        assert_that!(result, err(pat!(MetricsConfigManagerError::ConfigWriteError { .. })));
        // TODO: b/436613605: Reconsider this behavior
        assert!(config_path.exists());
    }

    #[sdv_telemetry_test_utils::timeout(2_000)]
    #[tokio::test]
    async fn add_metrics_config_write_metadata_file_fails_still_succeeds() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let entry = MetricsConfigDiskEntry::new(&inactive_dir_path, &UUID);
        // Create a directory on a path corresponding to the metadata file so write_to_file fails
        file_io_utils::create_dir(entry.meta_path()).await.unwrap_or_else(|e| {
            panic!("An error occurred in creating a directory over {:?}: {e}", entry.meta_path());
        });

        let serialized_config = create_serialized_config(&UUID.to_string());
        let result = test_environment.manager.add_metrics_config(&serialized_config, 0).await;

        assert_that!(result, ok(eq(&*UUID)));
        assert!(entry.config_path().is_file());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn activate_metrics_config_initialize_configs_calls_received() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let old_entry = MetricsConfigDiskEntry::new(&inactive_dir_path, &UUID);
        let new_entry = MetricsConfigDiskEntry::new(&active_dir_path, &UUID);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let serialized_config = create_serialized_config(&UUID.to_string());
        test_environment.manager.add_metrics_config(&serialized_config, 0).await.unwrap();
        assert!(old_entry.config_path().is_file());
        assert!(old_entry.meta_path().is_file());
        assert_eq!(1, test_environment.get_num_validate_config_calls());

        let res = test_environment.manager.activate_metrics_config(&UUID.to_string()).await;
        assert_that!(res, ok(()));
        assert!(new_entry.config_path().is_file());
        assert!(new_entry.meta_path().is_file());
        assert!(!old_entry.meta_path().exists());
        assert_eq!(1, test_environment.get_num_initialize_config_calls());
    }

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout]
        #[tokio::test]
        activate_metrics_config_initialize_config_fail,

        |has_metadata: bool| async move {
            let root_dir = Builder::new().tempdir().unwrap();
            let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
            let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
            file_io_utils::create_dir(&inactive_dir_path).await.unwrap_or_else(|e| {
                panic!(
                    "An error occurred in creating inactive config directory: {inactive_dir_path:?} {e}"
                );
            });

            let old_entry = MetricsConfigDiskEntry::new(&inactive_dir_path, &UUID);
            let serialized_config = create_serialized_config(&UUID.to_string());
            file_io_utils::write_to_file(old_entry.config_path(), &serialized_config).await.unwrap();
            if has_metadata {
                file_io_utils::write_to_file(old_entry.meta_path(), &create_serialized_metadata(Some(1000))).await.unwrap();
            }

            let test_environment = TestEnvironment::new(
                &active_dir_path,
                &inactive_dir_path,
                MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
            )
            .await;

            assert!(old_entry.config_path().is_file());
            assert_eq!(old_entry.meta_path().is_file(), has_metadata);

            test_environment
                .metrics_config_orchestrator
                .next_error
                .lock()
                .replace(ConfigOrchestratorError::DuplicateMetricsConfigUuid { uuid: *UUID });

            let err =
                test_environment.manager.activate_metrics_config(&UUID.to_string()).await.unwrap_err();
            assert_matches!(&err, MetricsConfigManagerError::ConfigOrchestratorError { .. });
            assert!(!old_entry.config_path().is_file());
            assert!(!old_entry.meta_path().exists());
            assert_eq!(1, test_environment.get_num_initialize_config_calls());
        },

        with_metadata: (true),
        without_metadata: (false),
    );

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn activate_metrics_config_no_file_fail() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let result = test_environment.manager.activate_metrics_config(&UUID.to_string()).await;
        assert_that!(
            result,
            err(pat!(MetricsConfigManagerError::InvalidConfigUuid {
                uuid: eq(&UUID.to_string()),
                ..
            }))
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn deactivate_metrics_config_finish_config_calls_received() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let old_entry = MetricsConfigDiskEntry::new(&inactive_dir_path, &UUID);
        let new_entry = MetricsConfigDiskEntry::new(&active_dir_path, &UUID);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let serialized_config = create_serialized_config(&UUID.to_string());
        test_environment.manager.add_metrics_config(&serialized_config, 0).await.unwrap();
        assert!(old_entry.config_path().is_file());
        assert!(old_entry.meta_path().is_file());
        assert_eq!(1, test_environment.get_num_validate_config_calls());

        test_environment.manager.activate_metrics_config(&UUID.to_string()).await.unwrap();
        assert!(new_entry.config_path().is_file());
        assert!(new_entry.meta_path().is_file());
        assert_eq!(1, test_environment.get_num_initialize_config_calls());

        let res = test_environment.manager.deactivate_metrics_config(&UUID.to_string()).await;
        assert_that!(res, ok(()));
        assert!(old_entry.config_path().is_file());
        assert!(old_entry.meta_path().is_file());
        assert!(!new_entry.meta_path().exists());
        assert_eq!(1, test_environment.get_num_finish_config_calls());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn activate_and_deactivate_metrics_config_without_metadata_success() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        file_io_utils::create_dir(&inactive_dir_path).await.unwrap_or_else(|e| {
            panic!(
                "An error occurred in creating inactive config directory: {inactive_dir_path:?} {e}"
            );
        });

        let old_entry = MetricsConfigDiskEntry::new(&inactive_dir_path, &UUID);
        let new_entry = MetricsConfigDiskEntry::new(&active_dir_path, &UUID);
        let serialized_config = create_serialized_config(&UUID.to_string());
        file_io_utils::write_to_file(old_entry.config_path(), &serialized_config).await.unwrap();

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let res = test_environment.manager.activate_metrics_config(&UUID.to_string()).await;
        assert_that!(res, ok(()));
        assert!(new_entry.config_path().is_file());
        assert!(!new_entry.meta_path().exists());
        assert_eq!(1, test_environment.get_num_initialize_config_calls());

        let res = test_environment.manager.deactivate_metrics_config(&UUID.to_string()).await;
        assert_that!(res, ok(()));
        assert!(old_entry.config_path().is_file());
        assert!(!old_entry.meta_path().exists());
        assert_eq!(1, test_environment.get_num_finish_config_calls());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn deactivate_metrics_config_finish_config_fail() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
        let old_entry = MetricsConfigDiskEntry::new(&inactive_dir_path, &UUID);
        let new_entry = MetricsConfigDiskEntry::new(&active_dir_path, &UUID);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let serialized_config = create_serialized_config(&UUID.to_string());
        test_environment.manager.add_metrics_config(&serialized_config, 0).await.unwrap();
        assert!(old_entry.config_path().is_file());
        assert!(old_entry.meta_path().is_file());
        assert_eq!(1, test_environment.get_num_validate_config_calls());

        test_environment.manager.activate_metrics_config(&UUID.to_string()).await.unwrap();
        assert!(new_entry.config_path().is_file());
        assert!(new_entry.meta_path().is_file());
        assert_eq!(1, test_environment.get_num_initialize_config_calls());

        test_environment
            .metrics_config_orchestrator
            .next_error
            .lock()
            .replace(ConfigOrchestratorError::DuplicateMetricsConfigUuid { uuid: *UUID });

        let err = test_environment
            .manager
            .deactivate_metrics_config(&UUID.to_string())
            .await
            .unwrap_err();
        assert_matches!(&err, MetricsConfigManagerError::InvalidConfigUuid { .. });

        assert!(new_entry.config_path().is_file());
        assert!(new_entry.meta_path().is_file());
        assert_eq!(1, test_environment.get_num_finish_config_calls());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn remove_active_metrics_config_success() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
        let old_entry = MetricsConfigDiskEntry::new(&inactive_dir_path, &UUID);
        let new_entry = MetricsConfigDiskEntry::new(&active_dir_path, &UUID);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let serialized_config = create_serialized_config(&UUID.to_string());
        test_environment.manager.add_metrics_config(&serialized_config, 0).await.unwrap();
        assert!(old_entry.config_path().is_file());
        assert!(old_entry.meta_path().is_file());
        assert_eq!(1, test_environment.get_num_validate_config_calls());

        test_environment.manager.activate_metrics_config(&UUID.to_string()).await.unwrap();
        assert!(new_entry.config_path().is_file());
        assert!(new_entry.meta_path().is_file());
        assert_eq!(1, test_environment.get_num_initialize_config_calls());

        let res = test_environment.manager.remove_metrics_config(&UUID.to_string()).await;
        assert_eq!(1, test_environment.get_num_finish_config_calls());
        assert_that!(res, ok(()));
        assert!(!old_entry.config_path().is_file());
        assert!(!old_entry.meta_path().exists());
        assert!(!new_entry.config_path().is_file());
        assert!(!new_entry.meta_path().exists());
    }

    parameterized_test!(
        #[sdv_telemetry_test_utils::timeout(2_000)]
        #[tokio::test]
        remove_inactive_metrics_config_success,

        |has_metadata: bool| async move {
            let root_dir = Builder::new().tempdir().unwrap();
            let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
            let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);
            file_io_utils::create_dir(&inactive_dir_path).await.unwrap_or_else(|e| {
                panic!(
                    "An error occurred in creating inactive config directory: {inactive_dir_path:?} {e}"
                );
            });

            let entry = MetricsConfigDiskEntry::new(&inactive_dir_path, &UUID);
            let serialized_config = create_serialized_config(&UUID.to_string());
            file_io_utils::write_to_file(entry.config_path(), &serialized_config).await.unwrap();
            if has_metadata {
                file_io_utils::write_to_file(entry.meta_path(), &create_serialized_metadata(Some(1000))).await.unwrap();
            }

            let test_environment = TestEnvironment::new(
                &active_dir_path,
                &inactive_dir_path,
                MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
            )
            .await;

            assert!(entry.config_path().is_file());
            assert_eq!(entry.meta_path().is_file(), has_metadata);

            let res = test_environment.manager.remove_metrics_config(&UUID.to_string()).await;
            assert_that!(res, ok(()));
            assert!(!entry.config_path().exists());
            assert!(!entry.meta_path().exists());
            assert_eq!(test_environment.get_num_finish_config_calls(), 1);
        },

        with_metadata: (true),
        without_metadata: (false),
    );

    #[sdv_telemetry_test_utils::timeout(2_000)]
    #[tokio::test]
    async fn remove_inactive_metrics_config_twice_fails() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let serialized_config = create_serialized_config(&UUID.to_string());
        test_environment.manager.add_metrics_config(&serialized_config, 0).await.unwrap();
        assert_eq!(test_environment.get_num_validate_config_calls(), 1);

        test_environment.manager.remove_metrics_config(&UUID.to_string()).await.unwrap();
        let result = test_environment.manager.remove_metrics_config(&UUID.to_string()).await;

        assert_that!(result, err(pat!(MetricsConfigManagerError::InvalidConfigUuid { .. })));
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn remove_metrics_config_invalid_uuid_fail() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;
        let err =
            test_environment.manager.remove_metrics_config(&UUID.to_string()).await.unwrap_err();
        assert_matches!(
            &err,
            MetricsConfigManagerError::InvalidConfigUuid { uuid } if *uuid == UUID.to_string()
        );
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn remove_all_metrics_configs() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let old_file_path1 = inactive_dir_path.join(UUID.to_string());
        let new_file_path1 = active_dir_path.join(UUID.to_string());
        let old_file_path2 = inactive_dir_path.join(UUID2.to_string());
        let new_file_path2 = active_dir_path.join(UUID2.to_string());

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let serialized_config1 = create_serialized_config(&UUID.to_string());
        let serialized_config2 = create_serialized_config(&UUID2.to_string());

        // Add configs
        test_environment.manager.add_metrics_config(&serialized_config1, 0).await.unwrap();
        test_environment.manager.add_metrics_config(&serialized_config2, 0).await.unwrap();
        assert!(old_file_path1.is_file());
        assert!(old_file_path2.is_file());
        assert_eq!(2, test_environment.get_num_validate_config_calls());

        // Activate one of the configs
        test_environment.manager.activate_metrics_config(&UUID.to_string()).await.unwrap();
        assert!(new_file_path1.is_file());
        assert!(!new_file_path2.is_file());
        assert_eq!(1, test_environment.get_num_initialize_config_calls());

        // Remove all configs
        let res = test_environment.manager.remove_all_metrics_configs().await;
        assert_that!(res, ok(()));
        assert_eq!(active_dir_path.read_dir().unwrap().count(), 0); // check if directory is empty
        assert_eq!(inactive_dir_path.read_dir().unwrap().count(), 0); // check if directory is empty
        assert_eq!(2, test_environment.get_num_finish_config_calls());
    }

    #[sdv_telemetry_test_utils::timeout]
    #[tokio::test]
    async fn get_active_inactive_metrics_configs_success() {
        let root_dir = Builder::new().tempdir().unwrap();
        let active_dir_path = root_dir.path().join(ACTIVE_CONFIGS_DATA_DIR);
        let inactive_dir_path = root_dir.path().join(INACTIVE_CONFIGS_DATA_DIR);

        let test_environment = TestEnvironment::new(
            &active_dir_path,
            &inactive_dir_path,
            MAX_PERSISTENT_CONFIGURATION_SIZE_MB,
        )
        .await;

        let serialized_config = create_serialized_config(&UUID.to_string());

        test_environment.manager.add_metrics_config(&serialized_config, 0).await.unwrap();
        let active_configs = test_environment.manager.get_active_metrics_config_uuids().await;
        let inactive_configs = test_environment.manager.get_inactive_metrics_config_uuids().await;

        assert_that!(inactive_configs, container_eq([*UUID]));
        assert_that!(active_configs, is_empty());
        assert_eq!(test_environment.get_num_get_active_config_calls(), 2);

        test_environment.manager.activate_metrics_config(&UUID.to_string()).await.unwrap();
        let active_configs = test_environment.manager.get_active_metrics_config_uuids().await;
        let inactive_configs = test_environment.manager.get_inactive_metrics_config_uuids().await;

        assert_that!(inactive_configs, is_empty());
        assert_that!(active_configs, container_eq([*UUID]));
        assert_eq!(test_environment.get_num_get_active_config_calls(), 4);
    }
}
