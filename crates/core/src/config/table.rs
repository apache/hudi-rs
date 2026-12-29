/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
//! Hudi table configurations.

use std::collections::HashMap;
use std::fmt::Display;
use std::str::FromStr;
use strum_macros::{AsRefStr, EnumIter, IntoStaticStr};

use crate::config::Result;
use crate::config::error::ConfigError;
use crate::config::error::ConfigError::{InvalidValue, ParseBool, ParseInt, UnsupportedValue};
use crate::config::{ConfigAlias, ConfigParser, HudiConfigValue};

/// Configurations for Hudi tables, most of them are persisted in `hoodie.properties`.
///
/// **Example**
///
/// ```rust
/// use hudi_core::config::table::HudiTableConfig::BaseFileFormat;
/// use hudi_core::table::Table as HudiTable;
///
/// let options = [(BaseFileFormat, "parquet")];
/// HudiTable::new_with_options("/tmp/hudi_data", options);
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash, EnumIter, IntoStaticStr)]
pub enum HudiTableConfig {
    /// Base file format. Supported values for regular tables: `parquet`,
    /// `lance`. `hfile` is reserved for the metadata table and is rejected by
    /// the regular base-file reader.
    BaseFileFormat,

    /// Base path to the table.
    BasePath,

    /// Table checksum is used to guard against partial writes in HDFS.
    /// It is added as the last entry in hoodie.properties and then used to validate while reading table config.
    Checksum,

    /// Avro schema used when creating the table.
    CreateSchema,

    /// Database name that will be used for incremental query.
    /// If different databases have the same table name during incremental query,
    /// we can set it to limit the table name under a specific database
    DatabaseName,

    /// When set to true, will not write the partition columns into hudi. By default, false.
    DropsPartitionFields,

    /// Flag to indicate whether to use Hive style partitioning.
    /// If set true, the names of partition folders follow <partition_column_name>=<partition_value> format.
    /// By default false (the names of partition folders are only partition values)
    IsHiveStylePartitioning,

    /// Should we url encode the partition path value, before creating the folder structure.
    IsPartitionPathUrlencoded,

    /// Whether a `yyyy-MM-dd` partition value is written as a `yyyy/MM/dd` path. By default, false.
    IsSlashSeparatedDatePartitioning,

    /// Key Generator class property for the hoodie table
    KeyGeneratorClass,

    /// Key Generator type property for the hoodie table (v8+)
    KeyGeneratorType,

    /// Fields used to partition the table. Concatenated values of these fields are used as
    /// the partition path, by invoking toString().
    /// These fields also include the partition type which is used by custom key generators
    PartitionFields,

    /// Fields used for ordering records during merge. When two records have the same key,
    /// the record with the larger ordering field value is picked.
    ///
    /// Alias: `hoodie.table.precombine.field` (deprecated).
    OrderingFields,

    /// When enabled, populates all meta fields. When disabled, no meta fields are populated
    /// and incremental queries will not be functional. This is only meant to be used for append only/immutable data for batch processing
    PopulatesMetaFields,

    /// Columns used to uniquely identify the table.
    /// Concatenated values of these fields are used as the record key component of HoodieKey.
    RecordKeyFields,

    /// Strategy to merge incoming records with existing records in the table.
    RecordMergeStrategy,

    /// Table name that will be used for registering with Hive. Needs to be same across runs.
    TableName,

    /// The table type for the underlying data, for this write. This can’t change between writes.
    TableType,

    /// Version of table, used for running upgrade/downgrade steps between releases with potentially
    /// breaking/backwards compatible changes.
    TableVersion,

    /// Version of timeline used, by the table.
    TimelineLayoutVersion,

    /// Timezone of the timeline timestamps.
    ///
    /// # See also
    ///
    /// - [`TimelineTimezoneValue`] - Possible values for this configuration.
    TimelineTimezone,

    /// Folder for archived timeline files for layout v1, relative to .hoodie/ as Java writes it
    /// (`archived`). A value that already starts with `.hoodie/` is taken as is, so the default
    /// `.hoodie/archived` and `archived` name the same folder.
    ArchiveLogFolder,

    /// Path for timeline directory for layout v2 (v8+), relative to .hoodie/ (default: timeline)
    /// The full path will be `.hoodie/{TimelinePath}`
    TimelinePath,

    /// Path for LSM timeline history for layout v2, relative to timeline path (default: history)
    /// The full path will be `.hoodie/{TimelinePath}/{TimelineHistoryPath}`
    TimelineHistoryPath,

    /// Enable the internal metadata table which serves table metadata like file listings.
    ///
    /// When enabled, file listings are read from the metadata table instead of storage,
    /// which can significantly improve performance for tables with many partitions.
    MetadataTableEnabled,

    /// List of metadata table partitions enabled for this table.
    ///
    /// This config is read from the data table's hoodie.properties and specifies which
    /// partitions are available in the metadata table (e.g., "files", "column_stats").
    /// When creating a metadata table instance, this value should be passed as the
    /// PartitionFields option.
    MetadataTablePartitions,
}

/// Values of [`HudiTableConfig::TableVersion`] that can be read.
pub(crate) const READABLE_TABLE_VERSIONS: [isize; 3] = [6, 8, 9];

/// Values of [`HudiTableConfig::TableVersion`] that can be written or created.
/// Appends to table version 6 have their own checks.
pub(crate) const WRITABLE_TABLE_VERSIONS: [isize; 2] = [8, 9];

impl AsRef<str> for HudiTableConfig {
    fn as_ref(&self) -> &str {
        match self {
            Self::BaseFileFormat => "hoodie.table.base.file.format",
            Self::BasePath => "hoodie.base.path",
            Self::Checksum => "hoodie.table.checksum",
            Self::CreateSchema => "hoodie.table.create.schema",
            Self::DatabaseName => "hoodie.database.name",
            Self::DropsPartitionFields => "hoodie.datasource.write.drop.partition.columns",
            Self::IsHiveStylePartitioning => "hoodie.datasource.write.hive_style_partitioning",
            Self::IsPartitionPathUrlencoded => "hoodie.datasource.write.partitionpath.urlencode",
            Self::IsSlashSeparatedDatePartitioning => {
                "hoodie.datasource.write.slash.separated.date.partitioning"
            }
            Self::KeyGeneratorClass => "hoodie.table.keygenerator.class",
            Self::KeyGeneratorType => "hoodie.table.keygenerator.type",
            Self::PartitionFields => "hoodie.table.partition.fields",
            Self::OrderingFields => "hoodie.table.ordering.fields",
            Self::PopulatesMetaFields => "hoodie.populate.meta.fields",
            Self::RecordKeyFields => "hoodie.table.recordkey.fields",
            Self::RecordMergeStrategy => "hoodie.table.record.merge.strategy",
            Self::TableName => "hoodie.table.name",
            Self::TableType => "hoodie.table.type",
            Self::TableVersion => "hoodie.table.version",
            Self::TimelineLayoutVersion => "hoodie.timeline.layout.version",
            Self::TimelineTimezone => "hoodie.table.timeline.timezone",
            Self::ArchiveLogFolder => "hoodie.archivelog.folder",
            Self::TimelinePath => "hoodie.timeline.path",
            Self::TimelineHistoryPath => "hoodie.timeline.history.path",
            Self::MetadataTableEnabled => "hoodie.metadata.enable",
            Self::MetadataTablePartitions => "hoodie.table.metadata.partitions",
        }
    }
}

impl Display for HudiTableConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_ref())
    }
}

/// The entries of a comma-separated value, trimmed, with empty ones dropped.
pub(crate) fn split_list(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(str::to_string)
        .collect()
}

impl ConfigParser for HudiTableConfig {
    type Output = HudiConfigValue;

    fn default_value(&self) -> Option<Self::Output> {
        match self {
            Self::BaseFileFormat => Some(HudiConfigValue::String(
                BaseFileFormatValue::Parquet.as_ref().to_string(),
            )),
            Self::DatabaseName => Some(HudiConfigValue::String("default".to_string())),
            Self::DropsPartitionFields => Some(HudiConfigValue::Boolean(false)),
            Self::IsHiveStylePartitioning => Some(HudiConfigValue::Boolean(false)),
            Self::IsPartitionPathUrlencoded => Some(HudiConfigValue::Boolean(false)),
            Self::IsSlashSeparatedDatePartitioning => Some(HudiConfigValue::Boolean(false)),
            Self::PartitionFields => Some(HudiConfigValue::List(vec![])),
            Self::PopulatesMetaFields => Some(HudiConfigValue::Boolean(true)),
            // LOCAL, as Java's `HoodieTableConfig#TIMELINE_TIMEZONE` defaults it: Spark does not
            // persist the property and mints its instants in local time.
            Self::TimelineTimezone => Some(HudiConfigValue::String(
                TimelineTimezoneValue::Local.as_ref().to_string(),
            )),
            Self::ArchiveLogFolder => Some(HudiConfigValue::String(".hoodie/archived".to_string())),
            Self::TimelinePath => Some(HudiConfigValue::String("timeline".to_string())),
            Self::TimelineHistoryPath => Some(HudiConfigValue::String("history".to_string())),
            Self::MetadataTableEnabled => Some(HudiConfigValue::Boolean(false)),
            Self::MetadataTablePartitions => Some(HudiConfigValue::List(vec![])),
            _ => None,
        }
    }

    fn aliases(&self) -> &[ConfigAlias] {
        match self {
            Self::OrderingFields => {
                const ALIASES: &[ConfigAlias] =
                    &[ConfigAlias::deprecated("hoodie.table.precombine.field")];
                ALIASES
            }
            _ => &[],
        }
    }

    fn is_required(&self) -> bool {
        matches!(self, Self::TableName | Self::TableType | Self::TableVersion)
    }

    fn parse_value(&self, configs: &HashMap<String, String>) -> Result<Self::Output> {
        let get_result = self.resolve_raw_value(configs);

        match self {
            Self::BaseFileFormat => get_result
                .and_then(BaseFileFormatValue::from_str)
                .map(|v| HudiConfigValue::String(v.as_ref().to_string())),
            Self::BasePath => get_result.map(|v| HudiConfigValue::String(v.to_string())),
            Self::Checksum => get_result
                .and_then(|v| {
                    isize::from_str(v).map_err(|e| ParseInt(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Integer),
            Self::CreateSchema => get_result.map(|v| HudiConfigValue::String(v.to_string())),
            Self::DatabaseName => get_result.map(|v| HudiConfigValue::String(v.to_string())),
            Self::DropsPartitionFields => get_result
                .and_then(|v| {
                    bool::from_str(v).map_err(|e| ParseBool(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Boolean),
            Self::IsHiveStylePartitioning => get_result
                .and_then(|v| {
                    bool::from_str(v).map_err(|e| ParseBool(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Boolean),
            Self::IsPartitionPathUrlencoded => get_result
                .and_then(|v| {
                    bool::from_str(v).map_err(|e| ParseBool(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Boolean),
            Self::IsSlashSeparatedDatePartitioning => get_result
                .and_then(|v| {
                    bool::from_str(v).map_err(|e| ParseBool(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Boolean),
            Self::KeyGeneratorClass => get_result.map(|v| HudiConfigValue::String(v.to_string())),
            Self::KeyGeneratorType => get_result.map(|v| HudiConfigValue::String(v.to_string())),
            // A table written without partitioning records the key with an
            // empty value rather than omitting it; splitting that yields one
            // field named "", which no schema contains.
            //
            // `CustomKeyGenerator` annotates each field with its key type
            // (`region:SIMPLE,ts_str:TIMESTAMP`); this list holds the names,
            // and `keygen::partition_field_specs` keeps the types.
            Self::PartitionFields => get_result.map(|v| {
                HudiConfigValue::List(
                    v.split(',')
                        .map(str::trim)
                        .map(|field| crate::keygen::PartitionFieldSpec::parse(field).name)
                        .filter(|field| !field.is_empty())
                        .map(str::to_string)
                        .collect(),
                )
            }),
            Self::OrderingFields => get_result.and_then(|v| {
                // Java filters empties after the split; keeping [""] would make
                // an empty property look like a configured ordering field and
                // engage event-time merging with nothing to order by.
                let fields = split_list(v);
                if fields.len() > 1 {
                    return Err(UnsupportedValue(format!(
                        "Multiple ordering fields '{v}' are not yet supported"
                    )));
                }
                Ok(HudiConfigValue::List(fields))
            }),
            Self::PopulatesMetaFields => get_result
                .and_then(|v| {
                    bool::from_str(v).map_err(|e| ParseBool(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Boolean),
            Self::RecordKeyFields => get_result.map(|v| HudiConfigValue::List(split_list(v))),
            Self::RecordMergeStrategy => get_result
                .and_then(RecordMergeStrategyValue::from_str)
                .map(|v| HudiConfigValue::String(v.as_ref().to_string())),
            Self::TableName => get_result.map(|v| HudiConfigValue::String(v.to_string())),
            Self::TableType => get_result
                .and_then(TableTypeValue::from_str)
                .map(|v| HudiConfigValue::String(v.as_ref().to_string())),
            Self::TableVersion => get_result
                .and_then(|v| {
                    isize::from_str(v).map_err(|e| ParseInt(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Integer),
            Self::TimelineLayoutVersion => get_result
                .and_then(|v| {
                    isize::from_str(v).map_err(|e| ParseInt(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Integer),
            Self::TimelineTimezone => get_result
                .and_then(TimelineTimezoneValue::from_str)
                .map(|v| HudiConfigValue::String(v.as_ref().to_string())),
            Self::ArchiveLogFolder => get_result.map(|v| HudiConfigValue::String(v.to_string())),
            Self::TimelinePath => get_result.map(|v| HudiConfigValue::String(v.to_string())),
            Self::TimelineHistoryPath => get_result.map(|v| HudiConfigValue::String(v.to_string())),
            Self::MetadataTableEnabled => get_result
                .and_then(|v| {
                    bool::from_str(v).map_err(|e| ParseBool(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Boolean),
            Self::MetadataTablePartitions => {
                get_result.map(|v| HudiConfigValue::List(split_list(v)))
            }
        }
    }

    fn parse_value_or_default(&self, configs: &HashMap<String, String>) -> Self::Output {
        self.parse_value(configs).unwrap_or_else(|_| {
            match self {
                Self::RecordMergeStrategy => {
                    let populates_meta_fields: bool = HudiTableConfig::PopulatesMetaFields
                        .parse_value_or_default(configs)
                        .into();
                    if !populates_meta_fields {
                        // When populatesMetaFields is false, meta fields such as record key and
                        // partition path are null, the table is supposed to be append-only.
                        return HudiConfigValue::String(
                            RecordMergeStrategyValue::AppendOnly.as_ref().to_string(),
                        );
                    }

                    // With meta fields, tables are upsertable. Precombine/ordering is optional
                    // (Java COMMIT_TIME_ORDERING when absent, EVENT_TIME when present).
                    HudiConfigValue::String(
                        RecordMergeStrategyValue::OverwriteWithLatest
                            .as_ref()
                            .to_string(),
                    )
                }
                _ => self
                    .default_value()
                    .unwrap_or_else(|| panic!("No default value for config '{}'", self.as_ref())),
            }
        })
    }
}

/// Config value for [HudiTableConfig::TableType].
///
/// Parsing is case-insensitive and also accepts `cow` / `mor` and hyphenated forms.
#[derive(Clone, Debug, PartialEq, AsRefStr)]
pub enum TableTypeValue {
    /// `COPY_ON_WRITE`: updates rewrite base files.
    #[strum(serialize = "COPY_ON_WRITE")]
    CopyOnWrite,
    /// `MERGE_ON_READ`: updates go to log files, merged with base files when read.
    #[strum(serialize = "MERGE_ON_READ")]
    MergeOnRead,
}

impl FromStr for TableTypeValue {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "copy_on_write" | "copy-on-write" | "cow" => Ok(Self::CopyOnWrite),
            "merge_on_read" | "merge-on-read" | "mor" => Ok(Self::MergeOnRead),
            v => Err(InvalidValue(v.to_string())),
        }
    }
}

/// Config value for [HudiTableConfig::BaseFileFormat].
#[derive(Clone, Debug, PartialEq, AsRefStr)]
pub enum BaseFileFormatValue {
    /// Config value `parquet`, the default.
    #[strum(serialize = "parquet")]
    Parquet,
    /// HFile format - only valid for metadata tables.
    #[strum(serialize = "hfile")]
    HFile,
    /// Config value `lance`.
    #[strum(serialize = "lance")]
    Lance,
}

impl BaseFileFormatValue {
    fn ends_with_ignore_ascii_case(s: &str, suffix: &str) -> bool {
        let s_bytes = s.as_bytes();
        let suffix_bytes = suffix.as_bytes();
        s_bytes.len() >= suffix_bytes.len()
            && s_bytes[s_bytes.len() - suffix_bytes.len()..].eq_ignore_ascii_case(suffix_bytes)
    }

    /// Detect format from a file extension, returning `None` if unrecognized.
    pub fn from_extension(path: &str) -> Option<Self> {
        if Self::ends_with_ignore_ascii_case(path, ".parquet") {
            Some(Self::Parquet)
        } else if Self::ends_with_ignore_ascii_case(path, ".hfile") {
            Some(Self::HFile)
        } else if Self::ends_with_ignore_ascii_case(path, ".lance") {
            Some(Self::Lance)
        } else {
            None
        }
    }

    /// Returns true when `path` has this format's base-file suffix.
    pub fn matches_extension(&self, path: &str) -> bool {
        let suffix = match self {
            Self::Parquet => ".parquet",
            Self::HFile => ".hfile",
            Self::Lance => ".lance",
        };
        Self::ends_with_ignore_ascii_case(path, suffix)
    }

    /// Parse the explicit table base-file format config, if present.
    ///
    /// Missing config returns `Ok(None)` so callers can choose a default or use
    /// extension-based detection. Invalid or unsupported configured values are
    /// returned as errors.
    pub fn from_configs(configs: &crate::config::HudiConfigs) -> Result<Option<Self>, ConfigError> {
        if !configs.contains(HudiTableConfig::BaseFileFormat.as_ref()) {
            return Ok(None);
        }

        let value = configs.get(HudiTableConfig::BaseFileFormat)?;
        let canonical: String = value.into();
        Self::from_str(&canonical).map(Some)
    }

    /// Resolve format from explicit config, then extension, then the Hudi default.
    pub fn resolve_from_configs(
        configs: &crate::config::HudiConfigs,
        file_path: Option<&str>,
    ) -> Result<Self, ConfigError> {
        if let Some(configured) = Self::from_configs(configs)? {
            return Ok(configured);
        }
        if let Some(path) = file_path
            && let Some(format) = Self::from_extension(path)
        {
            return Ok(format);
        }
        Ok(Self::Parquet)
    }
}

impl FromStr for BaseFileFormatValue {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "parquet" => Ok(Self::Parquet),
            "hfile" => Ok(Self::HFile),
            "lance" => Ok(Self::Lance),
            "orc" => Err(UnsupportedValue(s.to_string())),
            v => Err(InvalidValue(v.to_string())),
        }
    }
}

/// Config value for [HudiTableConfig::TimelineTimezone].
#[derive(Clone, Debug, PartialEq, AsRefStr, Default)]
pub enum TimelineTimezoneValue {
    /// Instant times are in UTC.
    #[strum(serialize = "utc")]
    UTC,
    /// Instant times are in the local timezone of the process, assumed when the config is
    /// unset, as in Java's `HoodieTableConfig#TIMELINE_TIMEZONE`.
    #[strum(serialize = "local")]
    #[default]
    Local,
}

impl TimelineTimezoneValue {
    /// The name Java's case-sensitive `HoodieTimelineTimeZone.valueOf` reads.
    pub(crate) fn java_name(&self) -> &'static str {
        match self {
            Self::UTC => "UTC",
            Self::Local => "LOCAL",
        }
    }
}

impl FromStr for TimelineTimezoneValue {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "utc" => Ok(Self::UTC),
            "local" => Ok(Self::Local),
            v => Err(InvalidValue(v.to_string())),
        }
    }
}

/// Config value for [crate::config::table::HudiTableConfig::RecordMergeStrategy].
#[derive(Clone, Debug, PartialEq, AsRefStr)]
pub enum RecordMergeStrategyValue {
    #[strum(serialize = "append_only")]
    AppendOnly,
    #[strum(serialize = "overwrite_with_latest")]
    OverwriteWithLatest,
}

impl FromStr for RecordMergeStrategyValue {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "append_only" => Ok(Self::AppendOnly),
            "overwrite_with_latest" => Ok(Self::OverwriteWithLatest),
            v => Err(InvalidValue(v.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HudiConfigs;

    #[test]
    fn partition_fields_strips_custom_keygen_annotations() {
        // Table version 9 persists CustomKeyGenerator's per-field key types in
        // hoodie.table.partition.fields; the names the reader uses are the parts
        // before the annotations.
        let configs = HudiConfigs::new([(
            "hoodie.table.partition.fields",
            "region:SIMPLE,ts_str:TIMESTAMP",
        )]);
        let fields: Vec<String> = configs
            .get_or_default(HudiTableConfig::PartitionFields)
            .into();
        assert_eq!(fields, vec!["region".to_string(), "ts_str".to_string()]);

        // Unannotated spellings are unchanged.
        let configs = HudiConfigs::new([("hoodie.table.partition.fields", "region,ts_str")]);
        let fields: Vec<String> = configs
            .get_or_default(HudiTableConfig::PartitionFields)
            .into();
        assert_eq!(fields, vec!["region".to_string(), "ts_str".to_string()]);
    }

    #[test]
    fn create_table_type() {
        assert_eq!(
            TableTypeValue::from_str("cow").unwrap(),
            TableTypeValue::CopyOnWrite
        );
        assert_eq!(
            TableTypeValue::from_str("copy_on_write").unwrap(),
            TableTypeValue::CopyOnWrite
        );
        assert_eq!(
            TableTypeValue::from_str("COPY-ON-WRITE").unwrap(),
            TableTypeValue::CopyOnWrite
        );
        assert_eq!(
            TableTypeValue::from_str("MOR").unwrap(),
            TableTypeValue::MergeOnRead
        );
        assert_eq!(
            TableTypeValue::from_str("Merge_on_read").unwrap(),
            TableTypeValue::MergeOnRead
        );
        assert_eq!(
            TableTypeValue::from_str("Merge-on-read").unwrap(),
            TableTypeValue::MergeOnRead
        );
        assert!(matches!(
            TableTypeValue::from_str("").unwrap_err(),
            InvalidValue(_)
        ));
        assert!(matches!(
            TableTypeValue::from_str("copyonwrite").unwrap_err(),
            InvalidValue(_)
        ));
        assert!(matches!(
            TableTypeValue::from_str("MERGEONREAD").unwrap_err(),
            InvalidValue(_)
        ));
        assert!(matches!(
            TableTypeValue::from_str("foo").unwrap_err(),
            InvalidValue(_)
        ));
    }

    #[test]
    fn create_base_file_format() {
        assert_eq!(
            BaseFileFormatValue::from_str("parquet").unwrap(),
            BaseFileFormatValue::Parquet
        );
        assert_eq!(
            BaseFileFormatValue::from_str("PArquet").unwrap(),
            BaseFileFormatValue::Parquet
        );
        assert_eq!(
            BaseFileFormatValue::from_str("hfile").unwrap(),
            BaseFileFormatValue::HFile
        );
        assert_eq!(
            BaseFileFormatValue::from_str("HFILE").unwrap(),
            BaseFileFormatValue::HFile
        );
        assert!(matches!(
            BaseFileFormatValue::from_str("").unwrap_err(),
            InvalidValue(_)
        ));
        assert!(matches!(
            BaseFileFormatValue::from_str("orc").unwrap_err(),
            UnsupportedValue(_)
        ));
    }

    #[test]
    fn base_file_format_from_extension() {
        assert_eq!(
            BaseFileFormatValue::from_extension("partition/file.parquet"),
            Some(BaseFileFormatValue::Parquet)
        );
        assert_eq!(
            BaseFileFormatValue::from_extension("partition/file.PARQUET"),
            Some(BaseFileFormatValue::Parquet)
        );
        assert_eq!(
            BaseFileFormatValue::from_extension("partition/file.hfile"),
            Some(BaseFileFormatValue::HFile)
        );
        assert_eq!(
            BaseFileFormatValue::from_extension("partition/file.log"),
            None
        );
    }

    #[test]
    fn base_file_format_matches_extension() {
        assert!(BaseFileFormatValue::Parquet.matches_extension("file.PARQUET"));
        assert!(BaseFileFormatValue::HFile.matches_extension("file.hfile"));
        assert!(!BaseFileFormatValue::Parquet.matches_extension("file.hfile"));
    }

    #[test]
    fn base_file_format_from_configs() {
        let configs = HudiConfigs::new([(HudiTableConfig::BaseFileFormat, "hfile")]);
        assert_eq!(
            BaseFileFormatValue::from_configs(&configs).unwrap(),
            Some(BaseFileFormatValue::HFile)
        );

        assert_eq!(
            BaseFileFormatValue::from_configs(&HudiConfigs::empty()).unwrap(),
            None
        );

        let configs = HudiConfigs::new([(HudiTableConfig::BaseFileFormat, "orc")]);
        assert!(matches!(
            BaseFileFormatValue::from_configs(&configs).unwrap_err(),
            UnsupportedValue(_)
        ));
    }

    #[test]
    fn base_file_format_resolve_from_configs() {
        let configs = HudiConfigs::new([(HudiTableConfig::BaseFileFormat, "parquet")]);
        assert_eq!(
            BaseFileFormatValue::resolve_from_configs(&configs, Some("file.hfile")).unwrap(),
            BaseFileFormatValue::Parquet
        );

        let configs = HudiConfigs::empty();
        assert_eq!(
            BaseFileFormatValue::resolve_from_configs(&configs, Some("file.hfile")).unwrap(),
            BaseFileFormatValue::HFile
        );
        assert_eq!(
            BaseFileFormatValue::resolve_from_configs(&configs, Some("file.unknown")).unwrap(),
            BaseFileFormatValue::Parquet
        );
        assert_eq!(
            BaseFileFormatValue::from_extension("data/file.HFILE"),
            Some(BaseFileFormatValue::HFile)
        );
        assert_eq!(
            BaseFileFormatValue::from_extension("data/file.PARQUET"),
            Some(BaseFileFormatValue::Parquet)
        );
        assert_eq!(BaseFileFormatValue::from_extension("data/file.orc"), None);
        assert_eq!(BaseFileFormatValue::from_extension("data/file"), None);
    }

    #[test]
    fn base_file_format_from_configs_distinguishes_missing_and_invalid() {
        let configs = HudiConfigs::empty();
        assert_eq!(BaseFileFormatValue::from_configs(&configs).unwrap(), None);

        let configs = HudiConfigs::new([(HudiTableConfig::BaseFileFormat, "LANCE")]);
        assert_eq!(
            BaseFileFormatValue::from_configs(&configs).unwrap(),
            Some(BaseFileFormatValue::Lance)
        );

        let configs = HudiConfigs::new([(HudiTableConfig::BaseFileFormat, "orc")]);
        assert!(matches!(
            BaseFileFormatValue::from_configs(&configs).unwrap_err(),
            UnsupportedValue(_)
        ));
    }

    #[test]
    fn create_timeline_timezone() {
        assert_eq!(
            TimelineTimezoneValue::from_str("utc").unwrap(),
            TimelineTimezoneValue::UTC
        );
        assert_eq!(
            TimelineTimezoneValue::from_str("uTc").unwrap(),
            TimelineTimezoneValue::UTC
        );
        assert_eq!(
            TimelineTimezoneValue::from_str("local").unwrap(),
            TimelineTimezoneValue::Local
        );
        assert_eq!(
            TimelineTimezoneValue::from_str("LOCAL").unwrap(),
            TimelineTimezoneValue::Local
        );
        assert!(matches!(
            TimelineTimezoneValue::from_str("").unwrap_err(),
            InvalidValue(_)
        ));
        assert!(matches!(
            TimelineTimezoneValue::from_str("foo").unwrap_err(),
            InvalidValue(_)
        ));
    }

    #[test]
    fn create_record_merge_strategy() {
        assert_eq!(
            RecordMergeStrategyValue::from_str("Append_Only").unwrap(),
            RecordMergeStrategyValue::AppendOnly
        );
        assert_eq!(
            RecordMergeStrategyValue::from_str("OVERWRITE_with_LATEST").unwrap(),
            RecordMergeStrategyValue::OverwriteWithLatest
        );
        assert!(matches!(
            RecordMergeStrategyValue::from_str("").unwrap_err(),
            InvalidValue(_)
        ));
        assert!(matches!(
            RecordMergeStrategyValue::from_str("foo").unwrap_err(),
            InvalidValue(_)
        ));
    }

    #[test]
    fn test_display_trait_implementation() {
        assert_eq!(
            format!("{}", HudiTableConfig::KeyGeneratorClass),
            "hoodie.table.keygenerator.class"
        );
        assert_eq!(
            format!("{}", HudiTableConfig::BaseFileFormat),
            "hoodie.table.base.file.format"
        );
        assert_eq!(
            format!("{}", HudiTableConfig::TableName),
            "hoodie.table.name"
        );
    }

    #[test]
    fn test_derive_record_merger_strategy() {
        let hudi_configs = HudiConfigs::new(vec![
            (HudiTableConfig::PopulatesMetaFields, "false"),
            (HudiTableConfig::OrderingFields, "ts"),
        ]);
        let actual: String = hudi_configs
            .get_or_default(HudiTableConfig::RecordMergeStrategy)
            .into();
        assert_eq!(
            actual,
            RecordMergeStrategyValue::AppendOnly.as_ref(),
            "Should derive as append-only due to populatesMetaFields=false"
        );

        let hudi_configs = HudiConfigs::new(vec![(HudiTableConfig::PopulatesMetaFields, "true")]);
        let actual: String = hudi_configs
            .get_or_default(HudiTableConfig::RecordMergeStrategy)
            .into();
        assert_eq!(
            actual,
            RecordMergeStrategyValue::OverwriteWithLatest.as_ref(),
            "With meta fields and no precombine, Java uses COMMIT_TIME_ORDERING (upsertable)"
        );

        let hudi_configs = HudiConfigs::new(vec![
            (HudiTableConfig::PopulatesMetaFields, "true"),
            (HudiTableConfig::OrderingFields, "ts"),
        ]);
        let actual: String = hudi_configs
            .get_or_default(HudiTableConfig::RecordMergeStrategy)
            .into();
        assert_eq!(
            actual,
            RecordMergeStrategyValue::OverwriteWithLatest.as_ref()
        );
    }

    #[test]
    fn test_precombine_field_deprecated_alias() {
        let deprecated_key = HudiTableConfig::OrderingFields.aliases()[0].key;
        assert_eq!(deprecated_key, "hoodie.table.precombine.field");

        // Deprecated alias should still resolve
        let hudi_configs = HudiConfigs::new(vec![
            (HudiTableConfig::PopulatesMetaFields.as_ref(), "true"),
            (deprecated_key, "ts"),
        ]);
        let actual: Vec<String> = hudi_configs
            .get(HudiTableConfig::OrderingFields)
            .unwrap()
            .into();
        assert_eq!(actual, vec!["ts"]);
        let actual: String = hudi_configs
            .get_or_default(HudiTableConfig::RecordMergeStrategy)
            .into();
        assert_eq!(
            actual,
            RecordMergeStrategyValue::OverwriteWithLatest.as_ref(),
            "Should derive overwrite-with-latest from deprecated precombine field"
        );
    }

    #[test]
    fn test_list_configs_trim_entries_and_drop_empty_ones() {
        let hudi_configs = HudiConfigs::new(vec![
            (HudiTableConfig::RecordKeyFields, " id , region,, "),
            (
                HudiTableConfig::MetadataTablePartitions,
                "files, column_stats , ,record_index",
            ),
        ]);
        let record_keys: Vec<String> = hudi_configs
            .get(HudiTableConfig::RecordKeyFields)
            .unwrap()
            .into();
        assert_eq!(record_keys, vec!["id", "region"]);
        let partitions: Vec<String> = hudi_configs
            .get(HudiTableConfig::MetadataTablePartitions)
            .unwrap()
            .into();
        assert_eq!(partitions, vec!["files", "column_stats", "record_index"]);

        let hudi_configs = HudiConfigs::new(vec![(HudiTableConfig::RecordKeyFields, "")]);
        let record_keys: Vec<String> = hudi_configs
            .get(HudiTableConfig::RecordKeyFields)
            .unwrap()
            .into();
        assert!(record_keys.is_empty());
    }

    #[test]
    fn test_ordering_fields_rejects_multiple() {
        let hudi_configs = HudiConfigs::new(vec![
            (HudiTableConfig::PopulatesMetaFields.as_ref(), "true"),
            (HudiTableConfig::OrderingFields.as_ref(), "ts,seq"),
        ]);
        assert!(matches!(
            hudi_configs
                .get(HudiTableConfig::OrderingFields)
                .unwrap_err(),
            ConfigError::UnsupportedValue(_)
        ));
    }
}
