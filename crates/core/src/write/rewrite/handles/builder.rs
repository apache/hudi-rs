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

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;

use arrow::compute::can_cast_types;
use arrow_schema::{DataType, SchemaRef};
use object_store::ObjectStore;
use url::Url;

use super::{AppendHandle, CreateHandle, DELETE_FIELD, MergeHandle, StagedWrite, write_error};
use crate::Result;
use crate::config::HudiConfigs;
use crate::config::table::{
    BaseFileFormatValue, HudiTableConfig, TableTypeValue, WRITABLE_TABLE_VERSIONS,
};
use crate::error::CoreError;
use crate::file_group::reader_v2::delete_context::DeleteContext;
use crate::file_group::{base_file::BaseFile, log_file::LogFile};
use crate::metadata::meta_field::MetaField;
use crate::storage::Storage;
use crate::storage::util::absolute_base_uri;
use crate::timeline::util::parse_timeline_format;
use crate::write::file::max_parquet_file_size;
use crate::write::keygen::relative_data_path;
use crate::write::markers::MarkerIoType;
use crate::write::rewrite::validate::{event_time_ordering_fields, validate_merge_options};
use crate::write::{normalize_write_schema, write_cast_error};

/// Configures a write handle over a caller-assigned Hudi file group.
pub struct WriteHandleBuilder<H> {
    base_uri: String,
    options: HashMap<String, String>,
    storage_options: HashMap<String, String>,
    store: Option<Arc<dyn ObjectStore>>,
    schema: Option<SchemaRef>,
    instant: String,
    partition: String,
    file_id: String,
    token: String,
    task_partition: Option<u32>,
    slice: InputSlice,
    log_version: Option<i32>,
    empty_group: bool,
    precombine: bool,
    handle: PhantomData<fn() -> H>,
}

#[derive(Default)]
struct InputSlice {
    base: Option<String>,
    logs: Vec<String>,
}

impl<H> WriteHandleBuilder<H> {
    pub(super) fn new(base_uri: impl Into<String>) -> Self {
        Self {
            base_uri: absolute_base_uri(&base_uri.into()),
            options: HashMap::new(),
            storage_options: HashMap::new(),
            store: None,
            schema: None,
            instant: String::new(),
            partition: String::new(),
            file_id: String::new(),
            token: String::new(),
            task_partition: None,
            slice: InputSlice::default(),
            log_version: None,
            empty_group: false,
            precombine: true,
            handle: PhantomData,
        }
    }

    /// Set the resolved table and write options, as with the file-group reader.
    pub fn with_resolved_options<I, K, V>(mut self, options: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        self.options = options
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.into()))
            .collect();
        self
    }

    /// Set the options used to construct the storage backend.
    pub fn with_storage_options<I, K, V>(mut self, options: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        self.storage_options = options
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.into()))
            .collect();
        self
    }

    /// Use a caller-supplied store. Paths are resolved relative to the base URI.
    pub fn with_object_store(mut self, store: Arc<dyn ObjectStore>) -> Self {
        self.store = Some(store);
        self
    }

    /// Set the resolved table data schema before Hudi adds metadata fields.
    pub fn with_data_schema(mut self, schema: SchemaRef) -> Self {
        self.schema = Some(schema);
        self
    }

    /// Set the requested instant already managed by the caller.
    pub fn with_instant_time(mut self, instant: impl Into<String>) -> Self {
        self.instant = instant.into();
        self
    }

    /// Set the table-relative partition path. Use an empty path for an unpartitioned table.
    pub fn with_partition_path(mut self, partition: impl Into<String>) -> Self {
        self.partition = partition.into();
        self
    }

    /// Set the caller-assigned file-group ID.
    pub fn with_file_id(mut self, file_id: impl Into<String>) -> Self {
        self.file_id = file_id.into();
        self
    }

    /// Set the Java-compatible write token for this task attempt.
    pub fn with_write_token(mut self, token: impl Into<String>) -> Self {
        self.token = token.into();
        self
    }

    /// Set the task partition ID used in the Hudi commit sequence number.
    pub fn with_task_partition_id(mut self, partition: u32) -> Self {
        self.task_partition = Some(partition);
        self
    }

    fn set_slice(&mut self, base_file_path: Option<&str>, log_file_paths: &[&str]) {
        self.slice.base = base_file_path.map(str::to_owned);
        self.slice.logs = log_file_paths
            .iter()
            .map(|path| (*path).to_owned())
            .collect();
    }

    fn resolve(mut self, kind: HandleKind) -> Result<StagedWrite> {
        parse_timeline_format(&self.instant)?;
        validate_component("file ID", &self.file_id)?;
        validate_component("write token", &self.token)?;
        if !self.partition.is_empty() {
            for component in self.partition.split('/') {
                validate_path_segment(component)?;
            }
        }
        let task_partition = self
            .task_partition
            .ok_or_else(|| write_error("missing task partition ID"))?;
        let schema = self
            .schema
            .ok_or_else(|| write_error("missing table data schema"))?;
        self.options.insert(
            HudiTableConfig::BasePath.as_ref().to_owned(),
            self.base_uri.clone(),
        );
        let configs = Arc::new(HudiConfigs::new(&self.options));
        let version: isize = configs.get(HudiTableConfig::TableVersion)?.into();
        let table_type: String = configs.get(HudiTableConfig::TableType)?.into();
        let table_type: TableTypeValue = table_type.parse()?;
        if !WRITABLE_TABLE_VERSIONS.contains(&version) {
            return Err(CoreError::Unsupported(format!(
                "staged writes support table versions 8 and 9, got {version}"
            )));
        }
        if !configs
            .try_get(HudiTableConfig::PopulatesMetaFields)?
            .is_some_and(bool::from)
        {
            return Err(CoreError::Unsupported(
                "staged writes require hoodie.populate.meta.fields=true".into(),
            ));
        }
        validate_merge_options(&self.options)?;
        for key in [
            "hoodie.allow.operation.metadata.field",
            "hoodie.metadata.streaming.write.enabled",
            "hoodie.schema.on.read.enable",
        ] {
            if let Some(value) = self.options.get(key) {
                match value.to_ascii_lowercase().as_str() {
                    "false" => {}
                    "true" => {
                        return Err(CoreError::Unsupported(format!(
                            "staged writes do not support {key}=true"
                        )));
                    }
                    _ => {
                        return Err(CoreError::InvalidValue(format!("invalid {key} '{value}'")));
                    }
                }
            }
        }
        if let Some((field, _)) = DeleteContext::get_custom_delete_marker(&self.options)? {
            return Err(CoreError::Unsupported(format!(
                "staged writes do not support custom delete marker field '{field}'"
            )));
        }
        if self
            .options
            .contains_key("hoodie.table.partial.update.mode")
        {
            return Err(CoreError::Unsupported(
                "staged writes do not support hoodie.table.partial.update.mode".into(),
            ));
        }
        if self
            .options
            .get("hoodie.table.cdc.enabled")
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        {
            return Err(CoreError::Unsupported(
                "staged writes do not generate supplemental CDC logs".into(),
            ));
        }
        if BaseFileFormatValue::resolve_from_configs(&configs, None)?
            != BaseFileFormatValue::Parquet
        {
            return Err(CoreError::Unsupported(
                "staged writes require Parquet base files".into(),
            ));
        }
        let mut field_names = std::collections::HashSet::new();
        for field in schema.fields() {
            let name = field.name();
            if MetaField::is_meta_field(name) || !field_names.insert(name) {
                return Err(CoreError::Schema(format!(
                    "invalid or duplicate write data field '{name}'"
                )));
            }
            if name == DELETE_FIELD && field.data_type() != &DataType::Boolean {
                return Err(CoreError::Schema(format!(
                    "'{DELETE_FIELD}' must be Boolean"
                )));
            }
        }

        let stored = Arc::new(normalize_write_schema(&schema, version)?);
        for (input, stored) in schema.fields().iter().zip(stored.fields()) {
            let to = stored.data_type();
            if to != input.data_type() && !can_cast_types(input.data_type(), to) {
                return Err(write_cast_error(input, to, "no cast exists"));
            }
        }

        let (base, logs) = self.slice.parse(&self.partition, &self.file_id)?;
        let file_name = match kind {
            HandleKind::Create => {
                format!("{}_{}_{}.parquet", self.file_id, self.token, self.instant)
            }
            HandleKind::Merge => {
                if table_type != TableTypeValue::CopyOnWrite || !logs.is_empty() {
                    return Err(CoreError::Unsupported(
                        "MergeHandle requires a COW base slice without log files".into(),
                    ));
                }
                let token = if self.empty_group {
                    if base.is_some() {
                        return Err(write_error(
                            "MergeHandle for an empty file group takes no base file",
                        ));
                    }
                    self.token.clone()
                } else {
                    let base = base
                        .as_ref()
                        .ok_or_else(|| write_error("MergeHandle requires a base file"))?;
                    if base.commit_time > self.instant {
                        return Err(write_error(format!(
                            "base file from instant '{}' is newer than write instant '{}'",
                            base.commit_time, self.instant
                        )));
                    }
                    merge_token(base, &self.instant, &self.token)?
                };
                format!("{}_{token}_{}.parquet", self.file_id, self.instant)
            }
            HandleKind::Append(version) => {
                if table_type != TableTypeValue::MergeOnRead {
                    return Err(CoreError::Unsupported(
                        "AppendHandle requires a MOR table".into(),
                    ));
                }
                if let Some(format) = self.options.get("hoodie.logfile.data.block.format")
                    && !format.eq_ignore_ascii_case("parquet")
                {
                    return Err(CoreError::Unsupported(format!(
                        "AppendHandle supports Parquet log data blocks, got '{format}'"
                    )));
                }
                format!(
                    ".{}_{instant}.log.{version}_{token}",
                    self.file_id,
                    instant = self.instant,
                    token = self.token
                )
            }
        };
        let path = relative_data_path(&self.partition, &file_name);
        if self.slice.base.as_ref() == Some(&path) || self.slice.logs.contains(&path) {
            return Err(write_error(format!(
                "output '{path}' matches an input file"
            )));
        }
        let storage = match self.store {
            Some(store) => {
                let base_url = Url::parse(&self.base_uri).map_err(|e| {
                    CoreError::InvalidValue(format!(
                        "invalid table base URI '{}': {e}",
                        self.base_uri
                    ))
                })?;
                Storage::new_with_object_store(base_url, store, configs.clone())
            }
            None => Storage::new(Arc::new(self.storage_options), configs.clone())?,
        };
        let ordering = if matches!(kind, HandleKind::Create) {
            Vec::new()
        } else {
            event_time_ordering_fields(&configs)?
        };
        let limit = kind.size_limit(&configs)?;
        Ok(StagedWrite {
            storage,
            configs,
            input: schema,
            schema: stored,
            instant: self.instant,
            partition: self.partition,
            file_id: self.file_id,
            file_name,
            path,
            task_partition,
            ordering,
            base,
            first_file: logs.is_empty() && self.slice.base.is_none(),
            limit,
            marker_io_type: match kind {
                HandleKind::Merge if self.slice.base.is_some() => MarkerIoType::Merge,
                HandleKind::Create | HandleKind::Merge | HandleKind::Append(_) => {
                    MarkerIoType::Create
                }
            },
            marked: Arc::default(),
        })
    }
}

impl WriteHandleBuilder<CreateHandle> {
    /// Build a base-file writer without creating its output.
    ///
    /// # Errors
    /// Returns an error for invalid inputs or unsupported write options.
    pub fn build(self) -> Result<CreateHandle> {
        CreateHandle::new(self.resolve(HandleKind::Create)?)
    }
}

impl WriteHandleBuilder<MergeHandle> {
    /// Apply upserts and deletes to a COW file group with no committed base
    /// file, instead of rewriting a supplied slice. Use it for the group's
    /// flushes of the instant until one returns a status; a later flush passes
    /// that output as its base file.
    /// The output is the group's first base file under the supplied write token,
    /// so its marker is CREATE, as Java's `FlinkCreateHandle` stores for a new
    /// bucket. Each key keeps its winning operation, and winning deletes are
    /// counted but write nothing.
    pub fn with_empty_file_group(mut self) -> Self {
        self.empty_group = true;
        self
    }

    /// Supply a table-relative base-file path. COW rewrites require an empty log list.
    pub fn with_file_slice(
        mut self,
        base_file_path: Option<&str>,
        log_file_paths: &[&str],
    ) -> Self {
        self.set_slice(base_file_path, log_file_paths);
        self
    }

    /// Build a COW rewrite handle without reading or creating a file.
    ///
    /// # Errors
    /// Returns an error for invalid options or when the supplied slice cannot be rewritten.
    pub fn build(self) -> Result<MergeHandle> {
        self.resolve(HandleKind::Merge).map(MergeHandle::new)
    }
}

impl WriteHandleBuilder<AppendHandle> {
    /// Whether to reduce each key to its winning operation before writing the
    /// blocks. On by default, which keeps the handle's behavior; off matches
    /// Flink's `write.precombine=false`, Flink's own default outside COW upserts.
    /// When off, every data row goes to the data block and every delete to the
    /// delete block, in input order, and readers merge them. Because the delete
    /// block follows the data block, a key's delete beats its upserts from the
    /// same flush under commit-time ordering, and under event-time ordering
    /// when its ordering value ties a later upsert's or is null. This holds for
    /// file group reader version 2, the default; version 1 can resolve such
    /// ties differently.
    pub fn with_precombine(mut self, enabled: bool) -> Self {
        self.precombine = enabled;
        self
    }

    /// Supply table-relative input paths. Omit this for the first log file of a group.
    pub fn with_file_slice(
        mut self,
        base_file_path: Option<&str>,
        log_file_paths: &[&str],
    ) -> Self {
        self.set_slice(base_file_path, log_file_paths);
        self
    }

    /// Set the positive log-file version, starting at 1 and increasing on rollover.
    pub fn with_log_version(mut self, version: i32) -> Self {
        self.log_version = Some(version);
        self
    }

    /// Build a log-file handle without reading or creating a file.
    ///
    /// # Errors
    /// Returns an error for invalid options, log version, or input paths.
    pub fn build(self) -> Result<AppendHandle> {
        let version = self
            .log_version
            .filter(|v| *v > 0)
            .ok_or_else(|| write_error("a positive log version is required"))?;
        let precombine = self.precombine;
        let staged = self.resolve(HandleKind::Append(version))?;
        Ok(AppendHandle::new(staged, version, precombine))
    }
}

#[derive(Clone, Copy)]
enum HandleKind {
    Create,
    Merge,
    Append(i32),
}

impl HandleKind {
    fn size_limit(self, configs: &HudiConfigs) -> Result<usize> {
        match self {
            Self::Create => {
                Ok(usize::try_from(max_parquet_file_size(configs)).unwrap_or(usize::MAX))
            }
            Self::Merge => Ok(usize::MAX),
            Self::Append(_) => {
                let key = "hoodie.logfile.max.size";
                match configs.get_raw(key) {
                    None => Ok(1024 * 1024 * 1024),
                    Some(value) => value
                        .parse::<usize>()
                        .ok()
                        .filter(|size| *size > 0)
                        .ok_or_else(|| {
                            CoreError::InvalidValue(format!(
                                "{key} must be a positive size, got '{value}'"
                            ))
                        }),
                }
            }
        }
    }
}

impl InputSlice {
    fn parse(&self, partition: &str, file_id: &str) -> Result<(Option<BaseFile>, Vec<LogFile>)> {
        let base = self
            .base
            .as_deref()
            .map(|path| {
                let name = slice_name(path, partition)?;
                let base: BaseFile = name.parse()?;
                if base.file_name() != name
                    || base.extension != "parquet"
                    || base.file_id != file_id
                {
                    return Err(write_error(format!(
                        "invalid base file '{path}' for group '{file_id}'"
                    )));
                }
                parse_timeline_format(&base.commit_time)?;
                Ok(base)
            })
            .transpose()?;
        let logs = self
            .logs
            .iter()
            .map(|path| {
                let name = slice_name(path, partition)?;
                let log: LogFile = name.parse()?;
                if log.file_name() != name || log.extension != "log" || log.file_id != file_id {
                    return Err(write_error(format!(
                        "invalid log file '{path}' for group '{file_id}'"
                    )));
                }
                parse_timeline_format(&log.delta_commit_time)?;
                Ok(log)
            })
            .collect::<Result<_>>()?;
        Ok((base, logs))
    }
}

fn slice_name<'a>(path: &'a str, partition: &str) -> Result<&'a str> {
    let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
    validate_path_segment(name)?;
    if parent != partition || (partition.is_empty() && path != name) {
        return Err(write_error(format!(
            "input '{path}' is outside partition '{partition}'"
        )));
    }
    Ok(name)
}

fn validate_component(kind: &str, value: &str) -> Result<()> {
    validate_path_segment(value)?;
    if value
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || c == b'-')
    {
        Ok(())
    } else {
        Err(write_error(format!("invalid {kind} '{value}'")))
    }
}

fn validate_path_segment(value: &str) -> Result<()> {
    if value.is_empty() || matches!(value, "." | "..") || value.contains(['/', '\\', '\0']) {
        return Err(write_error(format!(
            "invalid relative path segment '{value}'"
        )));
    }
    Ok(())
}

fn merge_token(base: &BaseFile, instant: &str, token: &str) -> Result<String> {
    if base.commit_time != instant {
        return Ok(token.to_owned());
    }
    let invalid = || {
        write_error(format!(
            "same-instant base '{}' was staged with another or invalid write token",
            base.file_name()
        ))
    };
    let roll = if base.write_token == token {
        0
    } else {
        base.write_token
            .strip_prefix(token)
            .and_then(|rest| rest.strip_prefix('-'))
            .and_then(|n| n.parse::<u32>().ok())
            .and_then(|n| n.checked_add(1))
            .ok_or_else(invalid)?
    };
    Ok(format!("{token}-{roll}"))
}
