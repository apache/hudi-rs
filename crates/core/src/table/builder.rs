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

//! [`TableBuilder`] opens a [`Table`] with options.

use chrono::{DateTime, Utc};
use object_store::ObjectStore;
use paste::paste;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use crate::Result;
use crate::config::error::ConfigError;
use crate::config::properties::parse_properties;
use crate::config::read::{HudiReadConfig, ReadConfigScope};
use crate::config::table::HudiTableConfig;
use crate::config::util::{parse_data_for_options, split_hudi_options_from_others};
use crate::config::{ConfigParser, HUDI_CONF_DIR, HudiConfigs};
use crate::error::CoreError;
use crate::storage::Storage;
use crate::storage::error::StorageError;
use crate::storage::util::absolute_base_uri;
use crate::table::Table;
use crate::table::fs_view::FileSystemView;
use crate::table::validation::validate_configs;
use crate::timeline::Timeline;
use crate::timeline::loader::{PrelistedTimeline, layout_two_active_timeline_dir};
use crate::util::collection::extend_if_absent;

/// Builder that opens an existing [`Table`] with options.
///
/// `with_hudi_option(s)` set Hudi configs, `with_storage_option(s)` set storage options, and
/// `with_option(s)` take either, routing keys that start with `hoodie.` to Hudi configs.
/// [`OptionResolver::resolve_options`] describes how these combine with the table's own configs.
#[derive(Debug, Clone)]
pub struct TableBuilder {
    option_resolver: OptionResolver,
    /// A `Storage` of the table this one belongs to, whose object store the new
    /// table reuses when it resolves the same storage options, or whatever the
    /// options are when that store was injected.
    shared_storage: Option<Arc<Storage>>,
    /// A caller-supplied store every read and write of the table goes through.
    object_store: Option<Arc<dyn ObjectStore>>,
}

/// Controls whether user-provided options are checked against persisted table properties.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConflictCheck {
    /// Reject user options that conflict with values in `hoodie.properties`.
    Enforce,
    /// Skip conflict validation; persisted properties take precedence.
    Skip,
}

/// Resolver for options including Hudi options, storage options, and generic options.
#[derive(Debug, Clone)]
pub struct OptionResolver {
    /// The table's base URI.
    pub base_uri: String,
    /// Hudi configs (`hoodie.*`).
    pub hudi_options: HashMap<String, String>,
    /// Storage options, such as cloud credentials.
    pub storage_options: HashMap<String, String>,
    /// Options not yet split into Hudi configs and storage options.
    pub options: HashMap<String, String>,
}

macro_rules! impl_with_options {
    ($struct_name:ident, $($field:ident, $singular:ident),+) => {
        impl $struct_name {
            $(
                paste! {
                    #[doc = "Add " $singular " to the builder."]
                    #[doc = "Subsequent calls overwrite the previous values if the key already exists."]
                    pub fn [<with_ $singular>]<K, V>(mut self, k: K, v: V) -> Self
                    where
                        K: AsRef<str>,
                        V: Into<String>,
                    {
                        let option_resolver = &mut self.option_resolver;
                        option_resolver.$field.insert(k.as_ref().to_string(), v.into());
                        self
                    }

                    #[doc = "Add " $field " to the builder."]
                    #[doc = "Subsequent calls overwrite the previous values if the key already exists."]
                    pub fn [<with_ $field>]<I, K, V>(mut self, options: I) -> Self
                    where
                        I: IntoIterator<Item = (K, V)>,
                        K: AsRef<str>,
                        V: Into<String>,
                    {
                        let option_resolver = &mut self.option_resolver;
                        option_resolver.$field.extend(options.into_iter().map(|(k, v)| (k.as_ref().to_string(), v.into())));
                        self
                    }
                }
            )+
        }
    };
}

impl_with_options!(
    TableBuilder,
    hudi_options,
    hudi_option,
    storage_options,
    storage_option,
    options,
    option
);

impl TableBuilder {
    /// Create Hudi table builder from base table uri.
    ///
    /// A relative local path is resolved against the current directory here, once.
    pub fn from_base_uri(base_uri: &str) -> Self {
        let option_resolver = OptionResolver::new(base_uri);
        TableBuilder {
            option_resolver,
            shared_storage: None,
            object_store: None,
        }
    }

    /// Do all of the table's I/O through `store` instead of a store built from
    /// the storage options.
    ///
    /// This is for a caller that already has its own I/O layer, such as a file
    /// cache or its own credentials. Reads (`hoodie.properties`, the timeline,
    /// listings, the metadata table, base and log files) and writes (upserts,
    /// deletes, rollbacks, archival, metadata table updates and compaction, a
    /// background one included) all go through `store`. Storage options and
    /// per-reader storage overrides then do not change where I/O goes.
    ///
    /// The base URI may use any scheme, including one `object_store` does not
    /// recognise. On Windows the scheme needs two or more characters, because
    /// one letter and a colon start a local path. For each object, `store`
    /// receives the object URL's path as `ObjPath::from_url_path(url.path())`
    /// gives it, that is the full URL path without its leading `/`:
    /// `a/b/.hoodie/hoodie.properties` for a table at `s3://bucket/a/b`, and
    /// `container/t/...` for a path-style URL such as
    /// `https://acct.blob.core.windows.net/container/t`. `hudi-defaults.conf`
    /// (under `HUDI_CONF_DIR`, or `/etc/hudi/conf`) is a local file, so opening
    /// the table reads it from the local filesystem, not through `store`.
    ///
    /// Only this Rust API exposes injection: the DataFusion provider, the
    /// Python and C++ bindings and the C ABI do not.
    pub fn with_object_store(mut self, store: Arc<dyn ObjectStore>) -> Self {
        self.object_store = Some(store);
        self
    }

    /// Build the table's storage from `storage`, so a table that belongs to
    /// another (a metadata table to its data table, or the handle an async
    /// compaction task opens on the same table) shares its object store.
    pub(crate) fn with_shared_storage(mut self, storage: Arc<Storage>) -> Self {
        self.shared_storage = Some(storage);
        self
    }

    /// Resolves the options, validates the table configs, and loads the timeline.
    ///
    /// Read configs that select which read to perform (query type and timestamps) are dropped
    /// with a warning; pass them in [`ReadOptions`](crate::table::ReadOptions) instead.
    ///
    /// # Errors
    ///
    /// Fails, among other cases, when `.hoodie/hoodie.properties` cannot be read, or the table
    /// configs are invalid or unsupported (for example a table version other than 6, 8, or 9),
    /// or when a user-provided option conflicts with a persisted table property.
    ///
    /// Options are resolved on a copy of this builder's state, so the builder itself is left
    /// unchanged and may be reused; each call re-reads `hoodie.properties`.
    pub async fn build(&mut self) -> Result<Table> {
        let shared_storage = self.resolve_shared_storage()?;
        let mut option_resolver = self.option_resolver.clone();
        crate::util::boxed(Self::build_with_resolver(
            &mut option_resolver,
            shared_storage.as_deref(),
            ConflictCheck::Enforce,
        ))
        .await
    }

    /// Reopens a table from resolved options for internal background work.
    ///
    /// Skips checking the supplied options against `hoodie.properties`: they were resolved
    /// when this table was opened, so a property changed since then must not fail the reopen.
    pub(crate) async fn build_with_resolved_options(&mut self) -> Result<Table> {
        let shared_storage = self.resolve_shared_storage()?;
        let mut option_resolver = self.option_resolver.clone();
        Self::build_with_resolver(
            &mut option_resolver,
            shared_storage.as_deref(),
            ConflictCheck::Skip,
        )
        .await
    }

    fn resolve_shared_storage(&self) -> Result<Option<Arc<Storage>>> {
        Ok(match &self.object_store {
            Some(store) => {
                let configs = HudiConfigs::new([(
                    HudiTableConfig::BasePath,
                    self.option_resolver.base_uri.as_str(),
                )]);
                let base_url = Storage::base_url_of(&configs)?;
                Some(Storage::new_with_object_store(
                    base_url,
                    store.clone(),
                    Arc::new(configs),
                ))
            }
            None => self.shared_storage.clone(),
        })
    }

    async fn build_with_resolver(
        option_resolver: &mut OptionResolver,
        shared_storage: Option<&Storage>,
        conflict_check: ConflictCheck,
    ) -> Result<Table> {
        let (storage, prelisted_timeline) = option_resolver
            .resolve_options_with_timeline_listing(shared_storage, conflict_check)
            .await?;

        // A read config is dropped from the table's own configs only when it
        // selects WHICH read to perform — those are meaningful per call, and one
        // baked at table level would silently redirect every later read. The rest
        // describe HOW to read (which file group reader version, read-optimized,
        // batch size) and are exactly the kind of thing an operator sets once, in
        // `hoodie.properties` or `hudi-defaults.conf`; keeping them makes a
        // table-level setting the default that `ReadOptions` then overrides.
        //
        // Dropping them all — which a `hoodie.read.` prefix test did — meant
        // `hoodie.read.file.group.reader.version` never reached the reader, so
        // the strict version parse it exists to protect could not fire and a typo
        // read with the other version after all.
        let hudi_configs = Arc::from(HudiConfigs::new(
            option_resolver
                .hudi_options
                .iter()
                .filter(|(key, _)| Self::keep_at_table_level(key)),
        ));
        // `Table::table_name` and `Table::table_type` return no `Result`, so a table must not
        // open without them, even when validation is skipped.
        hudi_configs.validate(HudiTableConfig::TableName)?;
        hudi_configs.validate(HudiTableConfig::TableType)?;

        let storage_options = Arc::from(option_resolver.storage_options.clone());
        let storage = storage.derive(storage_options.clone(), hudi_configs.clone())?;

        let timeline =
            Timeline::new_from_storage(hudi_configs.clone(), storage.clone(), prelisted_timeline)
                .await?;

        let file_system_view = FileSystemView::new(hudi_configs.clone(), storage.clone());

        Ok(Table {
            hudi_configs,
            storage_options,
            storage,
            timeline,
            file_system_view,
            cached_metadata_table: std::sync::Arc::new(tokio::sync::OnceCell::new()),
            cached_estimator: std::sync::Arc::new(tokio::sync::OnceCell::new()),
            cached_schema_history_check: std::sync::Arc::new(tokio::sync::OnceCell::new()),
            cached_metadata_snapshot: Default::default(),
            cached_metadata_partition_files: Default::default(),
            completed_writes_before_listing: None,
            write_scope: Default::default(),
            committed_file_ids: Default::default(),
            heartbeats: Default::default(),
        })
    }

    /// Whether `key` may live on the table's own configs.
    ///
    /// Anything that is not a read config is kept. A read config is kept when its
    /// [`ReadConfigScope`] says it describes how to read; a per-read-only one is
    /// dropped with a warning, because it was almost certainly meant for
    /// [`ReadOptions`](crate::table::ReadOptions) and would otherwise be ignored
    /// in silence.
    ///
    /// Dropping rather than erroring: `hudi_options` is a merge of the user's
    /// options, `hoodie.properties`, and `hudi-defaults.conf`, so an error here
    /// would make a table unopenable because of a file the caller may not
    /// control.
    fn keep_at_table_level(key: &str) -> bool {
        match HudiReadConfig::scope_of_key(key) {
            None | Some(ReadConfigScope::TableOrRead) => true,
            Some(ReadConfigScope::ReadOnly) => {
                log::warn!(
                    "ignoring '{key}' set at table level: it selects which read to perform, so \
                     it is only meaningful per read — pass it through ReadOptions instead"
                );
                false
            }
        }
    }
}

/// Add storage options from env vars for keys starting with `HOODIE_ENV_` or cloud storage
/// prefixes, without overriding options already present.
///
/// For example: `HOODIE_ENV_fs_DOT_s3a_DOT_access_DOT_key` will be converted to `fs.s3a.access.key`.
///
/// Also supports standard cloud storage env vars like `AWS_ACCESS_KEY_ID`, `GOOGLE_APPLICATION_CREDENTIALS`, `AZURE_STORAGE_ACCOUNT_KEY`, etc.
///
/// [note] All keys will be converted to lowercase.
///
/// A [`Table`](crate::table::Table) resolves its storage options this way, so
/// a caller that builds a store from storage options it was given calls this to
/// get the store the table would build.
pub fn resolve_storage_env_vars(storage_options: &mut HashMap<String, String>) {
    for (env_key, env_value) in std::env::vars() {
        let lower_option_key = if let Some(stripped) = env_key.strip_prefix("HOODIE_ENV_") {
            Some(stripped.replace("_DOT_", ".").to_ascii_lowercase())
        } else if Storage::CLOUD_STORAGE_PREFIXES
            .iter()
            .any(|prefix| env_key.starts_with(prefix))
        {
            Some(env_key.to_ascii_lowercase())
        } else {
            None
        };
        if let Some(key) = lower_option_key {
            storage_options.entry(key).or_insert(env_value);
        }
    }
}

/// Files a timeline listing may hold and still be taken as one LIST page. S3
/// and GCS return at most 1,000 keys a page, subdirectories included, and fetch
/// pages one after another, so a newer file on a later page says nothing about
/// what an earlier page missed. Half a page leaves room for keys the count
/// skips (`.crc` files, subdirectories).
const LIST_SINGLE_PAGE_FILES: usize = 500;

/// Reads `hoodie.table.version` from the table's `.hoodie/hoodie.properties`, without opening
/// the table.
///
/// Opening a table whose version is not in
/// [`READABLE_TABLE_VERSIONS`](crate::table::READABLE_TABLE_VERSIONS) fails (unless config
/// validation is skipped), so this is how a caller learns the version of such a table and
/// decides before opening it. `options` are resolved as [`Table::new_with_options`] resolves
/// them, so storage options (credentials, endpoints) apply; a `hoodie.table.version` among
/// them is ignored, since only the table's own properties say what it is.
///
/// ```no_run
/// use hudi_core::table::{Table, is_table_version_readable, read_table_version};
///
/// # async fn run() -> hudi_core::error::Result<()> {
/// let base_uri = "s3://bucket/table";
/// let version = read_table_version(base_uri, [("aws_region", "us-west-2")]).await?;
/// if is_table_version_readable(version) {
///     let _table = Table::new_with_options(base_uri, [("aws_region", "us-west-2")]).await?;
/// }
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// Fails with [`CoreError::TableNotFound`] when there is no `hoodie.properties` (as
/// [`Table::new`] does), and otherwise when it cannot be read or parsed, or holds no valid
/// `hoodie.table.version`.
pub async fn read_table_version<I, K, V>(base_uri: &str, options: I) -> Result<isize>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    let mut resolver = OptionResolver::new_with_options(base_uri, options);
    let storage = resolver.resolve_storage(None)?;
    let (bytes, _) = read_table_properties_file(&storage).await?;
    let table_properties = parse_properties(&bytes)?;
    let version = HudiConfigs::new(table_properties).get(HudiTableConfig::TableVersion)?;
    Ok(version.into())
}

/// The bytes and last-modified time of `.hoodie/hoodie.properties`, failing with
/// [`CoreError::TableNotFound`] when the file is missing.
async fn read_table_properties_file(storage: &Storage) -> Result<(bytes::Bytes, DateTime<Utc>)> {
    match storage
        .get_file_data_and_last_modified(".hoodie/hoodie.properties")
        .await
    {
        Ok(found) => Ok(found),
        // A backup without the file is a table-config update in progress,
        // not a missing table.
        Err(e @ StorageError::ObjectStoreError(object_store::Error::NotFound { .. }))
            if !storage.exists(".hoodie/hoodie.properties.backup").await? =>
        {
            Err(CoreError::TableNotFound(format!(
                "no Hudi table at '{}': {e}",
                storage.base_url
            )))
        }
        Err(e) => Err(e.into()),
    }
}

impl OptionResolver {
    /// Create a new [OptionResolver] with the given base URI.
    pub fn new(base_uri: &str) -> Self {
        Self {
            base_uri: absolute_base_uri(base_uri),
            hudi_options: HashMap::new(),
            storage_options: HashMap::new(),
            options: HashMap::new(),
        }
    }

    /// Create a new [OptionResolver] with the given base URI and options.
    pub fn new_with_options<I, K, V>(base_uri: &str, options: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let options = options
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_string(), v.into()))
            .collect();
        Self {
            base_uri: absolute_base_uri(base_uri),
            hudi_options: HashMap::new(),
            storage_options: HashMap::new(),
            options,
        }
    }

    /// Resolve all options by combining the ones from hoodie.properties, user-provided options,
    /// env vars, and global Hudi configs. The precedence order is as follows:
    ///
    /// 1. hoodie.properties, except a base path stored there, which is ignored
    /// 2. User-provided options
    ///    - Explicit Hudi options provided by the user
    ///    - Generic options provided by the user
    /// 3. Env vars for storage options
    ///    - With HOODIE_ENV_ prefix
    ///    - Cloud storage options specified via env vars
    /// 4. Global Hudi configs
    ///
    /// Note: an error may occur when 1 and 2 have conflicts.
    pub async fn resolve_options(&mut self) -> Result<()> {
        crate::util::boxed(self.resolve_options_with_storage(None))
            .await
            .map(|_| ())
    }

    /// [`Self::resolve_options`], returning the `Storage` the table properties
    /// were read through, derived from `shared` when given, so the caller can
    /// derive the table's storage from it instead of building another store.
    pub(crate) async fn resolve_options_with_storage(
        &mut self,
        shared: Option<&Storage>,
    ) -> Result<Arc<Storage>> {
        let storage = self.resolve_storage(shared)?;
        self.resolve_hudi_options(storage.clone(), ConflictCheck::Enforce)
            .await?;
        Ok(storage)
    }

    /// [`Self::resolve_options_with_storage`], while listing the layout-2 active
    /// timeline directory concurrently with the `hoodie.properties` read.
    ///
    /// Which directory holds the active timeline is only known once the
    /// properties are read, so the listing is a guess: it is returned only when
    /// it succeeded and is known to postdate the properties that were read, and
    /// the timeline loader uses it only when the resolved configs point at the
    /// same directory. On a layout-1 table it is one unused LIST.
    async fn resolve_options_with_timeline_listing(
        &mut self,
        shared: Option<&Storage>,
        conflict_check: ConflictCheck,
    ) -> Result<(Arc<Storage>, Option<PrelistedTimeline>)> {
        let storage = self.resolve_storage(shared)?;
        let dir = layout_two_active_timeline_dir(&storage.hudi_configs);
        let (resolved, listing) = futures::future::join(
            self.resolve_hudi_options(storage.clone(), conflict_check),
            storage.list_files_with_latest_modified(Some(&dir)),
        )
        .await;
        let properties_last_modified = resolved?;
        let Ok((files, latest_modified)) = listing else {
            return Ok((storage, None));
        };

        // A writer changes the timeline before it rewrites `hoodie.properties`
        // (a layout upgrade migrates the timeline first), so the listing is known
        // to reflect the properties that were read only when it holds a file the
        // store stamped after them. Both times are the store's, so the reader's
        // clock does not enter. The GET's time comes from the `Last-Modified`
        // header, in whole seconds, while a LIST can report milliseconds (GCS,
        // MinIO, R2), so both are compared at whole seconds, where equal times
        // are ambiguous and do not count. A store that keeps no last-modified
        // time reports the Unix epoch, which orders nothing. A listing that may
        // span pages is not one snapshot: see [`LIST_SINGLE_PAGE_FILES`].
        if properties_last_modified <= DateTime::UNIX_EPOCH
            || files.len() >= LIST_SINGLE_PAGE_FILES
            || latest_modified
                .is_none_or(|latest| latest.timestamp() <= properties_last_modified.timestamp())
        {
            return Ok((storage, None));
        }
        let prelisted = PrelistedTimeline {
            base_url: storage.base_url.clone(),
            dir,
            files,
        };
        Ok((storage, Some(prelisted)))
    }

    /// Resolves the user-provided options and env vars, and creates the
    /// [`Storage`] that the Hudi options are then read through, derived from
    /// `shared` when given.
    fn resolve_storage(&mut self, shared: Option<&Storage>) -> Result<Arc<Storage>> {
        self.resolve_user_provided_options();

        // If any user-provided options are intended for cloud storage and in uppercase,
        // convert them to lowercase. This is to allow `object_store` to pick them up.
        self.resolve_env_vars();

        // At this point, we have resolved the storage options needed for accessing the storage layer.
        let storage_options = Arc::new(self.storage_options.clone());
        let hudi_configs = Arc::new(HudiConfigs::new(self.hudi_options.iter()));
        Ok(match shared {
            Some(shared) => shared.derive(storage_options, hudi_configs)?,
            None => Storage::new(storage_options, hudi_configs)?,
        })
    }

    fn resolve_user_provided_options(&mut self) {
        // Insert the base path into hudi options since it is explicitly provided
        self.hudi_options.insert(
            HudiTableConfig::BasePath.as_ref().to_string(),
            self.base_uri.clone(),
        );

        let (generic_hudi_opts, generic_other_opts) =
            split_hudi_options_from_others(self.options.iter());

        // Combine generic options (lower precedence) with explicit options.
        // Note that we treat all non-Hudi options as storage options
        extend_if_absent(&mut self.hudi_options, &generic_hudi_opts);
        extend_if_absent(&mut self.storage_options, &generic_other_opts)
    }

    fn resolve_env_vars(&mut self) {
        resolve_storage_env_vars(&mut self.storage_options);
    }

    /// Returns the last-modified time of `hoodie.properties`.
    async fn resolve_hudi_options(
        &mut self,
        storage: Arc<Storage>,
        conflict_check: ConflictCheck,
    ) -> Result<DateTime<Utc>> {
        let hudi_options = &mut self.hudi_options;
        let properties_last_modified =
            Self::imbue_table_properties(hudi_options, storage, conflict_check).await?;

        // TODO support imbuing Hudi options from env vars HOODIE_ENV.*
        // (see https://hudi.apache.org/docs/next/s3_hoodie)
        // before loading global configs

        Self::imbue_global_hudi_configs_if_absent(hudi_options).await;

        // Validate the resolved Hudi options
        let hudi_configs = HudiConfigs::new(self.hudi_options.iter());
        validate_configs(&hudi_configs)?;
        Ok(properties_last_modified)
    }

    async fn imbue_table_properties(
        options: &mut HashMap<String, String>,
        storage: Arc<Storage>,
        conflict_check: ConflictCheck,
    ) -> Result<DateTime<Utc>> {
        let (bytes, last_modified) = read_table_properties_file(&storage).await?;
        let table_properties = parse_properties(&bytes)?;
        Self::merge_table_properties(options, table_properties, conflict_check)?;
        Ok(last_modified)
    }

    fn merge_table_properties(
        options: &mut HashMap<String, String>,
        mut table_properties: HashMap<String, String>,
        conflict_check: ConflictCheck,
    ) -> Result<()> {
        // The path the caller opened is the base path. A stored one would send
        // every later read and write to whatever table it names.
        table_properties.remove(HudiTableConfig::BasePath.as_ref());

        if conflict_check == ConflictCheck::Enforce {
            Self::validate_no_conflicts_with_table_properties(options, &table_properties)?;
        }

        // Overlay persisted values on user options; writer-managed metadata may differ.
        options.extend(table_properties);

        Ok(())
    }

    /// Persisted metadata table keys that `HudiTableConfig` does not model, such as
    /// `hoodie.table.metadata.partitions.inflight`. Writers update them while building metadata
    /// partitions, so a differing user value is not a conflict. The modeled writer-changeable
    /// configs are exempted separately in [`Self::is_exempt`].
    fn is_writer_managed_key(key: &str) -> bool {
        key.starts_with("hoodie.table.metadata.")
    }

    /// The key and value under which `config` is persisted: the primary key if present, else
    /// the first alias present, mirroring [`ConfigParser::resolve_raw_value`].
    fn persisted_entry<'a, 'b>(
        config: &'a HudiTableConfig,
        table_properties: &'b HashMap<String, String>,
    ) -> Option<(&'a str, &'b str)> {
        std::iter::once(config.as_ref())
            .chain(config.aliases().iter().map(|alias| alias.key))
            .find_map(|key| table_properties.get(key).map(|value| (key, value.as_str())))
    }

    /// Configs whose user value may legitimately differ from the persisted one.
    ///
    /// - `BasePath`, `Checksum` and `CreateSchema` are supplied by the builder or derived.
    /// - `MetadataTableEnabled` and `MetadataTablePartitions` are changed by writers.
    /// - `DatabaseName` is exempt only while the persisted value is empty (i.e. unset).
    fn is_exempt(config: &HudiTableConfig, table_raw: &str) -> bool {
        match config {
            HudiTableConfig::BasePath
            | HudiTableConfig::Checksum
            | HudiTableConfig::CreateSchema
            | HudiTableConfig::MetadataTableEnabled
            | HudiTableConfig::MetadataTablePartitions => true,
            HudiTableConfig::DatabaseName => table_raw.trim().is_empty(),
            _ => false,
        }
    }

    /// Collect conflicts for persisted properties, including aliases and untyped keys.
    fn validate_no_conflicts_with_table_properties(
        user_options: &HashMap<String, String>,
        table_properties: &HashMap<String, String>,
    ) -> Result<()> {
        use strum::IntoEnumIterator;
        let configs: Vec<HudiTableConfig> = HudiTableConfig::iter().collect();
        let mut conflicts = Vec::new();

        // Modeled configs: compare parsed values, falling back to a trimmed,
        // case-insensitive comparison of the raw strings when either side fails to parse.
        for config in &configs {
            let Some((table_key, table_raw)) = Self::persisted_entry(config, table_properties)
            else {
                continue;
            };
            if Self::is_exempt(config, table_raw) {
                continue;
            }

            // The only error is `NotFound`: the user did not set this config.
            let Ok(user_raw) = config.resolve_raw_value(user_options) else {
                continue;
            };
            let same = match (
                config.parse_value(user_options),
                config.parse_value(table_properties),
            ) {
                (Ok(user), Ok(table)) => user == table,
                _ => user_raw.trim().eq_ignore_ascii_case(table_raw.trim()),
            };
            if !same {
                conflicts.push((
                    table_key.to_string(),
                    user_raw.to_string(),
                    table_raw.to_string(),
                ));
            }
        }

        // Keys that `HudiTableConfig` does not model: compare the raw strings. Read configs are
        // not table configs, so a persisted one is a default rather than a conflict source.
        let modeled_keys: HashSet<&str> = configs
            .iter()
            .flat_map(|config| {
                std::iter::once(config.as_ref()).chain(config.aliases().iter().map(|a| a.key))
            })
            .collect();
        for (key, table_raw) in table_properties {
            if modeled_keys.contains(key.as_str())
                || Self::is_writer_managed_key(key)
                || HudiReadConfig::scope_of_key(key).is_some()
            {
                continue;
            }
            if let Some(user_raw) = user_options.get(key)
                && user_raw != table_raw
                && !(crate::write::heartbeat::is_failed_writes_policy_key(key)
                    && user_raw.eq_ignore_ascii_case(table_raw))
            {
                conflicts.push((key.clone(), user_raw.clone(), table_raw.clone()));
            }
        }
        if let Some([(passed_key, user_raw), (key, table_raw)]) =
            crate::write::heartbeat::overridden_policy(user_options, table_properties)
        {
            conflicts.push((
                format!("{key} (passed as {passed_key})"),
                user_raw.to_string(),
                table_raw.to_string(),
            ));
        }

        if !conflicts.is_empty() {
            conflicts.sort();
            let details = conflicts
                .into_iter()
                .map(|(key, user, persisted)| {
                    format!("{key}: user '{user}', persisted '{persisted}'")
                })
                .collect::<Vec<_>>()
                .join("; ");
            return Err(ConfigError::ConflictingTableProperties(details).into());
        }
        Ok(())
    }

    /// `hudi-defaults.conf` is a local file, so it is read from the local
    /// filesystem rather than through the table's object store, which would
    /// look for it in the table's bucket.
    async fn imbue_global_hudi_configs_if_absent(options: &mut HashMap<String, String>) {
        let global_config_path = std::env::var(HUDI_CONF_DIR)
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("/etc/hudi/conf"))
            .join("hudi-defaults.conf");

        // On a tokio runtime the read goes to the blocking pool, so a slow
        // config mount cannot stall a worker; a caller with no runtime reads in
        // place.
        let read = match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let path = global_config_path.clone();
                runtime
                    .spawn_blocking(move || std::fs::read(path))
                    .await
                    .ok()
                    .and_then(Result::ok)
            }
            Err(_) => std::fs::read(&global_config_path).ok(),
        };
        if let Some(bytes) = read
            && let Ok(global_configs) = parse_data_for_options(&bytes.into(), " \t=")
        {
            let policy_is_set = options
                .keys()
                .any(|key| crate::write::heartbeat::is_failed_writes_policy_key(key));
            for (key, value) in global_configs {
                if policy_is_set && crate::write::heartbeat::is_failed_writes_policy_key(&key) {
                    continue;
                }
                if key.starts_with("hoodie.") && !options.contains_key(&key) {
                    options.insert(key.to_string(), value.to_string());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::recording::{
        RequestKind, record_storage_requests, record_storage_requests_around_first_list,
    };
    use hudi_test::SampleTable;
    use hudi_test::util::EnvVarGuard;
    use serial_test::serial;

    fn create_table_builder() -> TableBuilder {
        let option_resolver = OptionResolver::new("test_uri");
        TableBuilder {
            option_resolver,
            shared_storage: None,
            object_store: None,
        }
    }

    /// Slices are read concurrently, so rows are compared in key order.
    fn sorted_by_record_key(
        batches: Vec<arrow::array::RecordBatch>,
    ) -> Result<arrow::array::RecordBatch> {
        use arrow::compute::{concat_batches, sort_to_indices, take_record_batch};
        let batch = concat_batches(&batches[0].schema(), &batches)?;
        let keys = batch.column_by_name("_hoodie_record_key").unwrap();
        Ok(take_record_batch(
            &batch,
            &sort_to_indices(keys, None, None)?,
        )?)
    }

    /// The store serves the table under whatever scheme the caller gives it,
    /// including one `object_store` cannot build a store for.
    #[tokio::test]
    async fn test_with_object_store_any_scheme_reads_through_the_store() -> Result<()> {
        use crate::table::ReadOptions;
        use hudi_test::QuickstartTripsTable;
        use object_store::local::LocalFileSystem;

        let fixture = QuickstartTripsTable::V8Trips8I3U1D.url_to_mor_avro();
        let expected = sorted_by_record_key(
            Table::new(fixture.as_str())
                .await?
                .read(&ReadOptions::new())
                .await?,
        )?;
        for scheme in ["testfs", "s3"] {
            let base_uri = format!("{scheme}://host{}", fixture.path());
            let table = TableBuilder::from_base_uri(&base_uri)
                .with_object_store(Arc::new(LocalFileSystem::new()))
                .build()
                .await?;
            assert!(table.is_metadata_table_enabled());
            let actual = sorted_by_record_key(table.read(&ReadOptions::new()).await?)?;
            assert!(
                table.cached_metadata_table.initialized(),
                "{base_uri}: the plan must have opened the metadata table"
            );
            assert_eq!(actual, expected, "{base_uri}");
        }
        Ok(())
    }

    /// Every read of a table opened through `with_object_store`, the metadata
    /// table's included, goes through the given store, and no other store is
    /// built. The storage option makes the derived options differ from the
    /// injected `Storage`'s empty ones, so reuse must come from the store being
    /// injected, not from equal options.
    ///
    /// The store counter is thread-local, which holds on the current-thread
    /// runtime `#[tokio::test]` uses.
    #[tokio::test]
    async fn with_object_store_serves_every_read_and_builds_no_other_store() -> Result<()> {
        use crate::storage::counting::CountingObjectStore;
        use crate::storage::object_stores_built;
        use crate::table::ReadOptions;
        use hudi_test::QuickstartTripsTable;
        use object_store::local::LocalFileSystem;

        let base_uri = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
        let expected_table = Table::new(&base_uri).await?;
        let expected = sorted_by_record_key(expected_table.read(&ReadOptions::new()).await?)?;

        let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
        let before = object_stores_built();
        let table = TableBuilder::from_base_uri(&base_uri)
            .with_storage_option("aws_region", "us-west-2")
            .with_object_store(store.clone())
            .build()
            .await?;
        let after_open = (counts.gets(), counts.heads());
        assert!(after_open.0 > 0, "hoodie.properties and the timeline");
        assert!(counts.lists() > 0, "the timeline listing");

        assert!(table.is_metadata_table_enabled());
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        assert!(!slices.is_empty());
        assert!(
            table.cached_metadata_table.initialized(),
            "the plan must have opened the metadata table, not fallen back to listing"
        );
        let actual = sorted_by_record_key(table.read(&ReadOptions::new()).await?)?;
        assert_eq!(actual, expected);

        let gets_before_mdt = counts.gets();
        let files = table.read_metadata_table_files_partition_arrow(&[]).await?;
        assert!(files.num_rows() > 0);
        assert!(counts.gets() > gets_before_mdt, "metadata table reads");
        assert_eq!(
            counts.heads(),
            after_open.1,
            "file opens take the size the listing recorded"
        );

        let injected = Arc::as_ptr(&store) as *const ();
        let mdt = table
            .cached_metadata_table
            .get()
            .expect("initialized above");
        for storage in [
            &table.storage,
            &table.timeline.storage,
            &table.file_system_view.storage,
            &mdt.storage,
            &mdt.timeline.storage,
            &mdt.file_system_view.storage,
        ] {
            assert_eq!(
                Arc::as_ptr(&storage.object_store) as *const (),
                injected,
                "{} must read through the injected store",
                storage.base_url
            );
        }
        assert_eq!(
            object_stores_built(),
            before,
            "a table opened with an injected store builds no store of its own"
        );
        Ok(())
    }

    #[test]
    fn test_with_hudi_option() {
        let builder = create_table_builder();

        let updated = builder.with_hudi_option("key", "value").option_resolver;
        assert_eq!(updated.hudi_options["key"], "value")
    }

    #[test]
    fn test_with_hudi_options() {
        let builder = create_table_builder();

        let options = [("key1", "value1"), ("key2", "value2")];
        let updated = builder.with_hudi_options(options).option_resolver;
        assert_eq!(updated.hudi_options["key1"], "value1");
        assert_eq!(updated.hudi_options["key2"], "value2")
    }

    #[test]
    fn test_with_storage_option() {
        let builder = create_table_builder();

        let updated = builder.with_storage_option("key", "value").option_resolver;
        assert_eq!(updated.storage_options["key"], "value")
    }

    #[test]
    fn test_with_storage_options() {
        let builder = create_table_builder();

        let options = [("key1", "value1"), ("key2", "value2")];
        let updated = builder.with_storage_options(options).option_resolver;
        assert_eq!(updated.storage_options["key1"], "value1");
        assert_eq!(updated.storage_options["key2"], "value2");
    }

    #[test]
    fn test_with_option() {
        let builder = create_table_builder();

        let updated = builder.with_option("key", "value").option_resolver;
        assert_eq!(updated.options["key"], "value")
    }

    #[test]
    fn test_with_options() {
        let builder = create_table_builder();

        let options = [("key1", "value1"), ("key2", "value2")];
        let updated = builder.with_options(options).option_resolver;
        assert_eq!(updated.options["key1"], "value1");
        assert_eq!(updated.options["key2"], "value2")
    }

    #[test]
    fn test_builder_resolve_user_provided_options_should_apply_precedence_order() {
        let (base_uri, expected_base_path) = if cfg!(windows) {
            (r"C:\tmp\hudi_data", "file:///C:/tmp/hudi_data")
        } else {
            ("/tmp/hudi_data", "/tmp/hudi_data")
        };
        let mut builder = TableBuilder::from_base_uri(base_uri)
            .with_hudi_option("hoodie.option1", "value1")
            .with_option("hoodie.option2", "'value2")
            .with_hudi_options([
                ("hoodie.option1", "value1-1"),
                ("hoodie.option3", "value3"),
                ("hoodie.option1", "value1-2"),
            ])
            .with_storage_option("AWS_REGION", "us-east-2")
            .with_storage_options([
                ("AWS_REGION", "us-east-1"),
                ("AWS_ENDPOINT", "s3.us-east-1.amazonaws.com"),
            ])
            .with_option("AWS_REGION", "us-west-1")
            .with_options([
                ("hoodie.option3", "value3-1"),
                ("hoodie.option2", "value2-1"),
            ]);

        let resolver = &mut builder.option_resolver;
        resolver.resolve_user_provided_options();

        assert_eq!(resolver.hudi_options.len(), 4);
        assert_eq!(
            resolver.hudi_options["hoodie.base.path"],
            expected_base_path
        );
        assert_eq!(resolver.hudi_options["hoodie.option1"], "value1-2");
        assert_eq!(resolver.hudi_options["hoodie.option2"], "value2-1");
        assert_eq!(resolver.hudi_options["hoodie.option3"], "value3");
        assert_eq!(resolver.storage_options.len(), 2);
        assert_eq!(resolver.storage_options["AWS_REGION"], "us-east-1");
        assert_eq!(
            resolver.storage_options["AWS_ENDPOINT"],
            "s3.us-east-1.amazonaws.com"
        );
    }

    fn map(entries: &[(&str, &str)]) -> HashMap<String, String> {
        entries
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn test_conflict_with_table_property_is_error() {
        let table = map(&[("hoodie.table.type", "COPY_ON_WRITE")]);
        let user = map(&[("hoodie.table.type", "MERGE_ON_READ")]);

        let err =
            OptionResolver::validate_no_conflicts_with_table_properties(&user, &table).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("hoodie.table.type"), "{msg}");
        assert!(msg.contains("MERGE_ON_READ"), "{msg}");
        assert!(msg.contains("COPY_ON_WRITE"), "{msg}");
    }

    #[test]
    fn test_equivalent_spellings_are_not_conflicts() {
        let table = map(&[("hoodie.populate.meta.fields", "true")]);
        let user = map(&[("hoodie.populate.meta.fields", "TRUE")]);
        assert!(OptionResolver::validate_no_conflicts_with_table_properties(&user, &table).is_ok());
    }

    #[test]
    fn test_table_type_aliases_that_parse_equal_are_not_conflicts() {
        let table = map(&[("hoodie.table.type", "COPY_ON_WRITE")]);
        let user = map(&[("hoodie.table.type", "cow")]);
        assert!(OptionResolver::validate_no_conflicts_with_table_properties(&user, &table).is_ok());
    }

    #[test]
    fn test_unparseable_value_that_differs_is_a_conflict() {
        // "maybe" does not parse as a boolean, so the raw-string fallback decides.
        let table = map(&[("hoodie.populate.meta.fields", "true")]);
        let user = map(&[("hoodie.populate.meta.fields", "maybe")]);

        let msg = OptionResolver::validate_no_conflicts_with_table_properties(&user, &table)
            .unwrap_err()
            .to_string();
        assert!(msg.contains("hoodie.populate.meta.fields"), "{msg}");
    }

    #[test]
    fn test_string_configs_are_compared_exactly() {
        let key = "hoodie.table.keygenerator.class";
        let table = map(&[(key, "org.apache.hudi.keygen.SimpleKeyGenerator")]);

        for variant in [
            "org.apache.hudi.keygen.simplekeygenerator",
            " org.apache.hudi.keygen.SimpleKeyGenerator",
        ] {
            let user = map(&[(key, variant)]);
            assert!(
                OptionResolver::validate_no_conflicts_with_table_properties(&user, &table).is_err(),
                "{variant:?} should conflict"
            );
        }
    }

    #[test]
    fn test_conflict_is_detected_through_alias() {
        let alias = HudiTableConfig::OrderingFields.aliases()[0].key;
        let table = map(&[(alias, "ts")]);

        let same = map(&[(HudiTableConfig::OrderingFields.as_ref(), "ts")]);
        assert!(OptionResolver::validate_no_conflicts_with_table_properties(&same, &table).is_ok());

        let different = map(&[(HudiTableConfig::OrderingFields.as_ref(), "other_ts")]);
        assert!(
            OptionResolver::validate_no_conflicts_with_table_properties(&different, &table)
                .is_err()
        );
    }

    #[test]
    fn test_untyped_table_property_conflict_is_detected() {
        let table = map(&[("hoodie.record.merge.mode", "EVENT_TIME_ORDERING")]);
        let user = map(&[("hoodie.record.merge.mode", "COMMIT_TIME_ORDERING")]);
        let err =
            OptionResolver::validate_no_conflicts_with_table_properties(&user, &table).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("hoodie.record.merge.mode"), "{msg}");
        assert!(msg.contains("EVENT_TIME_ORDERING"), "{msg}");
        assert!(msg.contains("COMMIT_TIME_ORDERING"), "{msg}");
    }

    #[test]
    fn test_all_conflicts_are_reported_in_sorted_order() {
        let table = map(&[
            ("hoodie.table.type", "COPY_ON_WRITE"),
            ("hoodie.record.merge.mode", "EVENT_TIME_ORDERING"),
        ]);
        let user = map(&[
            ("hoodie.table.type", "MERGE_ON_READ"),
            ("hoodie.record.merge.mode", "COMMIT_TIME_ORDERING"),
        ]);
        let msg = OptionResolver::validate_no_conflicts_with_table_properties(&user, &table)
            .unwrap_err()
            .to_string();
        assert!(msg.find("hoodie.record.merge.mode") < msg.find("hoodie.table.type"));
    }

    #[test]
    fn test_keys_set_on_one_side_only_do_not_conflict() {
        // `hoodie.table.type` is missing from the user options, and `hoodie.table.name` from
        // the table properties.
        let table = map(&[("hoodie.table.type", "COPY_ON_WRITE")]);
        let user = map(&[("hoodie.table.name", "t")]);
        assert!(OptionResolver::validate_no_conflicts_with_table_properties(&user, &table).is_ok());
    }

    #[test]
    fn test_table_properties_take_precedence_over_exempt_user_options() {
        let mut options = map(&[
            ("hoodie.table.metadata.partitions", "files,record_index"),
            ("hoodie.table.type", "COPY_ON_WRITE"),
        ]);
        let table_properties = map(&[
            ("hoodie.table.metadata.partitions", "files"),
            ("hoodie.table.type", "COPY_ON_WRITE"),
        ]);

        OptionResolver::merge_table_properties(
            &mut options,
            table_properties,
            ConflictCheck::Enforce,
        )
        .unwrap();

        assert_eq!(options["hoodie.table.metadata.partitions"], "files");
    }

    #[test]
    fn test_merge_leaves_options_untouched_on_conflict() {
        let mut options = map(&[("hoodie.table.type", "MERGE_ON_READ")]);
        let table_properties = map(&[("hoodie.table.type", "COPY_ON_WRITE")]);

        assert!(
            OptionResolver::merge_table_properties(
                &mut options,
                table_properties,
                ConflictCheck::Enforce
            )
            .is_err()
        );
        assert_eq!(options["hoodie.table.type"], "MERGE_ON_READ");
    }

    #[test]
    fn test_merge_skip_lets_table_properties_win_without_error() {
        let mut options = map(&[
            ("hoodie.table.type", "MERGE_ON_READ"),
            ("hoodie.base.path", "/opened"),
        ]);
        let table_properties = map(&[
            ("hoodie.table.type", "COPY_ON_WRITE"),
            ("hoodie.base.path", "/stored"),
        ]);

        OptionResolver::merge_table_properties(&mut options, table_properties, ConflictCheck::Skip)
            .unwrap();

        assert_eq!(options["hoodie.table.type"], "COPY_ON_WRITE");
        assert_eq!(options["hoodie.base.path"], "/opened");
    }

    #[test]
    fn test_metadata_and_empty_database_name_are_exempt() {
        let table = map(&[
            ("hoodie.metadata.enable", "false"),
            ("hoodie.table.metadata.partitions", "files"),
            ("hoodie.database.name", ""),
        ]);
        let user = map(&[
            ("hoodie.metadata.enable", "true"),
            ("hoodie.table.metadata.partitions", "files,record_index"),
            ("hoodie.database.name", "analytics"),
        ]);
        assert!(OptionResolver::validate_no_conflicts_with_table_properties(&user, &table).is_ok());
    }

    #[test]
    fn test_non_empty_database_name_conflict_is_detected() {
        let table = map(&[("hoodie.database.name", "sales")]);
        let user = map(&[("hoodie.database.name", "analytics")]);
        let msg = OptionResolver::validate_no_conflicts_with_table_properties(&user, &table)
            .unwrap_err()
            .to_string();
        assert!(msg.contains("hoodie.database.name"), "{msg}");
    }

    #[test]
    fn test_unmodeled_writer_managed_keys_are_exempt() {
        let table = map(&[("hoodie.table.metadata.partitions.inflight", "")]);
        let user = map(&[("hoodie.table.metadata.partitions.inflight", "column_stats")]);
        assert!(OptionResolver::validate_no_conflicts_with_table_properties(&user, &table).is_ok());
    }

    #[test]
    fn test_persisted_read_config_is_not_a_conflict() {
        let key = HudiReadConfig::InputPartitions.as_ref();
        let table = map(&[(key, "4")]);
        let user = map(&[(key, "8")]);
        assert!(OptionResolver::validate_no_conflicts_with_table_properties(&user, &table).is_ok());
    }

    #[test]
    fn test_user_alias_against_persisted_primary_key() {
        let primary = HudiTableConfig::OrderingFields.as_ref();
        let alias = HudiTableConfig::OrderingFields.aliases()[0].key;

        let table = map(&[(primary, "ts")]);
        assert!(
            OptionResolver::validate_no_conflicts_with_table_properties(
                &map(&[(alias, "ts")]),
                &table
            )
            .is_ok()
        );
        assert!(
            OptionResolver::validate_no_conflicts_with_table_properties(
                &map(&[(alias, "other_ts")]),
                &table
            )
            .is_err()
        );
    }

    #[test]
    fn test_persisted_primary_key_takes_precedence_over_alias() {
        let primary = HudiTableConfig::OrderingFields.as_ref();
        let alias = HudiTableConfig::OrderingFields.aliases()[0].key;
        let table = map(&[(primary, "ts"), (alias, "legacy_ts")]);

        assert!(
            OptionResolver::validate_no_conflicts_with_table_properties(
                &map(&[(primary, "ts")]),
                &table
            )
            .is_ok()
        );

        let msg = OptionResolver::validate_no_conflicts_with_table_properties(
            &map(&[(primary, "other_ts")]),
            &table,
        )
        .unwrap_err()
        .to_string();
        assert!(msg.contains(&format!("{primary}:")), "{msg}");
        assert_eq!(msg.matches(&format!("{primary}:")).count(), 1, "{msg}");
        assert!(!msg.contains(&format!("{alias}:")), "{msg}");
    }

    #[tokio::test]
    async fn test_build_rejects_option_conflicting_with_table_properties() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let mut builder = TableBuilder::from_base_uri(base_url.as_str())
            .with_hudi_option("hoodie.table.type", "MERGE_ON_READ");

        let Err(err) = builder.build().await else {
            panic!("a conflicting hoodie.table.type must be rejected");
        };
        let msg = err.to_string();
        assert!(msg.contains("hoodie.table.type"), "{msg}");
        assert!(msg.contains("MERGE_ON_READ"), "{msg}");
        assert!(msg.contains("COPY_ON_WRITE"), "{msg}");
    }

    #[tokio::test]
    async fn test_build_accepts_option_matching_table_properties() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let mut builder = TableBuilder::from_base_uri(base_url.as_str())
            .with_hudi_option("hoodie.table.type", "COPY_ON_WRITE");

        assert!(builder.build().await.is_ok(), "first build");
        assert!(
            builder.build().await.is_ok(),
            "second build on the same builder"
        );
    }

    #[tokio::test]
    async fn test_build_with_resolved_options_skips_conflict_check() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let mut builder = TableBuilder::from_base_uri(base_url.as_str())
            .with_hudi_option("hoodie.table.type", "MERGE_ON_READ");

        assert!(builder.build_with_resolved_options().await.is_ok());
    }

    #[tokio::test]
    async fn test_build_detects_conflict_through_alias() {
        // The fixture persists the ordering field under the legacy
        // `hoodie.table.precombine.field` key.
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let ordering_key = HudiTableConfig::OrderingFields.as_ref();

        let mut same = TableBuilder::from_base_uri(base_url.as_str())
            .with_hudi_option(ordering_key, "longField");
        assert!(same.build().await.is_ok());

        let mut different = TableBuilder::from_base_uri(base_url.as_str())
            .with_hudi_option(ordering_key, "intField");
        assert!(different.build().await.is_err());
    }

    #[test]
    fn test_builder_supplied_and_derived_configs_are_exempt() {
        let table = map(&[
            ("hoodie.base.path", "/persisted/path"),
            ("hoodie.table.checksum", "123"),
            ("hoodie.table.create.schema", "{\"type\":\"record\"}"),
        ]);
        let user = map(&[
            ("hoodie.base.path", "/user/path"),
            ("hoodie.table.checksum", "456"),
            ("hoodie.table.create.schema", "{ \"type\": \"record\" }"),
        ]);
        assert!(OptionResolver::validate_no_conflicts_with_table_properties(&user, &table).is_ok());
    }

    #[test]
    #[serial(env_vars)]
    fn test_resolve_cloud_env_vars_with_hudi_style() {
        let _env = EnvVarGuard::save([
            "HOODIE_ENV_fs_DOT_s3a_DOT_access_DOT_key",
            "HOODIE_ENV_fs_DOT_s3a_DOT_secret_DOT_key",
        ]);
        unsafe {
            std::env::set_var(
                "HOODIE_ENV_fs_DOT_s3a_DOT_access_DOT_key",
                "test_access_key",
            );
            std::env::set_var(
                "HOODIE_ENV_fs_DOT_s3a_DOT_secret_DOT_key",
                "test_secret_key",
            );
        }

        let mut resolver = OptionResolver::new("test_uri");
        resolver.resolve_env_vars();

        assert_eq!(
            resolver.storage_options.get("fs.s3a.access.key"),
            Some(&"test_access_key".to_string())
        );
        assert_eq!(
            resolver.storage_options.get("fs.s3a.secret.key"),
            Some(&"test_secret_key".to_string())
        );
    }

    #[test]
    #[serial(env_vars)]
    fn test_resolve_cloud_env_vars_precedence() {
        let _env = EnvVarGuard::save([
            "HOODIE_ENV_fs_DOT_s3a_DOT_access_DOT_key",
            "AWS_ACCESS_KEY_ID",
        ]);
        unsafe {
            // Test that manually set storage options take precedence over env vars
            std::env::set_var("HOODIE_ENV_fs_DOT_s3a_DOT_access_DOT_key", "env_access_key");
            std::env::set_var("AWS_ACCESS_KEY_ID", "standard_access_key");
        }

        let mut resolver = OptionResolver::new("test_uri");
        resolver.storage_options.insert(
            "fs.s3a.access.key".to_string(),
            "manual_access_key".to_string(),
        );
        resolver.resolve_env_vars();

        assert_eq!(
            resolver.storage_options.get("fs.s3a.access.key"),
            Some(&"manual_access_key".to_string())
        );
    }

    /// Regression test: a read config describing HOW to read must survive onto the
    /// table's own configs; only one selecting WHICH read is dropped.
    ///
    /// Everything under `hoodie.read.` used to be filtered out, so
    /// `hoodie.read.file.group.reader.version` set on the table, in
    /// `hoodie.properties`, or in `hudi-defaults.conf` never reached the file
    /// group reader — and because it never reached the reader, the strict parse
    /// guarding against a typoed version could not fire either.
    #[test]
    fn test_keep_at_table_level_keeps_how_to_read_and_drops_which_read() {
        for config in [
            HudiReadConfig::FileGroupReaderVersion,
            HudiReadConfig::UseReadOptimizedMode,
            HudiReadConfig::MergeUseRecordPositions,
            HudiReadConfig::StreamBatchSize,
            HudiReadConfig::InputPartitions,
            HudiReadConfig::FileSliceReadConcurrency,
        ] {
            assert!(
                TableBuilder::keep_at_table_level(config.as_ref()),
                "{config} describes how to read and must reach the reader"
            );
        }

        for config in [
            HudiReadConfig::QueryType,
            HudiReadConfig::AsOfTimestamp,
            HudiReadConfig::StartTimestamp,
            HudiReadConfig::EndTimestamp,
        ] {
            assert!(
                !TableBuilder::keep_at_table_level(config.as_ref()),
                "{config} selects which read to perform and must not be baked onto the table"
            );
        }

        // Non-read configs are untouched.
        assert!(TableBuilder::keep_at_table_level(
            HudiTableConfig::TableType.as_ref()
        ));
        assert!(TableBuilder::keep_at_table_level(
            "hoodie.memory.merge.max.size"
        ));
    }

    const REQUEST_DELAY: std::time::Duration = std::time::Duration::from_millis(100);

    /// Asserts the opened timeline equals one loaded with no pre-listing.
    async fn assert_timeline_as_listed_on_open(table: &Table) {
        let storage =
            Storage::new(table.storage_options.clone(), table.hudi_configs.clone()).unwrap();
        let listed = Timeline::new_from_storage(table.hudi_configs.clone(), storage, None)
            .await
            .unwrap();
        assert_eq!(table.timeline.completed_commits, listed.completed_commits);
        assert_eq!(table.timeline.pending_instants, listed.pending_instants);
        assert_eq!(
            table.timeline.pending_compactions,
            listed.pending_compactions
        );
        assert_eq!(
            table.timeline.earliest_active_instant,
            listed.earliest_active_instant
        );
    }

    fn set_modified(path: &std::path::Path, time: std::time::SystemTime) {
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(time)
            .unwrap();
    }

    /// The files directly under `dir`, sorted by name; none if it is missing.
    fn files_in(dir: &std::path::Path) -> Vec<PathBuf> {
        let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_file())
            .collect();
        files.sort();
        files
    }

    /// A private copy of `table` whose `hoodie.properties` the store stamped a
    /// day ago and whose timeline files it stamped since, as on a table that has
    /// committed after its properties last changed.
    fn table_with_settled_properties(table: hudi_test::SampleTable) -> hudi_test::FreshTable {
        let base_uri = table.path_to_cow_fresh();
        let hoodie = PathBuf::from(&base_uri).join(".hoodie");
        let now = std::time::SystemTime::now();
        set_modified(
            &hoodie.join("hoodie.properties"),
            now - std::time::Duration::from_secs(86_400),
        );
        for file in files_in(&hoodie.join("timeline")) {
            set_modified(&file, now - std::time::Duration::from_secs(3_600));
        }
        base_uri
    }

    /// Regression test: the active timeline LIST of a layout-2 table overlaps
    /// the `hoodie.properties` GET instead of waiting for it, and is not
    /// repeated once the properties confirm the directory.
    #[tokio::test]
    async fn test_build_lists_layout_two_timeline_while_reading_properties() {
        let base_uri = table_with_settled_properties(hudi_test::SampleTable::V8Nonpartitioned);
        let recording = record_storage_requests(REQUEST_DELAY, false);
        let table = TableBuilder::from_base_uri(&base_uri)
            .build()
            .await
            .unwrap();
        let properties = recording
            .log
            .matching(RequestKind::Get, ".hoodie/hoodie.properties");
        let timeline_lists = recording
            .log
            .matching(RequestKind::List, ".hoodie/timeline");
        drop(recording);

        assert_eq!(properties.len(), 1);
        assert_eq!(timeline_lists.len(), 1, "{timeline_lists:?}");
        assert!(
            timeline_lists[0].start < properties[0].end,
            "the timeline LIST started only after the properties GET ended: \
             {timeline_lists:?} {properties:?}"
        );
        assert!(!table.timeline.completed_commits.is_empty());
        assert_timeline_as_listed_on_open(&table).await;
    }

    /// A layout-1 table ignores the `.hoodie/timeline` listing, whether it
    /// succeeded or failed, and lists `.hoodie`; a layout-2 table
    /// whose listing failed lists its timeline again. The properties are
    /// settled, and the layout-1 table has a stray `.hoodie/timeline` file
    /// newer than them, so a successful listing would be returned for reuse.
    #[tokio::test]
    async fn test_build_ignores_unusable_timeline_listing() {
        for (table, fail_listing) in [
            (hudi_test::SampleTable::V6Nonpartitioned, false),
            (hudi_test::SampleTable::V6Nonpartitioned, true),
            (hudi_test::SampleTable::V8Nonpartitioned, true),
            (hudi_test::SampleTable::V9TxnsSimpleMeta, true),
        ] {
            let base_uri = table_with_settled_properties(table);
            let timeline = PathBuf::from(&base_uri).join(".hoodie/timeline");
            if !timeline.exists() {
                std::fs::create_dir(&timeline).unwrap();
                std::fs::write(timeline.join("not_an_instant"), b"").unwrap();
            }
            let recording = record_storage_requests(REQUEST_DELAY, fail_listing);
            let table = TableBuilder::from_base_uri(&base_uri)
                .build()
                .await
                .unwrap();
            let requests = recording.log.requests();
            drop(recording);

            assert!(
                !table.timeline.completed_commits.is_empty(),
                "{base_uri}: {requests:?}"
            );
            assert_timeline_as_listed_on_open(&table).await;
        }
    }

    /// On a reopen that skips the conflict check, a timeline path given as an
    /// option is overridden by the one in `hoodie.properties`, so the listing
    /// taken of it must not be used even though it holds a file newer than the
    /// properties.
    #[tokio::test]
    async fn test_build_ignores_listing_of_overridden_timeline_path() {
        let base_uri = table_with_settled_properties(hudi_test::SampleTable::V8Nonpartitioned);
        let not_the_timeline = PathBuf::from(&base_uri).join(".hoodie/not_the_timeline");
        std::fs::create_dir(&not_the_timeline).unwrap();
        std::fs::write(not_the_timeline.join("not_an_instant"), b"").unwrap();

        let recording = record_storage_requests(REQUEST_DELAY, false);
        let table = TableBuilder::from_base_uri(&base_uri)
            .with_hudi_option(HudiTableConfig::TimelinePath, "not_the_timeline")
            .build_with_resolved_options()
            .await
            .unwrap();
        let speculative = recording
            .log
            .matching(RequestKind::List, ".hoodie/not_the_timeline");
        drop(recording);

        assert_eq!(speculative.len(), 1);
        assert!(!table.timeline.completed_commits.is_empty());
        assert_timeline_as_listed_on_open(&table).await;
    }

    /// Regression test: a layout upgrade migrates the timeline and only then
    /// rewrites `hoodie.properties`, so a timeline LIST served before the
    /// migration finished must not be used with the upgraded properties that a
    /// GET served after it returns.
    ///
    /// Run with the store's clock in step with this host and a day behind it:
    /// the decision compares the store's timestamps only, so a reader clock far
    /// ahead of the store must not let the partial listing through. Also run
    /// with the migrated files 400 ms older than the properties in the same
    /// second, and the GET reporting whole seconds while the LIST keeps
    /// milliseconds, as on GCS, MinIO or R2.
    #[tokio::test]
    async fn test_build_discards_timeline_listing_older_than_properties() {
        use std::time::Duration;
        let day = Duration::from_secs(86_400);
        for (store_clock_behind, migrated_before_properties, floor_get_last_modified) in [
            (Duration::ZERO, Duration::from_secs(10), false),
            (day, Duration::from_secs(10), false),
            (Duration::ZERO, Duration::from_millis(400), true),
        ] {
            let base_uri = table_with_settled_properties(hudi_test::SampleTable::V8Nonpartitioned);
            let hoodie = PathBuf::from(&base_uri).join(".hoodie");
            let timeline = hoodie.join("timeline");
            let migrated = PathBuf::from(&base_uri).join("migrated_timeline");
            let upgraded_properties = std::fs::read(hoodie.join("hoodie.properties")).unwrap();
            // 900 ms past a whole second, so the migrated files share its second.
            let store_second = (std::time::SystemTime::now() - store_clock_behind)
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let store_now = std::time::UNIX_EPOCH
                + Duration::from_secs(store_second)
                + Duration::from_millis(900);

            // Mid-upgrade: only the first timeline file has been migrated.
            std::fs::create_dir(&migrated).unwrap();
            let files = files_in(&timeline);
            for file in &files {
                set_modified(file, store_now - migrated_before_properties);
            }
            for file in &files[1..] {
                std::fs::rename(file, migrated.join(file.file_name().unwrap())).unwrap();
            }

            let recording = record_storage_requests_around_first_list(
                REQUEST_DELAY,
                floor_get_last_modified,
                move || {
                    for file in files_in(&migrated) {
                        std::fs::rename(&file, timeline.join(file.file_name().unwrap())).unwrap();
                    }
                    let properties = hoodie.join("hoodie.properties");
                    std::fs::write(&properties, upgraded_properties).unwrap();
                    set_modified(&properties, store_now);
                },
            );
            let table = TableBuilder::from_base_uri(&base_uri)
                .build()
                .await
                .unwrap();
            let timeline_lists = recording
                .log
                .matching(RequestKind::List, ".hoodie/timeline");
            drop(recording);

            assert!(
                !table.timeline.completed_commits.is_empty(),
                "store clock behind by {store_clock_behind:?}, migrated \
                 {migrated_before_properties:?} before the properties: the timeline was read \
                 from the listing taken mid-upgrade"
            );
            assert_timeline_as_listed_on_open(&table).await;
            assert_eq!(
                timeline_lists.len(),
                2,
                "migrated {migrated_before_properties:?} before the properties: the listing \
                 taken before the properties rewrite must be listed again: {timeline_lists:?}"
            );
        }
    }

    /// A timeline long enough to span LIST pages is listed again: its pages are
    /// fetched one after another, so a newer file on a later page says nothing
    /// about a migrated file an earlier page missed.
    #[tokio::test]
    async fn test_build_lists_again_a_timeline_that_may_span_pages() {
        let base_uri = table_with_settled_properties(hudi_test::SampleTable::V8Nonpartitioned);
        let timeline = PathBuf::from(&base_uri).join(".hoodie/timeline");
        for i in 0..LIST_SINGLE_PAGE_FILES {
            std::fs::write(timeline.join(format!("not_an_instant_{i}")), b"").unwrap();
        }
        let recording = record_storage_requests(REQUEST_DELAY, false);
        let table = TableBuilder::from_base_uri(&base_uri)
            .build()
            .await
            .unwrap();
        let timeline_lists = recording
            .log
            .matching(RequestKind::List, ".hoodie/timeline");
        drop(recording);

        assert_eq!(timeline_lists.len(), 2, "{timeline_lists:?}");
        assert!(!table.timeline.completed_commits.is_empty());
        assert_timeline_as_listed_on_open(&table).await;
    }

    /// A listing whose files are stamped no later than `hoodie.properties`, as
    /// on a table copied in bulk, cannot be shown to postdate them, so the
    /// timeline is listed again.
    #[tokio::test]
    async fn test_build_lists_again_when_timeline_is_not_newer_than_properties() {
        let base_uri = table_with_settled_properties(hudi_test::SampleTable::V8Nonpartitioned);
        let hoodie = PathBuf::from(&base_uri).join(".hoodie");
        let copied_at = std::time::SystemTime::now() - std::time::Duration::from_secs(3_600);
        set_modified(&hoodie.join("hoodie.properties"), copied_at);
        for file in files_in(&hoodie.join("timeline")) {
            set_modified(&file, copied_at);
        }

        let recording = record_storage_requests(REQUEST_DELAY, false);
        let table = TableBuilder::from_base_uri(&base_uri)
            .build()
            .await
            .unwrap();
        let timeline_lists = recording
            .log
            .matching(RequestKind::List, ".hoodie/timeline");
        drop(recording);

        assert_eq!(timeline_lists.len(), 2, "{timeline_lists:?}");
        assert!(!table.timeline.completed_commits.is_empty());
        assert_timeline_as_listed_on_open(&table).await;
    }

    /// A `hoodie.properties` stamped at the Unix epoch, as a store reports when
    /// it keeps no last-modified time, cannot be ordered against the listing,
    /// so the timeline is listed again even though its files are newer.
    #[tokio::test]
    async fn test_build_lists_again_when_properties_have_no_last_modified_time() {
        let base_uri = table_with_settled_properties(hudi_test::SampleTable::V8Nonpartitioned);
        set_modified(
            &PathBuf::from(&base_uri).join(".hoodie/hoodie.properties"),
            std::time::SystemTime::UNIX_EPOCH,
        );

        let recording = record_storage_requests(REQUEST_DELAY, false);
        let table = TableBuilder::from_base_uri(&base_uri)
            .build()
            .await
            .unwrap();
        let timeline_lists = recording
            .log
            .matching(RequestKind::List, ".hoodie/timeline");
        drop(recording);

        assert_eq!(timeline_lists.len(), 2, "{timeline_lists:?}");
        assert!(!table.timeline.completed_commits.is_empty());
        assert_timeline_as_listed_on_open(&table).await;
    }

    /// A table whose properties cannot be read fails with the same error as
    /// resolving its options alone, not with the failed timeline listing.
    #[tokio::test]
    async fn test_build_without_properties_fails_with_properties_error() {
        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let expected = OptionResolver::new(base_uri)
            .resolve_options()
            .await
            .unwrap_err()
            .to_string();

        let recording = record_storage_requests(REQUEST_DELAY, true);
        let err = TableBuilder::from_base_uri(base_uri)
            .build()
            .await
            .unwrap_err();
        drop(recording);

        assert_eq!(err.to_string(), expected);
        assert!(expected.contains("hoodie.properties"), "{expected}");
    }

    /// Every read config must state a scope, so a new one cannot silently
    /// inherit whatever a prefix rule would have done with its key.
    #[test]
    fn test_every_read_config_declares_a_scope() {
        use strum::IntoEnumIterator;
        for config in HudiReadConfig::iter() {
            assert!(
                HudiReadConfig::scope_of_key(config.as_ref()).is_some(),
                "{config} must be reachable by key lookup for the table-level filter to see it"
            );
        }
    }

    /// A caller with no tokio runtime still gets `hudi-defaults.conf`.
    #[test]
    #[serial(env_vars)]
    fn test_hudi_defaults_are_read_without_a_tokio_runtime() {
        let _env = EnvVarGuard::save([HUDI_CONF_DIR]);
        unsafe {
            std::env::set_var(HUDI_CONF_DIR, "tests/data/hudi_conf_dir");
        }
        let mut options = HashMap::new();
        futures::executor::block_on(OptionResolver::imbue_global_hudi_configs_if_absent(
            &mut options,
        ));
        assert_eq!(options["hoodie.database.name"], "tmpdb");
    }

    /// `hudi-defaults.conf` is read as a local file, so a relative
    /// `HUDI_CONF_DIR` resolves against the working directory.
    #[tokio::test]
    #[serial(env_vars)]
    async fn test_resolve_options_reads_hudi_defaults_from_relative_conf_dir() {
        let base_path = std::fs::canonicalize("tests/data/table_props_partial").unwrap();
        let base_url = url::Url::from_file_path(base_path).unwrap();
        let mut resolver = OptionResolver::new_with_options(
            base_url.as_str(),
            [("hoodie.internal.skip.config.validation", "true")],
        );
        let _env = EnvVarGuard::save([HUDI_CONF_DIR]);
        unsafe {
            std::env::set_var(HUDI_CONF_DIR, "tests/data/hudi_conf_dir");
        }
        resolver.resolve_options().await.unwrap();

        assert_eq!(resolver.hudi_options["hoodie.database.name"], "tmpdb");
        assert_eq!(resolver.hudi_options["hoodie.table.type"], "mor");
    }

    /// The failed-writes policy has two names. One a caller passes under
    /// either name is used, or refused when the table stores one of another
    /// effect under the name that wins; a default never takes its place.
    #[tokio::test]
    #[serial(env_vars)]
    async fn test_failed_writes_policy_passed_under_either_name_is_not_overridden() {
        const CURRENT: &str = "hoodie.clean.failed.writes.policy";
        const OLDER: &str = "hoodie.cleaner.policy.failed.writes";
        let _env = EnvVarGuard::save([HUDI_CONF_DIR]);
        let conf = tempfile::tempdir().unwrap();
        // (stored, default, passed, whether writes detect others, or `None` when opening fails)
        type Setting = (&'static str, &'static str);
        type Case = (Option<Setting>, Option<Setting>, Setting, Option<bool>);
        let cases: [Case; 10] = [
            (Some((CURRENT, "EAGER")), None, (OLDER, "LAZY"), None),
            (Some((CURRENT, "NEVER")), None, (OLDER, "LAZY"), None),
            (Some((CURRENT, "LAZY")), None, (OLDER, "EAGER"), None),
            (
                Some((CURRENT, "NEVER")),
                None,
                (OLDER, "EAGER"),
                Some(false),
            ),
            (Some((OLDER, "EAGER")), None, (OLDER, "LAZY"), None),
            (Some((CURRENT, "EAGER")), None, (CURRENT, "LAZY"), None),
            (Some((CURRENT, "LAZY")), None, (OLDER, "lazy"), Some(true)),
            (Some((OLDER, "EAGER")), None, (CURRENT, "LAZY"), Some(true)),
            (None, Some((CURRENT, "EAGER")), (OLDER, "LAZY"), Some(true)),
            (None, Some((OLDER, "EAGER")), (CURRENT, "LAZY"), Some(true)),
        ];
        for (stored, default, passed, detects) in cases {
            let ctx = format!("stored {stored:?}, default {default:?}, passed {passed:?}");
            let line = |policy: Option<Setting>| {
                policy.map_or(String::new(), |(key, value)| format!("{key}={value}\n"))
            };
            std::fs::write(conf.path().join("hudi-defaults.conf"), line(default)).unwrap();
            unsafe {
                std::env::set_var(HUDI_CONF_DIR, conf.path());
            }
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            Table::create(uri)
                .with_table_name("t")
                .with_record_key_fields(["id"])
                .create()
                .await
                .unwrap();
            if let Some(policy) = stored {
                crate::write::heartbeat::store_policy(dir.path(), policy);
            }
            match Table::new_with_options(uri, [passed]).await {
                Ok(table) => {
                    let settings = crate::write::heartbeat::HeartbeatSettings::from_configs(
                        &table.hudi_configs,
                    )
                    .unwrap();
                    assert_eq!(Some(settings.detect_writers()), detects, "{ctx}");
                }
                Err(error) => {
                    assert_eq!(detects, None, "{ctx}: {error}");
                    let error = error.to_string();
                    let stored = stored.unwrap().1;
                    assert!(
                        error.contains(passed.0)
                            && error.contains("LAZY")
                            && error.contains(stored),
                        "{ctx}: {error}"
                    );
                }
            }
        }
    }

    /// With validation skipped, a table whose properties lack or mangle the table name or type
    /// fails to open rather than panicking later in `Table::table_name` / `table_type`.
    #[tokio::test]
    #[serial(env_vars)]
    async fn test_skipped_validation_still_requires_table_name_and_type() {
        let _env = EnvVarGuard::save([HUDI_CONF_DIR]);
        unsafe {
            std::env::remove_var(HUDI_CONF_DIR);
        }
        let cases = [
            ("hoodie.table.name=t\n", "hoodie.table.type"),
            ("hoodie.table.name=t\nhoodie.table.type=bogus\n", "bogus"),
            ("hoodie.table.type=COPY_ON_WRITE\n", "hoodie.table.name"),
        ];
        for (properties, expected) in cases {
            let dir = tempfile::tempdir().unwrap();
            let hoodie = dir.path().join(".hoodie");
            std::fs::create_dir(&hoodie).unwrap();
            std::fs::write(hoodie.join("hoodie.properties"), properties).unwrap();
            let err = Table::new_with_options(
                dir.path().to_str().unwrap(),
                [("hoodie.internal.skip.config.validation", "true")],
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, crate::error::CoreError::Config(_))
                    && err.to_string().contains(expected),
                "{properties:?}: {err}"
            );
        }
    }
}
