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
//! Write-path locking (Java `LockProvider` / `TransactionManager`).
//!
//! Every write takes two short-lived critical sections:
//! 1. lock → generate instant time → create requested/inflight → unlock;
//!    the actual work (data files, MDT log files) runs unlocked.
//! 2. lock → generate completion time → complete the action (MDT
//!    deltacommit + data instant) → bookkeeping (marker cleanup, timeline
//!    archival) → unlock.
//!
//! Only [`InProcessLockProvider`] exists today (Java's single-writer default);
//! the trait is the seam for external providers (DynamoDB, ZK, ...) later. A
//! write refuses `hoodie.write.lock.provider` naming any other provider, and
//! `hoodie.write.concurrency.mode` other than `SINGLE_WRITER`.
//!
//! A table supports one writer handle at a time, in this process or any
//! other. The lock serializes instant minting and completion only. A second
//! writer is refused rather than resolved: each data write on table version 8
//! and later keeps a heartbeat, the eager rollback at write start does not
//! roll back an instant whose heartbeat is live, and each such write checks
//! the timeline again once its own fencing files are stored (see
//! [`crate::write::WriteFence`]). A table service keeps a heartbeat too (see
//! [`crate::write::table_service`]), so a compaction running elsewhere is not
//! rolled back; it is not checked as a writer. Metadata table compactions
//! take part in neither.

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, OnceLock};

use futures::future::BoxFuture;
use object_store::path::Path as ObjPath;

use crate::Result;
use crate::config::HudiConfigs;
use crate::config::table::HudiTableConfig;
use crate::error::CoreError;
use crate::storage::util::parse_uri;
use crate::table::Table;

const CONCURRENCY_MODE_KEY: &str = "hoodie.write.concurrency.mode";
const LOCK_PROVIDER_KEY: &str = "hoodie.write.lock.provider";
/// Java `InProcessLockProvider`, under its current and its pre-1.3.0 name.
const IN_PROCESS_LOCK_PROVIDERS: [&str; 2] = [
    "org.apache.hudi.core.transaction.lock.InProcessLockProvider",
    "org.apache.hudi.client.transaction.lock.InProcessLockProvider",
];

/// The table's base path as the key of what this process shares between handles
/// on one table: its lock, its completed write count and its compactions.
pub(crate) fn table_base_path(table: &Table) -> String {
    resolved_base_path(
        table
            .hudi_configs
            .get_or_default(HudiTableConfig::BasePath)
            .into(),
    )
}

/// The URL that storage resolves `base_path` to, so a local path and its `file://`
/// URL are the same key. A path that doesn't resolve has no storage, and stays as given.
///
/// Requests decode the path, so `@` and `%40` name one table. The path is decoded and
/// written back with only the escapes a URL needs. `%` itself stays escaped, so that
/// resolving the key again doesn't decode it further, and so does `\`, which a
/// `file:` URL would otherwise read as a separator.
///
/// `s3a://` becomes `s3://`, as in Java `FSUtils.normalizeBasePathForLocking`: both
/// open the same table.
///
/// Storage reads only the path, so a query string or fragment is left out.
///
/// Some keys are resolved twice, and `parse_uri` removes one trailing slash per
/// call, so all of them are removed here.
fn resolved_base_path(base_path: String) -> String {
    parse_uri(&base_path).map_or(base_path, |mut url| {
        url.set_query(None);
        url.set_fragment(None);
        if let Ok(decoded) = ObjPath::from_url_path(url.path()) {
            let path = decoded.as_ref().replace('%', "%25").replace('\\', "%5C");
            // Without the leading `/`, a path starting with `#` or `?` is dropped.
            url.set_path(&format!("/{path}"));
        }
        let path = url.as_str().trim_end_matches('/');
        match path.strip_prefix("s3a://") {
            Some(rest) => format!("s3://{rest}"),
            None => path.to_string(),
        }
    })
}

/// The key under which this process shares one table between its handles, for the
/// table at `base_path`: two spellings of one table, such as `s3://` and `s3a://`,
/// have one key. Integrations that keep their own per-table state use it too.
#[doc(hidden)]
pub fn table_lock_key(base_path: &str) -> String {
    resolved_base_path(base_path.to_string())
}

/// A held table lock; releases on drop.
pub struct LockLease {
    _inner: Box<dyn std::any::Any + Send>,
}

/// Java `LockProvider`: mutual exclusion for timeline-mutating critical
/// sections. Implementations must be safe to share across writes.
pub trait LockProvider: Send + Sync + std::fmt::Debug {
    /// Acquire the table lock, waiting as needed. The lease releases on drop.
    fn lock(&self) -> BoxFuture<'_, Result<LockLease>>;
}

/// Java `InProcessLockProvider`: one lock per table base path, shared across
/// all writers in this process.
#[derive(Debug)]
pub struct InProcessLockProvider {
    base_path: String,
}

impl InProcessLockProvider {
    /// A provider for the table at `base_path`. Providers for the same path share one lock,
    /// also where one spells it as a local path and another as a `file://` URL, or one as
    /// `s3://` and another as `s3a://`.
    pub fn new(base_path: impl Into<String>) -> Self {
        Self {
            base_path: resolved_base_path(base_path.into()),
        }
    }

    fn lock_for_base_path(&self) -> Arc<tokio::sync::Mutex<()>> {
        static LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
            OnceLock::new();
        let registry = LOCKS.get_or_init(|| Mutex::new(HashMap::new()));
        let mut map = match registry.lock() {
            Ok(map) => map,
            // A poisoned registry only means another thread panicked while
            // inserting; the map itself is still usable.
            Err(poisoned) => poisoned.into_inner(),
        };
        map.entry(self.base_path.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }
}

impl LockProvider for InProcessLockProvider {
    fn lock(&self) -> BoxFuture<'_, Result<LockLease>> {
        let lock = self.lock_for_base_path();
        Box::pin(async move {
            let guard = lock.lock_owned().await;
            Ok(LockLease {
                _inner: Box::new(guard),
            })
        })
    }
}

/// A count of the write instants this process has completed on the table,
/// moved under the table lock before and after each commit file is put. A
/// write reads it before it lists the timeline, and finds it moved on at its
/// own completion when another handle, such as a compaction running beside
/// it, completed an instant its listing may lack.
pub(crate) fn completed_write_count(table: &Table) -> Arc<AtomicU64> {
    static COUNTS: OnceLock<Mutex<HashMap<String, Arc<AtomicU64>>>> = OnceLock::new();
    let base_path = table_base_path(table);
    let registry = COUNTS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    map.entry(base_path).or_default().clone()
}

/// A count of the clusterings this process has scheduled, started or
/// completed on the table, moved under the table lock before and after each
/// requested and completed file is put, and as a run starts. A write reads it
/// before it lists the timeline, and finds it moved on at its completion when
/// another handle scheduled a plan its listing may lack, or completed one that
/// retired a file group it wrote, whichever process stored the plan.
pub(crate) fn scheduled_clustering_count(table: &Table) -> Arc<AtomicU64> {
    static COUNTS: OnceLock<Mutex<HashMap<String, Arc<AtomicU64>>>> = OnceLock::new();
    let base_path = table_base_path(table);
    let registry = COUNTS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    map.entry(base_path).or_default().clone()
}

/// The lock provider for a table. Always in-process today; later this reads
/// `hoodie.write.lock.provider` to construct external providers.
pub(crate) fn lock_provider_for(table: &Table) -> Arc<dyn LockProvider> {
    Arc::new(InProcessLockProvider::new(table_base_path(table)))
}

/// Refuse lock and concurrency settings this writer cannot honor: it takes
/// only the in-process lock, and refuses a concurrent writer rather than
/// resolving the conflict. The mode is matched without regard to case, as
/// Java's `getWriteConcurrencyMode` does.
pub(crate) fn ensure_supported_concurrency(configs: &HudiConfigs) -> Result<()> {
    ensure_supported_concurrency_options(&configs.as_options())
}

/// [`ensure_supported_concurrency`] for options not yet resolved into configs,
/// such as those `Table::create` stores.
pub(crate) fn ensure_supported_concurrency_options(
    options: &std::collections::HashMap<String, String>,
) -> Result<()> {
    if let Some(mode) = options.get(CONCURRENCY_MODE_KEY)
        && !mode.eq_ignore_ascii_case("SINGLE_WRITER")
    {
        return Err(CoreError::Unsupported(format!(
            "{CONCURRENCY_MODE_KEY}={mode} is not supported: hudi-rs writes as a single \
             writer (SINGLE_WRITER)"
        )));
    }
    if let Some(provider) = options.get(LOCK_PROVIDER_KEY)
        && !IN_PROCESS_LOCK_PROVIDERS.contains(&provider.as_str())
    {
        return Err(CoreError::Unsupported(format!(
            "{LOCK_PROVIDER_KEY}={provider} is not supported: hudi-rs takes only the \
             in-process lock ({})",
            IN_PROCESS_LOCK_PROVIDERS[0]
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolving_a_base_path_again_changes_nothing() {
        for base_path in [
            "/tmp/t//",
            "file:///tmp/t///",
            "file:///",
            "s3://bucket/",
            "s3a://bucket/t/",
            "/tmp/a%40b",
            "/tmp/a#b?c d",
            "s3://bucket/t%2540",
            "file:///tmp/a%5Cb",
            "s3://bucket/t/?x=1",
        ] {
            let resolved = resolved_base_path(base_path.to_string());
            assert_eq!(
                resolved_base_path(resolved.clone()),
                resolved,
                "{base_path}"
            );
        }
    }

    /// Requests decode a path, so a character and its escape name one table.
    #[tokio::test]
    async fn test_escaped_characters_share_a_lock() {
        let same_pairs = if cfg!(windows) {
            [
                (r"C:\lock-test\t@prod", "file:///C:/lock-test/t%40prod"),
                (
                    r"C:\lock-test\a=b,(c)",
                    "file:///C:/lock-test/a%3Db%2C%28c%29",
                ),
                ("s3://lock-test/t@prod", "s3://lock-test/%74%40prod"),
            ]
        } else {
            [
                ("/lock-test/t@prod", "file:///lock-test/t%40prod"),
                ("/lock-test/a=b,(c)", "file:///lock-test/a%3Db%2C%28c%29"),
                ("s3://lock-test/t@prod", "s3://lock-test/%74%40prod"),
            ]
        };
        for (one, other) in same_pairs {
            let held = InProcessLockProvider::new(one);
            let _lease = held.lock().await.unwrap();
            let other_provider = InProcessLockProvider::new(other);
            assert!(
                futures::FutureExt::now_or_never(other_provider.lock()).is_none(),
                "{other} takes another lock than {one}"
            );
        }

        // A directory really named `u%40prod` is not the table at `u@prod`, a `\`
        // in a name is not a separator, and `#` can start a name.
        for (one, other) in [
            ("/lock-test/u@prod", "/lock-test/u%40prod"),
            ("file:///lock-test/v/w", "file:///lock-test/v%5Cw"),
            ("s3://lock-test/%23a", "s3://lock-test/%23b"),
        ] {
            let held = InProcessLockProvider::new(one);
            let _lease = held.lock().await.unwrap();
            let other_provider = InProcessLockProvider::new(other);
            assert!(
                futures::FutureExt::now_or_never(other_provider.lock()).is_some(),
                "{other} takes the lock of {one}"
            );
        }
    }

    /// Every spelling of a path that storage resolves to one URL shares a lock.
    #[tokio::test]
    async fn test_spellings_of_one_base_path_share_a_lock() {
        let (base, trailing, dotdot, file_plain, file_encoded, file_double_slash, other_local) =
            if cfg!(windows) {
                (
                    r"C:\lock-test\a table",
                    r"C:\lock-test\a table\",
                    r"C:\lock-test\x\..\a table",
                    "file:///C:/lock-test/a table",
                    "file:///C:/lock-test/a%20table/",
                    "file:///C:/lock-test/a%20table//",
                    r"C:\lock-test\a table2",
                )
            } else {
                (
                    "/lock-test/a table",
                    "/lock-test/a table/",
                    "/lock-test/x/../a table",
                    "file:///lock-test/a table",
                    "file:///lock-test/a%20table/",
                    "file:///lock-test/a%20table//",
                    "/lock-test/a table2",
                )
            };
        let held = InProcessLockProvider::new(base);
        let lease = held.lock().await.unwrap();
        for spelling in [
            trailing,
            dotdot,
            file_plain,
            file_encoded,
            file_double_slash,
        ] {
            let other = InProcessLockProvider::new(spelling);
            assert!(
                futures::FutureExt::now_or_never(other.lock()).is_none(),
                "{spelling} takes another lock"
            );
        }
        for other_table in [other_local, "s3://lock-test/a table"] {
            let other = InProcessLockProvider::new(other_table);
            assert!(
                futures::FutureExt::now_or_never(other.lock()).is_some(),
                "{other_table} takes the same lock"
            );
        }
        drop(lease);
        assert!(futures::FutureExt::now_or_never(held.lock()).is_some());

        for (one, other) in [
            ("s3://lock-test/a table", "s3a://lock-test/a table"),
            ("s3a://lock-test/t", "s3://lock-test/t/"),
            ("s3://lock-test/q", "s3://lock-test/q?x=1"),
            ("s3://lock-test/r/", "s3://lock-test/r#x"),
        ] {
            let held = InProcessLockProvider::new(one);
            let _lease = held.lock().await.unwrap();
            let other_provider = InProcessLockProvider::new(other);
            assert!(
                futures::FutureExt::now_or_never(other_provider.lock()).is_none(),
                "{other} takes another lock than {one}"
            );
        }
    }
}
