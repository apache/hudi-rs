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
//! Write markers (Java `.hoodie/.temp/{instant}` marker files).
//!
//! We emit the TIMELINE_SERVER_BASED layout — `MARKERS.type` plus a single
//! `MARKERS0` — written **without** a timeline server: the server only batches
//! marker RPCs from distributed executors, which a single-node writer that
//! knows every file name up front does not need. Readers (including Java's
//! rollback) consume the files straight from storage.

use crate::Result;
use crate::error::CoreError;
use crate::storage::Storage;

const TEMP_DIR: &str = ".hoodie/.temp";
const MARKER_TYPE_FILENAME: &str = "MARKERS.type";
const MARKERS_FILENAME_PREFIX: &str = "MARKERS";
const MARKER_EXTENSION: &str = ".marker.";

/// Java `IOType` for markers: how the marked file came to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MarkerIoType {
    /// New base file or (tv8+) new log file.
    Create,
    /// Same-file-group base file rewrite.
    Merge,
}

impl MarkerIoType {
    fn as_str(&self) -> &'static str {
        match self {
            MarkerIoType::Create => "CREATE",
            MarkerIoType::Merge => "MERGE",
        }
    }
}

/// One marker: a data file this commit intends to write.
#[derive(Debug, Clone)]
pub(crate) struct Marker {
    /// Relative partition path; empty for non-partitioned tables.
    pub partition_path: String,
    /// Base or log file name (log names keep their leading dot).
    pub file_name: String,
    pub io_type: MarkerIoType,
}

impl Marker {
    pub(crate) fn create(partition_path: &str, file_name: &str) -> Self {
        Self {
            partition_path: partition_path.to_string(),
            file_name: file_name.to_string(),
            io_type: MarkerIoType::Create,
        }
    }

    pub(crate) fn merge(partition_path: &str, file_name: &str) -> Self {
        Self {
            partition_path: partition_path.to_string(),
            file_name: file_name.to_string(),
            io_type: MarkerIoType::Merge,
        }
    }

    /// Marker name relative to the marker dir:
    /// `{partition}/{file}.marker.{IOTYPE}` (no partition prefix when empty).
    fn name(&self) -> String {
        let suffix = format!(
            "{}{}{}",
            self.file_name,
            MARKER_EXTENSION,
            self.io_type.as_str()
        );
        if self.partition_path.is_empty() {
            suffix
        } else {
            format!("{}/{suffix}", self.partition_path)
        }
    }
}

fn marker_dir(instant: &str) -> String {
    format!("{TEMP_DIR}/{instant}")
}

/// Write `MARKERS.type` + `MARKERS0` for a commit, before any data file is put.
pub(crate) async fn write_markers(
    storage: &Storage,
    instant: &str,
    markers: &[Marker],
) -> Result<()> {
    write_markers_file(storage, instant, 0, markers).await
}

/// [`write_markers`] for one `attempt` at an instant that several runners may
/// attempt, in a file of its own: a runner another one overtook must not
/// replace the markers a rollback finds that runner's files by. A rollback, as
/// in Java, reads every `MARKERS*` file. Java's timeline server parses what
/// follows the prefix as an `int`, so the number is the attempt's low 31 bits.
pub(crate) async fn write_attempt_markers(
    storage: &Storage,
    instant: &str,
    attempt: i64,
    markers: &[Marker],
) -> Result<()> {
    write_markers_file(storage, instant, attempt & i64::from(i32::MAX), markers).await
}

async fn write_markers_file(
    storage: &Storage,
    instant: &str,
    index: i64,
    markers: &[Marker],
) -> Result<()> {
    if markers.is_empty() {
        return Ok(());
    }
    let dir = marker_dir(instant);
    let mut body = String::new();
    for marker in markers {
        body.push_str(&marker.name());
        body.push('\n');
    }
    // Either file alone marks nothing a rollback acts on, and no data file is
    // put until both are stored, so the two need no order between them.
    let type_file = format!("{dir}/{MARKER_TYPE_FILENAME}");
    let markers_file = format!("{dir}/{MARKERS_FILENAME_PREFIX}{index}");
    // Both are awaited before a failure is reported: a put dropped while in
    // flight could land after a rollback has read the markers.
    let (type_put, markers_put) = futures::join!(
        storage.put_file(&type_file, b"TIMELINE_SERVER_BASED".to_vec()),
        storage.put_file(&markers_file, body.into_bytes()),
    );
    type_put?;
    markers_put?;
    Ok(())
}

/// The markers of a write, stored while the write prepares its files: each
/// data file put waits for [`Self::stored`] before it starts, so every marker
/// is still stored before any data file, and reading or encoding a file does
/// not wait for the markers.
///
/// Nothing is stored until the gate is first awaited. The write awaits
/// [`Self::finish`] beside its file tasks, which starts the puts and waits for
/// them however the tasks end, so no marker put is left in flight.
#[derive(Clone)]
pub(crate) struct MarkersGate(
    futures::future::Shared<
        futures::future::BoxFuture<'static, std::result::Result<(), std::sync::Arc<CoreError>>>,
    >,
);

impl MarkersGate {
    pub(crate) fn new(
        storage: std::sync::Arc<Storage>,
        instant: String,
        markers: Vec<Marker>,
    ) -> Self {
        use futures::FutureExt;
        Self(
            async move {
                write_markers(storage.as_ref(), &instant, &markers)
                    .await
                    .map_err(std::sync::Arc::new)
            }
            .boxed()
            .shared(),
        )
    }

    /// Wait for the markers before a data file put.
    pub(crate) async fn stored(&self) -> Result<()> {
        self.0.clone().await.map_err(|error| {
            CoreError::Write(format!("the write's markers were not stored: {error}"))
        })
    }

    /// Wait for the markers, failing with their own error.
    pub(crate) async fn finish(self) -> Result<()> {
        self.0.await.map_err(|error| {
            std::sync::Arc::try_unwrap(error).unwrap_or_else(|error| {
                CoreError::Write(format!("the write's markers were not stored: {error}"))
            })
        })
    }
}

/// Store one direct marker (Java `DirectWriteMarkers`), for a write that adds
/// files to its instant over time. An existing marker is kept, as Java's
/// `WriteMarkers#createIfNotExists` keeps it.
pub(crate) async fn create_direct_marker(
    storage: &Storage,
    instant: &str,
    marker: &Marker,
) -> Result<()> {
    let path = format!("{}/{}", marker_dir(instant), marker.name());
    match storage.put_file_if_absent(&path, Vec::new()).await {
        Ok(()) | Err(crate::storage::error::StorageError::AlreadyExists(..)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Delete the files [`write_markers`] stored for an instant, after it commits.
/// Best-effort like [`delete_marker_dir`], which lists the directory first
/// and so also removes markers another writer laid out differently, and those
/// of every attempt ([`write_attempt_markers`]).
pub(crate) async fn delete_written_markers(storage: &Storage, instant: &str) {
    delete_markers(
        storage,
        instant,
        &[
            MARKER_TYPE_FILENAME.to_string(),
            format!("{MARKERS_FILENAME_PREFIX}0"),
        ],
    )
    .await;
}

/// Delete an instant's markers, named relative to its marker dir, in one
/// delete stream, which a store with a bulk delete sends in batches.
/// Best-effort: a marker whose delete fails stays, which is harmless once the
/// instant has completed or rolled back.
pub(crate) async fn delete_markers(storage: &Storage, instant: &str, names: &[String]) {
    let dir = marker_dir(instant);
    let paths = names.iter().map(|name| format!("{dir}/{name}")).collect();
    if let Err(error) = storage.delete_files(paths).await {
        log::debug!("leaving markers of {instant}: {error}");
    }
}

/// Read all marker names for an instant (relative to the marker dir).
///
/// Supports both layouts so crashed Spark commits roll back too: MARKERS*
/// files (timeline-server-based) when present, otherwise individual
/// `*.marker.*` files (direct).
pub(crate) async fn read_markers(storage: &Storage, instant: &str) -> Result<Vec<String>> {
    Ok(list_markers(storage, instant).await?.0)
}

/// [`read_markers`], with every file the instant's marker dir held, relative
/// to it, for [`delete_markers`] once the instant completes.
pub(crate) async fn list_markers(
    storage: &Storage,
    instant: &str,
) -> Result<(Vec<String>, Vec<String>)> {
    let dir = marker_dir(instant);
    let listed = list_files_recursive(storage, &dir).await?;
    let mut markers = Vec::new();
    let mut has_markers_files = false;
    for name in &listed {
        if !name.contains('/')
            && name.starts_with(MARKERS_FILENAME_PREFIX)
            && name != MARKER_TYPE_FILENAME
        {
            has_markers_files = true;
            let bytes = storage.get_file_data(&format!("{dir}/{name}")).await?;
            let text = String::from_utf8_lossy(&bytes);
            markers.extend(
                text.lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(String::from),
            );
        }
    }
    if has_markers_files {
        return Ok((markers, listed));
    }
    // Direct markers: one `*.marker.*` file per data file, possibly nested in
    // partition sub-dirs (crashed Spark writers with direct markers).
    let mut markers: Vec<String> = listed
        .iter()
        .filter(|name| name.contains(MARKER_EXTENSION))
        .cloned()
        .collect();
    markers.sort();
    markers.dedup();
    Ok((markers, listed))
}

/// List all files under `dir` recursively, as paths relative to `dir`, in
/// one listing however many partition dirs it holds.
async fn list_files_recursive(storage: &Storage, dir: &str) -> Result<Vec<String>> {
    use futures::StreamExt;
    let prefix = format!("{dir}/");
    let mut stream = storage.list_relative_paths_stream(Some(dir))?;
    let mut listed = Vec::new();
    while let Some(path) = stream.next().await {
        match path {
            Ok(path) => listed.push(path),
            // A missing dir holds no markers, but a listing cut short holds
            // only some of them.
            Err(crate::storage::error::StorageError::ObjectStoreError(
                object_store::Error::NotFound { .. },
            )) if listed.is_empty() => return Ok(Vec::new()),
            // A partition we cannot list is a partition we cannot roll back;
            // surfacing beats silently skipping it.
            Err(error) => return Err(error.into()),
        }
    }
    Ok(listed
        .into_iter()
        .filter_map(|path| path.strip_prefix(&prefix).map(str::to_string))
        .filter(|name| !name.ends_with(".crc"))
        .collect())
}

/// Delete the marker dir for an instant (after successful commit or rollback).
/// Best-effort: failures are ignored, as a stale empty dir is harmless.
pub(crate) async fn delete_marker_dir(storage: &Storage, instant: &str) {
    if let Ok(names) = list_files_recursive(storage, &marker_dir(instant)).await {
        delete_markers(storage, instant, &names).await;
    }
}

/// Marker names (relative to marker dir) → data-file relative paths + IO types.
///
/// `city=sf/uuid_0-0-0_t.parquet.marker.CREATE` → (`city=sf/uuid_0-0-0_t.parquet`, CREATE).
pub(crate) fn parse_marker_name(marker: &str) -> Option<(String, String)> {
    let idx = marker.rfind(MARKER_EXTENSION)?;
    let file_path = marker[..idx].to_string();
    let io_type = marker[idx + MARKER_EXTENSION.len()..].to_string();
    Some((file_path, io_type))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::counting::CountingObjectStore;
    use std::sync::Arc;

    /// Markers under two levels of partition dirs are read with one LIST and
    /// deleted with one more LIST and one delete stream.
    #[tokio::test]
    async fn test_nested_partition_markers_listed_once() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let (storage, counts) = CountingObjectStore::local_storage(base_url);
        let instant = "20260101000000000";
        let partitions = [
            "date=2026-01-01/hour=00",
            "date=2026-01-01/hour=01",
            "date=2026-01-02/hour=00",
        ];
        for partition in partitions {
            create_direct_marker(&storage, instant, &Marker::create(partition, "f.parquet"))
                .await
                .unwrap();
        }
        let lists = counts.lists();
        let expected: Vec<String> = partitions
            .iter()
            .map(|partition| format!("{partition}/f.parquet.marker.CREATE"))
            .collect();
        assert_eq!(read_markers(&storage, instant).await.unwrap(), expected);
        assert_eq!(counts.lists() - lists, 1);
        delete_marker_dir(&storage, instant).await;
        assert_eq!(counts.lists() - lists, 2);
        assert_eq!(counts.delete_streams(), 1);
        assert!(read_markers(&storage, instant).await.unwrap().is_empty());
    }

    /// Each attempt's markers are kept in a file Java's timeline server can
    /// parse the number of, and all are read, then deleted, together.
    #[tokio::test]
    async fn test_attempts_keep_each_others_markers() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let (storage, _) = CountingObjectStore::local_storage(base_url);
        let instant = "20260101000000000";
        for (attempt, file) in [(1_790_000_000_000, "a"), (1_790_000_000_001, "b")] {
            write_attempt_markers(&storage, instant, attempt, &[Marker::create("p=1", file)])
                .await
                .unwrap();
        }
        let (mut markers, files) = list_markers(&storage, instant).await.unwrap();
        markers.sort();
        assert_eq!(markers, ["p=1/a.marker.CREATE", "p=1/b.marker.CREATE"]);
        let numbers: Vec<i32> = files
            .iter()
            .filter(|name| *name != MARKER_TYPE_FILENAME)
            .map(|name| name[MARKERS_FILENAME_PREFIX.len()..].parse().unwrap())
            .collect();
        assert_eq!(numbers.len(), 2);
        assert!(numbers.iter().all(|number| *number >= 0));
        delete_marker_dir(&storage, instant).await;
        assert!(list_markers(&storage, instant).await.unwrap().1.is_empty());
    }

    /// A marker listing cut short by NotFound after its first object fails
    /// rather than reading as no markers.
    #[tokio::test]
    async fn test_marker_listing_cut_short_fails() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = crate::storage::Storage::new_with_object_store(
            base_url,
            Arc::new(crate::storage::fault::ListNotFoundAfterFirst(Arc::new(
                object_store::local::LocalFileSystem::new(),
            ))),
            Arc::new(crate::config::HudiConfigs::empty()),
        );
        let instant = "20260101000000000";
        for file in ["a.parquet", "b.parquet"] {
            create_direct_marker(&storage, instant, &Marker::create("p=1", file))
                .await
                .unwrap();
        }
        assert!(read_markers(&storage, instant).await.is_err());
    }
}
