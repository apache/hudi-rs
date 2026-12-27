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

//! An object store that records when each GET and LIST starts and ends.
//!
//! Test-only. [`record_storage_requests`] makes every [`Storage`](super::Storage)
//! created on the calling thread go through it, which reaches code that builds
//! its own storage, such as opening a table. Each recorded request is delayed,
//! so requests that run one after another cannot overlap by accident.
//! [`record_all_storage_requests`] also records and delays each PUT, DELETE
//! and recursive LIST, for a test of a write.
//! [`record_storage_requests_around_first_list`] also fixes the order of
//! concurrent requests, to replay a writer acting between them, and can report
//! GET last-modified times at whole seconds, as an HTTP `Last-Modified` header
//! does.

use std::cell::RefCell;
use std::fmt::{Display, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::SubsecRound;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestKind {
    Get,
    List,
    Put,
    Delete,
}

#[derive(Debug, Clone)]
pub(crate) struct Request {
    pub(crate) kind: RequestKind,
    /// A GET that asks for the object's metadata only.
    pub(crate) head: bool,
    pub(crate) path: String,
    pub(crate) start: Instant,
    pub(crate) end: Instant,
}

/// The requests made through every recording store of one recorder.
#[derive(Debug, Default)]
pub(crate) struct RequestLog {
    requests: Mutex<Vec<Request>>,
}

impl RequestLog {
    /// The GETs and LISTs.
    pub(crate) fn requests(&self) -> Vec<Request> {
        self.all_requests()
            .into_iter()
            .filter(|r| matches!(r.kind, RequestKind::Get | RequestKind::List))
            .collect()
    }

    /// Every request, the PUTs and DELETEs of
    /// [`record_all_storage_requests`] included.
    pub(crate) fn all_requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }

    /// The requests of `kind` whose path ends with `suffix`, PUTs and DELETEs
    /// included.
    pub(crate) fn matching(&self, kind: RequestKind, suffix: &str) -> Vec<Request> {
        self.all_requests()
            .into_iter()
            .filter(|r| r.kind == kind && r.path.ends_with(suffix))
            .collect()
    }

    fn push(&self, request: Request) {
        self.requests.lock().unwrap().push(request);
    }
}

#[derive(Debug, Clone)]
struct Recorder {
    log: Arc<RequestLog>,
    delay: Duration,
    fail_next_list: Arc<AtomicBool>,
    /// When set, only a LIST of a path ending in it can fail.
    fail_list_of: Option<Arc<str>>,
    first_list_hook: Option<Arc<FirstListHook>>,
    floor_get_last_modified: bool,
    /// Whether PUTs and DELETEs are recorded and delayed too.
    writes: bool,
}

/// Holds every GET until the first LIST is served and the hook has run.
struct FirstListHook {
    hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    gets_released: tokio::sync::Semaphore,
}

impl std::fmt::Debug for FirstListHook {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FirstListHook").finish_non_exhaustive()
    }
}

thread_local! {
    static RECORDER: RefCell<Option<Recorder>> = const { RefCell::new(None) };
}

/// Stops recording on drop.
pub(crate) struct RecordingGuard {
    pub(crate) log: Arc<RequestLog>,
}

impl Drop for RecordingGuard {
    fn drop(&mut self) {
        RECORDER.with(|recorder| recorder.borrow_mut().take());
    }
}

/// Record the GETs and LISTs of every storage created on this thread until the
/// guard drops, delaying each by `delay`. With `fail_first_list`, the first
/// LIST fails after its delay.
///
/// Recording is per thread, so the test must run on a current-thread runtime,
/// which `#[tokio::test]` is by default.
pub(crate) fn record_storage_requests(delay: Duration, fail_first_list: bool) -> RecordingGuard {
    install(delay, fail_first_list, None, None, false)
}

/// [`record_storage_requests`], also recording and delaying each PUT and each
/// DELETE.
pub(crate) fn record_all_storage_requests(delay: Duration) -> RecordingGuard {
    let guard = install(delay, false, None, None, false);
    RECORDER.with(|recorder| {
        if let Some(recorder) = recorder.borrow_mut().as_mut() {
            recorder.writes = true;
        }
    });
    guard
}

/// [`record_storage_requests`], failing the first LIST of a path ending in
/// `path_suffix` and no other.
pub(crate) fn record_storage_requests_failing_first_list_of(
    delay: Duration,
    path_suffix: &str,
) -> RecordingGuard {
    install(delay, true, Some(path_suffix.into()), None, false)
}

/// [`record_storage_requests`], also holding every GET until the first LIST
/// has been served and `hook` has run after it. With
/// `floor_get_last_modified`, every GET reports its last-modified time
/// floored to the second, while LISTs keep the full precision.
pub(crate) fn record_storage_requests_around_first_list(
    delay: Duration,
    floor_get_last_modified: bool,
    hook: impl FnOnce() + Send + 'static,
) -> RecordingGuard {
    let hook = FirstListHook {
        hook: Mutex::new(Some(Box::new(hook))),
        gets_released: tokio::sync::Semaphore::new(0),
    };
    install(
        delay,
        false,
        None,
        Some(Arc::new(hook)),
        floor_get_last_modified,
    )
}

fn install(
    delay: Duration,
    fail_first_list: bool,
    fail_list_of: Option<Arc<str>>,
    first_list_hook: Option<Arc<FirstListHook>>,
    floor_get_last_modified: bool,
) -> RecordingGuard {
    let log = Arc::new(RequestLog::default());
    RECORDER.with(|recorder| {
        *recorder.borrow_mut() = Some(Recorder {
            log: log.clone(),
            delay,
            fail_next_list: Arc::new(AtomicBool::new(fail_first_list)),
            fail_list_of,
            first_list_hook,
            floor_get_last_modified,
            writes: false,
        })
    });
    RecordingGuard { log }
}

/// Wrap `store` in a recording store when this thread is recording.
pub(super) fn wrap_if_recording(store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    match RECORDER.with(|recorder| recorder.borrow().clone()) {
        Some(recorder) => Arc::new(RecordingObjectStore {
            inner: store,
            recorder,
        }),
        None => store,
    }
}

/// The runtime's clock, so that a test which pauses it sees each request take
/// exactly its delay and the work between requests take no time.
fn now() -> Instant {
    tokio::time::Instant::now().into_std()
}

#[derive(Debug)]
struct RecordingObjectStore {
    inner: Arc<dyn ObjectStore>,
    recorder: Recorder,
}

impl RecordingObjectStore {
    fn record(&self, kind: RequestKind, head: bool, path: &str, start: Instant) {
        self.recorder.log.push(Request {
            kind,
            head,
            path: path.to_string(),
            start,
            end: now(),
        });
    }
}

impl Display for RecordingObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "RecordingObjectStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for RecordingObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        if !self.recorder.writes {
            return self.inner.put_opts(location, payload, opts).await;
        }
        let start = now();
        tokio::time::sleep(self.recorder.delay).await;
        let result = self.inner.put_opts(location, payload, opts).await;
        self.record(RequestKind::Put, false, location.as_ref(), start);
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if let Some(first_list_hook) = &self.recorder.first_list_hook {
            // A permit is returned on drop, so once released every GET passes.
            let _permit = first_list_hook.gets_released.acquire().await;
        }
        let start = now();
        tokio::time::sleep(self.recorder.delay).await;
        let head = options.head;
        let mut result = self.inner.get_opts(location, options).await;
        if self.recorder.floor_get_last_modified
            && let Ok(get) = &mut result
        {
            get.meta.last_modified = get.meta.last_modified.trunc_subsecs(0);
        }
        self.record(RequestKind::Get, head, location.as_ref(), start);
        result
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        if !self.recorder.writes {
            return self.inner.delete_stream(locations);
        }
        // One request per location, all in flight together, so a stream of
        // deletes takes one round trip, as it does on the stores that batch
        // deletes (S3, Azure).
        let inner = self.inner.clone();
        let recorder = self.recorder.clone();
        locations
            .map(move |location| {
                let inner = inner.clone();
                let recorder = recorder.clone();
                async move {
                    let location = location?;
                    let start = now();
                    tokio::time::sleep(recorder.delay).await;
                    let result = inner
                        .delete_stream(futures::stream::iter([Ok(location.clone())]).boxed())
                        .next()
                        .await
                        .unwrap_or(Ok(location.clone()));
                    recorder.log.push(Request {
                        kind: RequestKind::Delete,
                        head: false,
                        path: location.to_string(),
                        start,
                        end: now(),
                    });
                    result
                }
            })
            .buffer_unordered(usize::MAX)
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        if !self.recorder.writes {
            return self.inner.list(prefix);
        }
        // One request however many objects it returns, as a store pages a
        // listing of a few hundred markers in one response.
        let inner = self.inner.clone();
        let recorder = self.recorder.clone();
        let prefix = prefix.cloned();
        futures::stream::once(async move {
            let start = now();
            tokio::time::sleep(recorder.delay).await;
            let listed: Vec<Result<ObjectMeta>> = inner.list(prefix.as_ref()).collect().await;
            recorder.log.push(Request {
                kind: RequestKind::List,
                head: false,
                path: prefix.map(|p| p.to_string()).unwrap_or_default(),
                start,
                end: now(),
            });
            futures::stream::iter(listed)
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let start = now();
        tokio::time::sleep(self.recorder.delay).await;
        let fails = self.recorder.fail_list_of.as_deref().is_none_or(|suffix| {
            prefix.is_some_and(|p| p.as_ref().trim_end_matches('/').ends_with(suffix))
        }) && self.recorder.fail_next_list.swap(false, Ordering::SeqCst);
        let result = if fails {
            Err(object_store::Error::Generic {
                store: "RecordingObjectStore",
                source: "injected LIST failure".into(),
            })
        } else {
            self.inner.list_with_delimiter(prefix).await
        };
        if let Some(first_list_hook) = &self.recorder.first_list_hook {
            let hook = first_list_hook.hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
                first_list_hook.gets_released.add_permits(1);
            }
        }
        self.record(
            RequestKind::List,
            false,
            prefix.map(|p| p.as_ref()).unwrap_or_default(),
            start,
        );
        result
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::Storage;
    use url::Url;

    /// `matching` finds the recorded PUTs and DELETEs, which `requests` leaves
    /// out.
    #[tokio::test]
    async fn matching_finds_every_recorded_kind() {
        let dir = tempfile::tempdir().unwrap();
        let guard = record_all_storage_requests(Duration::from_millis(1));
        let storage =
            Storage::new_with_base_url(Url::from_directory_path(dir.path()).unwrap()).unwrap();
        storage.put_file("dir/file", b"x".to_vec()).await.unwrap();
        storage.get_file_data("dir/file").await.unwrap();
        storage.delete_file("dir/file").await.unwrap();

        let log = &guard.log;
        for kind in [RequestKind::Put, RequestKind::Get, RequestKind::Delete] {
            assert_eq!(log.matching(kind, "dir/file").len(), 1, "{kind:?}");
        }
        assert_eq!(log.matching(RequestKind::Put, "dir/other").len(), 0);
        assert_eq!(log.requests().len(), 1);
        assert_eq!(log.all_requests().len(), 3);
    }
}
