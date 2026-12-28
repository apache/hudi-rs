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

//! Object stores that fail chosen puts, deletes or multipart uploads, act
//! before a put, GET or LIST, or truncate a file under a read.
//!
//! Test-only. It models the ambiguous outcomes of a cloud PUT: the request
//! times out after the object landed, or a retried `If-None-Match` request
//! reports the object its own first attempt created.

use std::fmt::{Display, Formatter};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};

/// What the faulted put does before it reports failure.
#[derive(Debug, Clone, Copy)]
pub(crate) enum PutFault {
    /// The object is stored, then the call fails as a timeout would.
    LandedThenError,
    /// The object is stored, then the call fails with `AlreadyExists`.
    LandedThenAlreadyExists,
    /// Nothing is stored and the call fails.
    NotLanded,
}

/// Wraps a store and fails the first create-mode put whose path matches, or
/// the first matching put of any mode when built with [`Self::new_for_any_put`].
pub(crate) struct FaultyPutStore {
    inner: Arc<dyn ObjectStore>,
    matches: Box<dyn Fn(&Path) -> bool + Send + Sync>,
    fault: PutFault,
    create_only: bool,
    armed: AtomicBool,
}

impl FaultyPutStore {
    pub(crate) fn new(
        inner: Arc<dyn ObjectStore>,
        fault: PutFault,
        matches: impl Fn(&Path) -> bool + Send + Sync + 'static,
    ) -> Arc<Self> {
        Self::build(inner, fault, true, matches)
    }

    /// Faults overwrite puts too, for writers that do not use create mode.
    pub(crate) fn new_for_any_put(
        inner: Arc<dyn ObjectStore>,
        fault: PutFault,
        matches: impl Fn(&Path) -> bool + Send + Sync + 'static,
    ) -> Arc<Self> {
        Self::build(inner, fault, false, matches)
    }

    fn build(
        inner: Arc<dyn ObjectStore>,
        fault: PutFault,
        create_only: bool,
        matches: impl Fn(&Path) -> bool + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            matches: Box::new(matches),
            fault,
            create_only,
            armed: AtomicBool::new(true),
        })
    }

    /// Whether the fault is still waiting for a matching put.
    pub(crate) fn is_armed(&self) -> bool {
        self.armed.load(Ordering::SeqCst)
    }
}

impl std::fmt::Debug for FaultyPutStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "FaultyPutStore({:?})", self.fault)
    }
}

impl Display for FaultyPutStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "FaultyPutStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for FaultyPutStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        if (self.create_only && !matches!(opts.mode, PutMode::Create))
            || !(self.matches)(location)
            || !self.armed.swap(false, Ordering::SeqCst)
        {
            return self.inner.put_opts(location, payload, opts).await;
        }
        match self.fault {
            PutFault::LandedThenError => {
                self.inner.put_opts(location, payload, opts).await?;
                Err(object_store::Error::Generic {
                    store: "FaultyPutStore",
                    source: "request timed out after the object was stored".into(),
                })
            }
            PutFault::LandedThenAlreadyExists => {
                self.inner
                    .put_opts(location, payload.clone(), opts.clone())
                    .await?;
                self.inner.put_opts(location, payload, opts).await
            }
            PutFault::NotLanded => Err(object_store::Error::Generic {
                store: "FaultyPutStore",
                source: "request failed before the object was stored".into(),
            }),
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Fails every delete of a path the predicate matches.
#[derive(Debug)]
pub(crate) struct DeleteFails(pub(crate) Arc<dyn ObjectStore>, pub(crate) fn(&str) -> bool);

impl std::fmt::Display for DeleteFails {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DeleteFails({})", self.0)
    }
}

#[async_trait]
impl ObjectStore for DeleteFails {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let inner = self.0.clone();
        let fails = self.1;
        locations
            .then(move |location| {
                let inner = inner.clone();
                async move {
                    let location = location?;
                    if fails(location.as_ref()) {
                        return Err(object_store::Error::Generic {
                            store: "DeleteFails",
                            source: "delete failed".into(),
                        });
                    }
                    inner
                        .delete_stream(futures::stream::once(async { Ok(location) }).boxed())
                        .next()
                        .await
                        .unwrap()
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// Fails each delete of a path the predicate matches, which may keep state,
/// such as failing only the n-th delete.
pub(crate) struct DeleteFailsWhen(
    pub(crate) Arc<dyn ObjectStore>,
    pub(crate) Arc<dyn Fn(&str) -> bool + Send + Sync>,
);

impl std::fmt::Debug for DeleteFailsWhen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DeleteFailsWhen({})", self.0)
    }
}

impl std::fmt::Display for DeleteFailsWhen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DeleteFailsWhen({})", self.0)
    }
}

#[async_trait]
impl ObjectStore for DeleteFailsWhen {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let inner = self.0.clone();
        let fails = self.1.clone();
        locations
            .then(move |location| {
                let (inner, fails) = (inner.clone(), fails.clone());
                async move {
                    let location = location?;
                    if fails(location.as_ref()) {
                        return Err(object_store::Error::Generic {
                            store: "DeleteFailsWhen",
                            source: "delete failed".into(),
                        });
                    }
                    inner
                        .delete_stream(futures::stream::once(async { Ok(location) }).boxed())
                        .next()
                        .await
                        .unwrap()
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// Answers a bulk delete as S3 does when its `DeleteObjects` request is
/// answered with 404 as a whole: one not-found error naming the whole batch,
/// and nothing deleted.
#[derive(Debug)]
pub(crate) struct BatchNotFound(pub(crate) Arc<dyn ObjectStore>);

impl std::fmt::Display for BatchNotFound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BatchNotFound({})", self.0)
    }
}

#[async_trait]
impl ObjectStore for BatchNotFound {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        futures::stream::once(async move {
            let paths: Vec<Path> = locations.try_collect().await?;
            Err(object_store::Error::NotFound {
                path: paths
                    .iter()
                    .map(Path::to_string)
                    .collect::<Vec<_>>()
                    .join(","),
                source: "bucket not found".into(),
            })
        })
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// Fails every read of a path the predicate matches.
#[derive(Debug)]
pub(crate) struct GetFails(pub(crate) Arc<dyn ObjectStore>, pub(crate) fn(&str) -> bool);

impl std::fmt::Display for GetFails {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GetFails({})", self.0)
    }
}

#[async_trait]
impl ObjectStore for GetFails {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if (self.1)(location.as_ref()) {
            return Err(object_store::Error::Generic {
                store: "GetFails",
                source: "get failed".into(),
            });
        }
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.0.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// Ends every recursive LIST with NotFound after its first object, as a
/// listing does when another writer deletes the prefix while it pages.
#[derive(Debug)]
pub(crate) struct ListNotFoundAfterFirst(pub(crate) Arc<dyn ObjectStore>);

impl std::fmt::Display for ListNotFoundAfterFirst {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ListNotFoundAfterFirst({})", self.0)
    }
}

#[async_trait]
impl ObjectStore for ListNotFoundAfterFirst {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.0.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let path = prefix.map(Path::to_string).unwrap_or_default();
        self.0
            .list(prefix)
            .take(1)
            .chain(futures::stream::once(async move {
                Err(object_store::Error::NotFound {
                    path,
                    source: "listed prefix deleted".into(),
                })
            }))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// Once armed, truncates a local file right after the next ranged read of it
/// has opened, so the read's body runs out before the range it asked for.
#[derive(Debug)]
pub(crate) struct TruncateAfterGet {
    inner: Arc<dyn ObjectStore>,
    file: std::path::PathBuf,
    /// The length to truncate to, or `u64::MAX` while disarmed.
    truncate_to: std::sync::atomic::AtomicU64,
}

impl TruncateAfterGet {
    pub(crate) fn new(inner: Arc<dyn ObjectStore>, file: std::path::PathBuf) -> Self {
        Self {
            inner,
            file,
            truncate_to: std::sync::atomic::AtomicU64::new(u64::MAX),
        }
    }

    /// Truncate the file to `len` bytes after the next ranged read opens.
    pub(crate) fn arm(&self, len: u64) {
        self.truncate_to.store(len, Ordering::SeqCst);
    }
}

impl Display for TruncateAfterGet {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "TruncateAfterGet({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for TruncateAfterGet {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let ranged = options.range.is_some();
        let result = self.inner.get_opts(location, options).await?;
        let len = self.truncate_to.swap(u64::MAX, Ordering::SeqCst);
        if ranged && len != u64::MAX {
            std::fs::OpenOptions::new()
                .write(true)
                .open(&self.file)
                .and_then(|f| f.set_len(len))
                .map_err(|e| object_store::Error::Generic {
                    store: "TruncateAfterGet",
                    source: e.into(),
                })?;
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Wraps a store in which a put the predicate matches lands a while after it
/// is received, whether or not the caller still waits for it: a request an
/// object store has received completes after its client stops waiting.
pub(crate) struct LateLandingPutStore {
    inner: Arc<dyn ObjectStore>,
    lands_after: std::time::Duration,
    matches: Box<dyn Fn(&Path) -> bool + Send + Sync>,
}

impl LateLandingPutStore {
    pub(crate) fn new(
        inner: Arc<dyn ObjectStore>,
        lands_after: std::time::Duration,
        matches: impl Fn(&Path) -> bool + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            lands_after,
            matches: Box::new(matches),
        })
    }
}

impl std::fmt::Debug for LateLandingPutStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "LateLandingPutStore({:?})", self.lands_after)
    }
}

impl Display for LateLandingPutStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "LateLandingPutStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for LateLandingPutStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        if !(self.matches)(location) {
            return self.inner.put_opts(location, payload, opts).await;
        }
        // On its own task, so that dropping this call does not stop the put.
        let (inner, location, lands_after) =
            (self.inner.clone(), location.clone(), self.lands_after);
        let landing = tokio::spawn(async move {
            tokio::time::sleep(lands_after).await;
            inner.put_opts(&location, payload, opts).await
        });
        landing.await.map_err(|e| object_store::Error::Generic {
            store: "LateLandingPutStore",
            source: e.into(),
        })?
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The request a [`BeforeRequestStore`] waits for.
#[derive(Clone, Copy, PartialEq)]
enum Request {
    Put,
    List,
    Head,
    Get,
    Delete,
}

/// Wraps a store and, before the first put, LIST, HEAD, GET or delete the predicate
/// matches goes out, runs a task to completion: another handle acting while
/// a write or read is under way.
pub(crate) struct BeforeRequestStore {
    inner: Arc<dyn ObjectStore>,
    /// The request whose location or prefix the predicate sees.
    on: Request,
    matches: Arc<dyn Fn(&Path) -> bool + Send + Sync>,
    task: Arc<std::sync::Mutex<Option<futures::future::BoxFuture<'static, ()>>>>,
}

impl BeforeRequestStore {
    /// Runs `task` before the first put whose location `matches`.
    pub(crate) fn before_put(
        inner: Arc<dyn ObjectStore>,
        matches: impl Fn(&Path) -> bool + Send + Sync + 'static,
        task: futures::future::BoxFuture<'static, ()>,
    ) -> Arc<Self> {
        Self::build(inner, Request::Put, matches, task)
    }

    /// Runs `task` before the first LIST whose prefix `matches`.
    pub(crate) fn before_list(
        inner: Arc<dyn ObjectStore>,
        matches: impl Fn(&Path) -> bool + Send + Sync + 'static,
        task: futures::future::BoxFuture<'static, ()>,
    ) -> Arc<Self> {
        Self::build(inner, Request::List, matches, task)
    }

    /// Runs `task` before the first HEAD whose location `matches`.
    pub(crate) fn before_head(
        inner: Arc<dyn ObjectStore>,
        matches: impl Fn(&Path) -> bool + Send + Sync + 'static,
        task: futures::future::BoxFuture<'static, ()>,
    ) -> Arc<Self> {
        Self::build(inner, Request::Head, matches, task)
    }

    /// Runs `task` before the first GET whose location `matches`.
    pub(crate) fn before_get(
        inner: Arc<dyn ObjectStore>,
        matches: impl Fn(&Path) -> bool + Send + Sync + 'static,
        task: futures::future::BoxFuture<'static, ()>,
    ) -> Arc<Self> {
        Self::build(inner, Request::Get, matches, task)
    }

    /// Runs `task` before the first delete whose location `matches`.
    pub(crate) fn before_delete(
        inner: Arc<dyn ObjectStore>,
        matches: impl Fn(&Path) -> bool + Send + Sync + 'static,
        task: futures::future::BoxFuture<'static, ()>,
    ) -> Arc<Self> {
        Self::build(inner, Request::Delete, matches, task)
    }

    fn build(
        inner: Arc<dyn ObjectStore>,
        on: Request,
        matches: impl Fn(&Path) -> bool + Send + Sync + 'static,
        task: futures::future::BoxFuture<'static, ()>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            on,
            matches: Arc::new(matches),
            task: Arc::new(std::sync::Mutex::new(Some(task))),
        })
    }

    /// Whether the task is still waiting for a matching request.
    pub(crate) fn is_armed(&self) -> bool {
        self.task.lock().unwrap().is_some()
    }

    fn take_task(
        &self,
        request: Request,
        path: &Path,
    ) -> Option<futures::future::BoxFuture<'static, ()>> {
        if request == self.on && (self.matches)(path) {
            self.task.lock().unwrap().take()
        } else {
            None
        }
    }

    async fn run_task_before(&self, request: Request, path: &Path) {
        if let Some(task) = self.take_task(request, path) {
            task.await;
        }
    }
}

impl std::fmt::Debug for BeforeRequestStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BeforeRequestStore").finish_non_exhaustive()
    }
}

impl Display for BeforeRequestStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "BeforeRequestStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for BeforeRequestStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.run_task_before(Request::Put, location).await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.head {
            self.run_task_before(Request::Head, location).await;
        }
        self.run_task_before(Request::Get, location).await;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        if self.on != Request::Delete {
            return self.inner.delete_stream(locations);
        }
        let (inner, matches, task) = (self.inner.clone(), self.matches.clone(), self.task.clone());
        locations
            .then(move |location| {
                let (inner, matches, task) = (inner.clone(), matches.clone(), task.clone());
                async move {
                    let location = location?;
                    let before = if matches(&location) {
                        task.lock().unwrap().take()
                    } else {
                        None
                    };
                    if let Some(before) = before {
                        before.await;
                    }
                    inner
                        .delete_stream(futures::stream::once(async { Ok(location) }).boxed())
                        .next()
                        .await
                        .unwrap()
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let Some(task) = prefix.and_then(|prefix| self.take_task(Request::List, prefix)) else {
            return self.inner.list(prefix);
        };
        let inner = self.inner.clone();
        let prefix = prefix.cloned();
        futures::stream::once(task)
            .flat_map(move |()| inner.list(prefix.as_ref()))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        if let Some(prefix) = prefix {
            self.run_task_before(Request::List, prefix).await;
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Wraps the store of a writer that mints the same instant time as another
/// writer, as two processes can within one millisecond. Once the writer stores
/// its first heartbeat, the instant time in it names `target`'s instant in
/// every path the writer requests, and `target`'s instant time names its own
/// in what it lists.
pub(crate) struct SameInstantTimeStore {
    inner: Arc<dyn ObjectStore>,
    swap: InstantTimeSwap,
}

#[derive(Clone)]
struct InstantTimeSwap {
    own: Arc<std::sync::Mutex<Option<String>>>,
    target: Arc<std::sync::Mutex<Option<String>>>,
}

impl InstantTimeSwap {
    /// `path` with the writer's instant time swapped for the target's when
    /// `outgoing`, or the reverse.
    fn apply(&self, path: &Path, outgoing: bool) -> Path {
        let own = self.own.lock().unwrap().clone();
        let target = self.target.lock().unwrap().clone();
        let (Some(own), Some(target)) = (own, target) else {
            return path.clone();
        };
        let (from, to) = if outgoing {
            (own, target)
        } else {
            (target, own)
        };
        Path::parse(path.as_ref().replace(&from, &to)).expect("instant swap preserves valid path")
    }
}

impl SameInstantTimeStore {
    /// `target` holds the other writer's instant time by the time this writer
    /// stores its first heartbeat.
    pub(crate) fn new(
        inner: Arc<dyn ObjectStore>,
        target: Arc<std::sync::Mutex<Option<String>>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            swap: InstantTimeSwap {
                own: Arc::default(),
                target,
            },
        })
    }
}

impl std::fmt::Debug for SameInstantTimeStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SameInstantTimeStore")
            .finish_non_exhaustive()
    }
}

impl Display for SameInstantTimeStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "SameInstantTimeStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for SameInstantTimeStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        if let Some((_, instant)) = location.as_ref().split_once("/.hoodie/.heartbeat/") {
            self.swap
                .own
                .lock()
                .unwrap()
                .get_or_insert_with(|| instant.to_string());
        }
        let location = self.swap.apply(location, true);
        self.inner.put_opts(&location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let location = self.swap.apply(location, true);
        self.inner.put_multipart_opts(&location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let location = self.swap.apply(location, true);
        self.inner.get_opts(&location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let swap = self.swap.clone();
        self.inner.delete_stream(
            locations
                .map(move |location| location.map(|location| swap.apply(&location, true)))
                .boxed(),
        )
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.map(|prefix| self.swap.apply(prefix, true));
        let swap = self.swap.clone();
        self.inner
            .list(prefix.as_ref())
            .map(move |meta| {
                meta.map(|mut meta| {
                    meta.location = swap.apply(&meta.location, false);
                    meta
                })
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let prefix = prefix.map(|prefix| self.swap.apply(prefix, true));
        let mut listed = self.inner.list_with_delimiter(prefix.as_ref()).await?;
        for meta in &mut listed.objects {
            meta.location = self.swap.apply(&meta.location, false);
        }
        for dir in &mut listed.common_prefixes {
            *dir = self.swap.apply(dir, false);
        }
        Ok(listed)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let (from, to) = (self.swap.apply(from, true), self.swap.apply(to, true));
        self.inner.copy_opts(&from, &to, options).await
    }
}

/// How [`MultipartFaults`] fails a multipart upload.
#[derive(Debug, Clone, Copy)]
pub(crate) enum MultipartFault {
    /// Starting the upload is refused, as for a writer without permission.
    StartRefused,
    /// Starting the upload succeeds and every part is refused, as Azure, which
    /// starts an upload without a request, refuses a writer that may put a
    /// blob but not stage blocks.
    PartsRefused,
    /// Every part lands and the completion fails.
    CompletionFails,
    /// No part ever finishes.
    PartsHang,
}

/// Wraps a store and fails every multipart upload as its fault says, counting
/// the uploads aborted.
#[derive(Debug)]
pub(crate) struct MultipartFaults {
    inner: Arc<dyn ObjectStore>,
    fault: MultipartFault,
    aborts: Arc<AtomicUsize>,
}

impl MultipartFaults {
    pub(crate) fn new(inner: Arc<dyn ObjectStore>, fault: MultipartFault) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fault,
            aborts: Arc::default(),
        })
    }

    pub(crate) fn aborts(&self) -> usize {
        self.aborts.load(Ordering::SeqCst)
    }
}

impl Display for MultipartFaults {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "MultipartFaults({})", self.inner)
    }
}

#[derive(Debug)]
struct FaultedUpload {
    inner: Box<dyn MultipartUpload>,
    fault: MultipartFault,
    aborts: Arc<AtomicUsize>,
}

#[async_trait]
impl MultipartUpload for FaultedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        match self.fault {
            MultipartFault::PartsHang => Box::pin(futures::future::pending()),
            MultipartFault::PartsRefused => Box::pin(futures::future::ready(Err(
                object_store::Error::PermissionDenied {
                    path: "part".to_string(),
                    source: "injected missing staging permission".into(),
                },
            ))),
            _ => self.inner.put_part(data),
        }
    }

    async fn complete(&mut self) -> Result<PutResult> {
        match self.fault {
            MultipartFault::CompletionFails => Err(object_store::Error::Generic {
                store: "MultipartFaults",
                source: "injected completion failure".into(),
            }),
            _ => self.inner.complete().await,
        }
    }

    async fn abort(&mut self) -> Result<()> {
        self.aborts.fetch_add(1, Ordering::SeqCst);
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for MultipartFaults {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        if let MultipartFault::StartRefused = self.fault {
            return Err(object_store::Error::PermissionDenied {
                path: location.to_string(),
                source: "injected missing multipart permission".into(),
            });
        }
        Ok(Box::new(FaultedUpload {
            inner: self.inner.put_multipart_opts(location, opts).await?,
            fault: self.fault,
            aborts: self.aborts.clone(),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instant_time_swap_preserves_encoded_short_path_segments() {
        let swap = InstantTimeSwap {
            own: Arc::new(std::sync::Mutex::new(Some("20260101000000001".to_string()))),
            target: Arc::new(std::sync::Mutex::new(Some("20260101000000002".to_string()))),
        };

        let encoded = Path::parse(
            "C:/Users/RUNNER%7E1/AppData/Local/Temp/t/.hoodie/timeline/20260101000000001.requested",
        )
        .unwrap();
        let swapped = swap.apply(&encoded, true);
        assert_eq!(
            swapped.as_ref(),
            "C:/Users/RUNNER%7E1/AppData/Local/Temp/t/.hoodie/timeline/20260101000000002.requested"
        );
        assert_eq!(swap.apply(&swapped, false).as_ref(), encoded.as_ref());

        let literal = Path::parse(
            "C:/Users/RUNNER~1/AppData/Local/Temp/t/.hoodie/timeline/20260101000000001.requested",
        )
        .unwrap();
        let literal_swapped = swap.apply(&literal, true);
        assert_eq!(
            literal_swapped.as_ref(),
            "C:/Users/RUNNER~1/AppData/Local/Temp/t/.hoodie/timeline/20260101000000002.requested"
        );
        assert_eq!(
            swap.apply(&literal_swapped, false).as_ref(),
            literal.as_ref()
        );
    }
}
