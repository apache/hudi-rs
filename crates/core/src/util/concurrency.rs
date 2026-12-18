// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Running an async operation over a list with a ceiling on how many are in
//! flight at once.

use crate::Result;
use crate::error::CoreError;
use std::future::Future;

/// The host's cores, which the default concurrency of a write follows.
///
/// A test fixes the count on its thread with [`fix_available_cores`], so that
/// which of a write's requests run together does not depend on the host.
pub(crate) fn available_cores() -> usize {
    #[cfg(test)]
    if let Some(cores) = FIXED_CORES.with(std::cell::Cell::get) {
        return cores;
    }
    std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get)
}

#[cfg(test)]
thread_local! {
    static FIXED_CORES: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// Makes [`available_cores`] return `cores` on the calling thread until the
/// returned guard is dropped.
#[cfg(test)]
pub(crate) fn fix_available_cores(cores: usize) -> FixedCores {
    FixedCores(FIXED_CORES.with(|fixed| fixed.replace(Some(cores))))
}

#[cfg(test)]
pub(crate) struct FixedCores(Option<usize>);

#[cfg(test)]
impl Drop for FixedCores {
    fn drop(&mut self) {
        FIXED_CORES.with(|fixed| fixed.set(self.0));
    }
}

/// Caps concurrent instant reads during timeline archival and rollback lookups.
/// Each instant issues at most one object-store GET at a time.
pub(crate) const TIMELINE_READ_CONCURRENCY: usize = 8;

/// Aborts the spawned task when dropped. The task stops at its next await;
/// work it already handed to the blocking pool still runs to completion.
pub(crate) struct AbortOnDrop<T>(pub(crate) tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> std::future::Future for AbortOnDrop<T> {
    type Output = std::result::Result<T, tokio::task::JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.0).poll(cx)
    }
}

/// Run `fut` as a task on the current multi-thread runtime, so it can make
/// progress on another worker thread than the one awaiting it. Without one (no
/// runtime, or a current-thread runtime with no other thread to use) `fut` is
/// awaited in place.
///
/// Dropping the returned future aborts the task, so a caller that gives up on a
/// read (an error elsewhere, a dropped stream) does not leave it running. A
/// panic in a spawned task comes back as an error rather than unwinding the
/// caller.
pub(crate) async fn spawn_aborting<R, Fut>(fut: Fut) -> Result<R>
where
    R: Send + 'static,
    Fut: Future<Output = Result<R>> + Send + 'static,
{
    let handle = match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => h,
        _ => return fut.await,
    };
    AbortOnDrop(handle.spawn(fut)).await.unwrap_or_else(|e| {
        Err(CoreError::ReadFileSliceError(format!(
            "read task failed: {e}"
        )))
    })
}

/// One permit per core, shared by every CPU job in the process.
fn cpu_permits() -> &'static std::sync::Arc<tokio::sync::Semaphore> {
    static PERMITS: std::sync::OnceLock<std::sync::Arc<tokio::sync::Semaphore>> =
        std::sync::OnceLock::new();
    PERMITS.get_or_init(|| std::sync::Arc::new(tokio::sync::Semaphore::new(cpu_job_slots())))
}

/// How many CPU jobs may run at once across the process.
pub(crate) fn cpu_job_slots() -> usize {
    std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get)
}

type CpuJob<T> = AbortOnDrop<Result<T>>;

fn spawn_cpu_job<T, F>(handle: &tokio::runtime::Handle, job: F) -> CpuJob<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    let permits = cpu_permits().clone();
    AbortOnDrop(handle.spawn(async move {
        let permit = permits
            .acquire_owned()
            .await
            .map_err(|e| CoreError::Write(format!("cpu job could not start: {e}")))?;
        // The permit moves into the blocking closure: aborting this task does
        // not stop a started job, so the job, not the task, must release its
        // core.
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            job()
        })
        .await
        .map_err(|e| CoreError::Write(format!("cpu job failed: {e}")))?
    }))
}

async fn join_cpu_job<T>(job: CpuJob<T>) -> Result<T> {
    job.await
        .map_err(|e| CoreError::Write(format!("cpu job failed: {e}")))?
}

/// Run CPU-bound `jobs` on the blocking pool, results in job order.
///
/// At most one job per core runs at a time across every caller in the process,
/// so files encoded at once share the cores instead of each claiming all of
/// them. Jobs may start in any order; only the results are ordered. The first
/// error is returned and jobs not yet started are dropped. A job already
/// running when the call is dropped runs to completion and holds its core
/// until then.
///
/// Outside a runtime the jobs run in place, one after another.
pub(crate) async fn run_cpu_jobs<T, F>(jobs: Vec<F>) -> Result<Vec<T>>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return jobs.into_iter().map(|job| job()).collect();
    };
    let running: Vec<_> = jobs
        .into_iter()
        .map(|job| spawn_cpu_job(&handle, job))
        .collect();
    let mut results = Vec::with_capacity(running.len());
    for job in running {
        results.push(join_cpu_job(job).await?);
    }
    Ok(results)
}

/// Run each group of CPU jobs from `groups` as [`run_cpu_jobs`] does, and hand
/// each group's results, in group order, to `append` on `acc` as soon as that
/// group and every group before it are done.
///
/// A group is taken from `groups` only when fewer than `window` groups are
/// running or waiting to be appended, so whatever a group holds (its inputs,
/// its jobs, its results) is alive for at most `window` groups at a time.
/// `append` runs as a CPU job of its own. The first error is returned and
/// jobs not yet started are dropped. A job already running when the call
/// fails or is dropped runs to completion and holds its core until then.
///
/// Outside a runtime the groups run in place, one after another.
pub(crate) async fn run_cpu_job_groups<T, F, G, A>(
    groups: G,
    window: usize,
    mut acc: A,
    append: fn(&mut A, Vec<T>) -> Result<()>,
) -> Result<A>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
    G: Iterator<Item = Result<Vec<F>>> + Send,
    A: Send + 'static,
{
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        for group in groups {
            let results = group?.into_iter().map(|job| job()).collect::<Result<_>>()?;
            append(&mut acc, results)?;
        }
        return Ok(acc);
    };
    let mut groups = groups.fuse();
    let mut running = std::collections::VecDeque::<Vec<CpuJob<T>>>::new();
    loop {
        while running.len() < window.max(1) {
            let Some(group) = groups.next() else { break };
            running.push_back(
                group?
                    .into_iter()
                    .map(|job| spawn_cpu_job(&handle, job))
                    .collect(),
            );
        }
        let Some(group) = running.pop_front() else {
            return Ok(acc);
        };
        let mut results = Vec::with_capacity(group.len());
        for job in group {
            results.push(join_cpu_job(job).await?);
        }
        let appended = spawn_cpu_job(&handle, move || {
            let mut acc = acc;
            append(&mut acc, results).map(|()| acc)
        });
        acc = join_cpu_job(appended).await?;
    }
}

/// Overlap two CPU-bound batch transforms while preserving scan order.
pub(crate) fn map_batches_ordered(
    batches: futures::stream::BoxStream<'static, Result<arrow_array::RecordBatch>>,
    transform: impl Fn(arrow_array::RecordBatch) -> Result<arrow_array::RecordBatch>
    + Send
    + Sync
    + 'static,
) -> futures::stream::BoxStream<'static, Result<arrow_array::RecordBatch>> {
    use futures::StreamExt;
    let transform = std::sync::Arc::new(transform);
    batches
        .map(move |batch| {
            let transform = transform.clone();
            async move {
                let batch = batch?;
                let Ok(handle) = tokio::runtime::Handle::try_current() else {
                    return transform(batch);
                };
                AbortOnDrop(handle.spawn_blocking(move || transform(batch)))
                    .await
                    .map_err(|err| {
                        CoreError::ReadFileSliceError(format!("batch transform: {err}"))
                    })?
            }
        })
        .buffered(2)
        .boxed()
}

/// Apply `op` to every item, at most `concurrency` at a time, keeping input
/// order in the output.
///
/// Order is preserved because a caller concatenating the results should not see
/// its row order shift with scheduling. Any single failure aborts the whole run:
/// a partially-read table is not a useful answer.
///
/// One `try_join_all` per chunk rather than a sliding window. A chunk waits for
/// its slowest member, so this is slightly less busy than a true window — but
/// the goal is the ceiling, not maximal overlap, and the sliding-window form
/// (`buffered` over these futures) cannot be proven `Send`: the futures borrow
/// their item, and the higher-ranked lifetimes inside `FuturesOrdered` then
/// defeat auto-trait inference for any caller that spawns the read.
///
/// `concurrency` is clamped to at least 1, so a misconfigured 0 reads
/// sequentially rather than returning nothing — silently reading no slices would
/// look like an empty table.
pub(crate) async fn bounded_in_order<'a, T, R, F, Fut>(
    items: &'a [T],
    concurrency: usize,
    op: F,
) -> Result<Vec<R>>
where
    // The input lifetime is tied to the slice rather than left higher-ranked:
    // a `Fn(&T) -> Fut` with a single `Fut` cannot name the borrow its future
    // holds, and the resulting `'1 must outlive '2` is unsatisfiable.
    F: Fn(&'a T) -> Fut,
    Fut: Future<Output = Result<R>>,
{
    let concurrency = concurrency.max(1);
    let mut out = Vec::with_capacity(items.len());
    for chunk in items.chunks(concurrency) {
        let running = chunk.iter().map(&op);
        out.extend(futures::future::try_join_all(running).await?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[test]
    fn batch_transform_can_be_polled_outside_tokio() {
        use futures::{StreamExt, TryStreamExt};
        let batch =
            arrow_array::RecordBatch::new_empty(std::sync::Arc::new(arrow_schema::Schema::empty()));
        let stream = futures::stream::iter([Ok(batch.clone())]).boxed();
        let result: Vec<_> =
            futures::executor::block_on(map_batches_ordered(stream, Ok).try_collect()).unwrap();
        assert_eq!(result, [batch]);
    }

    /// Dropping the wrapper stops the task instead of leaving it running.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spawn_aborting_aborts_the_task_on_drop() {
        let finished = Arc::new(AtomicBool::new(false));
        let flag = finished.clone();
        let read = spawn_aborting(async move {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            flag.store(true, Ordering::SeqCst);
            Ok(())
        });
        // Start the task, then give up on it.
        let _ = tokio::time::timeout(std::time::Duration::from_millis(10), read).await;
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        assert!(
            !finished.load(Ordering::SeqCst),
            "the dropped task kept running"
        );
    }

    /// Outside any runtime the future is awaited in place instead of panicking
    /// on a missing reactor.
    #[test]
    fn spawn_aborting_runs_in_place_without_a_runtime() {
        let got = futures::executor::block_on(spawn_aborting(async { Ok(7) })).unwrap();
        assert_eq!(got, 7);
    }

    /// A panic in the task comes back as an error.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spawn_aborting_reports_a_panic_as_an_error() {
        let result: Result<()> = spawn_aborting(async { panic!("boom") }).await;
        let err = result.expect_err("a panicking task must fail the read");
        assert!(err.to_string().contains("read task failed"), "{err}");
    }

    /// Results come back in job order whatever order the jobs finish in.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cpu_jobs_return_results_in_job_order() -> Result<()> {
        let jobs: Vec<_> = (0..64u64)
            .map(|n| {
                move || {
                    std::thread::sleep(std::time::Duration::from_millis((64 - n) % 4));
                    Ok(n * 2)
                }
            })
            .collect();
        let got = run_cpu_jobs(jobs).await?;
        assert_eq!(got, (0..64).map(|n| n * 2).collect::<Vec<_>>());
        Ok(())
    }

    /// No more jobs run at once than there are cores.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cpu_jobs_run_one_per_core_at_most() -> Result<()> {
        let cores = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
        let live = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let jobs: Vec<_> = (0..cores * 4)
            .map(|_| {
                let (live, peak) = (live.clone(), peak.clone());
                move || {
                    let now = live.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    live.fetch_sub(1, Ordering::SeqCst);
                    Ok(())
                }
            })
            .collect();
        run_cpu_jobs(jobs).await?;
        let peak = peak.load(Ordering::SeqCst);
        assert!(peak <= cores, "{peak} jobs ran at once on {cores} cores");
        Ok(())
    }

    /// A failing job fails the call with its own error.
    #[tokio::test]
    async fn cpu_jobs_return_the_first_error() {
        let jobs: Vec<Box<dyn FnOnce() -> Result<u32> + Send>> = vec![
            Box::new(|| Ok(1)),
            Box::new(|| Err(CoreError::Write("job two failed".to_string()))),
            Box::new(|| Ok(3)),
        ];
        let err = run_cpu_jobs(jobs).await.expect_err("the call must fail");
        assert!(err.to_string().contains("job two failed"), "{err}");
    }

    /// A panic in a job comes back as an error.
    #[tokio::test]
    async fn cpu_jobs_report_a_panic_as_an_error() {
        let jobs = vec![|| -> Result<()> { panic!("boom") }];
        let err = run_cpu_jobs(jobs).await.expect_err("the call must fail");
        assert!(err.to_string().contains("cpu job failed"), "{err}");
    }

    /// Outside a runtime the jobs run in place.
    #[test]
    fn cpu_jobs_run_in_place_without_a_runtime() {
        let jobs: Vec<_> = (0..3u32).map(|n| move || Ok(n + 1)).collect();
        let got = futures::executor::block_on(run_cpu_jobs(jobs)).unwrap();
        assert_eq!(got, [1, 2, 3]);
    }

    type Job = Box<dyn FnOnce() -> Result<usize> + Send>;

    /// Groups appended so far, and how many groups were taken but not yet
    /// appended, right now and at most.
    #[derive(Default)]
    struct GroupLog {
        appended: Vec<Vec<usize>>,
        live: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
    }

    impl GroupLog {
        /// `groups` groups of `jobs` jobs, each group counted live from the
        /// moment it is taken until it is appended.
        fn groups(
            &self,
            groups: usize,
            jobs: usize,
        ) -> impl Iterator<Item = Result<Vec<Job>>> + use<> {
            let (live, peak) = (self.live.clone(), self.peak.clone());
            (0..groups).map(move |group| {
                let now = live.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                Ok((0..jobs)
                    .map(|job| -> Job {
                        Box::new(move || {
                            std::thread::sleep(std::time::Duration::from_micros((job % 3) as u64));
                            Ok(group * jobs + job)
                        })
                    })
                    .collect())
            })
        }

        fn append(&mut self, results: Vec<usize>) -> Result<()> {
            self.live.fetch_sub(1, Ordering::SeqCst);
            self.appended.push(results);
            Ok(())
        }
    }

    /// With 1,024 groups of 32 jobs, no more than `window` groups are taken
    /// and not yet appended at once, and every group is appended in order with
    /// its results in job order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cpu_job_groups_hold_at_most_window_groups() -> Result<()> {
        let (groups, jobs, window) = (1024, 32, 3);
        let log = GroupLog::default();
        let taken = log.groups(groups, jobs);
        let log = run_cpu_job_groups(taken, window, log, GroupLog::append).await?;
        let peak = log.peak.load(Ordering::SeqCst);
        assert!(
            peak <= window,
            "{peak} groups live with a window of {window}"
        );
        let expected: Vec<Vec<usize>> = (0..groups)
            .map(|group| (group * jobs..(group + 1) * jobs).collect())
            .collect();
        assert_eq!(log.appended, expected);
        assert_eq!(log.live.load(Ordering::SeqCst), 0);
        Ok(())
    }

    /// A failing job fails the call without taking the groups behind the
    /// window.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cpu_job_groups_stop_at_the_first_error() {
        let taken = Arc::new(AtomicUsize::new(0));
        let counter = taken.clone();
        let groups = (0..100usize).map(move |group| -> Result<Vec<_>> {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(vec![move || {
                if group == 5 {
                    Err(CoreError::Write("group five failed".to_string()))
                } else {
                    Ok(group)
                }
            }])
        });
        let append = |acc: &mut Vec<usize>, results: Vec<usize>| -> Result<()> {
            acc.extend(results);
            Ok(())
        };
        let err = run_cpu_job_groups(groups, 2, Vec::new(), append)
            .await
            .expect_err("the call must fail");
        assert!(err.to_string().contains("group five failed"), "{err}");
        let taken = taken.load(Ordering::SeqCst);
        assert!(taken <= 7, "{taken} groups taken with a window of 2");
    }

    /// Outside a runtime the groups run in place, in order.
    #[test]
    fn cpu_job_groups_run_in_place_without_a_runtime() {
        let log = GroupLog::default();
        let taken = log.groups(3, 2);
        let log = futures::executor::block_on(run_cpu_job_groups(taken, 2, log, GroupLog::append))
            .unwrap();
        assert_eq!(log.appended, [vec![0, 1], vec![2, 3], vec![4, 5]]);
        assert_eq!(log.peak.load(Ordering::SeqCst), 1);
    }

    /// Output order follows input order, not completion order.
    #[tokio::test]
    async fn results_keep_input_order() -> Result<()> {
        let items: Vec<u32> = (0..10).collect();
        let got = bounded_in_order(&items, 4, |n| {
            let n = *n;
            async move { Ok(n * 2) }
        })
        .await?;
        assert_eq!(got, (0..10).map(|n| n * 2).collect::<Vec<_>>());
        Ok(())
    }

    /// The ceiling is real: with a concurrency of 2 over 6 items, no more than
    /// two are ever in flight. Asserting the observed peak rather than the
    /// configured value, which would pass even if the chunking were removed.
    #[tokio::test]
    async fn no_more_than_concurrency_run_at_once() -> Result<()> {
        let live = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let items: Vec<u32> = (0..6).collect();
        bounded_in_order(&items, 2, |_| {
            let (live, peak) = (&live, &peak);
            async move {
                let now = live.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio::task::yield_now().await;
                live.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .await?;
        assert_eq!(
            peak.load(Ordering::SeqCst),
            2,
            "at most `concurrency` operations may be in flight"
        );
        Ok(())
    }

    /// A concurrency of 0 must read everything sequentially, never nothing.
    #[tokio::test]
    async fn zero_concurrency_reads_sequentially() -> Result<()> {
        let items: Vec<u32> = (0..5).collect();
        let got = bounded_in_order(&items, 0, |n| {
            let n = *n;
            async move { Ok(n) }
        })
        .await?;
        assert_eq!(got, items, "0 must clamp to 1, not drop every item");
        Ok(())
    }
}
