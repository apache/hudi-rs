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

use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::executor::block_on;
use futures::future::{Either, select};
use log::{LevelFilter, Log, Metadata, Record};
use pyo3::prelude::*;
use tokio::sync::Notify;
use tokio::task::{JoinError, JoinHandle};

/// Messages that hold the GIL or wait for it.
static IN_PROGRESS: AtomicUsize = AtomicUsize::new(0);
/// Notified before a message asks for the GIL.
static NEEDS_GIL: Notify = Notify::const_new();
/// Set once the interpreter exits, after which messages are dropped.
static EXITING: AtomicBool = AtomicBool::new(false);

#[cfg(not(tarpaulin_include))]
struct PythonLogger(pyo3_log::Logger);

#[cfg(not(tarpaulin_include))]
impl Log for PythonLogger {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.0.enabled(metadata)
    }

    fn log(&self, record: &Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        IN_PROGRESS.fetch_add(1, Ordering::SeqCst);
        if !EXITING.load(Ordering::SeqCst) {
            NEEDS_GIL.notify_waiters();
            self.0.log(record);
        }
        IN_PROGRESS.fetch_sub(1, Ordering::SeqCst);
    }

    fn flush(&self) {}
}

/// Forwards Rust log messages to Python's `logging` until the interpreter exits.
#[cfg(not(tarpaulin_include))]
pub fn init(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let logger = pyo3_log::Logger::new(m.py(), pyo3_log::Caching::default())?;
    // An error means this process imported the module before, so its logger is in place.
    if log::set_boxed_logger(Box::new(PythonLogger(logger))).is_ok() {
        log::set_max_level(LevelFilter::Debug);
        let stop = wrap_pyfunction!(stop_forwarding, m)?;
        m.py().import("atexit")?.call_method1("register", (stop,))?;
    }
    Ok(())
}

/// Drops messages from now on and waits for those in progress. A background task, such as a
/// compaction, can outlive the interpreter, and asking for the GIL then can crash the process.
#[cfg(not(tarpaulin_include))]
#[pyfunction]
fn stop_forwarding(py: Python<'_>) {
    EXITING.store(true, Ordering::SeqCst);
    py.detach(|| {
        while IN_PROGRESS.load(Ordering::SeqCst) > 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    });
}

/// Waits for `task` on a thread that may hold the GIL, which `task` needs if it logs.
///
/// The GIL is released only once a message needs it. Releasing it takes attaching to Python
/// first, and a thread without the GIL would then wait for other Python threads every time.
#[cfg(not(tarpaulin_include))]
pub fn wait_for_task<T: Send>(mut task: JoinHandle<T>) -> Result<T, JoinError> {
    // Created before the check below, so a message that starts after the check is not missed.
    let needs_gil = pin!(NEEDS_GIL.notified());
    if IN_PROGRESS.load(Ordering::SeqCst) == 0
        && let Either::Left((done, _)) = block_on(select(&mut task, needs_gil))
    {
        return done;
    }
    Python::attach(|py| py.detach(|| block_on(task)))
}
