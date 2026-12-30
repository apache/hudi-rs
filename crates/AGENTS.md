# Rust Conventions

## Error Handling

- **No `.unwrap()` / `.expect()` / `panic!()`** in non-test code (Critical). `unreachable!()`
  only with a comment justifying the invariant.
- **Errors carry context** — typed `thiserror` variants (`CoreError` in `hudi-core`) whose
  messages name the offending value. Avoid bare `.map_err(Into::into)`.

```rust
// GOOD — with context
let version: isize = value
    .parse()
    .map_err(|e| CoreError::InvalidValue(format!("table version '{value}' is not a number: {e}")))?;

// BAD — no context
let version: isize = value.parse().map_err(|e| CoreError::InvalidValue(e.to_string()))?;
```

## Async

- **No blocking I/O in async** (`std::fs::*`, `std::thread::sleep`); use Tokio or
  `tokio::task::spawn_blocking`. Async functions must return `Send` futures (no `Rc` or `RefCell`
  across await points).

## Memory & Performance

- **Avoid unnecessary `.clone()`** on `RecordBatch` / `Schema` / `Vec<_>`. Prefer `&str`, `&[T]`,
  `Cow<'_, str>` in parameters.
- **Prefer streaming over collecting** — don't collect streams of `RecordBatch` into `Vec` when
  you can process them incrementally.
- Prefer Arrow compute kernels over hand-rolled loops. Use `arrow::compute::concat_batches` for
  combining batches.

## API Design

- **Builder pattern** for many-optional types: consume `self`, return `Self`, finalize with
  `build()`.

```rust
pub struct TableBuilder {
    base_uri: String,
    options: HashMap<String, String>,
}

impl TableBuilder {
    pub fn from_base_uri(uri: impl Into<String>) -> Self { ... }
    pub fn with_option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self { ... }
    pub async fn build(self) -> Result<Table> { ... }
}
```

- **Public items must have doc comments** (examples for non-trivial APIs; note panics, errors,
  safety). Examples run as doctests in CI. For one that needs a real table, prefer hidden (`# `)
  lines that build a small table in a `tempfile::tempdir()` so the example runs and asserts, as
  the crate-level examples in `crates/core/src/lib.rs` and `crates/hudi/src/lib.rs` do; where
  that is not practical, mark it `no_run` with hidden setup lines so it still compiles. Avoid
  `ignore`, which is not compiled at all.
  A sketch on an item not reachable outside the crate (for example in a `pub(crate)` module)
  goes in a `text` block.
- **Other comments stay short.** An item that is not published (not reachable from outside the
  crate: private, `pub(crate)`, or `pub` inside a private module) may carry one or two lines. So
  may a test. Longer reasoning goes in `docs/reader-design.md` or `docs/writer-design.md`. A
  `// SAFETY:` comment is as long as its argument needs.
- **A module doc (`//!`) on a private module** is one or two lines: what the module holds and, if
  useful, which design doc section explains it.
- **Java parity.** A comment may name the Java class and method it mirrors
  (`HoodieTimeline#containsInstant`). The explanation goes in the design doc. No line numbers; add
  the release tag only where releases differ.

## Testing

Unit tests are colocated under `#[cfg(test)] mod tests`; use `#[tokio::test]` for async.
Naming: `test_<function>_<scenario>_<expected>`. Shared fixtures in `crates/test`. The test name
says the scenario; a test may carry one or two lines of comment, not a paragraph.

## Style

Run `make format-rust check-rust` before submitting to match CI.

- **Dead code** (`hudi-core` library code): no `#[allow(dead_code)]`, and never module-wide. An
  item kept without a production caller carries `#[expect(dead_code, reason = "...")]` saying why
  it stays (its Java counterpart, or what will call it). A test-only item is `#[cfg(test)]`, or
  carries `#[cfg_attr(not(test), expect(...))]` where `#[cfg(test)]` does not fit, such as a struct
  field. CI checks the lib with and without default features, and the lib test build with all
  features only, so an item used only with `spill-rocksdb` is caught by
  `cargo clippy -p hudi-core --lib --no-default-features -- -D warnings`.
- **Inline format args** (Rust 1.95.0+): `format!("{x}")`, not `format!("{}", x)`; expressions
  like `path.display()` still require positional args.
