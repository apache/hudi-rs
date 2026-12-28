# Python Conventions

## Linting & Formatting

Run `make format-python check-python` before submitting to match CI.

`ruff` (`E4 E7 E9 F I`, target `py310`) + `mypy --strict` over `hudi/*.py`. `snake_case`,
docstrings on public APIs, type hints in `python/hudi/_internal.pyi`.

## PyO3 Patterns

### Error Handling

Convert Rust errors to specific Python exceptions; never let a panic surface to Python.

```rust
// GOOD
#[pyfunction]
fn read_table(path: &str) -> PyResult<PyObject> {
    let result = hudi_core::read_table(path)
        .map_err(PythonError::from)?; // raises the hudi.HudiCoreError subclass for the failure
    // ...
}

// BAD — panics on error
#[pyfunction]
fn read_table(path: &str) -> PyObject {
    let result = hudi_core::read_table(path).unwrap();
    // ...
}
```

### GIL Management

Release the GIL with `py.detach(...)` (PyO3's former `allow_threads`) for blocking I/O and
any other wait for the tokio runtime: Rust log messages go to Python's `logging`, so a worker
thread that logs needs the GIL.

```rust
fn read_files(&self, py: Python<'_>, paths: Vec<String>) -> PyResult<Vec<PyObject>> {
    let batches = py.detach(|| {
        self.inner.read_files_blocking(&paths)
    })?;
    // ...
}
```

### PyArrow Integration

Use `arrow::pyarrow::ToPyArrow` for zero-copy Arrow <-> PyArrow.

## Testing

Tests in `python/tests/`.

```python
import pytest
from hudi import HudiCoreError, HudiReadOptions, HudiTableBuilder


def test_read_snapshot_with_filters():
    table = HudiTableBuilder.from_base_uri("/tmp/test").build()
    batches = table.read(HudiReadOptions(filters=[("city", "=", "test")]))
    assert len(batches) > 0


def test_invalid_path_raises():
    with pytest.raises(HudiCoreError):
        HudiTableBuilder.from_base_uri("/nonexistent").build()
```
