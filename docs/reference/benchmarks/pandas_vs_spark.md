# `benchmarks/pandas_vs_spark.py`

> BENCHMARK Pandas vs PySpark (phase 16).

Reference for the public API of `benchmarks/pandas_vs_spark.py` (275 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pandas`
- Project: `src.generator.generate_data`, `src.spark.spark_session`, `src.spark.utils`
- Standard library: `argparse`, `datetime`, `gc`, `json`, `os`, `pathlib`, `resource`, `shutil`, `subprocess`, `sys`, `time`

## Constants

- `BENCH_DIR = PROJECT_ROOT / 'data' / 'bench'`
- `RESULTS_DIR = PROJECT_ROOT / 'benchmarks' / 'results'`
- `PANDAS_MEMORY_FACTOR = 10`

## Functions

### `available_memory_bytes`

```python
available_memory_bytes() -> int
```

Memory actually available (MemAvailable), not total memory.

### `peak_rss_bytes`

```python
peak_rss_bytes() -> int
```

Peak memory of the CURRENT PROCESS since it started.

### `run_pandas`

```python
run_pandas(csv_path: Path) -> dict
```

Pandas pipeline: everything fits (or does not) in the memory of ONE process.

### `run_spark`

```python
run_spark(spark, csv_path: Path) -> dict
```

PySpark pipeline: the same processing, distributed across the executors.

### `prepare_dataset`

```python
prepare_dataset(size: str, keep: bool) -> Path
```

Generate (or reuse) the dataset for a given size.

### `main`

```python
main(argv: list[str] | None=None) -> int
```

## Usage

This module is also a script:

```bash
python benchmarks/pandas_vs_spark.py
```
