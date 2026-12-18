# `src/spark/utils.py`

> Cross-cutting utilities: logging, timing, DataFrame inspection.

Reference for the public API of `src/spark/utils.py` (170 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Standard library: `collections`, `contextlib`, `logging`, `os`, `pathlib`, `shutil`, `sys`, `time`

## Constants

- `PROJECT_ROOT = Path(os.getenv('PROJECT_ROOT', '/opt/workspace'))`
- `DATA_DIR = PROJECT_ROOT / 'data'`
- `RAW = DATA_DIR / 'raw'`
- `BRONZE = DATA_DIR / 'bronze'`
- `SILVER = DATA_DIR / 'silver'`
- `GOLD = DATA_DIR / 'gold'`

## Functions

### `get_logger`

```python
get_logger(stage: str) -> logging.Logger
```

Logger prefixed by the pipeline stage: [BRONZE], [SILVER], [GOLD]...

### `timer`

```python
timer(logger: logging.Logger, label: str) -> Iterator[dict]
```

Time a block of code.

### `bench`

```python
bench(fn, runs: int=3, warmup: int=1) -> dict
```

Reliable measurement of a function's execution time.

### `human_bytes`

```python
human_bytes(nbytes: float) -> str
```

### `path_size`

```python
path_size(path: Path) -> int
```

Total size of a file or a directory (recursive).

### `reset_dir`

```python
reset_dir(path: Path) -> Path
```

Delete then recreate a directory (so the jobs stay idempotent).

### `partition_report`

```python
partition_report(df: DataFrame, label: str='') -> str
```

A DataFrame's partition count: the basis of any performance reasoning.

### `rows_per_partition`

```python
rows_per_partition(df: DataFrame) -> list[int]
```

Number of rows per partition.

### `log_dataframe`

```python
log_dataframe(logger: logging.Logger, df: DataFrame, name: str, count: bool=True) -> int | None
```

Log a DataFrame summary. count=False avoids an expensive action.
