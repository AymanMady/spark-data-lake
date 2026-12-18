# `src/spark/demos/02_partitions.py`

> DEMO 2 - PARTITIONS, repartition() and coalesce() (phase 6).

Reference for the public API of `src/spark/demos/02_partitions.py` (138 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Project: `src.spark.spark_session`, `src.spark.utils`
- Standard library: `time`

## Functions

### `section`

```python
section(title: str) -> None
```

### `describe_partitions`

```python
describe_partitions(df, label: str) -> list[int]
```

### `timed`

```python
timed(label: str, fn)
```

### `main`

```python
main() -> int
```

## Usage

This module is also a script:

```bash
python src/spark/demos/02_partitions.py
```
