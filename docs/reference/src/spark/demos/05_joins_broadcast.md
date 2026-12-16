# `src/spark/demos/05_joins_broadcast.py`

> DEMO 5 - JOINS and BROADCAST JOIN (phase 11).

Reference for the public API of `src/spark/demos/05_joins_broadcast.py` (151 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Project: `src.spark.spark_session`, `src.spark.utils`

## Functions

### `section`

```python
section(title: str) -> None
```

### `join_strategy`

```python
join_strategy(df) -> str
```

Extract the join strategy Catalyst picked from the physical plan.

### `main`

```python
main() -> int
```

## Usage

This module is also a script:

```bash
python src/spark/demos/05_joins_broadcast.py
```
