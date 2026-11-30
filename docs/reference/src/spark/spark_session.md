# `src/spark/spark_session.py`

> SparkSession factory (phase 4).

Reference for the public API of `src/spark/spark_session.py` (97 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Standard library: `os`

## Functions

### `get_spark`

```python
get_spark(app_name: str, master: str | None=None, local: bool=False, extra_conf: dict[str, str] | None=None) -> SparkSession
```

Create (or retrieve) a SparkSession.

### `describe_session`

```python
describe_session(spark: SparkSession) -> dict[str, str]
```

Return the information needed to understand what is about to run.
