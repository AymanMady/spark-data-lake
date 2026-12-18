# `src/spark/bronze_to_silver.py`

> BRONZE -> SILVER (phases 5 and 14).

Reference for the public API of `src/spark/bronze_to_silver.py` (406 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Project: `src.spark.data_quality`, `src.spark.schemas`, `src.spark.spark_session`, `src.spark.utils`
- Standard library: `argparse`, `pathlib`, `sys`

## Constants

- `QUARANTINE = DATA_DIR / 'quarantine'`
- `QUALITY_REPORTS = DATA_DIR / 'quality'`
- `MIN_VALID_RATIO = 0.8`
- `EMAIL_REGEX = '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$'`
- `PROCESSORS` (dict with 3 keys)

## Functions

### `clean_text`

```python
clean_text(col: str) -> F.Column
```

Strip stray whitespace and normalise casing.

### `parse_flexible_date`

```python
parse_flexible_date(col: str, formats: list[str]) -> F.Column
```

Try several date formats and keep the first one that works.

### `clean_email`

```python
clean_email(col: str) -> F.Column
```

Normalise the email, then NULL if the result is not a valid address.

### `check_schema`

```python
check_schema(df: DataFrame, expected: list[str], name: str) -> None
```

Check that the expected columns are present.

### `finalize`

```python
finalize(df_clean: DataFrame, rules: list[Rule], dedup_keys: list[str], name: str, rows_read: int) -> tuple[DataFrame, DataFrame, QualityReport, DataFrame]
```

Apply the rules, split valid/invalid, deduplicate, produce the report.

### `write_silver`

```python
write_silver(df: DataFrame, name: str, output: Path, partition_by: list[str] | None=None) -> None
```

### `write_quarantine`

```python
write_quarantine(df: DataFrame, name: str) -> None
```

### `process_customers`

```python
process_customers(spark: SparkSession, bronze: Path, output: Path) -> QualityReport
```

### `process_products`

```python
process_products(spark: SparkSession, bronze: Path, output: Path) -> QualityReport
```

### `process_orders`

```python
process_orders(spark: SparkSession, bronze: Path, output: Path) -> QualityReport
```

### `check_referential_integrity`

```python
check_referential_integrity(spark: SparkSession, output: Path) -> dict
```

Find the orders that reference a non-existent customer or product.

### `main`

```python
main(argv: list[str] | None=None) -> int
```

## Usage

This module is also a script:

```bash
python src/spark/bronze_to_silver.py
```
