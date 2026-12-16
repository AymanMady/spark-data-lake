# `src/spark/silver_to_gold.py`

> SILVER -> GOLD (phases 8, 9, 11, 12).

Reference for the public API of `src/spark/silver_to_gold.py` (315 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Project: `src.spark.schemas`, `src.spark.spark_session`, `src.spark.utils`
- Standard library: `argparse`, `pathlib`, `sys`

## Constants

- `GOLD_TABLES` (list of 4 items)
- `BUILDERS` (dict with 4 keys)
- `SQL_QUERIES` (dict with 4 keys)

## Functions

### `build_fact`

```python
build_fact(spark: SparkSession, silver: Path, use_broadcast: bool=True) -> DataFrame
```

Build the fact table: orders + price + country.

### `daily_sales`

```python
daily_sales(fact: DataFrame) -> DataFrame
```

Performance note: this uses count("order_id"), not countDistinct("order_id"). After the Silver deduplication, order_id is already unique: countDistinct would cost an extra shuffle for an identical result.

### `product_sales`

```python
product_sales(fact: DataFrame) -> DataFrame
```

### `customer_sales`

```python
customer_sales(fact: DataFrame) -> DataFrame
```

### `country_sales`

```python
country_sales(fact: DataFrame) -> DataFrame
```

### `build_with_sql`

```python
build_with_sql(spark: SparkSession, fact: DataFrame, table: str) -> DataFrame
```

Same result, written in SQL.

### `write_gold`

```python
write_gold(df: DataFrame, table: str, output: Path) -> None
```

### `main`

```python
main(argv: list[str] | None=None) -> int
```

## Usage

This module is also a script:

```bash
python src/spark/silver_to_gold.py
```
