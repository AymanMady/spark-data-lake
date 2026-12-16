# File formats

| Format | Layout | Schema | Good for |
|---|---|---|---|
| CSV | row, text | none | exchange with humans and legacy tools |
| JSON lines | row, text | implicit | logs, semi-structured events |
| Avro | row, binary | embedded | Kafka messages, schema evolution |
| Parquet | columnar, binary | embedded | analytics, scans of few columns |
| Delta / Iceberg | Parquet + log | managed | ACID tables, time travel, upserts |

## Rules of thumb

- Convert CSV to Parquet as early as possible; keep the raw CSV in bronze.
- Use Snappy or ZSTD compression for Parquet.
- Never rely on CSV type inference in production: declare the schema.
