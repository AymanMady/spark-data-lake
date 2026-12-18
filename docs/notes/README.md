# Engineering notes

Short reference notes on the data-engineering practices applied (or worth
applying) in this project. Each note is self-contained.

- [Pinning dependencies](pinning-dependencies.md) — reproducible environments for pipelines
- [Release checklist](release-checklist.md) — steps before shipping a pipeline change
- [Development datasets](development-datasets.md) — realistic data for local work without production data
- [Testing data pipelines](testing-data-pipelines.md) — unit, integration and data tests
- [Delivery semantics](delivery-semantics.md) — at-most-once, at-least-once and exactly-once
- [Time zones](timezones.md) — storing and converting timestamps correctly
- [Incremental loading](incremental-loading.md) — high-water marks and their pitfalls
- [Late-arriving data](late-arriving-data.md) — event time, watermarks and corrections
- [Surrogate keys](surrogate-keys.md) — why and how to generate warehouse keys
- [PostgreSQL indexing](postgres-indexing.md) — when indexes help analytical workloads
- [Data retention](data-retention.md) — how long each layer keeps data
- [File formats](file-formats.md) — CSV, JSON, Parquet, Avro and Delta
- [Table grain](table-grain.md) — declare what one row means before writing any SQL
- [Deduplication](deduplication.md) — removing duplicates deterministically
- [Retries and backoff](retries-and-backoff.md) — recovering from transient failures
- [Slowly changing dimensions (type 2)](scd-type-2.md) — keeping history of dimension attributes
- [CI for data projects](ci-for-data-projects.md) — what to run on every pull request
- [Docker troubleshooting](docker-troubleshooting.md) — fixes for common local environment issues
- [Medallion architecture](medallion-architecture.md) — bronze, silver and gold layers
