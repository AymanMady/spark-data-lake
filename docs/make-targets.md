# Make targets

Every shortcut defined in the `Makefile`, in declaration order.
Run `make <target>` from the repository root.

| Target | What it does |
|---|---|
| `make help` | Show this help |
| `make setup` | Create .env from .env.example (never overwrites it) |
| `make build` | Build the project Docker image |
| `make up` | Start the cluster (master + worker + app + postgres) |
| `make down` | Stop the containers (the PostgreSQL data is kept) |
| `make restart` | Restart the cluster |
| `make ps` | Container status |
| `make logs` | Logs of every service (Ctrl+C to exit) |
| `make logs-master` | Logs of the Spark Master |
| `make logs-worker` | Logs of the Spark Worker |
| `make shell` | Open a terminal inside the application container |
| `make smoke` | Check end to end that the Spark cluster works |
| `make check-db` | Check that PostgreSQL answers from the application container |
| `make psql` | Open a SQL console on the data warehouse |
| `make ui` | Open the Spark web interfaces in the browser |
| `make generate` | Generate the source dataset (ROWS=1000000 by default) |
| `make bronze` | RAW -> BRONZE (raw ingestion into Parquet) |
| `make silver` | BRONZE -> SILVER (cleaning, validation, deduplication) |
| `make gold` | SILVER -> GOLD (analytical aggregates) |
| `make gold-sql` | SILVER -> GOLD through Spark SQL (same results) |
| `make warehouse` | GOLD -> PostgreSQL |
| `make pipeline` | Run the whole pipeline |
| `make quality` | Print the data quality reports |
| `make demo-basics` | DataFrame API: select, filter, join, groupBy... |
| `make demo-partitions` | Partitions, repartition vs coalesce, data skew |
| `make demo-lazy` | Lazy evaluation, transformations vs actions, DAG, shuffle |
| `make demo-parquet` | CSV vs Parquet, predicate pushdown, partition pruning |
| `make demo-joins` | Inner/left/anti join, sort merge vs broadcast |
| `make demo-cache` | cache(), persist(), and why not to overuse them |
| `make demos` | Every demo |
| `make notebook` | Start JupyterLab (the URL with the token appears in the output) |
| `make test` | Run the pytest suite (in the container, Spark in local[2]) |
| `make bench` | Benchmark Pandas vs PySpark (SIZES="10mb 100mb") |
| `make reset-data` | Empty data/bronze, data/silver and data/gold (keeps data/raw) |
| `make clean` | Remove containers AND the PostgreSQL volume (destructive, asks first) |
