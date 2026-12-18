# Dependencies

Python packages the project relies on, as pinned in the requirements files.

## Runtime (`requirements.txt`)

| Package | Constraint |
|---|---|
| `faker` | `==30.8.2` |
| `pandas` | `==2.2.3` |
| `numpy` | `==2.1.3` |
| `pyarrow` | `==17.0.0` |
| `python-dotenv` | `==1.0.1` |
| `psycopg2-binary` | `==2.9.10` |
| `pytest` | `==8.3.3` |
| `jupyterlab` | `==4.2.5` |
| `matplotlib` | `==3.9.2` |

## Development (`requirements-dev.txt`)

| Package | Constraint |
|---|---|
| `pyspark` | `==3.5.6` |
| `ruff` | `>=0.6,<1.0` |

Upgrade policy: bump one package at a time and run the full test suite.
