# Dev environment (how to run code in this repo)

PySpark runs **only inside Docker**. Do not `pip install pyspark` on the host and do not install Java on the host.

## What is where
| | Host (Windows 10) | Container (`pyspark-practice` image) |
| --- | --- | --- |
| Python | 3.14.2 default, 3.12.10 via `py -3.12` | 3.12 |
| PySpark | not installed | 4.0.1 (same Spark line as Databricks Runtime 17) |
| Java | not installed | OpenJDK 17 |
| Other | Docker Desktop 29.3.1 (WSL2, Linux engine) | pytest, pandas, pyarrow (pinned in `requirements.txt`) |

## Files
- `Dockerfile`: image definition (python:3.12-slim-bookworm + JDK 17 + `requirements.txt`). Sets `PYTHONPATH=/workspace`, so imports such as `from src...` work from any folder.
- `requirements.txt`: pinned Python packages. After editing it, rebuild the image.
- `.devcontainer/devcontainer.json`: VS Code "Reopen in Container" config. Mounts the repo at `/workspace`, forwards port 4040 (Spark UI). Adds a non-root `vscode` user (uid 1000) through the `common-utils` feature, which is downloaded from ghcr.io, so the first build needs internet access.
- `.dockerignore`: keeps `data/` and `.claude/` out of the build context. They are still visible at runtime through the bind mount.

## Commands (run from the repo root, in PowerShell)
```powershell
# build / rebuild (about 4 minutes the first time)
docker build -t pyspark-practice .

# smoke test: is Spark working? (exit code 0 = OK, about 25 s)
docker run --rm -v "${PWD}:/workspace" pyspark-practice python tools/check_spark.py

# run a script (paths are relative to /workspace)
docker run --rm -v "${PWD}:/workspace" pyspark-practice python "2. Fast feedback loop/2.1.py"

# run tests
docker run --rm -v "${PWD}:/workspace" pyspark-practice pytest

# interactive shell
docker run --rm -it -v "${PWD}:/workspace" pyspark-practice bash
```
If the user has opened the repo in the Dev Container, the VS Code terminal is already inside the container, so run `python` and `pytest` directly.

## Gotchas
- **Do not pass Python code with `python -c "..."` from PowerShell 5.1.** It strips inner double quotes on the way to `docker`, which produces a SyntaxError. Write the snippet to a file in the scratchpad, mount it read-only (`-v "<scratchpad dir>:/smoke:ro"`) and run `python /smoke/<file>.py`.
- Inside the container the dataset is at `/workspace/data/raw/spaceship_titanic_test.csv`.
- Use a fast local session for scripts and tests:
  `SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false")`
- A cold run takes about 30 s, almost all of it JVM and Spark startup. For many tests, share one session through a session-scoped pytest fixture.
- The `WARN NativeCodeLoader` and `jdk.incubator.vector` messages on startup are harmless.

## Verified facts (2026-10-24, smoke test in the container)
- Reading the CSV with `header=True` returns 4,277 rows and 13 columns.
- `spark.sql.ansi.enabled` is **true** by default in open-source Spark 4.0.1. The Databricks runtime may differ, so check it there.
- `try_cast('27.0' AS INT)` returns **NULL**.
