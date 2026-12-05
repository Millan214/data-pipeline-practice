"""Smoke test: confirm Spark starts and can read the practice dataset.

Run from the repo root:
    docker run --rm -v "${PWD}:/workspace" pyspark-practice python tools/check_spark.py
"""
import sys
import time
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

QUIET_LOG4J = Path(__file__).resolve().parent / "log4j2-quiet.properties"
DATASET = Path(__file__).resolve().parent.parent / "data" / "raw" / "spaceship_titanic_test.csv"
EXPECTED_ROWS = 4277
EXPECTED_COLS = 13


def build_spark(mode="PERMISSIVE") -> SparkSession:
    spark = (SparkSession.builder.master("local[1]")
        .appName("check_spark")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        # Quiet console: errors only, no progress bar
        .config("spark.driver.extraJavaOptions", f"-Dlog4j.configurationFile={QUIET_LOG4J}")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate())
    print("Spark session created")
    return spark


def main() -> int:
    start = time.time()
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    print(f"pyspark {pyspark.__version__} | spark {spark.version} | "
          f"ansi {spark.conf.get('spark.sql.ansi.enabled')}")

    # 1. In-memory DataFrame: proves the JVM and Python workers talk to each other
    df = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], ["id", "letter"])
    total = df.agg(F.sum("id")).first()[0]
    print(f"in-memory sum(id) = {total} (expected 6)")

    # 2. Read the real CSV, every column as a string (no type inference)
    raw = spark.read.option("header", True).csv(str(DATASET))
    rows, cols = raw.count(), len(raw.columns)
    print(f"csv rows = {rows}, cols = {cols} (expected {EXPECTED_ROWS}, {EXPECTED_COLS})")
    raw.show(3, truncate=False)

    ok = total == 6 and rows == EXPECTED_ROWS and cols == EXPECTED_COLS
    print(f"{'OK' if ok else 'FAILED'} in {time.time() - start:.1f}s")
    spark.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
