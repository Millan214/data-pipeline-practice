"""
Exercise 4.1: prove idempotency.

1. batch_date is an input to the run (the date of the DATA), never datetime.now().
2. Read the CSV, add batch_date, write silver partitioned by batch_date so a rerun
   REPLACES that partition. Log rows in and rows written.
3. Run the write twice for the same date, then prove run 2 == run 1.
   The proof must fail if a single row differs, not only if the count differs.
"""

import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F
from pyspark.testing.utils import assertDataFrameEqual

# Reuse the section 3 helpers (same sys.path trick as the section 3 exercises)
sys.path.append(str(Path(__file__).resolve().parent.parent.parent / "3. Bronze silver gold"))
from utils.read import read_csv, read_partition  # noqa: E402
from utils.write import save_partition  # noqa: E402

import config as conf  # noqa: E402  repo root, found through PYTHONPATH=/workspace
from tools.check_spark import build_spark  # noqa: E402


def add_batch_date(df: DataFrame, batch_date: str) -> DataFrame:
    """Pure: tag every row with the data date it belongs to."""
    return df.withColumn("batch_date", F.lit(batch_date))



def assert_identical(first: DataFrame, second: DataFrame) -> None:
    """Raise if the two DataFrames differ in ANY row, not just in count.
    The message should say what differed (numbers, and what they mean)."""
    assertDataFrameEqual(first, second)


def main():
    spark = build_spark()
    silver_path = str(conf.silver_path / "e4_1")
    batch_date = "2026-11-20"  # TODO: take it from sys.argv instead

    print("reading csv")
    df = read_csv(
        spark=spark,
        path=str(conf.spaceship_csv_path)
    )
    print("adding batch date")
    df = add_batch_date(df, batch_date)

    # save 1
    print("saving partition 1")
    save_partition(
        df=df,
        partition_by=["batch_date"],
        path=silver_path
    )
    print("reading partition 1")
    run_1 = read_partition(
        spark=spark,
        path=silver_path,
        partition_by={
            "batch_date": [batch_date]
        }
    )
    if run_1 == None:
        return 1
    # Snapshot run 1 in driver memory (fine for 4,277 rows): the lazy DataFrame only
    # points at run 1's files, and run 2's overwrite deletes them.
    run_1 = spark.createDataFrame(run_1.collect(), run_1.schema)

    # save 2
    print("save partition 2")
    save_partition(
        df=df,
        partition_by=["batch_date"],
        path=silver_path
    )
    print("read partition 2")
    run_2 = read_partition(
        spark=spark,
        path=silver_path,
        partition_by={
            "batch_date": [batch_date]
        }
    )
    if run_2 == None:
        return 1

    print("asserting")
    assert_identical(run_1, run_2)



if __name__ == "__main__":
    main()
