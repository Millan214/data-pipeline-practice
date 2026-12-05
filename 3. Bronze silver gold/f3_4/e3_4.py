import sys
from pathlib import Path
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import Window, functions as F

# Section folder ("3. Bronze silver gold") is not a valid package name, so add it to sys.path
sys.path.append(str(Path(__file__).resolve().parent.parent))
from utils.read import read_csv  # noqa: E402
import utils.custom_types as t

import config as conf  # repo root, found through PYTHONPATH=/workspace
from tools.check_spark import build_spark


DUPLICATE_KEY = "duplicate_key"  # stable reason code, not free text
def split_duplicates(df: DataFrame, id_cols: list[str]) -> t.CheckDuplicatesResult:
    # Bucket rows by key, count rows per bucket, write that count on every row.
    # A bucket with more than one row means the key is duplicated: all its rows go to quarantine.
    w = Window.partitionBy(*id_cols)
    key_count = F.count(F.lit(1)).over(w)

    routed = df.withColumn(
        "_route",
        F.when(key_count == 1, "good")
         .when(key_count > 1, "quarantine"),
        # no otherwise(): a row that matches no rule stays null and fails the check below
    )

    # One job for all counts instead of three separate count() actions
    counts = {r["_route"]: r["count"] for r in routed.groupBy("_route").count().collect()}
    good_count = counts.get("good", 0)
    quarantined_count = counts.get("quarantine", 0)
    unrouted_count = counts.get(None, 0)
    total_count = good_count + quarantined_count + unrouted_count

    if unrouted_count:
        raise ValueError(
            f"Count invariant broken: {unrouted_count} of {total_count} rows matched no "
            f"routing rule, so they would be silently lost. Check the rules in split_duplicates."
        )

    good = routed.filter(F.col("_route") == "good").drop("_route")
    quarantine = (
        routed.filter(F.col("_route") == "quarantine")
        .drop("_route")
        .withColumn("quarantine_reason", F.lit(DUPLICATE_KEY))
    )
    return t.CheckDuplicatesResult(
        good=good,
        good_count=good_count,
        quarantined=quarantine,
        quarantined_count=quarantined_count,
        original_count=total_count
    )

DUP_RATE_THRESHOLD = 1#% -> rows in a duplicate group / total rows
def halt_if_duplicates_rate( check_dup_result: t.CheckDuplicatesResult ) -> float:
    total = check_dup_result.original_count
    dups = check_dup_result.quarantined_count

    rate = (dups/total)*100

    if rate > DUP_RATE_THRESHOLD:
        raise Exception(
            f"({rate}%) duplicate rate exceeds threshold ({DUP_RATE_THRESHOLD}%)"
            f"rows_in ({check_dup_result.original_count}) | good_rows ({check_dup_result.good_count}) | quarantined_rows ({check_dup_result.quarantined_count}) | rate ({round(rate)})"
        )

    return rate

def check_duplicates( df: DataFrame, id_cols: list[str] ) -> t.QuarantineResult:

    # A pure function routes both rows of every duplicate PassengerId to quarantine with a stable reason code. It returns (good, quarantined) and asserts the count invariant.
    res = split_duplicates(df, id_cols)

    # A separate batch check computes the duplicate rate and raises if it is above your threshold (1%). Put your definition of "rate" in a comment.
    rate = halt_if_duplicates_rate( res )

    # Print rows in, good, quarantined and the rate for each case.
    print(f"rows_in ({res.original_count}) | good_rows ({res.good_count}) | quarantined_rows ({res.quarantined_count}) | rate ({rate})")

    return t.QuarantineResult(good= res.good, quarantined= res.quarantined)

def main():
    spark = build_spark()

    # Read all as string
    raw_csv = read_csv(spark, str(conf.spaceship_csv_path))

    # Create 2 batches:
    #   +1 row duplicated
    df_a = raw_csv.unionByName(
        spark.createDataFrame([raw_csv.first()], schema=raw_csv.schema)
    )
    #   file joined with itself
    df_b = raw_csv.unionByName(raw_csv)


    # Check duplicates
    # Prediction: 2 rows end up in quarantine, less than 1%
    df_a_good, df_a_quarantined = check_duplicates( df_a, ["PassengerId"] )
    # Prediction: all the rows end up in quarantine, 100%
    df_b_good, df_b_quarantined = check_duplicates( df_b, ["PassengerId"] )


if __name__ == "__main__":
    main()