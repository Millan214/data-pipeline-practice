import sys
from pathlib import Path
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import Window, functions as F

from src.entities.audit_rules import audit_rules
from src.entities.row_reasons import row_reasons

# Section folder ("3. Bronze silver gold") is not a valid package name, so add it to sys.path
sys.path.append(str(Path(__file__).resolve().parent.parent))
import utils.custom_types as t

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
        .withColumn("quarantine_reason", F.lit(row_reasons.duplicate.reason_code))
    )
    return t.CheckDuplicatesResult(
        good=good,
        good_count=good_count,
        quarantined=quarantine,
        quarantined_count=quarantined_count,
        original_count=total_count
    )

def halt_if_duplicates_rate( check_dup_result: t.CheckDuplicatesResult ) -> float:
    total = check_dup_result.original_count
    dups = check_dup_result.quarantined_count

    rate = (dups/total)*100

    if rate > audit_rules.duplicate.threshold_pct:
        raise Exception(
            f"({rate}%) duplicate rate exceeds threshold ({audit_rules.duplicate.threshold_pct}%)"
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