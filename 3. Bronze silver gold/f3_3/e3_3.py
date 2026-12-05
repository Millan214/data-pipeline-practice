from tools.check_spark import build_spark
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from dataclasses import dataclass
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import SparkSession
import config as conf
import schemas
import uuid
from datetime import datetime, timezone
from pyspark.sql import Column
from pyspark.sql import functions as F
from typing import NamedTuple

def build_dummy_df( spark: SparkSession ) -> DataFrame:
    return spark.createDataFrame([
        ("id_1", "27",  "100"),
        ("id_2", "0",   None),
        ("id_3", "-3",  "0"),
        ("id_4", None,  "5"),
        ("id_5", "abc", "x"),     # two bad columns: must still be ONE quarantined row
    ], schema="id string, Age string, RoomService string")


# Target types for silver. The input (bronze) is all strings.
DUMMY_TARGET_SCHEMA = StructType([
    StructField("id",          StringType(),  True),
    StructField("Age",         IntegerType(), True),
    StructField("RoomService", DoubleType(),  True),
])


class CastResult(NamedTuple):
    good: DataFrame
    quarantined: DataFrame
def cast_columns( df: DataFrame, target_schema: StructType ) -> CastResult:
    """Cast every column of an all-string DataFrame to target_schema without throwing.

    - Type error = the raw value is present but try_cast gives NULL.
      A raw NULL is NOT a type error: whether a null is allowed is a per-column
      business rule (required vs optional), applied after this step.
    - good: rows with no type error, columns cast to the target types.
    - quarantined: rows with at least one type error, with the ORIGINAL strings
      (the evidence) plus quarantine_reason listing every failing column,
      e.g. "type_error:Age;type_error:RoomService". One row in, at most one row out.
    """
    reason_parts = []
    for field in target_schema.fields:
        raw = F.col(field.name)
        is_type_error = raw.isNotNull() & raw.try_cast(field.dataType).isNull()
        reason_parts.append(F.when(is_type_error, F.lit(f"type_error:{field.name}")))

    # concat_ws skips NULLs, so only the failing columns appear; "" means no error
    with_reason = df.withColumn("quarantine_reason", F.concat_ws(";", *reason_parts))
    has_type_error = F.col("quarantine_reason") != ""

    quarantined = (
        with_reason
        .filter(has_type_error)
        .select(*[F.col(f.name) for f in target_schema.fields], "quarantine_reason")
    )
    # Select-as-contract: the output is exactly the target schema
    good = (
        with_reason
        .filter(~has_type_error)
        .select(*[F.col(f.name).try_cast(f.dataType).alias(f.name) for f in target_schema.fields])
    )
    return CastResult(good=good, quarantined=quarantined)

@dataclass(frozen=True)
class Rule():
    checks: Column
    name: str

class QuarantineRuleResult(NamedTuple):
    good: DataFrame
    quarantined: DataFrame
def quarantine_rule( _rule: Rule, _good: DataFrame, _quarantined: DataFrame ) -> QuarantineRuleResult:

    rule_name = _rule.name
    rule_check = _rule.checks
    
    # A check can return NULL (e.g. NULL >= 0). filter() drops NULL on BOTH sides,
    # so the row would vanish. Treat NULL as "failed" so it lands in quarantine.
    passed = F.coalesce(rule_check, F.lit(False))

    good = _good.filter(passed)
    quarantine_rule = _good.filter(~passed)

    # Cast back to string so the rows union with the type-error quarantine (raw strings).
    # Note: this is the cast value, not the exact raw text (e.g. "007" would show as "7").
    quarantine_rule = (
        quarantine_rule
        .select(*[F.col(c).cast("string").alias(c) for c in _good.columns])
        .withColumn("quarantine_reason", F.lit(rule_name))
    )

    quarantined = _quarantined.unionByName(quarantine_rule)

    return QuarantineRuleResult(good=good, quarantined=quarantined)

class QuarantineResult(NamedTuple):
    good: DataFrame
    quarantined: DataFrame
    check: bool
def quarantine_rows( df: DataFrame ) -> QuarantineResult:

    # Step 1: types. Rows that cannot be cast never reach the rules.
    good, quarantined = cast_columns(df, DUMMY_TARGET_SCHEMA)

    # Step 2: business rules on typed columns (no casts needed, nothing can throw)
    rules = [
        # Age is required (gold needs it); RoomService is optional, so no null rule
        Rule(
            checks=F.col("Age") >= 0,
            name="domain:Age>=0"
        ),
        Rule(
            checks=F.col("Age").isNotNull(),
            name="required_null:Age"
        )
    ]

    # Apply rules
    for rule in rules:
        good, quarantined = quarantine_rule( rule, good, quarantined )


    # Check consistency ( total = good + quarantined )
    df_count = df.count()
    good_count = good.count()
    quarantined_count = quarantined.count()
    check = df_count == (good_count + quarantined_count)
    print("-- CHECK RESULT --")
    print(f"total({df_count}) = good({good_count}) + quarantined({quarantined_count})")
    print(f"checks -> {check}")
    if (not check):
        raise Exception("inviariant error")

    return QuarantineResult(good=good, quarantined=quarantined, check=check)

def main():
    spark = build_spark()
    dummy_df = build_dummy_df(spark)
    good, quarantine, check = quarantine_rows( dummy_df )

    print("-- GOOD --")
    good.show(truncate=False)
    print("-")
    print("-- QUARANTINED --")
    quarantine.show(truncate=False)

if __name__ == "__main__":
    main()