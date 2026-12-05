"""
1. Write the good rows to a staging location (for example data/staging/...). Consumers never read it.
2. Audit the staged table after reading it back: its row count against a previous-batch count passed in as a parameter. Fail if it dropped more than your threshold, with the numbers and what they mean in the exception.
3. Publish to the silver location only if the audit passes.
"""

import sys
from pathlib import Path
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import Window, functions as F

# Section folder ("3. Bronze silver gold") is not a valid package name, so add it to sys.path
sys.path.append(str(Path(__file__).resolve().parent.parent))
from utils.read import read_csv, read_partition  # noqa: E402
from utils.execution import new_run_id, new_run_date, new_run_timestamp
from utils.write import save_partition
import utils.custom_types as t

import config as conf  # repo root, found through PYTHONPATH=/workspace
from tools.check_spark import build_spark

def main():
    silver_path = str(conf.silver_path / "test")
    staging_path = str( conf.staging_path / "test" )

    spark = build_spark()

    run_id = new_run_id()
    run_timestamp = new_run_timestamp()
    run_date = new_run_date()

    # Read all as string
    raw_csv = read_csv(spark, str(conf.spaceship_csv_path))

    # Assign run info
    df = raw_csv.withColumns({
        "run_id": F.lit(run_id),
        "run_timestamp": F.lit(run_timestamp),
        "run_date": F.lit(run_date),
    })

    
    #   +n rows duplicated
    # n_dups = 2000
    # df_duplicates = df.unionByName(df.limit(n_dups))
    # Half of file
    df_duplicates = df.limit(round(df.count()/2))

    
    # WRITE into staging
    #   Read last staged for the audit
    df_last = read_partition(
        spark=spark,
        read_last=True,
        path=silver_path
    )
    if df_last == None:
        print("WARNING: theres no previous silver table to read from")
        prev_ex_count = None
    else:
        prev_ex_count = df_last.count()

    save_partition( df_duplicates, ["run_date", "run_timestamp"], staging_path )

    # Read it back
    df_staged = read_partition(
        spark=spark,
        partition_by={
            "run_date": [run_date],
            "run_timestamp": [run_timestamp]
        },
        path=staging_path
    )
    if df_staged == None:
        return None
    
    curr_ex_count = df_staged.count()

    # Audit it
    if prev_ex_count == None:
        count_diff_percentage = 0
    else:
        count_diff_percentage = abs(curr_ex_count - prev_ex_count) / prev_ex_count
    print(f"Staging difference vs previous -> {round(count_diff_percentage)}% | curr({curr_ex_count}) | prev({prev_ex_count})")
    THRESHOLD = 3
    if count_diff_percentage > THRESHOLD:
        print(f"ERROR: Stage table has {round(count_diff_percentage)}% difference with the previous batch | curr({curr_ex_count}) | prev({prev_ex_count}) @ threshold({THRESHOLD})")
        df_silver = read_partition(
            spark=spark,
            read_last=True,
            path=silver_path
        )
        if df_silver == None:
            raise Exception("ERROR: no silver table found")
        print(f"silver count -> {df_silver.count()}")
        raise Exception(f"ERROR: Stage table has {round(count_diff_percentage)}% difference with the previous batch | curr({curr_ex_count}) | prev({prev_ex_count}) @ threshold({THRESHOLD})")

    # Publish it

    save_partition( df_staged, ["run_date", "run_timestamp"], silver_path )
    print(f"PUBLISHED: Wrote ({df_staged.count()})rows into -> {silver_path}")

    df_silver = read_partition(
        spark=spark,
        read_last=True,
        path=silver_path
    )
    if df_silver == None:
        return None
    print(f"silver count -> {df_silver.count()}")


if __name__ == "__main__":
    main()