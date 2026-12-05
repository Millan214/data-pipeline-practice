# 2.1 Pure function: DataFrame in, DataFrame out
#
# Idea: keep I/O (read, write, print) in a thin wrapper; keep the transformation
# pure so a test can hand it a few rows without any file or table.
#
# Below: your first version (session 2026-10-24), then your split.

# --- First version: extracted the transformation ---------------------------

def filter_and_multiply_orders(df):
    df = df.filter(F.col("qty") > 0)
    df = df.withColumn("total", F.col("qty") * F.col("price"))
    return df

# Review notes:
# - run_tests had no assert, so it could never fail.
# - Bad row: qty = "abc" (CSV read as strings). Parked for the bad-row test.


# --- Split: one responsibility per function ---------------------------------
# TODO (you): write the bodies of these two.

def remove_non_positive_qty(df):
    pass


def add_total(df):
    pass


def clean_orders():
    spark = SparkSession.builder.getOrCreate()
    df = spark.read.csv("/mnt/raw/orders_2026_10.csv", header=True)
    df = remove_non_positive_qty(df)
    df = add_total(df)
    df.write.mode("overwrite").saveAsTable("silver.orders")
    print("done")
