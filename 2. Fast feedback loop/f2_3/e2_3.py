"""
2.3 pytest on tiny DataFrames, including a bad-row case

Goal: one test that
  1. builds the five-row qty DataFrame: make_qty_df(spark) in tools/sample_data.py
       o1 "-3" | o2 "3" | o3 "" | o4 None | o5 "abc"   (every value a string, like a CSV read)
  2. passes it through remove_non_positive_qty (body still TODO in 2.1.py)
  3. asserts exactly which order_ids survive

Write the expected result BEFORE the function body: the test says what
"correct" means, then the function has to meet it.

Done when (lesson plan):
  - the test passes
  - remove_non_positive_qty uses try_cast (never a strict cast that can throw)
  - the original string value is kept (qty_raw), so the evidence survives
  - nulls are checked with isNull(), not == None

Open questions for you:
  - How does pytest find a test? (file name, function name; see Get Started)
  - Can this file import from a file named "2.1.py"? If not, where should
    remove_non_positive_qty live?

Docs:
  - https://docs.pytest.org/en/stable/getting-started.html
  - https://docs.pytest.org/en/stable/how-to/assert.html
  - https://docs.python.org/3/reference/simple_stmts.html#the-assert-statement
  - https://spark.apache.org/docs/latest/api/python/getting_started/testing_pyspark.html

Run (Dev Container terminal):
  pytest "2. Fast feedback loop/test_2_3.py"
"""

# Importamos librerias
from tools.check_spark import build_spark
import pytest
from pyspark.testing.utils import assertDataFrameEqual
from pyspark.sql.dataframe import DataFrame
import pyspark.sql.functions as sf

# Importamos datos
from tools.sample_data import make_qty_df


@pytest.fixture
def spark_fixture():
    spark = build_spark()
    yield spark

# Cast quantity
def cast_qty(df: DataFrame):
    return df.withColumn("qty_raw", df.qty).withColumn("qty", df.qty.try_cast("int"))

def flag_qty_type_error(df: DataFrame):
    # Determinar si el cast tiene error
    return df.withColumn(
        "qty_error",
        sf.when(
            df["qty"].isNull() & df["qty_raw"].isNotNull(),
            "not_an_int"
        ).when(
            df["qty"].isNull() & df["qty_raw"].isNull(),
            "originally_null"
        ).otherwise(None)
    )

# Quarantine nulls
def quarantine_nulls_qty(df: DataFrame):
    # Get the df with non-nulls
    df_qty_no_nulls = df.filter(df.qty.isNotNull())
    df_qty_only_nulls_quarantined = df.filter(df.qty.isNull())
    
    return df_qty_no_nulls, df_qty_only_nulls_quarantined

# Remove non positive
def remove_non_positive_qty(df: DataFrame):
    return df.filter(df.qty >= 0)


def main():
    spark = build_spark()

    # Step 1: Build the dataframe
    df_orig = make_qty_df(spark)

    # Step 2: cast and remove non positive qty
    df = cast_qty(df_orig) # From this point i have either ints or nulls
    df_good, df_quarantined = quarantine_nulls_qty(df) # From this point i have ints
    df = remove_non_positive_qty(df_good) # From this point i have only positive ints

    print(df.show())
