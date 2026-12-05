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

# Importamos funciones
from e2_3 import cast_qty, flag_qty_type_error, quarantine_nulls_qty, remove_non_positive_qty

@pytest.fixture
def spark_fixture():
    spark = build_spark()
    yield spark

def test_cast_qty(spark_fixture: DataFrame):
    # Generated with func
    sample_df = spark_fixture.createDataFrame(
        [("o1", "-3"), ("o2", "3"), ("o3", ""), ("o4", None), ("o5", "abc"), ("o6", "27.0")],
        "order_id string, qty string",
    )
    transformed_df = cast_qty(sample_df)

    # Expected output
    expected_data = [
        {"order_id": "o1", "qty": -3, "qty_raw": "-3"},
        {"order_id": "o2", "qty": 3, "qty_raw": "3"},
        {"order_id": "o3", "qty": None, "qty_raw": ""},
        {"order_id": "o4", "qty": None, "qty_raw": None},
        {"order_id": "o5", "qty": None, "qty_raw": "abc"},
        {"order_id": "o6", "qty": None, "qty_raw": "27.0"},
    ]
    expected_df = spark_fixture.createDataFrame(expected_data, "order_id string, qty int, qty_raw string")

    # Compare generated vs expected
    assertDataFrameEqual(transformed_df, expected_df)

def test_flag_qty_type_error(spark_fixture: DataFrame):
    # Generated with func
    sample_data = [
        {"order_id": "o1", "qty": -3, "qty_raw": "-3"},
        {"order_id": "o2", "qty": 3, "qty_raw": "3"},
        {"order_id": "o3", "qty": None, "qty_raw": ""},
        {"order_id": "o4", "qty": None, "qty_raw": None},
        {"order_id": "o5", "qty": None, "qty_raw": "abc"},
        {"order_id": "o6", "qty": None, "qty_raw": "27.0"},
    ]
    sample_df = spark_fixture.createDataFrame(sample_data, "order_id string, qty int, qty_raw string")

    transformed_df = flag_qty_type_error(sample_df)

    # Expected output
    expected_data = [
        {"order_id": "o1", "qty": -3,   "qty_raw": "-3",   "qty_error": None },
        {"order_id": "o2", "qty": 3,    "qty_raw": "3",    "qty_error": None },
        {"order_id": "o3", "qty": None, "qty_raw": "",     "qty_error": "not_an_int" },
        {"order_id": "o4", "qty": None, "qty_raw": None,   "qty_error": "originally_null" },
        {"order_id": "o5", "qty": None, "qty_raw": "abc",  "qty_error": "not_an_int" },
        {"order_id": "o6", "qty": None, "qty_raw": "27.0", "qty_error": "not_an_int" },
    ]
    expected_df = spark_fixture.createDataFrame(expected_data, "order_id string, qty int, qty_raw string, qty_error string")

    # Compare generated vs expected
    assertDataFrameEqual(transformed_df, expected_df)

def test_quarantine_nulls_qty_good(spark_fixture: DataFrame):
    # Generated with func
    sample_data = [
        {"order_id": "o1", "qty": -3,   "qty_raw": "-3",   "qty_error": None },
        {"order_id": "o2", "qty": 3,    "qty_raw": "3",    "qty_error": None },
        {"order_id": "o3", "qty": None, "qty_raw": "",     "qty_error": "not_an_int" },
        {"order_id": "o4", "qty": None, "qty_raw": None,   "qty_error": "originally_null" },
        {"order_id": "o5", "qty": None, "qty_raw": "abc",  "qty_error": "not_an_int" },
        {"order_id": "o6", "qty": None, "qty_raw": "27.0", "qty_error": "not_an_int" },
    ]
    sample_df = spark_fixture.createDataFrame(sample_data, "order_id string, qty int, qty_raw string, qty_error string")
    sample_df_good, sample_df_quarantine = quarantine_nulls_qty(sample_df)

    # Expected output
    expected_data = [
        {"order_id": "o1", "qty": -3,   "qty_raw": "-3",   "qty_error": None },
        {"order_id": "o2", "qty": 3,    "qty_raw": "3",    "qty_error": None },
    ]
    expected_df = spark_fixture.createDataFrame(expected_data, "order_id string, qty int, qty_raw string, qty_error string")

    # Compare generated vs expected
    assertDataFrameEqual(sample_df_good, expected_df)

def test_quarantine_nulls_qty_quarantine(spark_fixture: DataFrame):
    # Generated with func
    sample_data = [
        {"order_id": "o1", "qty": -3,   "qty_raw": "-3",   "qty_error": None },
        {"order_id": "o2", "qty": 3,    "qty_raw": "3",    "qty_error": None },
        {"order_id": "o3", "qty": None, "qty_raw": "",     "qty_error": "not_an_int" },
        {"order_id": "o4", "qty": None, "qty_raw": None,   "qty_error": "originally_null" },
        {"order_id": "o5", "qty": None, "qty_raw": "abc",  "qty_error": "not_an_int" },
        {"order_id": "o6", "qty": None, "qty_raw": "27.0", "qty_error": "not_an_int" },
    ]
    sample_df = spark_fixture.createDataFrame(sample_data, "order_id string, qty int, qty_raw string, qty_error string")
    sample_df_good, sample_df_quarantine = quarantine_nulls_qty(sample_df)

    # Expected output
    expected_data = [
        {"order_id": "o3", "qty": None, "qty_raw": "",     "qty_error": "not_an_int" },
        {"order_id": "o4", "qty": None, "qty_raw": None,   "qty_error": "originally_null" },
        {"order_id": "o5", "qty": None, "qty_raw": "abc",  "qty_error": "not_an_int" },
        {"order_id": "o6", "qty": None, "qty_raw": "27.0", "qty_error": "not_an_int" },
    ]
    expected_df = spark_fixture.createDataFrame(expected_data, "order_id string, qty int, qty_raw string, qty_error string")

    # Compare generated vs expected
    assertDataFrameEqual(sample_df_quarantine, expected_df)



def test_remove_non_positive_qty(spark_fixture: DataFrame):
    # Generated with func
    sample_data = [
        {"order_id": "o1", "qty": -3},
        {"order_id": "o2", "qty": 3},
    ]
    sample_df = spark_fixture.createDataFrame(sample_data, "order_id string, qty int")
    sample_df = remove_non_positive_qty(sample_df)

    # Expected output
    expected_data = [
        {"order_id": "o2", "qty": 3},
    ]
    expected_df = spark_fixture.createDataFrame(expected_data, "order_id string, qty int")

    # Compare generated vs expected
    assertDataFrameEqual(sample_df, expected_df)

