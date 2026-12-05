
import pytest

from tools.check_spark import build_spark
from pyspark.sql import SparkSession
from pyspark.testing.utils import assertDataFrameEqual

from e2_4 import col_exists_in_df, create_raw_col, cast, tag_rows_with_error


@pytest.fixture
def spark_fixture():
    spark = build_spark()
    yield spark

def test_col_exists_in_df(spark_fixture: SparkSession):
    # Generated with func
    sample_data = [
        {"order_id": "o1", "qty": -3, "qty_raw": "-3"},
    ]
    sample_df = spark_fixture.createDataFrame(sample_data, "order_id string, qty int, qty_raw string")

    # Transform
    result = col_exists_in_df(sample_df, "order_id")

    # Expected output
    expected_out = True

    assert result == expected_out

def test_create_raw_col(spark_fixture: SparkSession):
    # Generated with func
    sample_data = [
        {"order_id": "o1", "qty": -3},
        {"order_id": "o2", "qty": 3},
    ]
    sample_df = spark_fixture.createDataFrame(sample_data, "order_id string, qty int, qty_raw string")

    # Transform
    result_df = create_raw_col(sample_df, "qty")

    # Expected output
    expected_data = [
        {"order_id": "o1", "qty": -3, "qty_raw": -3},
        {"order_id": "o2", "qty": 3, "qty_raw": 3},
    ]
    expected_df = spark_fixture.createDataFrame(expected_data, "order_id string, qty int, qty_raw int")

    assertDataFrameEqual(result_df, expected_df)

def test_cast(spark_fixture: SparkSession):
    # Generated with func
    sample_data = [
        {"order_id": "o1", "qty": "-3", "qty_raw": "-3" },
        {"order_id": "o2", "qty": "3" , "qty_raw": "3" },
        {"order_id": "o3", "qty": "None" , "qty_raw": "None" },
        {"order_id": "o3", "qty": None , "qty_raw": None },
        {"order_id": "o4", "qty": "" , "qty_raw": "" },
        {"order_id": "o4", "qty": "abc" , "qty_raw": "abc" },
    ]
    sample_df = spark_fixture.createDataFrame(sample_data, "order_id string, qty string, qty_raw string")

    # Transform
    result_df = cast(sample_df, "qty")

    # Expected output
    expected_data = [
        {"order_id": "o1", "qty": -3, "qty_raw": "-3" },
        {"order_id": "o2", "qty": 3 , "qty_raw": "3" },
        {"order_id": "o3", "qty": None , "qty_raw": "None" },
        {"order_id": "o3", "qty": None , "qty_raw": None },
        {"order_id": "o4", "qty": None , "qty_raw": "" },
        {"order_id": "o4", "qty": None , "qty_raw": "abc" },
    ]
    expected_df = spark_fixture.createDataFrame(expected_data, "order_id string, qty int, qty_raw string")

    assertDataFrameEqual(result_df, expected_df)


def test_tag_rows_with_error(spark_fixture: SparkSession):
    # Generated with func
    sample_data = [
        {"order_id": "o1", "qty": -3, "qty_raw": "-3" },
        {"order_id": "o2", "qty": 3 , "qty_raw": "3" },
        {"order_id": "o3", "qty": None , "qty_raw": "None" },
        {"order_id": "o3", "qty": None , "qty_raw": None },
        {"order_id": "o4", "qty": None , "qty_raw": "" },
        {"order_id": "o4", "qty": None , "qty_raw": "abc" },
    ]
    sample_df = spark_fixture.createDataFrame(sample_data, "order_id string, qty int, qty_raw string")

    # Transform
    result_df = tag_rows_with_error(sample_df, "qty")

    # Expected output
    expected_data = [
        { "order_id": "o1", "qty": -3,    "qty_raw": "-3"   , "qty_cast_error": None },
        { "order_id": "o2", "qty": 3 ,    "qty_raw": "3"    , "qty_cast_error": None },
        { "order_id": "o3", "qty": None , "qty_raw": "None" , "qty_cast_error": "not_an_int" },
        { "order_id": "o3", "qty": None , "qty_raw": None   , "qty_cast_error": "originally_null" },
        { "order_id": "o4", "qty": None , "qty_raw": ""     , "qty_cast_error": "not_an_int" },
        { "order_id": "o4", "qty": None , "qty_raw": "abc"  , "qty_cast_error": "not_an_int" },
    ]
    expected_df = spark_fixture.createDataFrame(expected_data, "order_id string, qty int, qty_raw string, qty_cast_error string")

    assertDataFrameEqual(result_df, expected_df)

