from pyspark.sql.dataframe import DataFrame
from pyspark.sql import Window, functions as F
from pyspark.sql import SparkSession
from tools.check_spark import build_spark

def build_dummy_df( spark: SparkSession ) -> DataFrame:
    return spark.createDataFrame([
        ("1", None),
        ("2", None),
        ("3", "yes"),
    ], schema="id string, _corrupt_record string")

def add_ingest_metadata( df: DataFrame ) -> DataFrame:
    return df.withColumnRenamed("_corrupt_record", "corrupt_payload").select(["id", "corrupt_payload"])

def split_corrupt( df: DataFrame ) -> tuple[DataFrame, DataFrame]:
    # Check that the columns we need for this function exist
    # Drops other columns (schema drift is checked in bronze)
    cols_needed = ["id", "_corrupt_record"]
    df = df.select(cols_needed)

    # Action
    clean = df.filter(F.col("_corrupt_record").isNull())
    corrupt = df.filter(F.col("_corrupt_record").isNotNull())

    cols_promised = ["id", "_corrupt_record"]
    clean = clean.select(cols_promised)
    corrupt = corrupt.select(cols_promised)

    # Log result
    print(f"{df.count()} in / {clean.count()} clean / {corrupt.count()} corrupt")

    return clean, corrupt

def scenario_a( spark: SparkSession ):
    df = build_dummy_df(spark)
    good, corrupt = split_corrupt(df)

def scenario_b( spark: SparkSession ):
    df = build_dummy_df(spark)
    good, corrupt = split_corrupt(df.transform(add_ingest_metadata))

def main():
    spark = build_spark()

    try:
        print("SCENARIO A")
        scenario_a( spark )
    except Exception as err:
        print("ERROR SCENARIO A")
        print("err ->", err)

    try:
        print("SCENARIO B")
        scenario_b( spark )
    except Exception as err:
        print("ERROR SCENARIO B")
        print("err ->", err)

if __name__ == "__main__":
    main()