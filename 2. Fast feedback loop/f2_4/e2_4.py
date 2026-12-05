from pyspark.sql.dataframe import DataFrame
import pyspark.sql.functions as sf
from pyspark.sql import SparkSession
from pathlib import Path
from typing import List, Callable

from tools.check_spark import build_spark
from pyspark.sql.functions import regexp_replace

import config as conf

curr_path = "./2. Fast feedback loop/f2_4/out/"

def create_raw_col(df: DataFrame, col_name: str) -> DataFrame:
    return df.withColumn(f"{col_name}_raw", df[col_name])

def cast(df: DataFrame, col_name: str) -> DataFrame:
    return df.withColumn(col_name, df[col_name].try_cast("int"))

def tag_rows_with_error(df: DataFrame, col_name: str) -> DataFrame:
    return df.withColumn(f"{col_name}_cast_error",
        sf.when(
            df[f"{col_name}_raw"].isNotNull() & df[f"{col_name}"].isNull(),
            "not_an_int"
        ).when(
            df[f"{col_name}_raw"].isNull() & df[f"{col_name}"].isNull(),
            "originally_null"
        ).otherwise(None)
    )

def col_exists_in_df(df: DataFrame, col_name: str) -> DataFrame:
    return col_name in df.columns

def cast_col_to_int(df: DataFrame, col_name: str) -> DataFrame:
    if not col_exists_in_df(df, col_name):
        raise Exception(f"The column >>{col_name}<< doesent exist !!")

    return df \
        .transform( cast, col_name) \
        .transform( tag_rows_with_error, col_name)

def read_csv_as_string(spark: SparkSession, path: Path) -> DataFrame:
    path_str: str | List[str] = str(path)
    df = spark.read.csv( path_str, header=True )
    # Create _raw col
    for col in df.columns:
        df = create_raw_col(df, col)
    return df

def export_cast_error_sample(df: DataFrame, col: str, path: str):
    df_error = df.filter(df[f"{col}_cast_error"].isNotNull()).limit(10)
    df_no_error = df.filter(df[f"{col}_cast_error"].isNull()).limit(10)
    df_sample = df_error.union(df_no_error)
    df_sample.write.csv(path, mode="overwrite")
    return df_sample

def age_col_transformations(df: DataFrame) -> DataFrame:
    return df.withColumn('Age', regexp_replace('Age', r"\.0$", ''))

def main():
    spark = build_spark()
    csv_df = read_csv_as_string(spark, str(conf.spaceship_csv_path))
    df = age_col_transformations(csv_df)
    df = cast_col_to_int(df, "Age")

    df_sample = export_cast_error_sample(df, "Age", ".out/age_sample")

    df_sample = df_sample.withColumn("Age", df["Age_raw"].cast("int"))

    print(df_sample.show())


if __name__ == '__main__':
    main()