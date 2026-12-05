from tools.check_spark import build_spark
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import SparkSession
import config as conf

def count_file_rows(path: str) -> int:
    with open(path,"r") as f:
        string = f.read()
        string = string.split("\n")
        count = len(string)-1 # -1 para quitar la cabecera
        if string[-1] == '':
            count -= 1 # puede que lea la ultima fila como blanco, la eliminamos si es el caso
    return count

# A function read_bronze(spark, path) that returns the CSV with every column as a string.
# Don't rely on the default: make "all strings" explicit in the code so a junior can't break it by adding inferSchema=True.
def read_bronze(spark: SparkSession, path: str, mode: str = "PERMISSIVE") -> DataFrame:
    in_rows = count_file_rows(path)
    out_df = spark.read.csv(path=path, header=True, inferSchema=False, mode=mode)
    out_rows = out_df.count()
    diff_rows = abs(out_rows - in_rows)
    alert = "!!" if (diff_rows > 0) else "OK"
    print(f"{alert} | ROWS IN: {in_rows} | ROWS OUT: {out_rows} | DIFF: {diff_rows}")
    return out_df

def main():
    spark = build_spark()

    print("-- PERMISSIVE --")
    df_permissive = read_bronze(spark, str(conf.test_malformed_csv_path))
    print(df_permissive.show())

    print("-- MALFORMED --")
    df_malformed = read_bronze(spark, str(conf.test_malformed_csv_path), mode="DROPMALFORMED")
    print(df_malformed.show())

    print("-- REORDERED (SCHEMA) --")
    reordered_schema = StructType([
        StructField("a", StringType(), True),
        StructField("b", StringType(), True),
        StructField("c", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ])
    df_reordered_1 = spark.read.csv(str(conf.test_reordered_csv_path), schema=reordered_schema, enforceSchema=False, mode="PERMISSIVE", header=True)
    print(df_reordered_1.show())

    print("-- REORDERED (NO SCHEMA) --")
    df_reordered_2 = spark.read.csv(str(conf.test_reordered_csv_path), header=True)
    print(df_reordered_2.show())


if __name__ == "__main__":
    main()