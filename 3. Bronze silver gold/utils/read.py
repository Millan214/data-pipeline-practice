from pyspark.sql.dataframe import DataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.errors import AnalysisException

def count_file_rows(path: str) -> int:
    with open(path,"r") as f:
        string = f.read()
        string = string.split("\n")
        count = len(string)-1 # -1 para quitar la cabecera
        if string[-1] == '':
            count -= 1 # puede que lea la ultima fila como blanco, la eliminamos si es el caso
    return count

def read_csv(
    spark: SparkSession,
    path: str,
    mode: str = "PERMISSIVE"
) -> DataFrame:

    # Spark read
    out_df = spark.read.csv(
        path=path,
        header=True,
        inferSchema=False,
        mode=mode
    )
    out_rows = out_df.count()

    # Vanilla read
    in_rows = count_file_rows(path)
    diff_rows = abs(out_rows - in_rows)

    # Check
    alert = "!!" if (diff_rows > 0) else "OK"
    print(f"[read_csv] {alert} | ROWS IN: {in_rows} | ROWS OUT: {out_rows} | DIFF: {diff_rows}")
    
    return out_df

def path_exists(spark: SparkSession, path: str) -> bool:
    # Uses Spark's Hadoop filesystem, so it works for local, dbfs:/ and abfss:// paths
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return fs.exists(hadoop_path)

def read_partition(
    spark: SparkSession,
    path: str,
    partition_by: dict[str, list[str]] | None = None,
    read_last: bool = False
) -> DataFrame | None:
    # {"batch_date": ["2026-11-17", "2026-11-18"], "step": ["silver"]}
    # -> batch_date IN (...) AND step IN (...)
    # None -> no filter, read every partition
    # Check first: if the path is missing, Spark logs a long WARN stack trace
    # before it raises, and the except below cannot hide that log
    if not path_exists(spark, path):
        print("this file doesent exist")
        return None

    try:
        df = spark.read.parquet(path)
    except AnalysisException:  # path exists but has no parquet files
        print("this file doesent exist")
        return None

    for column, values in (partition_by or {}).items():
        df = df.filter(F.col(column).isin(values))

    if read_last:
        # run_timestamp starts with the UTC time (20261121T101500Z_ab12cd34),
        # so the string max is the latest run, and it also fixes run_date
        row = df.agg(F.max("run_timestamp")).first()
        last_ts = row[0] if row is not None else None
        if last_ts is None:  # no rows match partition_by
            return df
        df = df.filter(F.col("run_timestamp") == last_ts)

    return df