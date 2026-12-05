from pyspark.sql.dataframe import DataFrame

def save_partition( df: DataFrame, partition_by: list[str], path: str ):
    df.write \
        .partitionBy(partition_by) \
        .mode("overwrite") \
        .option("partitionOverwriteMode", "dynamic") \
        .parquet( path )