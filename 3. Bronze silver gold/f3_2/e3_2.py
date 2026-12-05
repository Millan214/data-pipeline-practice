from tools.check_spark import build_spark
from pyspark.sql.types import StructType, StructField, StringType
from dataclasses import dataclass
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import SparkSession
import config as conf
import schemas
import uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F
from names_generator import generate_name

def new_run_date() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}_{uuid.uuid4().hex[:8]}"
def new_run_id() -> str:
    return generate_name()

@dataclass(frozen=True)
class BronzeSource:
    read_path: str
    write_path: str
    schema: StructType


def to_quarantine( df: DataFrame, reason: str, step: str, run_id: str, run_date: str, batch_date: str ):
    return df.withColumns({
        "quarantine_reason": F.lit(reason),
        "quarantine_step": F.lit(step),
        "quarantine_run_id": F.lit(run_id),
        "quarantine_run_date": F.lit(run_date),
        "quarantined_at": F.current_timestamp(),
        "quarantine_batch_date": F.lit(batch_date)
    })

def spark_read( spark: SparkSession, path: str, schema: StructType ) -> DataFrame:
    df = spark.read.csv(
        path,
        schema=schema,
        enforceSchema=False, # If the .csv doesent have the correct schema, the process fails
        mode="PERMISSIVE", # The process continues on corrupt rows
        header=True
    )
    return df

def write_bronze( df: DataFrame, path: str ):
    df.write.mode("overwrite").parquet(path)
    print(f"DataFrame sucessfully written into -> {path}")

def spark_read_pipe( spark: SparkSession, src: BronzeSource ) -> DataFrame:
    raw_df = spark_read( spark, src.read_path, src.schema )
    write_bronze( raw_df, src.write_path )
    bronze_df = read_bronze( spark, src.write_path )
    return bronze_df

def read_bronze( spark: SparkSession, path: str ):
    return spark.read.parquet(path)

def raw_read_count( raw_path ) -> int:
    # Check number of rows
    raw_count = -1 # -1 accounts for the header
    with open(raw_path,"r") as f:
        for line in f:
            raw_count += 1
    return raw_count

def is_corrupt_threshold( df: DataFrame ):
    corrupt_record_count = df.count()
    print(f"corrupt record count -> {corrupt_record_count}")

    # Magically check if the dataframe count exeeds threshold
    exeeds_threshold = True

    return ( (corrupt_record_count > 0) and exeeds_threshold )

def send_corrupt_records_mail( df: DataFrame ):
    # Magically send the mail
    print(df.show())

    print("Corrupt records email sent !")

def compare_raw_vs_spark_reads( raw_count: int, bronze_df: DataFrame, run_id: str, run_date: str, batch_date: str ):
    bronze_count = bronze_df.count()

    diff = abs(bronze_count - raw_count)

    print(f"raw count: {raw_count} / bronze count: {bronze_count} / diff: {diff} ")

    if diff > 0:
        raise Exception(f"ERROR [bronze ingest]: {diff}")

    # Check _corrupt_record
    corrupt_records = bronze_df.filter(bronze_df["_corrupt_record"].isNotNull())
    clean_records = bronze_df.filter(bronze_df["_corrupt_record"].isNull())

    # Format corrupt records and report
    corrupt_records = to_quarantine(
        df=corrupt_records,
        reason="row doesent match the schema",
        step="bronze read",
        run_id=run_id,
        run_date=run_date,
        batch_date=batch_date
    )
    if (is_corrupt_threshold(corrupt_records)):
        quarantine_cols = ["quarantine_batch_date", "quarantine_run_id", "quarantine_run_date", "quarantined_at", "quarantine_step", "quarantine_reason"]
        corrupt_records_summary = corrupt_records.groupBy(quarantine_cols).count()
        send_corrupt_records_mail(corrupt_records_summary)

    return clean_records, corrupt_records

def save_quarantined( spark: SparkSession, df: DataFrame, path: str ):
    if df.count() > 0:
        df.write \
            .partitionBy("quarantine_batch_date") \
            .mode("overwrite") \
            .option("partitionOverwriteMode", "dynamic") \
            .parquet( path )
        print(f"( ) Quarantine saved into -> {path}")
        out_df = spark.read.parquet( path )
        out_df = out_df.groupBy(["quarantine_batch_date", "quarantine_run_id"]).count()
        print(out_df.show())

def main_starship( spark: SparkSession, run_id: str, run_date: str, batch_date: str ):

    starship_src = BronzeSource(
        read_path=str(conf.spaceship_csv_path),
        write_path=str(conf.spaceship_bronze_out),
        schema=schemas.spaceship_titanic_schema,
    )

    bronze_starship = spark_read_pipe( spark, starship_src )
    raw_starship_count = raw_read_count( starship_src.read_path )
    good, quarantine = compare_raw_vs_spark_reads( raw_starship_count, bronze_starship, run_id, run_date, batch_date )
    save_quarantined( spark, quarantine, str(conf.spaceship_bronze_quarantine))

    return good

def main_malformed_test( spark: SparkSession, run_id: str, run_date: str, batch_date: str ):
    df_src = BronzeSource(
        read_path=str(conf.test_malformed_csv_path),
        write_path=str(conf.test_malformed_bronze_out),
        schema=schemas.malformed_schema,
    )

    bronze_df = spark_read_pipe( spark, df_src )
    raw_df_count = raw_read_count( df_src.read_path )
    good, quarantine = compare_raw_vs_spark_reads( raw_df_count, bronze_df, run_id, run_date, batch_date )
    save_quarantined(spark, quarantine, str(conf.test_malformed_bronze_quarantine))

    return good

def main():
    spark = build_spark()
    run_id = new_run_id()
    run_date = new_run_date()
    batch_date = "2026-11-17"
    # main_starship(spark, run_id)
    main_malformed_test(spark, run_id, run_date, batch_date)

if __name__ == "__main__":
    main()