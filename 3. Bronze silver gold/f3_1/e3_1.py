from tools.check_spark import build_spark
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import SparkSession
import config as conf

def count_file_rows(path: str) -> int:
    with open(path,"r") as f:
        count = -1 # To account for the header
        for line in f:
            count += 1
    return count

spaceship_titanic_schema = StructType([
    StructField( "PassengerId",     StringType(), True ),
    StructField( "HomePlanet",      StringType(), True ),
    StructField( "CryoSleep",       StringType(), True ),
    StructField( "Cabin",           StringType(), True ),
    StructField( "Destination",     StringType(), True ),
    StructField( "Age",             StringType(), True ),
    StructField( "VIP",             StringType(), True ),
    StructField( "RoomService",     StringType(), True ),
    StructField( "FoodCourt",       StringType(), True ),
    StructField( "ShoppingMall",    StringType(), True ),
    StructField( "Spa",             StringType(), True ),
    StructField( "VRDeck",          StringType(), True ),
    StructField( "Name",            StringType(), True ),
    StructField( "_corrupt_record", StringType(), True ),
])

malformed_schema = StructType([
    StructField("a", StringType(), True),
    StructField("b", StringType(), True),
    StructField("c", StringType(), True),
    StructField("_corrupt_record", StringType(), True),
])

def read_raw( spark: SparkSession, path: str, schema: StructType ) -> DataFrame:
    df = spark.read.csv(
        path,
        schema=schema,
        enforceSchema=False, # If the .csv doesent have the correct schema, the process fails
        mode="PERMISSIVE", # The process continues on corrupt rows
        header=True
    )
    return df

def read_bronze( spark: SparkSession, path: str ):
    return spark.read.parquet(path)

def write_bronze( df: DataFrame, path: str ):
    df.write.mode("overwrite").parquet(path)
    print(f"DataFrame sucessfully written into -> {path}")

def check_raw_bronze_inconsistencies( raw_path: str, df_raw: DataFrame, df_bronze: DataFrame ):

    # Check number of rows
    with open(raw_path,"r") as f:
        raw_count = -1 # -1 accounts for the header
        for line in f:
            raw_count += 1
    bronze_count = df_bronze.count()
    diff = abs(bronze_count - raw_count)

    print(f"raw count: {raw_count} / bronze count: {bronze_count} / diff: {diff} ")

    if diff > 0:
        raise Exception(f"ERROR [bronze ingest]: {diff}")

    # Check _corrupt_record
    corrupt_record = df_bronze.filter(df_bronze["_corrupt_record"].isNotNull())
    clean_reocrds = df_bronze.filter(df_bronze["_corrupt_record"].isNull())
    corrupt_record_count = corrupt_record.count()
    print(f"corrupt record count -> {corrupt_record_count}")
    if (corrupt_record_count > 0):
        print(corrupt_record.show())

    return clean_reocrds, corrupt_record

def main():
    spark = build_spark()

    print("-- SPACESHIP TITANIC --")
    spaceship_titanic_write_path = str(conf.bronze_path / "spaceship_titanic")
    spaceship_csv_path = str(conf.spaceship_csv_path)

    # Read raw
    df_spaceship_titanic_raw = read_raw(spark, spaceship_csv_path, spaceship_titanic_schema)
    # Write bronze
    write_bronze(df_spaceship_titanic_raw, spaceship_titanic_write_path)
    # Read bronze
    df_spaceship_titanic_bronze = read_bronze(spark, spaceship_titanic_write_path)
    # Check raw-bronze inconsistency
    clean_reocrds, corrupt_records = check_raw_bronze_inconsistencies( spaceship_csv_path, df_spaceship_titanic_raw, df_spaceship_titanic_bronze )



    print("-- TEST DATA --")
    test_malformed_write_path = str(conf.bronze_path / "test_malformed")
    test_malformed_csv_path = str(conf.test_malformed_csv_path)

    # Read raw
    df_test_raw = read_raw(spark, test_malformed_csv_path, malformed_schema)
    # Write bronze
    write_bronze(df_test_raw, test_malformed_write_path)
    # Read bronze
    df_test_bronze = read_bronze(spark, test_malformed_write_path)
    # Check raw-bronze inconsistency
    clean_reocrds, corrupt_records = check_raw_bronze_inconsistencies( test_malformed_csv_path, df_test_raw, df_test_bronze )


if __name__ == "__main__":
    main()