from pyspark.sql.types import StructType, StructField, StringType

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