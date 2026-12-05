from pyspark.sql import DataFrame, SparkSession, functions as F
from tools.check_spark import build_spark
from functools import reduce
import operator

SPEND_COLS = ["RoomService", "FoodCourt", "ShoppingMall", "Spa", "VRDeck"]


def build_dummy_df(spark: SparkSession) -> DataFrame:
    # Expected cryo_spend_inconsistent per row:
    #   1. cryo True,  all spends 0                 -> not flagged
    #   2. cryo True,  RoomService 500, Spa null    -> flagged
    #   3. cryo False, spend 500                    -> not flagged
    #   4. cryo True,  all spends null              -> my decision + reason:
    #   5. cryo null,  spend 500                    -> my decision + reason:
    return spark.createDataFrame(
        [
            # PassengerId, CryoSleep, RoomService, FoodCourt, ShoppingMall, Spa, VRDeck
            ("0001_01", True, 0.0, 0.0, 0.0, 0.0, 0.0),
            ("0002_01", True, 500.0, 0.0, 0.0, None, 0.0),
            ("0003_01", False, 500.0, 0.0, 0.0, 0.0, 0.0),
            ("0004_01", True, None, None, None, None, None),
            ("0005_01", None, 500.0, 0.0, 0.0, 0.0, 0.0),
        ],
        schema=(
            "PassengerId string, CryoSleep boolean, RoomService double, "
            "FoodCourt double, ShoppingMall double, Spa double, VRDeck double"
        ),
    )


def flag_cryo_spend(df: DataFrame) -> DataFrame:
    """Add cryo_spend_inconsistent: CryoSleep is true and any spend column is > 0."""
    # TODO: start-select (what this function needs)
    spend_cols = ["RoomService", "FoodCourt", "ShoppingMall", "Spa", "VRDeck"]
    df = df.select(["PassengerId", "CryoSleep", *spend_cols])

    # TODO: named pieces, max 3 expressions each (is_cryo, has_spend, ...)
    is_cryo = F.col("CryoSleep") # is boolean, doesent need == True
    has_expense_checks = [F.col(c) > 0 for c in spend_cols]
    any_expense = reduce(operator.or_, has_expense_checks)
    is_inconsistent = is_cryo & any_expense
    df = df.withColumn("cryo_spend_inconsistent", is_inconsistent )

    # TODO: end-select (what this function promises)
    df = df.select(["PassengerId", "cryo_spend_inconsistent", *spend_cols])
    return df

def main():
    spark = build_spark()
    # TODO: build the dummy df, flag it, .show() the result (no print around it)
    df = build_dummy_df(spark).transform(flag_cryo_spend)
    print(df.show())

if __name__ == "__main__":
    main()
