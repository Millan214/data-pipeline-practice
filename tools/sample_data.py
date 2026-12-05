def make_price_df(spark):
    return spark.createDataFrame(
        [("p1", "9.99"), ("p2", None)],
        "product_id string, price string",
    )


def make_qty_df(spark):
    return spark.createDataFrame(
        [("o1", "-3"), ("o2", "3"), ("o3", ""), ("o4", None), ("o5", "abc")],
        "order_id string, qty string",
    )
