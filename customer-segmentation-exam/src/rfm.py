from pyspark.sql import functions as F


def paid_between(orders, start, end):
    return orders.where(
        (F.col("status") == "paid") & (F.col("order_date") >= start) & (F.col("order_date") < end)
    )


def calculate_rfm(orders, start, as_of):
    return paid_between(orders, start, as_of).groupBy("customer_id").agg(
        F.datediff(F.lit(as_of), F.max("order_date")).alias("recency"),
        F.count("*").alias("frequency"),
        F.sum("amount_rub").alias("monetary"),
    )


def october_behavior(orders, as_of, end):
    return paid_between(orders, as_of, end).groupBy("customer_id").agg(
        F.count("*").alias("october_orders"),
        F.sum("amount_rub").alias("october_revenue"),
    )
