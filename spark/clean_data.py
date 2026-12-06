import os

from dotenv import load_dotenv
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def main():
    """Read Olist tables and exchange rates, clean them, and write Parquet files."""
    load_dotenv()

    host = os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("POSTGRES_PORT", "5432")
    user = os.getenv("POSTGRES_USER")
    password = os.getenv("POSTGRES_PASSWORD")
    db = os.getenv("POSTGRES_DB")

    if not all([user, password, db]):
        raise ValueError("POSTGRES_USER, POSTGRES_PASSWORD, and POSTGRES_DB must be set.")

    spark = (
        SparkSession.builder.appName("olist_clean_data")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4")
        .getOrCreate()
    )

    jdbc_url = f"jdbc:postgresql://{host}:{port}/{db}"

    def read_pg_table(table_name):
        return (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", table_name)
            .option("user", user)
            .option("password", password)
            .option("driver", "org.postgresql.Driver")
            .load()
        )

    orders = read_pg_table("orders")
    order_items = read_pg_table("order_items")
    customers = read_pg_table("customers")
    order_payments = read_pg_table("order_payments")

    products = spark.read.csv(
        "data/olist_products_dataset.csv", header=True, inferSchema=True
    )
    exchange_rates = spark.read.csv(
        "data/exchange_rates.csv", header=True, inferSchema=True
    )

    # Clean orders: drop duplicates, parse timestamp columns, and handle nulls
    order_ts_cols = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    orders = orders.dropDuplicates(["order_id"])
    for col_name in order_ts_cols:
        orders = orders.withColumn(col_name, F.to_timestamp(F.col(col_name)))
    orders = (
        orders.dropna(subset=["order_id", "customer_id", "order_purchase_timestamp"])
        .fillna({"order_status": "unknown"})
        .withColumn("order_date", F.to_date(F.col("order_purchase_timestamp")))
    )

    # Clean order_items: drop duplicates, parse shipping timestamp, and handle nulls
    order_items = (
        order_items.dropDuplicates(["order_id", "order_item_id"])
        .withColumn("shipping_limit_date", F.to_timestamp(F.col("shipping_limit_date")))
        .dropna(subset=["order_id", "order_item_id", "product_id", "price"])
        .fillna({"freight_value": 0.0})
    )

    # Clean customers
    customers = (
        customers.dropDuplicates(["customer_id"])
        .dropna(subset=["customer_id"])
        .withColumn(
            "customer_zip_code_prefix",
            F.col("customer_zip_code_prefix").cast("string"),
        )
        .fillna(
            {
                "customer_city": "unknown",
                "customer_state": "unknown",
                "customer_zip_code_prefix": "00000",
            }
        )
    )

    # Clean order_payments
    order_payments = (
        order_payments.dropDuplicates(["order_id", "payment_sequential"])
        .dropna(subset=["order_id", "payment_sequential", "payment_value"])
        .fillna({"payment_type": "unknown", "payment_installments": 1})
    )

    # Clean products
    products = (
        products.dropDuplicates(["product_id"])
        .dropna(subset=["product_id"])
        .fillna(
            {
                "product_category_name": "unknown",
                "product_name_lenght": 0,
                "product_description_lenght": 0,
                "product_photos_qty": 0,
                "product_weight_g": 0,
                "product_length_cm": 0,
                "product_height_cm": 0,
                "product_width_cm": 0,
            }
        )
    )

    # Clean exchange rates and forward-fill missing weekend/holiday dates
    exchange_rates = (
        exchange_rates.dropDuplicates(["date"])
        .withColumn("date", F.to_date(F.col("date")))
        .withColumn("brl_to_usd", F.col("brl_to_usd").cast("double"))
        .dropna(subset=["date", "brl_to_usd"])
    )

    all_dates = (
        orders.select(F.col("order_date").alias("date"))
        .union(exchange_rates.select("date"))
        .distinct()
    )
    rate_window = Window.orderBy("date").rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )
    daily_rates = (
        all_dates.join(exchange_rates, on="date", how="left")
        .withColumn("brl_to_usd", F.last("brl_to_usd", ignorenulls=True).over(rate_window))
    )

    # Attach order_date and price_usd to order_items
    order_items = (
        order_items.join(
            orders.select("order_id", "order_date"), on="order_id", how="inner"
        )
        .join(
            daily_rates.withColumnRenamed("date", "order_date"),
            on="order_date",
            how="left",
        )
        .withColumn("price_usd", F.round(F.col("price") * F.col("brl_to_usd"), 2))
    )

    outputs = {
        "orders": orders,
        "order_items": order_items,
        "customers": customers,
        "order_payments": order_payments,
        "products": products,
    }
    for name, df in outputs.items():
        df.write.mode("overwrite").parquet(f"data/clean/{name}")
        print(f"Wrote {name} parquet to data/clean/{name}")

    spark.stop()


if __name__ == "__main__":
    main()
