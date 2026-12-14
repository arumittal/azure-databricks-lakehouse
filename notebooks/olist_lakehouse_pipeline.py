# Databricks notebook source
# MAGIC %md
# MAGIC # Olist Retail Lakehouse on Azure (Version 1)
# MAGIC
# MAGIC **What this notebook does:** reads the 9 Olist CSV files from Azure Data Lake (ADLS Gen2)
# MAGIC and builds a **medallion lakehouse**: bronze (raw) -> silver (clean) -> gold (star schema + reports).
# MAGIC
# MAGIC | Layer | Where the data is stored | What it contains |
# MAGIC |---|---|---|
# MAGIC | landing | `abfss://landing@aruretaillake01...` | 9 raw CSV files (uploaded by hand / by ADF later) |
# MAGIC | bronze | `abfss://bronze@aruretaillake01...` | CSVs saved as Delta tables, all columns as text, plus audit columns |
# MAGIC | silver | `abfss://silver@aruretaillake01...` | Cleaned, typed, de-duplicated tables |
# MAGIC | gold | `abfss://gold@aruretaillake01...` | Star schema (1 fact + 4 dims) and 2 business reports |
# MAGIC
# MAGIC **Access:** Unity Catalog external locations + an Access Connector (managed identity).
# MAGIC No keys or passwords are written in this notebook.
# MAGIC
# MAGIC **How to run:** attach to *Serverless* compute and click **Run all**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Settings

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

STORAGE_ACCOUNT = "aruretaillake01"
CATALOG = "dbw_retail"

def lake_path(container: str) -> str:
    """abfss:// path of a container in the data lake."""
    return f"abfss://{container}@{STORAGE_ACCOUNT}.dfs.core.windows.net/"

LANDING_PATH = lake_path("landing")

# bronze table name -> CSV file name in the landing container
SOURCE_FILES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"

def table(layer: str, name: str) -> str:
    """Full table name, e.g. table('silver', 'orders') -> dbw_retail.silver.orders"""
    return f"{CATALOG}.{layer}.{name}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create one schema per layer
# MAGIC Each schema's **managed location** points at its own container, so every table we save
# MAGIC in `dbw_retail.bronze` is physically stored in the `bronze` container, and so on.

# COMMAND ----------

for layer in ["bronze", "silver", "gold"]:
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{layer} "
        f"MANAGED LOCATION '{lake_path(layer)}'"
    )
    print(f"schema ready: {CATALOG}.{layer}  ->  {lake_path(layer)}")

# Quick check that Databricks can see the landing files
display(dbutils.fs.ls(LANDING_PATH))

# COMMAND ----------

def save(df: DataFrame, layer: str, name: str) -> int:
    """Overwrite a Delta table (safe to re-run) and return its row count."""
    full_name = table(layer, name)
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_name)
    )
    count = spark.table(full_name).count()
    print(f"{full_name:<40} {count:>10,} rows")
    return count

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Bronze: load raw CSVs as they are
# MAGIC Rules: every column stays a string, no cleaning. Add `_ingested_at` and `_source_file`
# MAGIC so we always know when and from which file a row came.

# COMMAND ----------

def read_raw_csv(file_name: str) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("inferSchema", False)   # bronze keeps raw strings
        .option("multiLine", True)      # review comments contain line breaks
        .option("quote", '"')
        .option("escape", '"')
        .csv(LANDING_PATH + file_name)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(file_name))
    )

bronze_counts = {name: save(read_raw_csv(f), "bronze", name) for name, f in SOURCE_FILES.items()}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Silver: clean, typed, de-duplicated
# MAGIC - cast text to timestamps / integers / decimals
# MAGIC - trim text, fix city and state case
# MAGIC - drop rows with a missing business key, keep one row per key
# MAGIC - fix Olist's misspelled columns (`product_name_lenght` -> `name_length`)

# COMMAND ----------

def bronze(name: str) -> DataFrame:
    return spark.table(table("bronze", name)).drop("_ingested_at", "_source_file")

def to_ts(col: str):
    return F.to_timestamp(F.col(col), TS_FORMAT)

def clean_text(col: str):
    return F.trim(F.col(col))

def dedupe(df: DataFrame, keys: list) -> DataFrame:
    return df.dropna(subset=keys).dropDuplicates(keys)


def build_customers() -> DataFrame:
    df = bronze("customers").select(
        clean_text("customer_id").alias("customer_id"),
        clean_text("customer_unique_id").alias("customer_unique_id"),
        clean_text("customer_zip_code_prefix").alias("zip_code_prefix"),
        F.initcap(clean_text("customer_city")).alias("city"),
        F.upper(clean_text("customer_state")).alias("state"),
    )
    return dedupe(df, ["customer_id"])


def build_geolocation() -> DataFrame:
    # Many rows per zip prefix in the raw file: keep one averaged point per prefix.
    df = bronze("geolocation").select(
        clean_text("geolocation_zip_code_prefix").alias("zip_code_prefix"),
        F.col("geolocation_lat").cast("double").alias("lat"),
        F.col("geolocation_lng").cast("double").alias("lng"),
        F.initcap(clean_text("geolocation_city")).alias("city"),
        F.upper(clean_text("geolocation_state")).alias("state"),
    )
    return (
        df.dropna(subset=["zip_code_prefix"])
        .groupBy("zip_code_prefix")
        .agg(
            F.avg("lat").alias("lat"),
            F.avg("lng").alias("lng"),
            F.first("city", ignorenulls=True).alias("city"),
            F.first("state", ignorenulls=True).alias("state"),
        )
    )


def build_orders() -> DataFrame:
    df = bronze("orders").select(
        clean_text("order_id").alias("order_id"),
        clean_text("customer_id").alias("customer_id"),
        F.lower(clean_text("order_status")).alias("order_status"),
        to_ts("order_purchase_timestamp").alias("purchased_at"),
        to_ts("order_approved_at").alias("approved_at"),
        to_ts("order_delivered_carrier_date").alias("delivered_to_carrier_at"),
        to_ts("order_delivered_customer_date").alias("delivered_to_customer_at"),
        to_ts("order_estimated_delivery_date").alias("estimated_delivery_at"),
    )
    return dedupe(df, ["order_id"])


def build_order_items() -> DataFrame:
    df = bronze("order_items").select(
        clean_text("order_id").alias("order_id"),
        F.col("order_item_id").cast("int").alias("order_item_id"),
        clean_text("product_id").alias("product_id"),
        clean_text("seller_id").alias("seller_id"),
        to_ts("shipping_limit_date").alias("shipping_limit_at"),
        F.col("price").cast("decimal(12,2)").alias("price"),
        F.col("freight_value").cast("decimal(12,2)").alias("freight_value"),
    )
    return dedupe(df, ["order_id", "order_item_id"])


def build_order_payments() -> DataFrame:
    df = bronze("order_payments").select(
        clean_text("order_id").alias("order_id"),
        F.col("payment_sequential").cast("int").alias("payment_sequential"),
        F.lower(clean_text("payment_type")).alias("payment_type"),
        F.col("payment_installments").cast("int").alias("payment_installments"),
        F.col("payment_value").cast("decimal(12,2)").alias("payment_value"),
    )
    return dedupe(df, ["order_id", "payment_sequential"])


def build_order_reviews() -> DataFrame:
    # review_id alone is not unique in Olist: one review can cover several orders.
    df = bronze("order_reviews").select(
        clean_text("review_id").alias("review_id"),
        clean_text("order_id").alias("order_id"),
        F.col("review_score").cast("int").alias("review_score"),
        clean_text("review_comment_title").alias("comment_title"),
        clean_text("review_comment_message").alias("comment_message"),
        to_ts("review_creation_date").alias("created_at"),
        to_ts("review_answer_timestamp").alias("answered_at"),
    )
    return dedupe(df, ["review_id", "order_id"])


def build_products() -> DataFrame:
    translation = bronze("category_translation").select(
        clean_text("product_category_name").alias("category_pt"),
        clean_text("product_category_name_english").alias("category"),
    )
    df = bronze("products").select(
        clean_text("product_id").alias("product_id"),
        clean_text("product_category_name").alias("category_pt"),
        F.col("product_name_lenght").cast("int").alias("name_length"),
        F.col("product_description_lenght").cast("int").alias("description_length"),
        F.col("product_photos_qty").cast("int").alias("photos_qty"),
        F.col("product_weight_g").cast("int").alias("weight_g"),
        F.col("product_length_cm").cast("int").alias("length_cm"),
        F.col("product_height_cm").cast("int").alias("height_cm"),
        F.col("product_width_cm").cast("int").alias("width_cm"),
    )
    df = dedupe(df, ["product_id"])
    return (
        df.join(F.broadcast(translation), "category_pt", "left")
        .withColumn("category", F.coalesce("category", "category_pt", F.lit("unknown")))
        .drop("category_pt")
    )


def build_sellers() -> DataFrame:
    df = bronze("sellers").select(
        clean_text("seller_id").alias("seller_id"),
        clean_text("seller_zip_code_prefix").alias("zip_code_prefix"),
        F.initcap(clean_text("seller_city")).alias("city"),
        F.upper(clean_text("seller_state")).alias("state"),
    )
    return dedupe(df, ["seller_id"])


SILVER_BUILDERS = {
    "customers": build_customers,
    "geolocation": build_geolocation,
    "orders": build_orders,
    "order_items": build_order_items,
    "order_payments": build_order_payments,
    "order_reviews": build_order_reviews,
    "products": build_products,
    "sellers": build_sellers,
}

silver_counts = {
    name: save(builder().withColumn("_processed_at", F.current_timestamp()), "silver", name)
    for name, builder in SILVER_BUILDERS.items()
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Gold: star schema + business reports
# MAGIC - `fact_order_items`: one row per item sold (grain = order_id + order_item_id)
# MAGIC - `dim_customer`, `dim_product`, `dim_seller`, `dim_date`
# MAGIC - `monthly_sales` and `category_sales` reports (delivered orders only)

# COMMAND ----------

def silver(name: str) -> DataFrame:
    return spark.table(table("silver", name)).drop("_processed_at")


def build_dim_customer() -> DataFrame:
    geo = silver("geolocation").select("zip_code_prefix", "lat", "lng")
    return silver("customers").join(geo, "zip_code_prefix", "left")


def build_dim_seller() -> DataFrame:
    geo = silver("geolocation").select("zip_code_prefix", "lat", "lng")
    return silver("sellers").join(geo, "zip_code_prefix", "left")


def build_dim_date() -> DataFrame:
    bounds = silver("orders").agg(
        F.to_date(F.min("purchased_at")).alias("start"),
        F.to_date(F.max("purchased_at")).alias("end"),
    )
    days = bounds.select(F.explode(F.sequence("start", "end")).alias("date"))
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def build_fact_order_items() -> DataFrame:
    return (
        silver("order_items").join(silver("orders"), "order_id", "inner")
        .select(
            "order_id",
            "order_item_id",
            "customer_id",
            "product_id",
            "seller_id",
            F.date_format("purchased_at", "yyyyMMdd").cast("int").alias("purchase_date_key"),
            "purchased_at",
            "order_status",
            "price",
            "freight_value",
            (F.col("price") + F.col("freight_value")).alias("total_value"),
            F.datediff("delivered_to_customer_at", "purchased_at").alias("delivery_days"),
            (F.col("delivered_to_customer_at") > F.col("estimated_delivery_at")).alias("is_late"),
        )
    )


def build_monthly_sales(fact: DataFrame) -> DataFrame:
    delivered = fact.filter(F.col("order_status") == "delivered")
    return (
        delivered.groupBy(F.date_format("purchased_at", "yyyy-MM").alias("month"))
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.count("*").alias("items_sold"),
            F.sum("price").alias("revenue"),
            F.round(F.sum("price") / F.countDistinct("order_id"), 2).alias("avg_order_value"),
            F.round(F.avg("delivery_days"), 1).alias("avg_delivery_days"),
        )
        .orderBy("month")
    )


def build_category_sales(fact: DataFrame, dim_product: DataFrame) -> DataFrame:
    delivered = fact.filter(F.col("order_status") == "delivered")
    return (
        delivered.join(dim_product.select("product_id", "category"), "product_id", "left")
        .groupBy("category")
        .agg(
            F.count("*").alias("items_sold"),
            F.sum("price").alias("revenue"),
            F.round(F.avg("price"), 2).alias("avg_price"),
        )
        .orderBy(F.desc("revenue"))
    )


gold_counts = {
    "dim_customer": save(build_dim_customer(), "gold", "dim_customer"),
    "dim_product": save(silver("products"), "gold", "dim_product"),
    "dim_seller": save(build_dim_seller(), "gold", "dim_seller"),
    "dim_date": save(build_dim_date(), "gold", "dim_date"),
    "fact_order_items": save(build_fact_order_items(), "gold", "fact_order_items"),
}
fact = spark.table(table("gold", "fact_order_items"))
dim_product = spark.table(table("gold", "dim_product"))
gold_counts["monthly_sales"] = save(build_monthly_sales(fact), "gold", "monthly_sales")
gold_counts["category_sales"] = save(build_category_sales(fact, dim_product), "gold", "category_sales")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Data quality checks
# MAGIC The run fails loudly if any check breaks, so bad data never reaches reports unnoticed.

# COMMAND ----------

def check(name: str, passed: bool) -> None:
    print(("PASS  " if passed else "FAIL  ") + name)
    if not passed:
        raise AssertionError(f"Data quality check failed: {name}")

fact = spark.table(table("gold", "fact_order_items"))

check("every bronze table has rows", all(c > 0 for c in bronze_counts.values()))
check("fact grain is unique (order_id + order_item_id)",
      fact.count() == fact.select("order_id", "order_item_id").distinct().count())
check("no negative prices", fact.filter(F.col("price") < 0).count() == 0)
check("every fact row has a customer in dim_customer",
      fact.join(spark.table(table("gold", "dim_customer")), "customer_id", "left_anti").count() == 0)
check("every fact row has a date in dim_date",
      fact.join(spark.table(table("gold", "dim_date")),
                fact.purchase_date_key == F.col("date_key"), "left_anti").count() == 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Results

# COMMAND ----------

summary = (
    [("bronze", n, c) for n, c in bronze_counts.items()]
    + [("silver", n, c) for n, c in silver_counts.items()]
    + [("gold", n, c) for n, c in gold_counts.items()]
)
display(spark.createDataFrame(summary, "layer string, table string, rows long"))

# COMMAND ----------

display(spark.table(table("gold", "monthly_sales")))

# COMMAND ----------

display(spark.table(table("gold", "category_sales")).limit(10))
