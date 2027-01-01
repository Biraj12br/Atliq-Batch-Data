# Databricks notebook source
from pyspark.sql import functions as F

BRONZE = "abfss://lakehouse@atliqadls.dfs.core.windows.net/bronze/customers/ingest_date=2026-12-24"

customers = (spark.read.parquet(f"{BRONZE}/customers_4c504109-5fd6-47ff-a5eb-263248d872ac.parquet")
    .withColumn("city", F.initcap(F.trim("city")))
    .withColumn("signup_date", F.to_date("signup_date"))
    .dropDuplicates(["customer_id"])
    .filter(F.col("customer_id").isNotNull()))

customers.write.format("delta").mode("overwrite").saveAsTable("atliq.silver.customers")


def norm(col):
    return F.lower(F.trim(col))

BRONZE = "abfss://lakehouse@atliqadls.dfs.core.windows.net/bronze/products/ingest_date=2026-12-24"

products = (spark.read.parquet(f"{BRONZE}/products_4c504109-5fd6-47ff-a5eb-263248d872ac.parquet")
    .withColumn("category", norm(F.col("category")))
    .withColumn("product_name", F.trim(F.col("product_name")))
    .dropDuplicates(["product_id"])
    .filter(F.col("product_id").isNotNull()))

products.write.format("delta").mode("overwrite").saveAsTable("atliq.silver.products")


BRONZE = "abfss://lakehouse@atliqadls.dfs.core.windows.net/bronze"

marketing = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(f"{BRONZE}/marketing_spend.csv")
)

marketing = marketing.withColumn(
    "spend_amount",
    F.col("spend_amount").cast("decimal(12,2)")
)

marketing = marketing.withColumn(
    "clicks",
    F.regexp_replace("clicks", ",", "").cast("bigint")
)

marketing = (
    marketing
    .withColumn("channel", norm(F.col("channel")))
    .withColumn("campaign", F.trim(F.col("campaign")))
)

marketing.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("atliq.silver.marketing_spend")


# COMMAND ----------

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

BRONZE = "abfss://lakehouse@atliqadls.dfs.core.windows.net/bronze"

dbutils.widgets.text("run_date", "2026-12-24")                 # lets you also run it by hand
#run_date = dbutils.widgets.get("run_date")                     # passed in by ADF/Workflows
run_date = "2026-12-24"          
print(run_date)
src_path = f"{BRONZE}/orders/ingest_date={run_date}"

batch = spark.read.parquet(src_path)

# keep the latest version of each order in this batch
w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
src = (batch.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
            .withColumn("order_date", F.to_date("order_date"))
            .withColumn("order_amount", F.col("order_amount").cast("decimal(12,2)"))
            .filter(F.col("order_id").isNotNull()))

            

# make sure the target exists (first run), then upsert on the business key
(DeltaTable.createIfNotExists(spark)
    .tableName("atliq.silver.orders").addColumns(src.schema).execute())

(DeltaTable.forName(spark, "atliq.silver.orders").alias("t")
    .merge(src.alias("s"), "t.order_id = s.order_id")
    .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
    .whenNotMatchedInsertAll()
    .execute())



# COMMAND ----------

def batch_exists(path: str) -> bool:
    """True when this run's Bronze folder exists and holds at least one Parquet file."""
    try:
        return any(f.name.endswith(".parquet") for f in dbutils.fs.ls(path))
    except Exception as e:
        if "FileNotFound" in str(e) or "PATH_NOT_FOUND" in str(e):
            return False
        raise   # anything else (e.g. permissions) should still fail the run

src_path = f"{BRONZE}/orders/ingest_date={run_date}"
if not batch_exists(src_path):
    print(f"No new orders batch for {run_date}: Silver unchanged.")
else:
    batch = spark.read.parquet(src_path)
    # ... keep the latest per key and MERGE, exactly as in 7.3


# COMMAND ----------

BRONZE = "abfss://lakehouse@atliqadls.dfs.core.windows.net/bronze"
run_date = "2026-12-24" 

batch = spark.read.parquet(
    f"{BRONZE}/payments/ingest_date={run_date}"
)

w = Window.partitionBy("payment_id").orderBy(
    F.col("updated_at").desc()
)

payments = (
    batch
    .withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .drop("rn")
    .filter(F.col("payment_id").isNotNull())
)

(
    DeltaTable.createIfNotExists(spark)
    .tableName("atliq.silver.payments")
    .addColumns(payments.schema)
    .execute()
)

(
    DeltaTable.forName(spark, "atliq.silver.payments")
    .alias("t")
    .merge(
        payments.alias("s"),
        "t.payment_id = s.payment_id"
    )
    .whenMatchedUpdateAll(
        condition="s.updated_at > t.updated_at"
    )
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------

def batch_exists(path: str) -> bool:
    """True when this run's Bronze folder exists and holds at least one Parquet file."""
    try:
        return any(f.name.endswith(".parquet") for f in dbutils.fs.ls(path))
    except Exception as e:
        if "FileNotFound" in str(e) or "PATH_NOT_FOUND" in str(e):
            return False
        raise   # anything else (e.g. permissions) should still fail the run

src_path = f"{BRONZE}/payments/ingest_date={run_date}"
if not batch_exists(src_path):
    print(f"No new orders batch for {run_date}: Silver unchanged.")
else:
    batch = spark.read.parquet(src_path)
    # ... keep the latest per key and MERGE, exactly as in 7.3

# COMMAND ----------

BRONZE = "abfss://lakehouse@atliqadls.dfs.core.windows.net/bronze"
run_date = "2026-12-24" 

batch = spark.read.parquet(
    f"{BRONZE}/order_items/ingest_date={run_date}"
)

w = Window.partitionBy("order_item_id").orderBy(
    F.col("created_at").desc()
)

order_items = (
    batch
    .withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .drop("rn")
    .filter(F.col("order_item_id").isNotNull())
)

(
    DeltaTable.createIfNotExists(spark)
    .tableName("atliq.silver.order_items")
    .addColumns(order_items.schema)
    .execute()
)

(
    DeltaTable.forName(spark, "atliq.silver.order_items")
    .alias("t")
    .merge(
        order_items.alias("s"),
        "t.order_item_id = s.order_item_id"
    )
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------

def batch_exists(path: str) -> bool:
    """True when this run's Bronze folder exists and holds at least one Parquet file."""
    try:
        return any(f.name.endswith(".parquet") for f in dbutils.fs.ls(path))
    except Exception as e:
        if "FileNotFound" in str(e) or "PATH_NOT_FOUND" in str(e):
            return False
        raise   # anything else (e.g. permissions) should still fail the run

src_path = f"{BRONZE}/order_items/ingest_date={run_date}"
if not batch_exists(src_path):
    print(f"No new orders batch for {run_date}: Silver unchanged.")
else:
    batch = spark.read.parquet(src_path)
    # ... keep the latest per key and MERGE, exactly as in 7.3

# COMMAND ----------

BRONZE= "abfss://lakehouse@atliqadls.dfs.core.windows.net/bronze"

sup = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(f"{BRONZE}/supplier_price_list.csv")
)

amount = F.regexp_replace(
    F.regexp_extract("supplier_cost", r"-?[0-9][0-9,]*(\.[0-9]+)?", 0), ",", "")
sup = (sup.withColumn("supplier_cost", F.when(amount != "", amount.cast("decimal(12,2)")))
          .withColumn("effective_date", F.coalesce(
              *[F.to_date(F.try_to_timestamp("effective_date", F.lit(f)))
                for f in ["yyyy-MM-dd", "dd/MM/yyyy", "dd-MMM-yyyy"]])))


def log_dq(table_name, rule, rows_affected):
    (spark.createDataFrame([(run_date, table_name, rule, int(rows_affected))],
                                                      "run_date STRING, table_name STRING, rule STRING, rows_affected LONG")
          .write.mode("append").saveAsTable("atliq.silver.dq_log"))

before = sup.count()
sup = sup.dropDuplicates()
log_dq("supplier_price_list", "exact duplicate rows removed", before - sup.count())

sup.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("atliq.silver.supplier_price_list")



# COMMAND ----------

from pyspark.sql import functions as F

def norm(col):
    return F.lower(F.trim(col))

BRONZE = "abfss://lakehouse@atliqadls.dfs.core.windows.net/bronze"

SCHEMA = ("event_id STRING, session_id STRING, customer_id BIGINT, event_type STRING, "
          "event_ts STRING, product_id BIGINT, order_id BIGINT, device STRING, "
          "user_agent STRING, utm_source STRING")

lines = spark.read.text(f"{BRONZE}/clickstream")            # raw lines, as ADF copied them
parsed = lines.withColumn("e", F.from_json("value", SCHEMA))
(parsed.filter("e.event_id IS NULL").select("value")
       .write.mode("overwrite").saveAsTable("atliq.silver.web_events_quarantine"))

ts = (F.when(F.col("event_ts").rlike(r"^\d+$"),
             F.timestamp_millis(F.col("event_ts").cast("bigint")))
       .otherwise(F.try_to_timestamp("event_ts", F.lit("yyyy-MM-dd'T'HH:mm:ss.SSSX"))))
ev = (parsed.filter("e.event_id IS NOT NULL").select("e.*")
        .withColumn("event_ts", ts)
        .withColumn("event_type", norm(F.col("event_type")))
        .dropDuplicates(["event_id"])
        .filter(F.col("session_id").isNotNull() & (F.trim("session_id") != "")))

bots = (ev.filter(F.col("user_agent").rlike(r"(?i)(bot|crawler|spider|python-requests)"))
          .select("session_id").distinct())

known = spark.table("atliq.silver.products").select(F.col("product_id").alias("_pid"))

ev = (ev.join(bots, "session_id", "left_anti")
        .join(known, F.col("product_id") == F.col("_pid"), "left")
        .filter(F.col("product_id").isNull() | F.col("_pid").isNotNull()).drop("_pid"))
ev.write.mode("overwrite").saveAsTable("atliq.silver.web_events")
