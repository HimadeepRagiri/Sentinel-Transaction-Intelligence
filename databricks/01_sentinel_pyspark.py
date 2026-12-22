# CONFIGURATION
INPUT_PATH = "/Volumes/main/default/sentinel_data/PS_20174392719_1491204439457_log.csv"

CATALOG = "main"
SCHEMA = "sentinel"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# READ THE SOURCE FILE
from pyspark.sql import functions as F
from pyspark.sql import types as T

source_schema = T.StructType([
    T.StructField("step", T.LongType(), True),
    T.StructField("type", T.StringType(), True),
    T.StructField("amount", T.DoubleType(), True),
    T.StructField("nameOrig", T.StringType(), True),
    T.StructField("oldbalanceOrg", T.DoubleType(), True),
    T.StructField("newbalanceOrig", T.DoubleType(), True),
    T.StructField("nameDest", T.StringType(), True),
    T.StructField("oldbalanceDest", T.DoubleType(), True),
    T.StructField("newbalanceDest", T.DoubleType(), True),
    T.StructField("isFraud", T.IntegerType(), True),
    T.StructField("isFlaggedFraud", T.IntegerType(), True),
])

source_df = (spark.read
    .option("header", "true")
    .option("mode", "PERMISSIVE")
    .schema(source_schema)
    .csv(INPUT_PATH))

print("Source rows:", source_df.count())
source_df.printSchema()
display(source_df.limit(10))

# BRONZE — preserve source rows with ingestion metadata
bronze_df = (source_df
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.input_file_name())
)

(bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_transactions"))

print("Bronze rows:", spark.table(f"{CATALOG}.{SCHEMA}.bronze_transactions").count())

# SILVER — standardise, validate and deduplicate
bronze = spark.table(f"{CATALOG}.{SCHEMA}.bronze_transactions")

silver_df = (bronze
    .withColumn("transaction_type", F.upper(F.trim(F.col("type"))))
    .withColumn("origin_account", F.trim(F.col("nameOrig")))
    .withColumn("destination_account", F.trim(F.col("nameDest")))
    .withColumn("amount", F.col("amount").cast("decimal(20,2)"))
    .withColumn("origin_balance_before", F.col("oldbalanceOrg").cast("decimal(20,2)"))
    .withColumn("origin_balance_after", F.col("newbalanceOrig").cast("decimal(20,2)"))
    .withColumn("destination_balance_before", F.col("oldbalanceDest").cast("decimal(20,2)"))
    .withColumn("destination_balance_after", F.col("newbalanceDest").cast("decimal(20,2)"))
    .withColumn("is_fraud", F.col("isFraud").cast("int"))
    .withColumn("is_flagged_fraud", F.col("isFlaggedFraud").cast("int"))
    .withColumn("simulation_step", F.col("step").cast("long"))
    .withColumn("simulation_day", (F.floor((F.col("step") - 1) / 24) + 1).cast("int"))
    .withColumn("simulation_hour", (F.pmod(F.col("step") - 1, F.lit(24))).cast("int"))
    .withColumn("origin_balance_delta", (F.col("oldbalanceOrg") - F.col("newbalanceOrig")).cast("decimal(20,2)"))
    .withColumn("destination_balance_delta", (F.col("newbalanceDest") - F.col("oldbalanceDest")).cast("decimal(20,2)"))
    .withColumn("_record_fingerprint", F.sha2(F.concat_ws("||",
        F.coalesce(F.col("step").cast("string"), F.lit("")),
        F.coalesce(F.col("type"), F.lit("")),
        F.coalesce(F.col("amount").cast("string"), F.lit("")),
        F.coalesce(F.col("nameOrig"), F.lit("")),
        F.coalesce(F.col("oldbalanceOrg").cast("string"), F.lit("")),
        F.coalesce(F.col("newbalanceOrig").cast("string"), F.lit("")),
        F.coalesce(F.col("nameDest"), F.lit("")),
        F.coalesce(F.col("oldbalanceDest").cast("string"), F.lit("")),
        F.coalesce(F.col("newbalanceDest").cast("string"), F.lit("")),
        F.coalesce(F.col("isFraud").cast("string"), F.lit("")),
        F.coalesce(F.col("isFlaggedFraud").cast("string"), F.lit(""))
    ), 256))
    .filter(F.col("step").isNotNull())
    .filter(F.col("amount").isNotNull() & (F.col("amount") >= 0))
    .filter(F.col("transaction_type").isin("CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"))
    .dropDuplicates(["_record_fingerprint"])
    .select(
        "simulation_step", "simulation_day", "simulation_hour", "transaction_type",
        "amount", "origin_account", "destination_account",
        "origin_balance_before", "origin_balance_after",
        "destination_balance_before", "destination_balance_after",
        "origin_balance_delta", "destination_balance_delta",
        "is_fraud", "is_flagged_fraud", "_record_fingerprint", "_ingested_at"
    ))

(silver_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable(f"{CATALOG}.{SCHEMA}.silver_transactions"))

print("Silver rows:", spark.table(f"{CATALOG}.{SCHEMA}.silver_transactions").count())
display(silver_df.limit(10))

# DATA QUALITY — record key checks and balance diagnostics
silver = spark.table(f"{CATALOG}.{SCHEMA}.silver_transactions")

quality_summary = silver.agg(
    F.count("*").alias("row_count"),
    F.sum(F.when(F.col("amount") < 0, 1).otherwise(0)).alias("negative_amount_rows"),
    F.sum(F.when(F.col("is_fraud").isNull(), 1).otherwise(0)).alias("null_fraud_label_rows"),
    F.sum(F.when(~F.col("is_fraud").isin(0, 1), 1).otherwise(0)).alias("invalid_fraud_label_rows"),
    F.sum(F.when(F.col("origin_account").isNull(), 1).otherwise(0)).alias("null_origin_rows"),
    F.sum(F.when(F.col("destination_account").isNull(), 1).otherwise(0)).alias("null_destination_rows"),
    F.sum(F.when(F.col("origin_balance_delta") < 0, 1).otherwise(0)).alias("origin_balance_increase_rows")
)

display(quality_summary)

# GOLD — business-ready aggregate tables
by_type = (silver.groupBy("transaction_type")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount").alias("total_transaction_amount"),
        F.avg("amount").alias("average_transaction_amount"),
        F.sum("is_fraud").alias("fraud_transaction_count"),
        F.sum(F.when(F.col("is_fraud") == 1, F.col("amount")).otherwise(F.lit(0))).alias("fraud_amount")
    )
    .withColumn("fraud_rate_pct", F.round(F.col("fraud_transaction_count") / F.col("transaction_count") * 100, 4))
)
by_type.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.gold_transaction_type")

# Simulation-day risk trend
by_day = (silver.groupBy("simulation_day")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount").alias("total_transaction_amount"),
        F.sum("is_fraud").alias("fraud_transaction_count"),
        F.sum(F.when(F.col("is_fraud") == 1, F.col("amount")).otherwise(F.lit(0))).alias("fraud_amount")
    )
    .withColumn("fraud_rate_pct", F.round(F.col("fraud_transaction_count") / F.col("transaction_count") * 100, 4))
)
by_day.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.gold_daily_risk")

# Account exposure (accounts appearing as originators)
account_risk = (silver.groupBy("origin_account")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount").alias("total_amount_sent"),
        F.sum("is_fraud").alias("fraud_transaction_count"),
        F.sum(F.when(F.col("is_fraud") == 1, F.col("amount")).otherwise(F.lit(0))).alias("fraud_amount")
    )
    .withColumn("fraud_rate_pct", F.round(F.col("fraud_transaction_count") / F.col("transaction_count") * 100, 4))
    .orderBy(F.desc("fraud_amount"))
)
account_risk.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.gold_account_risk")

# Overall KPI row
overall = silver.agg(
    F.count("*").alias("transaction_count"),
    F.sum("amount").alias("total_transaction_amount"),
    F.avg("amount").alias("average_transaction_amount"),
    F.sum("is_fraud").alias("fraud_transaction_count"),
    F.sum(F.when(F.col("is_fraud") == 1, F.col("amount")).otherwise(F.lit(0))).alias("fraud_amount"),
    F.sum("is_flagged_fraud").alias("system_flagged_count")
).withColumn("fraud_rate_pct", F.round(F.col("fraud_transaction_count") / F.col("transaction_count") * 100, 4))

(overall.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable(f"{CATALOG}.{SCHEMA}.gold_overall_kpis"))

# REVIEW GOLD TABLES
for table_name in ["gold_overall_kpis", "gold_transaction_type", "gold_daily_risk", "gold_account_risk"]:
    print(f"\n--- {table_name} ---")
    display(spark.table(f"{CATALOG}.{SCHEMA}.{table_name}").limit(20))

# SPARK SQL EXAMPLES
spark.sql(f"""
SELECT transaction_type,
       transaction_count,
       ROUND(total_transaction_amount, 2) AS total_amount,
       fraud_transaction_count,
       fraud_rate_pct
FROM {CATALOG}.{SCHEMA}.gold_transaction_type
ORDER BY total_transaction_amount DESC
""").show(truncate=False)

# EXPORT SMALL GOLD OUTPUTS TO THE VOLUME
EXPORT_DIR = f"/Volumes/{CATALOG}/default/sentinel_data/exports"

for table_name in ["gold_overall_kpis", "gold_transaction_type", "gold_daily_risk", "gold_account_risk"]:
    (spark.table(f"{CATALOG}.{SCHEMA}.{table_name}")
        .coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(f"{EXPORT_DIR}/{table_name}"))

# Export the cleaned transaction-level rows in multiple manageable CSV files.
snowflake_export = (silver.select(
    F.col("simulation_step").alias("STEP"),
    F.col("transaction_type").alias("TYPE"),
    F.col("amount").cast("double").alias("AMOUNT"),
    F.col("origin_account").alias("NAMEORIG"),
    F.col("origin_balance_before").cast("double").alias("OLDBALANCEORG"),
    F.col("origin_balance_after").cast("double").alias("NEWBALANCEORG"),
    F.col("destination_account").alias("NAMEDEST"),
    F.col("destination_balance_before").cast("double").alias("OLDBALANCEDEST"),
    F.col("destination_balance_after").cast("double").alias("NEWBALANCEDEST"),
    F.col("is_fraud").alias("ISFRAUD"),
    F.col("is_flagged_fraud").alias("ISFLAGGEDFRAUD")
))
(snowflake_export.repartition(8)
    .write.mode("overwrite")
    .option("header", "true")
    .option("maxRecordsPerFile", 1000000)
    .csv(f"{EXPORT_DIR}/snowflake_raw_parts"))

print("Gold aggregate CSV exports saved under:", EXPORT_DIR)
print("Snowflake raw CSV parts saved under:", f"{EXPORT_DIR}/snowflake_raw_parts")
print("Databricks processing completed.")
