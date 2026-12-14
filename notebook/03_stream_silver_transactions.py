bronze_stream = (
    spark.readStream
    .table("ecommerce_fraud.bronze.transactions_raw")
)
from pyspark.sql.types import *
from pyspark.sql import functions as F

validated_stream = (
    bronze_stream
    .withColumn(
        "validation_errors",
        F.array_compact(
            F.array(
                F.when(
                    F.col("transaction_id").isNull(),
                    F.lit("MISSING_TRANSACTION_ID")
                ),
                F.when(
                    F.col("customer_id").isNull(),
                    F.lit("MISSING_CUSTOMER_ID")
                ),
                F.when(
                    F.col("product_id").isNull(),
                    F.lit("MISSING_PRODUCT_ID")
                ),
                F.when(
                    F.col("quantity") <= 0,
                    F.lit("INVALID_QUANTITY")
                ),
                F.when(
                    F.col("unit_price") <= 0,
                    F.lit("INVALID_UNIT_PRICE")
                ),
                F.when(
                    F.col("transaction_amount") <= 0,
                    F.lit("INVALID_TRANSACTION_AMOUNT")
                ),
                F.when(
                    F.col("event_timestamp").isNull(),
                    F.lit("INVALID_EVENT_TIMESTAMP")
                ),
                F.when(
                    F.col("event_timestamp")
                    > F.current_timestamp() + F.expr("INTERVAL 5 MINUTES"),
                    F.lit("FUTURE_TIMESTAMP")
                )
            )
        )
    )
    .withColumn(
        "is_valid",
        F.coalesce(
        F.size("validation_errors") == 0,
        F.lit(True)
        )
    )
)

valid_transactions = validated_stream.filter(
    F.col("is_valid") == True
)

invalid_transactions = validated_stream.filter(
    F.col("is_valid") != True
)

invalid_checkpoint = (
    f"abfss://ecommerce@stgecfraud.dfs.core.windows.net/"
    "checkpoints/invalid_transactions"
)

invalid_query = (
    invalid_transactions.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", invalid_checkpoint)
    .option ("mergeSchema", "true")
    .toTable("ecommerce_fraud.quarantine.invalid_transactions")
)

deduplicated_transactions = (
    valid_transactions
    .withWatermark("event_timestamp", "10 minutes")
    .dropDuplicatesWithinWatermark(["transaction_id"])
)

silver_checkpoint = (
    f"abfss://ecommerce@stgecfraud.dfs.core.windows.net/"
    "checkpoints/silver_transactions"
)

silver_query = (
    deduplicated_transactions.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", silver_checkpoint)
    .option ("mergeSchema", "true")
    .toTable("ecommerce_fraud.silver.transactions")
)
storage_account = "stgecfraud"
container = "ecommerce"

from pyspark.sql import functions as F

def enrich_and_write(micro_batch_df, batch_id):
    products = (
        spark.table("ecommerce_fraud.silver.dim_product")
        .select(
            "product_id",
            "product_name",
            "category",
            "brand"
        )
    )

    customers = (
        spark.table("ecommerce_fraud.silver.dim_customer")
        .select(
            "customer_id",
            "customer_name",
            "city",
            "state",
            "country"
        )
    )

    enriched = (
        micro_batch_df
        .join(
            F.broadcast(products),
            on="product_id",
            how="left"
        )
        .join(
            F.broadcast(customers),
            on="customer_id",
            how="left"
        )
        .withColumn(
            "master_data_missing",
            F.col("product_name").isNull()
            | F.col("customer_name").isNull()
        )
        .withColumn(
            "batch_id",
            F.lit(batch_id)
        )
    )

    enriched.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true")\
        .saveAsTable(
            "ecommerce_fraud.silver.transactions_enriched"
        )


enrichment_query = (
    spark.readStream
    .table("ecommerce_fraud.silver.transactions")
    .writeStream
    .foreachBatch(enrich_and_write)
    .option(
        "checkpointLocation",
        "abfss://ecommerce@stgecfraud.dfs.core.windows.net/"
        "checkpoints/enriched_transactions"
    )
    .start()
)

