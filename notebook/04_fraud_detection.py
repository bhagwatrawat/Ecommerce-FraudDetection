enriched_stream = (
    spark.readStream
    .table("ecommerce_fraud.silver.transactions_enriched")
)

from pyspark.sql import functions as F

scored_stream = (
    enriched_stream
    .withColumn(
        "high_amount_score",
        F.when(F.col("transaction_amount") >= 100000, 60)
         .when(F.col("transaction_amount") >= 50000, 40)
         .otherwise(0)
    )
    .withColumn(
        "country_mismatch_score",
        F.when(
            F.lower(F.col("billing_country"))
            != F.lower(F.col("shipping_country")),
            20
        ).otherwise(0)
    )
    .withColumn(
        "high_quantity_score",
        F.when(F.col("quantity") >= 8, 15).otherwise(0)
    )
    .withColumn(
        "night_transaction_score",
        F.when(
            F.hour("event_timestamp").between(0, 4),
            10
        ).otherwise(0)
    )
    .withColumn(
        "missing_master_score",
        F.when(F.col("master_data_missing"), 30).otherwise(0)
    )
    .withColumn(
        "base_fraud_score",
        F.col("high_amount_score")
        + F.col("country_mismatch_score")
        + F.col("high_quantity_score")
        + F.col("night_transaction_score")
        + F.col("missing_master_score")
    )
)
scored_stream = (
    scored_stream
    .withColumn(
        "fraud_reasons",
        F.array_compact(
            F.array(
                F.when(
                    F.col("transaction_amount") >= 100000,
                    F.lit("VERY_HIGH_TRANSACTION_AMOUNT")
                ),
                F.when(
                    (F.col("transaction_amount") >= 50000)
                    & (F.col("transaction_amount") < 100000),
                    F.lit("HIGH_TRANSACTION_AMOUNT")
                ),
                F.when(
                    F.lower(F.col("billing_country"))
                    != F.lower(F.col("shipping_country")),
                    F.lit("BILLING_SHIPPING_COUNTRY_MISMATCH")
                ),
                F.when(
                    F.col("quantity") >= 8,
                    F.lit("UNUSUALLY_HIGH_QUANTITY")
                ),
                F.when(
                    F.hour("event_timestamp").between(0, 4),
                    F.lit("NIGHT_TRANSACTION")
                ),
                F.when(
                    F.col("master_data_missing"),
                    F.lit("MASTER_DATA_NOT_FOUND")
                )
            )
        )
    )
)

velocity_stream = (
    spark.readStream
    .table("ecommerce_fraud.silver.transactions")
    .withWatermark("event_timestamp", "10 minutes")
    .groupBy(
        F.window(
            F.col("event_timestamp"),
            "2 minutes",
            "1 minute"
        ),
        F.col("customer_id")
    )
    .agg(
        F.count("*").alias("transactions_in_2_minutes"),
        F.sum("transaction_amount").alias("amount_in_2_minutes"),
        F.approx_count_distinct("device_id").alias("device_count"),
        F.approx_count_distinct("ip_address").alias("ip_count")
    )
)

storage_account = "stgecfraud"
container = "ecommerce"

velocity_query = (
    velocity_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("mergeSchema", "true")
    .option(
        "checkpointLocation",
        f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
        "checkpoints/customer_velocity"
    )
    .toTable("ecommerce_fraud.gold.customer_velocity")
)

def create_fraud_alerts(micro_batch_df, batch_id):
    velocity = (
        spark.table("ecommerce_fraud.gold.customer_velocity")
        .select(
            "customer_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "transactions_in_2_minutes",
            "amount_in_2_minutes",
            "device_count",
            "ip_count"
        )
    )

    result = (
        micro_batch_df.alias("t")
        .join(
            velocity.alias("v"),
            (
                (F.col("t.customer_id") == F.col("v.customer_id"))
                & (
                    F.col("t.event_timestamp")
                    >= F.col("v.window_start")
                )
                & (
                    F.col("t.event_timestamp")
                    < F.col("v.window_end")
                )
            ),
            "left"
        )
        .select(
        "t.*",
        F.col("v.transactions_in_2_minutes"),
        F.col("v.device_count"),
        F.col("v.ip_count"),
        F.col("v.window_start"),
        F.col("v.window_end")
        )
        .withColumn(
            "velocity_score",
            F.when(
                F.col("transactions_in_2_minutes") >= 5,
                35
            ).otherwise(0)
        )
        .withColumn(
            "multiple_device_score",
            F.when(F.col("device_count") >= 3, 25)
             .otherwise(0)
        )
        .withColumn(
            "multiple_ip_score",
            F.when(F.col("ip_count") >= 3, 25)
             .otherwise(0)
        )
        .withColumn(
            "fraud_score",
            F.col("base_fraud_score")
            + F.col("velocity_score")
            + F.col("multiple_device_score")
            + F.col("multiple_ip_score")
        )
        .withColumn(
            "risk_level",
            F.when(F.col("fraud_score") >= 60, "HIGH")
             .when(F.col("fraud_score") >= 30, "MEDIUM")
             .otherwise("LOW")
        )
        .withColumn(
            "is_fraud_alert",
            F.col("fraud_score") >= 60
        )
        .withColumn(
            "alert_created_at",
            F.current_timestamp()
        )
        .withColumn(
            "processing_batch_id",
            F.lit(batch_id)
        )
    )

    (
        result.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable("ecommerce_fraud.gold.transaction_risk")
    )

storage_account = "stgecfraud"
container = "ecommerce"


fraud_query = (
    scored_stream.writeStream
    .foreachBatch(create_fraud_alerts)
    .option(
        "checkpointLocation",
        "abfss://ecommerce@stgecfraud.dfs.core.windows.net/"
        "checkpoints/transaction_risk"
    )
    .start()
)
