eh_namespace = "evhns-ecommerce-fraud-dev"
event_hub_name = "evh-transactions"



bootstrap_servers = (
    f"{eh_namespace}.servicebus.windows.net:9093"
)

sasl_config = (
    'kafkashaded.org.apache.kafka.common.security.plain.'
    'PlainLoginModule required '
    f'username="$ConnectionString" '
    f'password="Endpoint=sb://evhns-ecommerce-fraud-dev.servicebus.windows.net/;SharedAccessKeyName=consumer-pl-eh;SharedAccessKey=/KEY;EntityPath=evh-transactions";'
)

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", bootstrap_servers)
    .option("subscribe", event_hub_name)
    .option("startingOffsets", "latest")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", sasl_config)
    .option("failOnDataLoss", "false")
    .load()
)

from pyspark.sql.types import *
from pyspark.sql import functions as F

transaction_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("sequence_number", LongType(), True),
    StructField("customer_id", LongType(), True),
    StructField("product_id", LongType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("transaction_amount", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("card_number_masked", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("ip_address", StringType(), True),
    StructField("billing_country", StringType(), True),
    StructField("shipping_country", StringType(), True),
    StructField("shipping_city", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("event_type", StringType(), True)
])


parsed_stream = (
    kafka_stream
    .select(
        F.col("value").cast("string").alias("json_payload"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.col("timestamp").alias("eventhub_enqueued_time")
    )
    .withColumn(
        "transaction",
        F.from_json("json_payload", transaction_schema)
    )
    .select(
        "json_payload",
        "source_partition",
        "source_offset",
        "eventhub_enqueued_time",
        "transaction.*"
    )
    .withColumn(
        "event_timestamp",
        F.to_timestamp("event_time")
    )
    .withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )
)
bronze_checkpoint = (
    f"abfss://ecommerce@stgecfraud.dfs.core.windows.net/"
    "checkpoints/bronze_transactions"
)

bronze_query = (
    parsed_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", bronze_checkpoint)
    .option("mergeSchema", "true")
    .trigger(processingTime="10 seconds")
    .toTable("ecommerce_fraud.bronze.transactions_raw")
)

