from pyspark.sql import functions as F
from pyspark.sql.types import *

storage_account = "stgecfraud"
container = "ecommerce"

products_path = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    "bronze/batch/products/"
)

products_raw = (
    spark.read
         .option("multiLine", "true")
         .json(products_path)
)

products = (
    products_raw
    .select(F.explode("products").alias("product"))
    .select(
        F.col("product.id").cast("long").alias("product_id"),
        F.col("product.title").alias("product_name"),
        F.col("product.category"),
        F.col("product.brand"),
        F.col("product.price").cast("decimal(12,2)").alias("unit_price"),
        F.col("product.discountPercentage")
            .cast("decimal(5,2)")
            .alias("discount_percentage"),
        F.col("product.rating").cast("double").alias("rating"),
        F.col("product.stock").cast("integer").alias("stock"),
        F.col("product.sku"),
        F.current_timestamp().alias("processed_at")
    )
    .dropDuplicates(["product_id"])
)

product1 = products.groupby("product_id")


display(products)   



(
    products.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save("abfss://ecommerce@stgecfraud.dfs.core.windows.net/silver/dim_product")
)


customers_path = (
    f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
    "bronze/batch/customers/"
)

customers_raw = (
    spark.read
         .option("multiLine", "true")
         .json(customers_path)
)

customers = (
    customers_raw
    .select(F.explode("users").alias("user"))
    .select(
        F.col("user.id").cast("long").alias("customer_id"),
        F.concat_ws(
            " ",
            F.col("user.firstName"),
            F.col("user.lastName")
        ).alias("customer_name"),
        F.col("user.email"),
        F.col("user.phone"),
        F.col("user.gender"),
        F.col("user.address.city").alias("city"),
        F.col("user.address.state").alias("state"),
        F.col("user.address.country").alias("country"),
        F.col("user.address.postalCode").alias("postal_code"),
        F.col("user.address.coordinates.lat")
            .cast("double")
            .alias("latitude"),
        F.col("user.address.coordinates.lng")
            .cast("double")
            .alias("longitude"),
        F.current_timestamp().alias("processed_at")
    )
    .dropDuplicates(["customer_id"])
)

display(customers)


(
    customers.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save("abfss://ecommerce@stgecfraud.dfs.core.windows.net/silver/dim_customer")
)
