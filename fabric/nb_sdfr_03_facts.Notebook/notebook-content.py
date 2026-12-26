# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d2f29483-85b1-45ab-9b79-a72e61638aef",
# META       "default_lakehouse_name": "lh_labs",
# META       "default_lakehouse_workspace_id": "caaca6e4-e5e2-4c77-8315-aac316f54da9",
# META       "known_lakehouses": [
# META         {
# META           "id": "d2f29483-85b1-45ab-9b79-a72e61638aef"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F

s = spark.table("sdfr.stg_sales")

c = (spark.table("sdfr.dim_customer")
     .filter("is_current = true")
     .select("customer_code", "customer_sk"))

p = spark.table("sdfr.dim_product").select("product_code", "product_sk")

fact = (s.join(c, "customer_code", "left")
         .join(p, "product_code", "left")
         .select("order_id",
                 F.date_format("order_date", "yyyyMMdd").cast("int").alias("date_key"),
                 F.coalesce("customer_sk", F.lit(-1)).alias("customer_sk"),
                 F.coalesce("product_sk", F.lit(-1)).alias("product_sk"),
                 "qty", "unit_price",
                 (F.col("qty") * F.col("unit_price")).alias("sales_amount")))

fact.createOrReplaceTempView("src_fact")

spark.sql("""
CREATE TABLE IF NOT EXISTS sdfr.fact_sales (
  order_id INT, date_key INT, customer_sk BIGINT, product_sk INT,
  qty INT, unit_price DOUBLE, sales_amount DOUBLE
) USING DELTA
""")

spark.sql("""
MERGE INTO sdfr.fact_sales AS t
USING src_fact AS s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

display(spark.table("sdfr.fact_sales").orderBy("order_id"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT f.order_id, c.customer_name, c.city, p.product_name, f.qty, f.sales_amount
# MAGIC FROM sdfr.fact_sales f
# MAGIC JOIN sdfr.dim_customer c ON f.customer_sk = c.customer_sk
# MAGIC JOIN sdfr.dim_product  p ON f.product_sk  = p.product_sk
# MAGIC ORDER BY f.order_id

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT 'fact_sales'   AS tbl, COUNT(*) AS n FROM sdfr.fact_sales   UNION ALL
# MAGIC SELECT 'dim_customer',        COUNT(*)      FROM sdfr.dim_customer UNION ALL
# MAGIC SELECT 'dim_product',         COUNT(*)      FROM sdfr.dim_product

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT order_id, customer_sk, product_sk FROM sdfr.fact_sales ORDER BY order_id


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT customer_sk, customer_code, customer_name, city, start_date, end_date, is_current
# MAGIC FROM sdfr.dim_customer
# MAGIC ORDER BY customer_code, customer_sk

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
