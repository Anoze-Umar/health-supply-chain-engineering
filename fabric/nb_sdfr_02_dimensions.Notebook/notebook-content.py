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
from pyspark.sql.window import Window

p = spark.table("sdfr.stg_products")

w = Window.orderBy("product_code")
dim_p = p.select(F.row_number().over(w).alias("product_sk"),
                 "product_code", "product_name", "category")

unknown_p = spark.createDataFrame([(-1, "UNK", "Unknown", "Unknown")], dim_p.schema)

(dim_p.unionByName(unknown_p)
      .write.mode("overwrite").format("delta")
      .saveAsTable("sdfr.dim_product"))

display(spark.table("sdfr.dim_product").orderBy("product_sk"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Incoming customers from tonight's staging
src = (spark.table("sdfr.stg_sales")
       .select("customer_code", "customer_name", "city")
       .distinct())
src.createOrReplaceTempView("src_customer")

# Create the dimension once (first night only)
spark.sql("""
CREATE TABLE IF NOT EXISTS sdfr.dim_customer (
  customer_sk BIGINT, customer_code STRING, customer_name STRING, city STRING,
  start_date DATE, end_date DATE, is_current BOOLEAN
) USING DELTA
""")

# 1) DETECT + EXPIRE: close the current row of any customer whose attributes changed
spark.sql("""
MERGE INTO sdfr.dim_customer AS d
USING src_customer AS s
ON d.customer_code = s.customer_code AND d.is_current = true
WHEN MATCHED AND (d.customer_name <> s.customer_name OR d.city <> s.city) THEN
  UPDATE SET d.is_current = false, d.end_date = current_date()
""")

# 2) INSERT: new customers, plus changed customers (who no longer have a current row)
current_rows = spark.table("sdfr.dim_customer").filter("is_current = true")
to_insert = src.join(current_rows, "customer_code", "left_anti")

max_sk = (spark.table("sdfr.dim_customer")
          .agg(F.coalesce(F.max("customer_sk"), F.lit(0)))
          .first()[0])

w = Window.orderBy("customer_code")
new_rows = (to_insert
    .withColumn("customer_sk", (F.row_number().over(w) + F.lit(max_sk)).cast("bigint"))
    .withColumn("start_date", F.current_date())
    .withColumn("end_date", F.lit(None).cast("date"))
    .withColumn("is_current", F.lit(True))
    .select("customer_sk", "customer_code", "customer_name", "city",
            "start_date", "end_date", "is_current"))

new_rows.write.mode("append").format("delta").saveAsTable("sdfr.dim_customer")

# 3) Unknown member, added once
if spark.table("sdfr.dim_customer").filter("customer_sk = -1").count() == 0:
    spark.sql("""INSERT INTO sdfr.dim_customer
                 VALUES (-1, 'UNK', 'Unknown', 'Unknown', DATE'1900-01-01', NULL, true)""")

display(spark.table("sdfr.dim_customer").orderBy("customer_code", "start_date"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
