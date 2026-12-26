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

# MARKDOWN ********************

# Stage step: lands raw extract into sdfr.stg_* (truncate and reload)

# PARAMETERS CELL ********************

extract_file = "sales_night1.csv"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

sales_night1 = """order_id,order_date,customer_code,customer_name,city,product_code,qty,unit_price
1001,2026-12-20,C001,Ada Obi,Lagos,P01,1,850.00
1002,2026-12-20,C002,Bayo Ade,Abuja,P02,2,120.00
1003,2026-12-21,C003,Chidi Eze,Enugu,P03,1,600.00
1004,2026-12-21,C001,Ada Obi,Lagos,P02,1,120.00
1005,2026-12-22,C002,Bayo Ade,Abuja,P99,3,15.00
"""

products = """product_code,product_name,category
P01,Laptop,Electronics
P02,Office Chair,Furniture
P03,Smartphone,Electronics
"""

notebookutils.fs.put("Files/raw/sales_night1.csv", sales_night1, True)
sales_night2 = """order_id,order_date,customer_code,customer_name,city,product_code,qty,unit_price
1006,2026-12-23,C001,Ada Obi,Abuja,P03,1,600.00
1007,2026-12-23,C004,Dami Ola,Kano,P01,2,850.00
1008,2026-12-24,C003,Chidi Eze,Enugu,P02,4,120.00
"""
notebookutils.fs.put("Files/raw/sales_night2.csv", sales_night2, True)
notebookutils.fs.put("Files/raw/products.csv", products, True)

display(notebookutils.fs.ls("Files/raw"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import current_timestamp

spark.sql("CREATE SCHEMA IF NOT EXISTS sdfr")

raw_sales = (spark.read
             .option("header", True)
             .option("inferSchema", True)
             .csv(f"Files/raw/{extract_file}"))

raw_products = (spark.read
                .option("header", True)
                .option("inferSchema", True)
                .csv("Files/raw/products.csv"))

(raw_sales.withColumn("load_ts", current_timestamp())
          .write.mode("overwrite").format("delta")
          .saveAsTable("sdfr.stg_sales"))

(raw_products.withColumn("load_ts", current_timestamp())
             .write.mode("overwrite").format("delta")
             .saveAsTable("sdfr.stg_products"))

print("Staged rows:", spark.table("sdfr.stg_sales").count(), "sales,",
      spark.table("sdfr.stg_products").count(), "products")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
