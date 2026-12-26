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

# MAGIC %%sql
# MAGIC DESCRIBE HISTORY sdfr.dim_customer

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable

h = DeltaTable.forName(spark, "sdfr.dim_customer").history()

display(h.select("version", "timestamp", "operation",
                 h.operationMetrics["numTargetRowsUpdated"].alias("rows_updated"),
                 h.operationMetrics["numOutputRows"].alias("rows_written"))
         .orderBy("version"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT customer_sk, customer_code, city, is_current
# MAGIC FROM sdfr.dim_customer VERSION AS OF 2
# MAGIC ORDER BY customer_code

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC DESCRIBE DETAIL sdfr.fact_sales

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC OPTIMIZE sdfr.fact_sales

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC VACUUM sdfr.fact_sales RETAIN 0 HOURS

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
spark.sql("VACUUM sdfr.fact_sales RETAIN 0 HOURS")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")
print("Vacuumed; safety check back on")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT * FROM sdfr.fact_sales VERSION AS OF 2

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
