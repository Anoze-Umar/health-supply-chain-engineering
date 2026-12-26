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

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM lh_labs.dp700_e004.employees LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count
data = [(1,'F','HIGH'),(2,'F','LOW'),(3,'O','HIGH'),(4,'F','HIGH'),(5,'O','LOW')]
df = spark.createDataFrame(data, ['o_orderkey','o_orderstatus','o_orderpriority'])

# WRONG: filter after the aggregation
df.groupBy('o_orderpriority').agg(count('o_orderkey').alias('n_orders')) \
  .filter(col('o_orderstatus') == 'F').show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count

# WRONG: filter after the aggregation
df.groupBy("department_id") \
  .agg(count("employee_id").alias("n_high_earners")) \
  .filter(col("salary") > 70000) \
  .show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, count

# right: filter after the aggregation
df.filter(col("salary") > 70000) 
.groupBy("department_id") 
.agg(count("employee_id").alias("n_high_earners")) 
.sort(col("n_high_earners").desc()) 
.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
