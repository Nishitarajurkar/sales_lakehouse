# Databricks notebook source
dbutils.widgets.dropdown(name = "environment", defaultValue= "dev",choices= ["dev","prod","qa"],label = "select Environment")
env = dbutils.widgets.get("environment")
print(env)

# COMMAND ----------

brzntablename = f"saleslake_{env}.bronze_{env}.rawcustomer"
print(brzntablename)
srcfileloc=f"/Volumes/saleslake_{env}/bronze_{env}/vol_saleslake_src_files_{env}/daily_cust/"
print(srcfileloc)

# COMMAND ----------

spark.sql(f"""COPY INTO {brzntablename}
FROM (
    SELECT customer_id,customer_name,email,phone,address,city,state,country,zip_code,segment,
    current_timestamp() AS ingest_ts 
    FROM '{srcfileloc}'
    )
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true')
COPY_OPTIONS ('mergeSchema' = 'false')
"""
)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from saleslake_dev.bronze_dev.rawcustomer