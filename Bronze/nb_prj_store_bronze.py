# Databricks notebook source
dbutils.widgets.dropdown(name="environment", defaultValue="dev",
                         choices=["dev","qa","prd"], label="select Environment")
env = dbutils.widgets.get("environment")
print(f"Environment: {env}")

dbutils.widgets.text(name = "catalog",defaultValue = f"saleslake_{env}",label = "Catalog Name")
catalog_name = dbutils.widgets.get("catalog")
print(catalog_name)

dbutils.widgets.text(name = "Schema",defaultValue = f"bronze_{env}" ,label = "Schema Name")
schema_name = dbutils.widgets.get("Schema")
print(schema_name)

from datetime import date 
dbutils.widgets.text(name ="file_run_date",defaultValue = str(date.today()),label = "batch_date")
batch_date =dbutils.widgets.get("file_run_date")
print(batch_date)


# COMMAND ----------

tablename = f"saleslake_{env}.bronze_{env}.rawstore"
print(tablename)
srcfileloc =f"s3://saleslake-11042001-eu-north-1/saleslake/{env}/source_files/store/"
print(srcfileloc)

# COMMAND ----------

spark.sql(f"""
COPY INTO {tablename}
FROM (
    SELECT store_id, store_code, store_name, store_type, address, city, state, region_id, manager_name, opening_date, square_feet, status,
           current_timestamp() AS ingest_ts
    FROM "{srcfileloc}"
)
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true')
COPY_OPTIONS  ('mergeSchema' = 'false')
""")





# COMMAND ----------

# MAGIC %sql
# MAGIC select * from saleslake_dev.bronze_dev.rawstore