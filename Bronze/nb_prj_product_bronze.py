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

tablename    = f"saleslake_{env}.bronze_{env}.rawproduct"
srcfileloc  = f"s3://saleslake-11042001-eu-north-1/saleslake/{env}/source_files/product/"
print(f"Target table : {tablename}")
print(f"Source files : {srcfileloc }")

# COMMAND ----------

spark.sql(f"""COPY INTO {tablename}
FROM (
    SELECT product_id, sku, product_name, category, sub_category, brand, supplier, unit_cost, list_price, launch_date, status,
           current_timestamp() AS ingest_ts
    FROM "{srcfileloc}"
)
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true')
COPY_OPTIONS  ('mergeSchema' = 'false')
""")





# COMMAND ----------

spark.sql(f"SELECT COUNT(*) AS row_count FROM {tablename}").display()