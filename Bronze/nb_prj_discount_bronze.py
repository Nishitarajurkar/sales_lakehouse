# Databricks notebook source
dbutils.widgets.dropdown(name="environment", defaultValue="dev",
                         choices=["dev","qa","prod"], label="select Environment")
env = dbutils.widgets.get("environment")
print(f"Environment: {env}")



# COMMAND ----------

dbutils.widgets.text(name = "catalog",defaultValue = f"saleslake_{env}",label = "Catalog Name")
catalog_name = dbutils.widgets.get("catalog")
print(catalog_name)




# COMMAND ----------

dbutils.widgets.text(name = "Schema",defaultValue = f"bronze_{env}" ,label = "Schema Name")
schema_name = dbutils.widgets.get("Schema")
print(schema_name)



# COMMAND ----------

from datetime import date 
dbutils.widgets.text(name ="file_run_date",defaultValue = str(date.today()),label = "batch_date")
batch_date =dbutils.widgets.get("file_run_date")
print(batch_date)

# COMMAND ----------

brzntablename = f"saleslake_{env}.bronze_{env}.rawdiscount"
print(brzntablename)
srcfileloc =f"s3://saleslake-11042001-eu-north-1/saleslake/{env}/source_files/discount/"
print(srcfileloc)

# COMMAND ----------

spark.sql(f"""
COPY INTO {brzntablename}
FROM (
    SELECT discount_id,discount_code,discount_name,discount_type,discount_value,min_purchase_amount,max_discount_amount,valid_from,valid_to,applicable_segment,applicable_category,usage_limit_per_customer,total_usage_limit,is_active,created_date,current_timestamp AS ingest_ts
    FROM '{srcfileloc}'
    )
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true')
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from saleslake_prod.bronze_prod.rawdiscount;