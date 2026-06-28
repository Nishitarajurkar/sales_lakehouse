-- Databricks notebook source
-- MAGIC %python
-- MAGIC dbutils.widgets.dropdown(name ="environment",defaultValue = "dev",choices = ["dev","qa","prod"],label ="Select Environment")
-- MAGIC env = dbutils.widgets.get("environment")
-- MAGIC print(env)
-- MAGIC
-- MAGIC dbutils.widgets.text(name = "catalog",defaultValue = f"saleslake_{env}",label = "Catalog Name")
-- MAGIC catalog_name = dbutils.widgets.get("catalog")
-- MAGIC print(catalog_name)
-- MAGIC
-- MAGIC dbutils.widgets.text(name = "Schema",defaultValue = f"bronze_{env}" ,label = "Schema Name")
-- MAGIC schema_name = dbutils.widgets.get("Schema")
-- MAGIC print(schema_name)
-- MAGIC
-- MAGIC from datetime import date 
-- MAGIC dbutils.widgets.text(name ="file_run_date",defaultValue = str(date.today()),label = "batch_date")
-- MAGIC batch_date =dbutils.widgets.get("file_run_date")
-- MAGIC print(batch_date)
-- MAGIC
-- MAGIC
-- MAGIC
-- MAGIC
-- MAGIC

-- COMMAND ----------

-- MAGIC %python
-- MAGIC tablename = f"saleslake_{env}.bronze_{env}.rawsales"
-- MAGIC print(tablename)
-- MAGIC srcfileloc =f"s3://saleslake-11042001-eu-north-1/saleslake/{env}/source_files/sales/"
-- MAGIC print(srcfileloc)
-- MAGIC
-- MAGIC

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql(f"""
-- MAGIC  COPY INTO {tablename}
-- MAGIC     FROM 
-- MAGIC     (
-- MAGIC     SELECT 
-- MAGIC       sale_id,
-- MAGIC       product_id,
-- MAGIC       store_id,
-- MAGIC       customer_id,
-- MAGIC       region_id,
-- MAGIC       quantity,
-- MAGIC       unit_price,
-- MAGIC       gross_amount,
-- MAGIC       discount_code,
-- MAGIC       discount_amount,
-- MAGIC       net_amount,
-- MAGIC       cost_amount,
-- MAGIC       sale_date,
-- MAGIC       payment_method,
-- MAGIC       channel,
-- MAGIC       current_timestamp() as ingest_ts
-- MAGIC     FROM "{srcfileloc}"
-- MAGIC     )
-- MAGIC     FILEFORMAT = CSV
-- MAGIC     FORMAT_OPTIONS ('header' = 'true')
-- MAGIC     COPY_OPTIONS ('mergeSchema' = 'false')
-- MAGIC """)

-- COMMAND ----------

select *  from saleslake_dev.bronze_dev.rawsales


-- COMMAND ----------

select count(*) from saleslake_dev.bronze_dev.rawsales