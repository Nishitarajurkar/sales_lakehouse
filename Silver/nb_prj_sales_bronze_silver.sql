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
-- MAGIC dbutils.widgets.text(name = "Schema",defaultValue = f"silver_{env}" ,label = "Schema Name")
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
-- MAGIC silvertablename = f"saleslake_{env}.silver_{env}.cleanedsales"
-- MAGIC print(silvertablename)
-- MAGIC bronzetablename = f"saleslake_{env}.bronze_{env}.rawsales"
-- MAGIC print(bronzetablename)
-- MAGIC

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql(f"""
-- MAGIC INSERT INTO {silvertablename} 
-- MAGIC SELECT DISTINCT
-- MAGIC     CAST(TRIM(sale_id) AS INTEGER) as sale_id ,
-- MAGIC     CAST(TRIM(product_id) AS INTEGER) as product_id,
-- MAGIC     CAST(TRIM(store_id) AS INTEGER) as store_id,
-- MAGIC     CAST(TRIM(customer_id) AS INTEGER) as customer_id,
-- MAGIC     CAST(TRIM(region_id) AS INTEGER) as region_id,
-- MAGIC     CAST(TRIM(quantity) AS INTEGER) as quantity,
-- MAGIC     CAST(TRIM(unit_price) AS DECIMAL(10,2)) as unit_price,
-- MAGIC     CAST(TRIM(gross_amount) AS DECIMAL(10,2)) as gross_amount,
-- MAGIC     CAST(UPPER(TRIM(discount_code)) AS VARCHAR(50)) as discount_code,
-- MAGIC     CAST(TRIM(discount_amount) AS DECIMAL(10,2)) as discount_amount,
-- MAGIC     CAST(TRIM(net_amount) AS DECIMAL(10,2)) as net_amount,
-- MAGIC     CAST(TRIM(cost_amount) AS DECIMAL(10,2)) as cost_amount,
-- MAGIC     TO_DATE(TRIM(sale_date),'yyyy-MM-dd') as sale_date,
-- MAGIC     CAST(UPPER(TRIM(payment_method)) AS VARCHAR(20)) as payment_method,
-- MAGIC     CAST(UPPER(TRIM(channel)) AS VARCHAR(20)) as channel,
-- MAGIC     CURRENT_TIMESTAMP() as ingest_ts
-- MAGIC FROM {bronzetablename}
-- MAGIC WHERE ingest_ts > (
-- MAGIC                     SELECT coalesce(MAX(ingest_ts),TO_DATE('1990-01-01','yyyy-MM-dd')) 
-- MAGIC                     FROM {silvertablename}
-- MAGIC                     )
-- MAGIC ORDER BY CAST(TRIM(sale_id) AS INTEGER)
-- MAGIC """)

-- COMMAND ----------

select * from saleslake_dev.silver_dev.cleanedsales