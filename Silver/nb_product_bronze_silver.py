# Databricks notebook source
dbutils.widgets.dropdown(name="environment", defaultValue="dev",
                         choices=["dev","qa","prd"], label="select Environment")
env = dbutils.widgets.get("environment")
print(f"Environment: {env}")

dbutils.widgets.text(name = "catalog",defaultValue = f"saleslake_{env}",label = "Catalog Name")
catalog_name = dbutils.widgets.get("catalog")
print(catalog_name)

dbutils.widgets.text(name = "Schema",defaultValue = f"silver_{env}" ,label = "Schema Name")
schema_name = dbutils.widgets.get("Schema")
print(schema_name)

from datetime import date 
dbutils.widgets.text(name ="file_run_date",defaultValue = str(date.today()),label = "batch_date")
batch_date =dbutils.widgets.get("file_run_date")
print(batch_date)


# COMMAND ----------

bronzetablename = f"saleslake_{env}.bronze_{env}.rawproduct"
print(bronzetablename)
silvertablename = f"saleslake_{env}.silver_{env}.cleanedproduct"
print(silvertablename)


# COMMAND ----------

spark.sql(f"""
INSERT INTO {silvertablename}
SELECT DISTINCT
    CAST(TRIM(product_id) AS INT)             AS product_id,
    UPPER(TRIM(sku))                          AS sku,
    UPPER(TRIM(product_name))                       AS product_name,
    UPPER(TRIM(category))                     AS category,
    UPPER(TRIM(sub_category))                 AS sub_category,
    UPPER(TRIM(brand))                        AS brand,
    UPPER(TRIM(supplier))                     AS supplier,
    CAST(TRIM(unit_cost) AS DECIMAL(18,2))    AS unit_cost,
    CAST(TRIM(list_price) AS DECIMAL(18,2))   AS list_price,
    TO_DATE(TRIM(launch_date), 'yyyy-MM-dd')  AS launch_date,
    UPPER(TRIM(status))                       AS status,
    CURRENT_TIMESTAMP() AS ingest_ts
FROM {bronzetablename}
WHERE ingest_ts > (
    SELECT COALESCE(MAX(ingest_ts), TO_TIMESTAMP("1990-01-01"))
    FROM {silvertablename}
)
ORDER BY product_id
""")





# COMMAND ----------

spark.sql(f"SELECT COUNT(*) AS row_count FROM {silvertablename}").display()