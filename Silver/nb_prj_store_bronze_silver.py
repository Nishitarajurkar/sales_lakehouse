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

silvertablename = f"saleslake_{env}.silver_{env}.cleanedstore"
bronzetablename = f"saleslake_{env}.bronze_{env}.rawstore"
print(f"Source : {bronzetablename}")
print(f"Target : {silvertablename}")

# COMMAND ----------

spark.sql(f"""
INSERT INTO {silvertablename}
SELECT DISTINCT
    CAST(TRIM(store_id) AS INT)               AS store_id,
    UPPER(TRIM(store_code))                   AS store_code,
    TRIM(store_name)                          AS store_name,
    UPPER(TRIM(store_type))                   AS store_type,
    TRIM(address)                             AS address,
    UPPER(TRIM(city))                         AS city,
    UPPER(TRIM(state))                        AS state,
    CAST(TRIM(region_id) AS INT)              AS region_id,
    TRIM(manager_name)                        AS manager_name,
    TO_DATE(TRIM(opening_date), 'yyyy-MM-dd') AS opening_date,
    CAST(TRIM(square_feet) AS INT)            AS square_feet,
    UPPER(TRIM(status))                       AS status,
    CURRENT_TIMESTAMP() AS ingest_ts
FROM {bronzetablename}
WHERE ingest_ts > (
    SELECT COALESCE(MAX(ingest_ts), TO_TIMESTAMP("1990-01-01"))
    FROM {silvertablename}
)
ORDER BY store_id
""")




# COMMAND ----------

# MAGIC %sql
# MAGIC select * from saleslake_dev.silver_dev.cleanedstore