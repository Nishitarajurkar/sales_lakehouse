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

bronzetablename = f"saleslake_{env}.bronze_{env}.rawregion"
print(bronzetablename)
silvertablename = f"saleslake_{env}.silver_{env}.cleanedregion"
print(silvertablename)


# COMMAND ----------

spark.sql(f"""
INSERT INTO {silvertablename}
SELECT DISTINCT
    CAST(TRIM(region_id) AS INT)              AS region_id,
    UPPER(TRIM(region_code))                  AS region_code,
    UPPER(TRIM(region_name))                  AS region_name,
    UPPER(TRIM(country))                      AS country,
    UPPER(TRIM(sub_region))                   AS sub_region,
    TRIM(regional_manager)                    AS regional_manager,
    TO_DATE(TRIM(created_date), 'yyyy-MM-dd') AS created_date,
    CURRENT_TIMESTAMP() AS ingest_ts
FROM {bronzetablename}
WHERE ingest_ts > (
    SELECT COALESCE(MAX(ingest_ts), TO_TIMESTAMP("1990-01-01"))
    FROM {silvertablename}
)
ORDER BY region_id
""")





# COMMAND ----------

spark.sql(f"SELECT COUNT(*) AS row_count FROM {silvertablename}").display()