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

bronzetablename = f"saleslake_{env}.bronze_{env}.rawinvoice"
print(bronzetablename)
silvertablename = f"saleslake_{env}.silver_{env}.cleanedinvoice"
print(silvertablename)


# COMMAND ----------

spark.sql(f"""
INSERT INTO {silvertablename}
SELECT DISTINCT
    TRIM(invoice_id)                                              AS invoice_id,
    TRIM(invoice_number)                                          AS invoice_number,
    CAST(TRIM(customer_id) AS BIGINT)                             AS customer_id,
    TO_DATE(TRIM(invoice_date),  'yyyy-MM-dd')                    AS invoice_date,
    TO_DATE(TRIM(due_date),      'yyyy-MM-dd')                    AS due_date,
    CAST(TRIM(subtotal_amount) AS DECIMAL(18,2))                  AS subtotal_amount,
    UPPER(NULLIF(TRIM(discount_code), ''))                        AS discount_code,
    CAST(TRIM(discount_amount) AS DECIMAL(18,2))                  AS discount_amount,
    CAST(TRIM(tax_amount)      AS DECIMAL(18,2))                  AS tax_amount,
    CAST(TRIM(total_amount)    AS DECIMAL(18,2))                  AS total_amount,
    UPPER(TRIM(payment_status))                                   AS payment_status,
    UPPER(NULLIF(TRIM(payment_method), ''))                       AS payment_method,
    CASE
        WHEN NULLIF(TRIM(payment_date), '') IS NULL THEN NULL
        ELSE TO_DATE(TRIM(payment_date), 'yyyy-MM-dd')
    END                                                           AS payment_date,
    UPPER(TRIM(currency))                                         AS currency,
    UPPER(TRIM(region))                                           AS region,
    UPPER(TRIM(store_id))                                         AS store_id,
    UPPER(TRIM(channel))                                          AS channel,
    LOWER(TRIM(created_by))                                       AS created_by,
    CURRENT_TIMESTAMP()                                           AS ingest_ts
FROM {bronzetablename}
WHERE ingest_ts > (
    SELECT COALESCE(MAX(ingest_ts), TO_TIMESTAMP('1990-01-01','yyyy-MM-dd'))
    FROM {silvertablename}
)
ORDER BY TRIM(invoice_id)
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from saleslake_dev.bronze_dev.rawinvoice