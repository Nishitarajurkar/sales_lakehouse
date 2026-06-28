# Databricks notebook source
dbutils.widgets.dropdown(name="environment", defaultValue="dev",
                         choices=["dev","qa","prd"], label="select Environment")
env = dbutils.widgets.get("environment")
print(f"Environment: {env}")

dbutils.widgets.text(name = "catalog",defaultValue = f"saleslake_{env}",label = "Catalog Name")
catalog_name = dbutils.widgets.get("catalog")
print(catalog_name)

dbutils.widgets.text(name = "Schema",defaultValue = f"gold_{env}" ,label = "Schema Name")
schema_name = dbutils.widgets.get("Schema")
print(schema_name)

from datetime import date 
dbutils.widgets.text(name ="file_run_date",defaultValue = str(date.today()),label = "batch_date")
batch_date =dbutils.widgets.get("file_run_date")
print(batch_date)


# COMMAND ----------

goldtablename = f"saleslake_{env}.gold_{env}.refinedinvoice"
silvertablename = f"saleslake_{env}.silver_{env}.cleanedinvoice"
print(silvertablename)

# COMMAND ----------

spark.sql(f"""
MERGE INTO {goldtablename} tgt
USING (
    WITH latest_inv_silver AS (
        SELECT *
        FROM {silvertablename}
        WHERE ingest_ts > (
            SELECT COALESCE(MAX(start_effective_ts), TO_TIMESTAMP('1990-01-01','yyyy-MM-dd'))
            FROM {goldtablename}
        )
    ),
    latest_rm_dup_silver AS (
        SELECT * FROM (
            SELECT *,
                   ROW_NUMBER() OVER (PARTITION BY invoice_id ORDER BY ingest_ts DESC) AS rn
            FROM latest_inv_silver
        ) WHERE rn = 1
    ),
    silver_gold_rec AS (
        SELECT
            s.*,
            g.customer_sk          AS customer_sk,
            g.is_active            AS is_active,
            g.rec_version          AS rec_version,
            g.start_effective_ts   AS start_effective_ts,
            g.end_effective_ts     AS end_effective_ts,
            CASE WHEN g.customer_sk IS NULL THEN 1 ELSE g.rec_version + 1 END AS new_rec_version,
            CASE
                WHEN g.customer_sk IS NULL THEN 'NEW'
                WHEN NOT (s.subtotal_amount  <=> g.subtotal_amount)
                  OR NOT (s.discount_code    <=> g.discount_code)
                  OR NOT (s.discount_amount  <=> g.discount_amount)
                  OR NOT (s.tax_amount       <=> g.tax_amount)
                  OR NOT (s.total_amount     <=> g.total_amount)
                  OR NOT (s.payment_status   <=> g.payment_status)
                  OR NOT (s.payment_method   <=> g.payment_method)
                  OR NOT (s.payment_date     <=> g.payment_date)
                  OR NOT (s.due_date         <=> g.due_date)
                  OR NOT (s.customer_id      <=> g.customer_id)
                  OR NOT (s.region           <=> g.region)
                  OR NOT (s.store_id         <=> g.store_id)
                  OR NOT (s.channel          <=> g.channel)
                THEN 'CHANGE'
                ELSE 'NO_CHANGE'
            END AS rec_flag
        FROM latest_rm_dup_silver s
        LEFT JOIN (SELECT * FROM {goldtablename} WHERE is_active = 'Y') g
               ON s.invoice_id = g.invoice_id
    ),
    insert_flag AS (
        SELECT
            NULL AS inv_merge_key,
            invoice_id, invoice_number, customer_id, invoice_date, due_date,
            subtotal_amount, discount_code, discount_amount, tax_amount, total_amount,
            payment_status, payment_method, payment_date,
            currency, region, store_id, channel, created_by,
            customer_sk, is_active, rec_version, start_effective_ts, end_effective_ts,
            new_rec_version, rec_flag,
            'INSERT' AS merge_flag
        FROM silver_gold_rec
        WHERE rec_flag IN ('NEW','CHANGE')
    ),
    changed_flag AS (
        SELECT
            invoice_id AS inv_merge_key,
            invoice_id, invoice_number, customer_id, invoice_date, due_date,
            subtotal_amount, discount_code, discount_amount, tax_amount, total_amount,
            payment_status, payment_method, payment_date,
            currency, region, store_id, channel, created_by,
            customer_sk, is_active, rec_version, start_effective_ts, end_effective_ts,
            new_rec_version, rec_flag,
            'UPDATE' AS merge_flag
        FROM silver_gold_rec
        WHERE rec_flag = 'CHANGE'
    )
    SELECT * FROM changed_flag
    UNION ALL
    SELECT * FROM insert_flag
) src
ON tgt.invoice_id = src.inv_merge_key

WHEN MATCHED AND src.merge_flag = 'UPDATE' THEN UPDATE SET
    is_active        = 'N',
    end_effective_ts = current_timestamp()

WHEN NOT MATCHED AND src.merge_flag = 'INSERT' THEN INSERT (
    invoice_id, invoice_number, customer_id, invoice_date, due_date,
    subtotal_amount, discount_code, discount_amount, tax_amount, total_amount,
    payment_status, payment_method, payment_date,
    currency, region, store_id, channel, created_by,
    is_active, rec_version, start_effective_ts, end_effective_ts
)
VALUES (
    invoice_id, invoice_number, customer_id, invoice_date, due_date,
    subtotal_amount, discount_code, discount_amount, tax_amount, total_amount,
    payment_status, payment_method, payment_date,
    currency, region, store_id, channel, created_by,
    'Y', new_rec_version, current_timestamp(), TO_TIMESTAMP('9999-12-31','yyyy-MM-dd')
)
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from saleslake_dev.gold_dev.refinedinvoice