# Databricks notebook source
dbutils.widgets.dropdown(name = "environment", defaultValue= "dev",choices= ["dev","prod","qa"],label = "select Environment")
env = dbutils.widgets.get("environment")
print(env)

# COMMAND ----------

brzntablename = f"saleslake_{env}.bronze_{env}.rawcustomer"
print(brzntablename)
silvertablename = f"saleslake_{env}.silver_{env}.cleanedcustomer"
print(silvertablename)

# COMMAND ----------

spark.sql(f"""INSERT INTO {silvertablename}
SELECT DISTINCT   -- customer_id,customer_name,email,phone,address,city,state,country,zip_code,segment
    CAST(TRIM(customer_id) AS INTEGER) as customer_id ,
    UPPER(TRIM(customer_name)) as customer_name,
    UPPER(TRIM(email)) as email,
    UPPER(TRIM(phone)) as phone,
    UPPER(TRIM(address)) as address,
    UPPER(TRIM(city)) as city,
    UPPER(TRIM(state)) as state,
    UPPER(TRIM(country)) as country,
    UPPER(TRIM(zip_code)) as zip_code,
    UPPER(TRIM(segment)) as segment,
    CURRENT_TIMESTAMP() as ingest_ts
FROM {brzntablename}
 WHERE ingest_ts > (
                    SELECT coalesce(MAX(ingest_ts),TO_DATE('1990-01-01','yyyy-MM-dd')) 
                    FROM {silvertablename}
                    )
 ORDER BY CAST(TRIM(customer_id) AS INTEGER)
""")


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from saleslake_dev.silver_dev.cleanedcustomer