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

goldtablename = f"saleslake_{env}.gold_{env}.dim_region"
silvertablename = f"saleslake_{env}.silver_{env}.cleanedregion"
print(silvertablename)

# COMMAND ----------

from pyspark.sql import functions as F, Window as W
from delta.tables import DeltaTable



src = (spark.table(silvertablename)
            .withColumn("rn", F.row_number().over(
                  W.partitionBy("region_id").orderBy(F.col("ingest_ts").desc())))
            .filter("rn = 1")
            .drop("rn", "ingest_ts"))

# ---------- 2. Upsert via Delta Python API (DeltaTable.merge) ----------
gold = DeltaTable.forName(spark, goldtablename)

(gold.alias("tgt")
     .merge(src.alias("src"),
            "tgt.region_id = src.region_id")
     .whenMatchedUpdate(set={
         "region_code":      "src.region_code",
         "region_name":      "src.region_name",
         "country":          "src.country",
         "sub_region":       "src.sub_region",
         "regional_manager": "src.regional_manager",
         "last_updt_ts":     "current_timestamp()",
     })
     .whenNotMatchedInsert(values={
         "region_id":        "src.region_id",
         "region_code":      "src.region_code",
         "region_name":      "src.region_name",
         "country":          "src.country",
         "sub_region":       "src.sub_region",
         "regional_manager": "src.regional_manager",
         "initial_load_ts":  "current_timestamp()",
         "last_updt_ts":     "current_timestamp()",
     })
     .execute())





# COMMAND ----------

spark.table(goldtablename).display()

