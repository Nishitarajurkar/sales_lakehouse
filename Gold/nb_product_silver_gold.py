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

goldtablename = f"saleslake_{env}.gold_{env}.dim_product"
silvertablename = f"saleslake_{env}.silver_{env}.cleanedproduct"
print(silvertablename)

# COMMAND ----------

from pyspark.sql import functions as F, Window as W
from delta.tables import DeltaTable



BIZ_COLS = ["sku", "product_name", "category", "sub_category", "brand", "supplier", "unit_cost", "list_price", "launch_date", "status"]

# Helper: SHA-256 hash of all business columns (concatenated)
def biz_hash(df, cols):
    return df.withColumn("biz_hash", F.sha2(
        F.concat_ws("||",
            *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]),
        256))

# ---------- 1. Latest snapshot per natural key from silver ----------
src = (spark.table(silvertablename)
            .withColumn("rn", F.row_number().over(
                W.partitionBy("product_id").orderBy(F.col("ingest_ts").desc())))
            .filter("rn = 1").drop("rn", "ingest_ts"))
src = biz_hash(src, BIZ_COLS)

# ---------- 2. Active rows from current dim ----------
dim_delta = DeltaTable.forName(spark, goldtablename)
dim_active = biz_hash(
    dim_delta.toDF().filter("is_active = 'Y'"),
    BIZ_COLS,
).select("product_id", F.col("biz_hash").alias("dim_hash"))

# ---------- 3. Flag NEW / CHANGE / NO_CHANGE ----------
joined = (src.join(dim_active, on="product_id", how="left")
              .withColumn("rec_flag",
                  F.when(F.col("dim_hash").isNull(),         F.lit("NEW"))
                   .when(F.col("biz_hash") != F.col("dim_hash"), F.lit("CHANGE"))
                   .otherwise(F.lit("NO_CHANGE"))))

# ---------- 4a. Close out CHANGED active rows ----------
changed = [r["product_id"] for r in joined.filter("rec_flag = 'CHANGE'")
                                          .select("product_id").collect()]
if changed:
    dim_delta.update(
        condition = (F.col("product_id").isin(changed)) & (F.col("is_active") == "Y"),
        set = {
            "is_active":        F.lit("N"),
            "end_effective_ts": F.current_timestamp(),
        }
    )
    print(f"Closed out {len(changed)} CHANGED rows")

# ---------- 4b. Append NEW + CHANGED as new active rows ----------
to_insert = (joined.filter(F.col("rec_flag").isin("NEW","CHANGE"))
                   .select("product_id", *BIZ_COLS)
                   .withColumn("is_active",          F.lit("Y"))
                   .withColumn("rec_version",        F.lit(1))
                   .withColumn("start_effective_ts", F.current_timestamp())
                   .withColumn("end_effective_ts",   F.to_timestamp(F.lit("9999-12-31"))))

n_insert = to_insert.count()
if n_insert > 0:
    to_insert.write.format("delta").mode("append").saveAsTable(goldtablename)
    print(f"Inserted {n_insert} new active rows")




# COMMAND ----------


spark.sql(f"""SELECT COUNT(*) AS total,
                     SUM(CASE WHEN is_active='Y' THEN 1 ELSE 0 END) AS active
              FROM {goldtablename}""").display()