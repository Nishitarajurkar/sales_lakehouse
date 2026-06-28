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

goldtablename = f"saleslake_{env}.gold_{env}.dim_date"
print(goldtablename)

# COMMAND ----------

from pyspark.sql import functions as F
df = (spark.sql("SELECT explode(sequence(to_date('2020-01-01'), "
                "to_date('2030-12-31'), interval 1 day)) AS full_date")
      .withColumn("date_sk",       F.date_format("full_date", "yyyyMMdd").cast("int"))
      .withColumn("day",           F.dayofmonth("full_date"))
      .withColumn("month",         F.month("full_date"))
      .withColumn("month_name",    F.date_format("full_date", "MMMM"))
      .withColumn("quarter",       F.quarter("full_date"))
      .withColumn("year",          F.year("full_date"))
      .withColumn("day_of_week",   F.dayofweek("full_date"))
      .withColumn("day_name",      F.date_format("full_date", "EEEE"))
      .withColumn("week_of_year",  F.weekofyear("full_date"))
      .withColumn("is_weekend",    F.col("day_of_week").isin(1,7))
      .withColumn("is_month_end",  F.last_day("full_date") == F.col("full_date"))
      .withColumn("fiscal_year",
           F.when(F.month("full_date") >= 4, F.year("full_date") + 1)
            .otherwise(F.year("full_date")))
      .withColumn("fiscal_quarter",
           F.when(F.month("full_date").between(4,6),  F.lit(1))
            .when(F.month("full_date").between(7,9),  F.lit(2))
            .when(F.month("full_date").between(10,12), F.lit(3))
            .otherwise(F.lit(4)))
      .select("date_sk","full_date","day","month","month_name","quarter","year",
              "day_of_week","day_name","week_of_year","is_weekend","is_month_end",
              "fiscal_year","fiscal_quarter"))

df.write.format("delta").mode("overwrite").saveAsTable(goldtablename)
print(f"dim_date populated: {df.count()} rows")



# COMMAND ----------

spark.table(goldtablename).limit(5).display()