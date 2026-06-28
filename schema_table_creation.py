# Databricks notebook source
# MAGIC %md
# MAGIC create table  for sales for bronze  layer for all three environments
# MAGIC ,

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_dev.bronze_dev.rawsales
# MAGIC (
# MAGIC   sale_id string,
# MAGIC   product_id string,
# MAGIC   store_id	string,
# MAGIC   customer_id	string,
# MAGIC   region_id	string,
# MAGIC   quantity	string,
# MAGIC   unit_price string,
# MAGIC   gross_amount string,
# MAGIC   discount_code	string,
# MAGIC   discount_amount	string,
# MAGIC   net_amount	string,
# MAGIC   cost_amount	string,
# MAGIC   sale_date string,
# MAGIC   payment_method	string,
# MAGIC   channel string,
# MAGIC   ingest_ts timestamp
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_qa.bronze_qa.rawsales
# MAGIC (
# MAGIC   sale_id string,
# MAGIC   product_id string,
# MAGIC   store_id	string,
# MAGIC   customer_id	string,
# MAGIC   region_id	string,
# MAGIC   quantity	string,
# MAGIC   unit_price string,
# MAGIC   gross_amount string,
# MAGIC   discount_code	string,
# MAGIC   discount_amount	string,
# MAGIC   net_amount	string,
# MAGIC   cost_amount	string,
# MAGIC   sale_date string,
# MAGIC   payment_method	string,
# MAGIC   channel string,
# MAGIC   ingest_ts timestamp
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_prod.bronze_prod.rawsales
# MAGIC (
# MAGIC   sale_id string,
# MAGIC   product_id string,
# MAGIC   store_id	string,
# MAGIC   customer_id	string,
# MAGIC   region_id	string,
# MAGIC   quantity	string,
# MAGIC   unit_price string,
# MAGIC   gross_amount string,
# MAGIC   discount_code	string,
# MAGIC   discount_amount	string,
# MAGIC   net_amount	string,
# MAGIC   cost_amount	string,
# MAGIC   sale_date string,
# MAGIC   payment_method	string,
# MAGIC   channel string,
# MAGIC   ingest_ts timestamp
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC create table for sales for silver layer for all three environments

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_dev.silver_dev.cleanedsales
# MAGIC (
# MAGIC   sale_id INTEGER,
# MAGIC   product_id INTEGER,
# MAGIC   store_id	INTEGER,
# MAGIC   customer_id	INTEGER,
# MAGIC   region_id	INTEGER,
# MAGIC   quantity	INTEGER,
# MAGIC   unit_price DECIMAL(10,2),
# MAGIC   gross_amount DECIMAL(10,2),
# MAGIC   discount_code	VARCHAR(50) ,
# MAGIC   discount_amount	DECIMAL(10,2),
# MAGIC   net_amount	DECIMAL(10,2),
# MAGIC   cost_amount	DECIMAL(10,2),
# MAGIC   sale_date DATE,
# MAGIC   payment_method	VARCHAR(20),
# MAGIC   channel VARCHAR(20),
# MAGIC   ingest_ts timestamp
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_qa.silver_qa.cleanedsales
# MAGIC (
# MAGIC   sale_id INTEGER,
# MAGIC   product_id INTEGER,
# MAGIC   store_id	INTEGER,
# MAGIC   customer_id	INTEGER,
# MAGIC   region_id	INTEGER,
# MAGIC   quantity	INTEGER,
# MAGIC   unit_price DECIMAL(10,2),
# MAGIC   gross_amount DECIMAL(10,2),
# MAGIC   discount_code	VARCHAR(50) ,
# MAGIC   discount_amount	DECIMAL(10,2),
# MAGIC   net_amount	DECIMAL(10,2),
# MAGIC   cost_amount	DECIMAL(10,2),
# MAGIC   sale_date DATE,
# MAGIC   payment_method	VARCHAR(20),
# MAGIC   channel VARCHAR(20),
# MAGIC   ingest_ts timestamp
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_prod.silver_prod.cleanedsales
# MAGIC (
# MAGIC   sale_id INTEGER,
# MAGIC   product_id INTEGER,
# MAGIC   store_id	INTEGER,
# MAGIC   customer_id	INTEGER,
# MAGIC   region_id	INTEGER,
# MAGIC   quantity	INTEGER,
# MAGIC   unit_price DECIMAL(10,2),
# MAGIC   gross_amount DECIMAL(10,2),
# MAGIC   discount_code	VARCHAR(50) ,
# MAGIC   discount_amount	DECIMAL(10,2),
# MAGIC   net_amount	DECIMAL(10,2),
# MAGIC   cost_amount	DECIMAL(10,2),
# MAGIC   sale_date DATE,
# MAGIC   payment_method	VARCHAR(20),
# MAGIC   channel VARCHAR(20),
# MAGIC   ingest_ts timestamp
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC create table of sales for gold schema for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_dev.gold_dev.refinedsales
# MAGIC (
# MAGIC    sale_id INTEGER , 
# MAGIC    product_id INTEGER,
# MAGIC   store_id	INTEGER,
# MAGIC   customer_id	INTEGER,
# MAGIC   region_id	INTEGER,
# MAGIC   quantity	INTEGER,
# MAGIC   unit_price DECIMAL(10,2),
# MAGIC   gross_amount DECIMAL(10,2),
# MAGIC   discount_code	VARCHAR(50) ,
# MAGIC   discount_amount	DECIMAL(10,2),
# MAGIC   net_amount	DECIMAL(10,2),
# MAGIC   cost_amount	DECIMAL(10,2),
# MAGIC   sale_date DATE,
# MAGIC   payment_method	VARCHAR(20),
# MAGIC   channel VARCHAR(20),
# MAGIC   initial_load_ts timestamp,
# MAGIC   last_updt_ts timestamp
# MAGIC );
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_qa.gold_qa.refinedsales
# MAGIC (
# MAGIC    sale_id INTEGER , 
# MAGIC    product_id INTEGER,
# MAGIC   store_id	INTEGER,
# MAGIC   customer_id	INTEGER,
# MAGIC   region_id	INTEGER,
# MAGIC   quantity	INTEGER,
# MAGIC   unit_price DECIMAL(10,2),
# MAGIC   gross_amount DECIMAL(10,2),
# MAGIC   discount_code	VARCHAR(50) ,
# MAGIC   discount_amount	DECIMAL(10,2),
# MAGIC   net_amount	DECIMAL(10,2),
# MAGIC   cost_amount	DECIMAL(10,2),
# MAGIC   sale_date DATE,
# MAGIC   payment_method	VARCHAR(20),
# MAGIC   channel VARCHAR(20),
# MAGIC   initial_load_ts timestamp,
# MAGIC   last_updt_ts timestamp
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_prod.gold_prod.refinedsales
# MAGIC (
# MAGIC    sale_id INTEGER , 
# MAGIC   product_id INTEGER,
# MAGIC   store_id	INTEGER,
# MAGIC   customer_id	INTEGER,
# MAGIC   region_id	INTEGER,
# MAGIC   quantity	INTEGER,
# MAGIC   unit_price DECIMAL(10,2),
# MAGIC   gross_amount DECIMAL(10,2),
# MAGIC   discount_code	VARCHAR(50) ,
# MAGIC   discount_amount	DECIMAL(10,2),
# MAGIC   net_amount	DECIMAL(10,2),
# MAGIC   cost_amount	DECIMAL(10,2),
# MAGIC   sale_date DATE,
# MAGIC   payment_method	VARCHAR(20),
# MAGIC   channel VARCHAR(20),
# MAGIC   initial_load_ts timestamp,
# MAGIC   last_updt_ts timestamp
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC create table of store  for bronze schema for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_dev.bronze_dev.rawstore
# MAGIC (
# MAGIC     store_id string,
# MAGIC     store_code string,
# MAGIC     store_name string,
# MAGIC     store_type string ,
# MAGIC     address string,
# MAGIC     city string,
# MAGIC     state string,
# MAGIC     region_id string,
# MAGIC     manager_name string,
# MAGIC     opening_date string,
# MAGIC     square_feet string,
# MAGIC     status string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/bronze_delta_tables/store';

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_qa.bronze_qa.rawstore
# MAGIC (
# MAGIC     store_id string,
# MAGIC     store_code string,
# MAGIC     store_name string,
# MAGIC     store_type string ,
# MAGIC     address string,
# MAGIC     city string,
# MAGIC     state string,
# MAGIC     region_id string,
# MAGIC     manager_name string,
# MAGIC     opening_date string,
# MAGIC     square_feet string,
# MAGIC     status string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/bronze_delta_tables/store';

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_prod.bronze_prod.rawstore
# MAGIC (
# MAGIC     store_id string,
# MAGIC     store_code string,
# MAGIC     store_name string,
# MAGIC     store_type string ,
# MAGIC     address string,
# MAGIC     city string,
# MAGIC     state string,
# MAGIC     region_id string,
# MAGIC     manager_name string,
# MAGIC     opening_date string,
# MAGIC     square_feet string,
# MAGIC     status string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/bronze_delta_tables/store';

# COMMAND ----------

# MAGIC %md
# MAGIC create table for store for silver schema for all three enironment

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_dev.silver_dev.cleanedstore
# MAGIC (
# MAGIC     store_id INT,
# MAGIC     store_code string,
# MAGIC     store_name string,
# MAGIC     store_type string ,
# MAGIC     address string,
# MAGIC     city string,
# MAGIC     state string,
# MAGIC     region_id INT,
# MAGIC     manager_name string,
# MAGIC     opening_date DATE,
# MAGIC     square_feet INT,
# MAGIC     status string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/silver_delta_tables/store';

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_qa.silver_qa.cleanedstore
# MAGIC (
# MAGIC     store_id INT,
# MAGIC     store_code string,
# MAGIC     store_name string,
# MAGIC     store_type string ,
# MAGIC     address string,
# MAGIC     city string,
# MAGIC     state string,
# MAGIC     region_id INT,
# MAGIC     manager_name string,
# MAGIC     opening_date DATE,
# MAGIC     square_feet INT,
# MAGIC     status string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/silver_delta_tables/store';

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_prod.silver_prod.cleanedstore
# MAGIC (
# MAGIC     store_id INT,
# MAGIC     store_code string,
# MAGIC     store_name string,
# MAGIC     store_type string ,
# MAGIC     address string,
# MAGIC     city string,
# MAGIC     state string,
# MAGIC     region_id INT,
# MAGIC     manager_name string,
# MAGIC     opening_date DATE,
# MAGIC     square_feet INT,
# MAGIC     status string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/silver_delta_tables/store';

# COMMAND ----------

# MAGIC %md
# MAGIC create table for store for gold for all three environment

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_dev.gold_dev.dim_store
# MAGIC (   
# MAGIC     store_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     store_id INT,
# MAGIC     store_code string,
# MAGIC     store_name string,
# MAGIC     store_type string ,
# MAGIC     address string,
# MAGIC     city string,
# MAGIC     state string,
# MAGIC     region_id INT,
# MAGIC     manager_name string,
# MAGIC     opening_date DATE,
# MAGIC     square_feet INT,
# MAGIC     status string,
# MAGIC     is_active STRING,
# MAGIC     rec_version INT,
# MAGIC     start_effective_ts TIMESTAMP,
# MAGIC     end_effective_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/gold_delta_tables/store';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_qa.gold_qa.dim_store
# MAGIC (   
# MAGIC     store_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     store_id INT,
# MAGIC     store_code string,
# MAGIC     store_name string,
# MAGIC     store_type string ,
# MAGIC     address string,
# MAGIC     city string,
# MAGIC     state string,
# MAGIC     region_id INT,
# MAGIC     manager_name string,
# MAGIC     opening_date DATE,
# MAGIC     square_feet INT,
# MAGIC     status string,
# MAGIC     is_active STRING,
# MAGIC     rec_version INT,
# MAGIC     start_effective_ts TIMESTAMP,
# MAGIC     end_effective_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/gold_delta_tables/store';

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_prod.gold_prod.dim_store
# MAGIC (   
# MAGIC     store_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     store_id INT,
# MAGIC     store_code string,
# MAGIC     store_name string,
# MAGIC     store_type string ,
# MAGIC     address string,
# MAGIC     city string,
# MAGIC     state string,
# MAGIC     region_id INT,
# MAGIC     manager_name string,
# MAGIC     opening_date DATE,
# MAGIC     square_feet INT,
# MAGIC     status string,
# MAGIC     is_active STRING,
# MAGIC     rec_version INT,
# MAGIC     start_effective_ts TIMESTAMP,
# MAGIC     end_effective_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/gold_delta_tables/store';

# COMMAND ----------

# MAGIC %md
# MAGIC create table for discount for bronze for all three environment

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_dev.bronze_dev.rawdiscount
# MAGIC (
# MAGIC     discount_id string,
# MAGIC     discount_code string,
# MAGIC     discount_name string,
# MAGIC     discount_type string,
# MAGIC     discount_value string,
# MAGIC     min_purchase_amount string,
# MAGIC     max_discount_amount string,
# MAGIC     valid_from string,
# MAGIC     valid_to string,
# MAGIC     applicable_segment string,
# MAGIC     applicable_scategory string,
# MAGIC     usage_limit_per_customer string,
# MAGIC     total_usage_limit string,
# MAGIC     is_active string,
# MAGIC     created_date string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/bronze_delta_tables/discount';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_qa.bronze_qa.rawdiscount
# MAGIC (
# MAGIC     discount_id string,
# MAGIC     discount_code string,
# MAGIC     discount_name string,
# MAGIC     discount_type string,
# MAGIC     discount_value string,
# MAGIC     min_purchase_amount string,
# MAGIC     max_discount_amount string,
# MAGIC     valid_from string,
# MAGIC     valid_to string,
# MAGIC     applicable_segment string,
# MAGIC     applicable_scategory string,
# MAGIC     usage_limit_per_customer string,
# MAGIC     total_usage_limit string,
# MAGIC     is_active string,
# MAGIC     created_date string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/bronze_delta_tables/discount';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_prod.bronze_prod.rawdiscount
# MAGIC (
# MAGIC     discount_id string,
# MAGIC     discount_code string,
# MAGIC     discount_name string,
# MAGIC     discount_type string,
# MAGIC     discount_value string,
# MAGIC     min_purchase_amount string,
# MAGIC     max_discount_amount string,
# MAGIC     valid_from string,
# MAGIC     valid_to string,
# MAGIC     applicable_segment string,
# MAGIC     applicable_scategory string,
# MAGIC     usage_limit_per_customer string,
# MAGIC     total_usage_limit string,
# MAGIC     is_active string,
# MAGIC     created_date string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/bronze_delta_tables/discount';
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC create table for discount for silver schema for all three environment

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_dev.silver_dev.cleaneddiscount
# MAGIC (
# MAGIC     discount_id INT,
# MAGIC     discount_code string,
# MAGIC     discount_name string,
# MAGIC     discount_type string,
# MAGIC     discount_value DECIMAL(10,2),
# MAGIC     min_purchase_amount DECIMAL(18,2),
# MAGIC     max_discount_amount DECIMAL(18,2),
# MAGIC     valid_from DATE,
# MAGIC     valid_to DATE,
# MAGIC     applicable_segment string,
# MAGIC     applicable_scategory string,
# MAGIC     usage_limit_per_customer INT,
# MAGIC     total_usage_limit INT,
# MAGIC     is_active string,
# MAGIC     created_date DATE,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/silver_delta_tables/discount';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_qa.silver_qa.cleaneddiscount
# MAGIC (
# MAGIC     discount_id INT,
# MAGIC     discount_code string,
# MAGIC     discount_name string,
# MAGIC     discount_type string,
# MAGIC     discount_value DECIMAL(10,2),
# MAGIC     min_purchase_amount DECIMAL(18,2),
# MAGIC     max_discount_amount DECIMAL(18,2),
# MAGIC     valid_from DATE,
# MAGIC     valid_to DATE,
# MAGIC     applicable_segment string,
# MAGIC     applicable_scategory string,
# MAGIC     usage_limit_per_customer INT,
# MAGIC     total_usage_limit INT,
# MAGIC     is_active string,
# MAGIC     created_date DATE,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/silver_delta_tables/discount';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_prod.silver_prod.cleaneddiscount
# MAGIC (
# MAGIC     discount_id INT,
# MAGIC     discount_code string,
# MAGIC     discount_name string,
# MAGIC     discount_type string,
# MAGIC     discount_value DECIMAL(10,2),
# MAGIC     min_purchase_amount DECIMAL(18,2),
# MAGIC     max_discount_amount DECIMAL(18,2),
# MAGIC     valid_from DATE,
# MAGIC     valid_to DATE,
# MAGIC     applicable_segment string,
# MAGIC     applicable_scategory string,
# MAGIC     usage_limit_per_customer INT,
# MAGIC     total_usage_limit INT,
# MAGIC     is_active string,
# MAGIC     created_date DATE,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/silver_delta_tables/discount';
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC create table for discount for gold for all three environment

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_dev.gold_dev.dim_discount
# MAGIC (   
# MAGIC     discount_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     discount_id INT,
# MAGIC     discount_code string,
# MAGIC     discount_name string,
# MAGIC     discount_type string,
# MAGIC     discount_value DECIMAL(10,2),
# MAGIC     min_purchase_amount DECIMAL(18,2),
# MAGIC     max_discount_amount DECIMAL(18,2),
# MAGIC     valid_from DATE,
# MAGIC     valid_to DATE,
# MAGIC     applicable_segment string,
# MAGIC     applicable_scategory string,
# MAGIC     usage_limit_per_customer INT,
# MAGIC     total_usage_limit INT,
# MAGIC     status string,
# MAGIC     is_active string,
# MAGIC     rec_version INT,
# MAGIC     start_effective_ts TIMESTAMP,
# MAGIC     end_effective_ts TIMESTAMP
# MAGIC )
# MAGIC
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/gold_delta_tables/discount';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_qa.gold_qa.dim_discount
# MAGIC (   
# MAGIC     discount_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     discount_id INT,
# MAGIC     discount_code string,
# MAGIC     discount_name string,
# MAGIC     discount_type string,
# MAGIC     discount_value DECIMAL(10,2),
# MAGIC     min_purchase_amount DECIMAL(18,2),
# MAGIC     max_discount_amount DECIMAL(18,2),
# MAGIC     valid_from DATE,
# MAGIC     valid_to DATE,
# MAGIC     applicable_segment string,
# MAGIC     applicable_scategory string,
# MAGIC     usage_limit_per_customer INT,
# MAGIC     total_usage_limit INT,
# MAGIC     status string,
# MAGIC     is_active string,
# MAGIC     rec_version INT,
# MAGIC     start_effective_ts TIMESTAMP,
# MAGIC     end_effective_ts TIMESTAMP
# MAGIC )
# MAGIC
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/gold_delta_tables/discount';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_prod.gold_prod.dim_discount
# MAGIC (   
# MAGIC     discount_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     discount_id INT,
# MAGIC     discount_code string,
# MAGIC     discount_name string,
# MAGIC     discount_type string,
# MAGIC     discount_value DECIMAL(10,2),
# MAGIC     min_purchase_amount DECIMAL(18,2),
# MAGIC     max_discount_amount DECIMAL(18,2),
# MAGIC     valid_from DATE,
# MAGIC     valid_to DATE,
# MAGIC     applicable_segment string,
# MAGIC     applicable_scategory string,
# MAGIC     usage_limit_per_customer INT,
# MAGIC     total_usage_limit INT,
# MAGIC     status string,
# MAGIC     is_active string,
# MAGIC     rec_version INT,
# MAGIC     start_effective_ts TIMESTAMP,
# MAGIC     end_effective_ts TIMESTAMP
# MAGIC )
# MAGIC
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/gold_delta_tables/discount';
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC create table for customer for bronze schema for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_dev.bronze_dev.rawcustomer
# MAGIC (
# MAGIC     customer_id string , customer_name string, email string, 
# MAGIC     phone string , address string , 
# MAGIC     city string , state string, 
# MAGIC     country string,zip_code string,
# MAGIC     segment string,
# MAGIC     ingest_ts timestamp
# MAGIC );
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_qa.bronze_qa.rawcustomer
# MAGIC (
# MAGIC     customer_id string , customer_name string, email string, 
# MAGIC     phone string , address string , 
# MAGIC     city string , state string, 
# MAGIC     country string,zip_code string,
# MAGIC     segment string,
# MAGIC     ingest_ts timestamp
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_prod.bronze_prod.rawcustomer
# MAGIC (
# MAGIC     customer_id string , customer_name string, email string, 
# MAGIC     phone string , address string , 
# MAGIC     city string , state string, 
# MAGIC     country string,zip_code string,
# MAGIC     segment string,
# MAGIC     ingest_ts timestamp
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC create table for cust for silver schema for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_dev.silver_dev.cleanedcustomer
# MAGIC (
# MAGIC     customer_id int , customer_name string, email string, 
# MAGIC     phone string , address string , 
# MAGIC     city string , state string, 
# MAGIC     country string,zip_code string,
# MAGIC     segment string,
# MAGIC     ingest_ts timestamp
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_qa.silver_qa.cleanedcustomer
# MAGIC (
# MAGIC     customer_id int , customer_name string, email string, 
# MAGIC     phone string , address string , 
# MAGIC     city string , state string, 
# MAGIC     country string,zip_code string,
# MAGIC     segment string,
# MAGIC     ingest_ts timestamp
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_prod.silver_prod.cleanedcustomer
# MAGIC (
# MAGIC     customer_id int , customer_name string, email string, 
# MAGIC     phone string , address string , 
# MAGIC     city string , state string, 
# MAGIC     country string,zip_code string,
# MAGIC     segment string,
# MAGIC     ingest_ts timestamp
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC create table for cust for gold schema for all three env
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_dev.gold_dev.refinedcustomer
# MAGIC
# MAGIC (
# MAGIC     customer_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     customer_id int , customer_name string, email string, 
# MAGIC     phone string , address string , 
# MAGIC     city string , state string, 
# MAGIC     country string,zip_code string,
# MAGIC     segment string,
# MAGIC     ingest_ts timestamp,
# MAGIC     is_active string,
# MAGIC     rec_version	int, 
# MAGIC     start_effective_ts	timestamp,
# MAGIC     end_effective_ts timestamp
# MAGIC
# MAGIC );
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_qa.gold_qa.refinedcustomer
# MAGIC
# MAGIC (
# MAGIC     customer_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     customer_id int , customer_name string, email string, 
# MAGIC     phone string , address string , 
# MAGIC     city string , state string, 
# MAGIC     country string,zip_code string,
# MAGIC     segment string,
# MAGIC     ingest_ts timestamp,
# MAGIC     is_active string,
# MAGIC     rec_version	int, 
# MAGIC     start_effective_ts	timestamp,
# MAGIC     end_effective_ts timestamp
# MAGIC
# MAGIC );
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_prod.gold_prod.refinedcustomer
# MAGIC
# MAGIC (
# MAGIC     customer_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     customer_id int , customer_name string, email string, 
# MAGIC     phone string , address string , 
# MAGIC     city string , state string, 
# MAGIC     country string,zip_code string,
# MAGIC     segment string,
# MAGIC     ingest_ts timestamp,
# MAGIC     is_active string,
# MAGIC     rec_version	int, 
# MAGIC     start_effective_ts	timestamp,
# MAGIC     end_effective_ts timestamp
# MAGIC
# MAGIC );
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC create tables for invoice for bronze schema for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_dev.bronze_dev.rawinvoice
# MAGIC (
# MAGIC     invoice_id string,
# MAGIC     invoice_number string,
# MAGIC     customer_id string,
# MAGIC     invoice_date string,
# MAGIC     due_date string,
# MAGIC     subtotal_amount string,
# MAGIC     discount_code string,
# MAGIC     discount_amount string,
# MAGIC     tax_amount string,
# MAGIC     total_amount string,
# MAGIC     payment_status string,
# MAGIC     payment_method string,
# MAGIC     payment_date string,
# MAGIC     currency string,
# MAGIC     region string,
# MAGIC     store_id string,
# MAGIC     channel string,
# MAGIC     created_by string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/bronze_delta_tables/invoice1';
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace table saleslake_qa.bronze_qa.rawinvoice
# MAGIC (
# MAGIC     invoice_id string,
# MAGIC     invoice_number string,
# MAGIC     customer_id string,
# MAGIC     invoice_date string,
# MAGIC     due_date string,
# MAGIC     subtotal_amount string,
# MAGIC     discount_code string,
# MAGIC     discount_amount string,
# MAGIC     tax_amount string,
# MAGIC     total_amount string,
# MAGIC     payment_status string,
# MAGIC     payment_method string,
# MAGIC     payment_date string,
# MAGIC     currency string,
# MAGIC     region string,
# MAGIC     store_id string,
# MAGIC     channel string,
# MAGIC     created_by string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/bronze_delta_tables/invoiceprj';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC create or replace table saleslake_prod.bronze_prod.rawinvoice
# MAGIC (
# MAGIC     invoice_id string,
# MAGIC     invoice_number string,
# MAGIC     customer_id string,
# MAGIC     invoice_date string,
# MAGIC     due_date string,
# MAGIC     subtotal_amount string,
# MAGIC     discount_code string,
# MAGIC     discount_amount string,
# MAGIC     tax_amount string,
# MAGIC     total_amount string,
# MAGIC     payment_status string,
# MAGIC     payment_method string,
# MAGIC     payment_date string,
# MAGIC     currency string,
# MAGIC     region string,
# MAGIC     store_id string,
# MAGIC     channel string,
# MAGIC     created_by string,
# MAGIC     ingest_ts timestamp
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/bronze_delta_tables/invoiceprj';

# COMMAND ----------

# MAGIC %md
# MAGIC create table for invoice for silver for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE or replace table saleslake_dev.silver_dev.cleanedinvoice (
# MAGIC     invoice_id STRING NOT NULL, invoice_number STRING,
# MAGIC     customer_id BIGINT, invoice_date DATE, due_date DATE,
# MAGIC     subtotal_amount DECIMAL(18,2), discount_code STRING,
# MAGIC     discount_amount DECIMAL(18,2), tax_amount DECIMAL(18,2),
# MAGIC     total_amount DECIMAL(18,2),
# MAGIC     payment_status STRING, payment_method STRING, payment_date DATE,
# MAGIC     currency STRING, region STRING, store_id STRING, channel STRING,
# MAGIC     created_by STRING,
# MAGIC     ingest_ts TIMESTAMP NOT NULL
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/silver_delta_tables/cleaned_invoice';
# MAGIC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE or replace table saleslake_qa.silver_qa.cleanedinvoice (
# MAGIC     invoice_id STRING NOT NULL, invoice_number STRING,
# MAGIC     customer_id BIGINT, invoice_date DATE, due_date DATE,
# MAGIC     subtotal_amount DECIMAL(18,2), discount_code STRING,
# MAGIC     discount_amount DECIMAL(18,2), tax_amount DECIMAL(18,2),
# MAGIC     total_amount DECIMAL(18,2),
# MAGIC     payment_status STRING, payment_method STRING, payment_date DATE,
# MAGIC     currency STRING, region STRING, store_id STRING, channel STRING,
# MAGIC     created_by STRING,
# MAGIC     ingest_ts TIMESTAMP NOT NULL
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/silver_delta_tables/cleaned_invoice/';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE or replace table saleslake_prod.silver_prod.cleanedinvoice (
# MAGIC     invoice_id STRING NOT NULL, invoice_number STRING,
# MAGIC     customer_id BIGINT, invoice_date DATE, due_date DATE,
# MAGIC     subtotal_amount DECIMAL(18,2), discount_code STRING,
# MAGIC     discount_amount DECIMAL(18,2), tax_amount DECIMAL(18,2),
# MAGIC     total_amount DECIMAL(18,2),
# MAGIC     payment_status STRING, payment_method STRING, payment_date DATE,
# MAGIC     currency STRING, region STRING, store_id STRING, channel STRING,
# MAGIC     created_by STRING,
# MAGIC     ingest_ts TIMESTAMP NOT NULL
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/silver_delta_tables/cleaned_invoice';

# COMMAND ----------

# MAGIC %md
# MAGIC create table for invoice gold for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS saleslake_dev.gold_dev.refinedinvoice (
# MAGIC     invoice_id STRING NOT NULL, invoice_number STRING,
# MAGIC     customer_id BIGINT, invoice_date DATE, due_date DATE,
# MAGIC     subtotal_amount DECIMAL(18,2), discount_code STRING,
# MAGIC     discount_amount DECIMAL(18,2), tax_amount DECIMAL(18,2),
# MAGIC     total_amount DECIMAL(18,2),
# MAGIC     payment_status STRING, payment_method STRING, payment_date DATE,
# MAGIC     currency STRING, region STRING, store_id STRING, channel STRING,
# MAGIC     created_by STRING,
# MAGIC     initial_load_ts TIMESTAMP NOT NULL, last_updt_ts TIMESTAMP NOT NULL
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/gold_delta_tables/dim_invoice';
# MAGIC
# MAGIC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS saleslake_qa.gold_qa.refinedinvoice (
# MAGIC     invoice_id STRING NOT NULL, invoice_number STRING,
# MAGIC     customer_id BIGINT, invoice_date DATE, due_date DATE,
# MAGIC     subtotal_amount DECIMAL(18,2), discount_code STRING,
# MAGIC     discount_amount DECIMAL(18,2), tax_amount DECIMAL(18,2),
# MAGIC     total_amount DECIMAL(18,2),
# MAGIC     payment_status STRING, payment_method STRING, payment_date DATE,
# MAGIC     currency STRING, region STRING, store_id STRING, channel STRING,
# MAGIC     created_by STRING,
# MAGIC     initial_load_ts TIMESTAMP NOT NULL, last_updt_ts TIMESTAMP NOT NULL
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/gold_delta_tables/dim_invoice';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS saleslake_prod.gold_prod.refinedinvoice (
# MAGIC     invoice_id STRING NOT NULL, invoice_number STRING,
# MAGIC     customer_id BIGINT, invoice_date DATE, due_date DATE,
# MAGIC     subtotal_amount DECIMAL(18,2), discount_code STRING,
# MAGIC     discount_amount DECIMAL(18,2), tax_amount DECIMAL(18,2),
# MAGIC     total_amount DECIMAL(18,2),
# MAGIC     payment_status STRING, payment_method STRING, payment_date DATE,
# MAGIC     currency STRING, region STRING, store_id STRING, channel STRING,
# MAGIC     created_by STRING,
# MAGIC     initial_load_ts TIMESTAMP NOT NULL, last_updt_ts TIMESTAMP NOT NULL
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/gold_delta_tables/dim_invoice';

# COMMAND ----------

# MAGIC %md
# MAGIC CREATE table for region for bronze three env

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC
# MAGIC CREATE TABLE saleslake_dev.bronze_dev.rawregion (
# MAGIC     region_id STRING, region_code STRING, region_name STRING,
# MAGIC     country STRING, sub_region STRING, regional_manager STRING,
# MAGIC     created_date STRING,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/bronze_delta_tables/region';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS saleslake_qa.bronze_qa.rawregion;
# MAGIC
# MAGIC CREATE TABLE saleslake_qa.bronze_qa.rawregion (
# MAGIC     region_id STRING, region_code STRING, region_name STRING,
# MAGIC     country STRING, sub_region STRING, regional_manager STRING,
# MAGIC     created_date STRING,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/bronze_delta_tables/region';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE saleslake_prod.bronze_prod.rawregion (
# MAGIC     region_id STRING, region_code STRING, region_name STRING,
# MAGIC     country STRING, sub_region STRING, regional_manager STRING,
# MAGIC     created_date STRING,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/bronze_delta_tables/region';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC create region tables for silver for three env

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_dev.silver_dev.cleanedregion (
# MAGIC     region_id INT, region_code STRING, region_name STRING,
# MAGIC     country STRING, sub_region STRING, regional_manager STRING,
# MAGIC     created_date DATE,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/silver_delta_tables/region';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_qa.silver_qa.cleanedregion (
# MAGIC     region_id INT, region_code STRING, region_name STRING,
# MAGIC     country STRING, sub_region STRING, regional_manager STRING,
# MAGIC     created_date DATE,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/silver_delta_tables/region';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_prod.silver_prod.cleanedregion (
# MAGIC     region_id INT, region_code STRING, region_name STRING,
# MAGIC     country STRING, sub_region STRING, regional_manager STRING,
# MAGIC     created_date DATE,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/silver_delta_tables/region';

# COMMAND ----------

# MAGIC %md
# MAGIC create region table for gold schema for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE or replace table  saleslake_dev.gold_dev.dim_region (
# MAGIC     region_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     region_id INT, region_code STRING, region_name STRING,
# MAGIC     country STRING, sub_region STRING, regional_manager STRING,
# MAGIC     initial_load_ts TIMESTAMP, last_updt_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/gold_delta_tables/dim_region';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE or replace table  saleslake_qa.gold_qa.dim_region (
# MAGIC     region_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     region_id INT, region_code STRING, region_name STRING,
# MAGIC     country STRING, sub_region STRING, regional_manager STRING,
# MAGIC     initial_load_ts TIMESTAMP, last_updt_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/gold_delta_tables/dim_region/';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE or replace table saleslake_prod.gold_prod.dim_region (
# MAGIC     region_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     region_id INT, region_code STRING, region_name STRING,
# MAGIC     country STRING, sub_region STRING, regional_manager STRING,
# MAGIC     initial_load_ts TIMESTAMP, last_updt_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/gold_delta_tables/dim_region/';

# COMMAND ----------

# MAGIC %md
# MAGIC create tables for product for bronze schema for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_dev.bronze_dev.rawproduct (
# MAGIC     product_id STRING, sku STRING, product_name STRING,
# MAGIC     category STRING, sub_category STRING, brand STRING,
# MAGIC     supplier STRING, unit_cost STRING, list_price STRING,
# MAGIC     launch_date STRING, status STRING,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/bronze_delta_tables//product/';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_qa.bronze_qa.rawproduct(
# MAGIC     product_id STRING, sku STRING, product_name STRING,
# MAGIC     category STRING, sub_category STRING, brand STRING,
# MAGIC     supplier STRING, unit_cost STRING, list_price STRING,
# MAGIC     launch_date STRING, status STRING,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/bronze_delta_tables/product/';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_prod.bronze_prod.rawproduct(
# MAGIC     product_id STRING, sku STRING, product_name STRING,
# MAGIC     category STRING, sub_category STRING, brand STRING,
# MAGIC     supplier STRING, unit_cost STRING, list_price STRING,
# MAGIC     launch_date STRING, status STRING,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/bronze_delta_tables/product/';

# COMMAND ----------

# MAGIC %md
# MAGIC create table for product for silver schema for three env

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_dev.silver_dev.cleanedproduct (
# MAGIC     product_id INT, sku STRING, product_name STRING,
# MAGIC     category STRING, sub_category STRING, brand STRING,
# MAGIC     supplier STRING, unit_cost DECIMAL(18,2), list_price DECIMAL(18,2),
# MAGIC     launch_date DATE, status STRING,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/silver_delta_tables/product/';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_qa.silver_qa.cleanedproduct (
# MAGIC     product_id INT, sku STRING, product_name STRING,
# MAGIC     category STRING, sub_category STRING, brand STRING,
# MAGIC     supplier STRING, unit_cost DECIMAL(18,2), list_price DECIMAL(18,2),
# MAGIC     launch_date DATE, status STRING,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/silver_delta_tables/product/';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_prod.silver_prod.cleanedproduct (
# MAGIC     product_id INT, sku STRING, product_name STRING,
# MAGIC     category STRING, sub_category STRING, brand STRING,
# MAGIC     supplier STRING, unit_cost DECIMAL(18,2), list_price DECIMAL(18,2),
# MAGIC     launch_date DATE, status STRING,
# MAGIC     ingest_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/silver_delta_tables/product/';

# COMMAND ----------

# MAGIC %md
# MAGIC create region tables for gold schema for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_dev.gold_dev.dim_product (
# MAGIC     product_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     product_id INT, sku STRING, product_name STRING,
# MAGIC     category STRING, sub_category STRING, brand STRING,
# MAGIC     supplier STRING, unit_cost DECIMAL(18,2), list_price DECIMAL(18,2),
# MAGIC     launch_date DATE, status STRING,
# MAGIC     is_active STRING, rec_version INT,
# MAGIC     start_effective_ts TIMESTAMP, end_effective_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/gold_delta_tables/dim_product/';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_qa.gold_qa.dim_product (
# MAGIC     product_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     product_id INT, sku STRING, product_name STRING,
# MAGIC     category STRING, sub_category STRING, brand STRING,
# MAGIC     supplier STRING, unit_cost DECIMAL(18,2), list_price DECIMAL(18,2),
# MAGIC     launch_date DATE, status STRING,
# MAGIC     is_active STRING, rec_version INT,
# MAGIC     start_effective_ts TIMESTAMP, end_effective_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/gold_delta_tables/dim_product/';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_prod.gold_prod.dim_product (
# MAGIC     product_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     product_id INT, sku STRING, product_name STRING,
# MAGIC     category STRING, sub_category STRING, brand STRING,
# MAGIC     supplier STRING, unit_cost DECIMAL(18,2), list_price DECIMAL(18,2),
# MAGIC     launch_date DATE, status STRING,
# MAGIC     is_active STRING, rec_version INT,
# MAGIC     start_effective_ts TIMESTAMP, end_effective_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/gold_delta_tables//dim_product/';

# COMMAND ----------

# MAGIC %md
# MAGIC craete dimentsion date table fp]oe all three env
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_dev.gold_dev.dim_date (
# MAGIC     date_sk INT, full_date DATE, day INT, month INT, month_name STRING,
# MAGIC     quarter INT, year INT, day_of_week INT, day_name STRING,
# MAGIC     week_of_year INT, is_weekend BOOLEAN, is_month_end BOOLEAN,
# MAGIC     fiscal_year INT, fiscal_quarter INT
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/gold_delta_tables/dim_date/';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE  OR REPLACE TABLE  saleslake_qa.gold_qa.dim_date (
# MAGIC     date_sk INT, full_date DATE, day INT, month INT, month_name STRING,
# MAGIC     quarter INT, year INT, day_of_week INT, day_name STRING,
# MAGIC     week_of_year INT, is_weekend BOOLEAN, is_month_end BOOLEAN,
# MAGIC     fiscal_year INT, fiscal_quarter INT
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/gold_delta_tables/dim_date/';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE  OR REPLACE TABLE saleslake_prod.gold_prod.dim_date (
# MAGIC     date_sk INT, full_date DATE, day INT, month INT, month_name STRING,
# MAGIC     quarter INT, year INT, day_of_week INT, day_name STRING,
# MAGIC     week_of_year INT, is_weekend BOOLEAN, is_month_end BOOLEAN,
# MAGIC     fiscal_year INT, fiscal_quarter INT
# MAGIC )
# MAGIC USING DELTA
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/gold_delta_tables/dim_date/';

# COMMAND ----------

# MAGIC %md
# MAGIC CREATE TABLE FOR FACT_SALES FOR THREE ENV

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_dev.gold_dev.fact_sales (
# MAGIC     sale_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     sale_id BIGINT,
# MAGIC     date_sk INT, customer_sk BIGINT, product_sk BIGINT,
# MAGIC     store_sk BIGINT, region_sk BIGINT, discount_sk BIGINT,
# MAGIC     sale_date DATE,
# MAGIC     quantity INT, unit_price DECIMAL(18,2),
# MAGIC     gross_amount DECIMAL(18,2), discount_amount DECIMAL(18,2),
# MAGIC     net_amount DECIMAL(18,2), cost_amount DECIMAL(18,2),
# MAGIC     profit_amount DECIMAL(18,2), profit_margin_pct DECIMAL(8,4),
# MAGIC     payment_method STRING, channel STRING,
# MAGIC     load_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (sale_date)
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/gold_delta_tables/fact_sales/';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_qa.gold_qa.fact_sales (
# MAGIC     sale_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     sale_id BIGINT,
# MAGIC     date_sk INT, customer_sk BIGINT, product_sk BIGINT,
# MAGIC     store_sk BIGINT, region_sk BIGINT, discount_sk BIGINT,
# MAGIC     sale_date DATE,
# MAGIC     quantity INT, unit_price DECIMAL(18,2),
# MAGIC     gross_amount DECIMAL(18,2), discount_amount DECIMAL(18,2),
# MAGIC     net_amount DECIMAL(18,2), cost_amount DECIMAL(18,2),
# MAGIC     profit_amount DECIMAL(18,2), profit_margin_pct DECIMAL(8,4),
# MAGIC     payment_method STRING, channel STRING,
# MAGIC     load_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (sale_date)
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/gold_delta_tables/fact_sales'
# MAGIC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_prod.gold_prod.fact_sales (
# MAGIC     sale_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     sale_id BIGINT,
# MAGIC     date_sk INT, customer_sk BIGINT, product_sk BIGINT,
# MAGIC     store_sk BIGINT, region_sk BIGINT, discount_sk BIGINT,
# MAGIC     sale_date DATE,
# MAGIC     quantity INT, unit_price DECIMAL(18,2),
# MAGIC     gross_amount DECIMAL(18,2), discount_amount DECIMAL(18,2),
# MAGIC     net_amount DECIMAL(18,2), cost_amount DECIMAL(18,2),
# MAGIC     profit_amount DECIMAL(18,2), profit_margin_pct DECIMAL(8,4),
# MAGIC     payment_method STRING, channel STRING,
# MAGIC     load_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (sale_date)
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/gold_delta_tables/fact_sales/';

# COMMAND ----------

# MAGIC %md
# MAGIC create table for fact_invoice for all three env

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE saleslake_dev.gold_dev.fact_invoice (
# MAGIC     invoice_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     invoice_id STRING, invoice_number STRING,
# MAGIC     customer_sk BIGINT, store_sk BIGINT,
# MAGIC     region_sk BIGINT, discount_sk BIGINT,
# MAGIC     invoice_date_sk INT, due_date_sk INT, payment_date_sk INT,
# MAGIC     invoice_date DATE, due_date DATE, payment_date DATE,
# MAGIC     subtotal_amount DECIMAL(18,2), discount_amount DECIMAL(18,2),
# MAGIC     tax_amount DECIMAL(18,2), total_amount DECIMAL(18,2),
# MAGIC     payment_status STRING, payment_method STRING, channel STRING,
# MAGIC     days_to_pay INT, is_overdue BOOLEAN,
# MAGIC     load_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (invoice_date)
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/dev/gold_delta_tables/fact_invoice/';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_qa.gold_qa.fact_invoice (
# MAGIC     invoice_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     invoice_id STRING, invoice_number STRING,
# MAGIC     customer_sk BIGINT, store_sk BIGINT,
# MAGIC     region_sk BIGINT, discount_sk BIGINT,
# MAGIC     invoice_date_sk INT, due_date_sk INT, payment_date_sk INT,
# MAGIC     invoice_date DATE, due_date DATE, payment_date DATE,
# MAGIC     subtotal_amount DECIMAL(18,2), discount_amount DECIMAL(18,2),
# MAGIC     tax_amount DECIMAL(18,2), total_amount DECIMAL(18,2),
# MAGIC     payment_status STRING, payment_method STRING, channel STRING,
# MAGIC     days_to_pay INT, is_overdue BOOLEAN,
# MAGIC     load_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (invoice_date)
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/qa/gold_delta_tables/fact_invoice/';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE  saleslake_prod.gold_prod.fact_invoice (
# MAGIC     invoice_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     invoice_id STRING, invoice_number STRING,
# MAGIC     customer_sk BIGINT, store_sk BIGINT,
# MAGIC     region_sk BIGINT, discount_sk BIGINT,
# MAGIC     invoice_date_sk INT, due_date_sk INT, payment_date_sk INT,
# MAGIC     invoice_date DATE, due_date DATE, payment_date DATE,
# MAGIC     subtotal_amount DECIMAL(18,2), discount_amount DECIMAL(18,2),
# MAGIC     tax_amount DECIMAL(18,2), total_amount DECIMAL(18,2),
# MAGIC     payment_status STRING, payment_method STRING, channel STRING,
# MAGIC     days_to_pay INT, is_overdue BOOLEAN,
# MAGIC     load_ts TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (invoice_date)
# MAGIC LOCATION 's3://saleslake-11042001-eu-north-1/saleslake/prod/gold_delta_tables/fact_invoice/';