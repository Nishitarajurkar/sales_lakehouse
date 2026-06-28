# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG saleslake_dev;
# MAGIC USE SCHEMA gold_dev;
# MAGIC
# MAGIC -- =====================================================================
# MAGIC --  1.  EXECUTIVE SUMMARY  —  current period KPIs
# MAGIC -- =====================================================================
# MAGIC CREATE OR REPLACE VIEW vw_exec_kpi_summary AS
# MAGIC SELECT
# MAGIC     COUNT(DISTINCT f.sale_id)                          AS total_orders,
# MAGIC     SUM(f.quantity)                                    AS total_units_sold,
# MAGIC     ROUND(SUM(f.gross_amount),     2)                  AS gross_revenue,
# MAGIC     ROUND(SUM(f.discount_amount),  2)                  AS total_discount,
# MAGIC     ROUND(SUM(f.net_amount),       2)                  AS net_revenue,
# MAGIC     ROUND(SUM(f.cost_amount),      2)                  AS total_cogs,
# MAGIC     ROUND(SUM(f.profit_amount),    2)                  AS total_profit,
# MAGIC     ROUND(SUM(f.profit_amount) / NULLIF(SUM(f.net_amount),0) * 100, 2)
# MAGIC                                                        AS overall_margin_pct,
# MAGIC     ROUND(SUM(f.net_amount) / NULLIF(COUNT(DISTINCT f.sale_id),0), 2)
# MAGIC                                                        AS avg_order_value,
# MAGIC     COUNT(DISTINCT f.customer_sk)                      AS unique_customers
# MAGIC FROM fact_sales f;
# MAGIC
# MAGIC
# MAGIC
# MAGIC =====================================================================
# MAGIC --  2.  SALES TRENDS  —  daily / monthly / yearly
# MAGIC -- =====================================================================
# MAGIC CREATE OR REPLACE VIEW vw_sales_daily AS
# MAGIC SELECT
# MAGIC     d.full_date,
# MAGIC     d.day_name,
# MAGIC     SUM(f.quantity)        AS units,
# MAGIC     SUM(f.net_amount)      AS net_revenue,
# MAGIC     SUM(f.profit_amount)   AS profit,
# MAGIC     COUNT(DISTINCT f.sale_id) AS orders,
# MAGIC     COUNT(DISTINCT f.customer_sk) AS unique_customers
# MAGIC FROM fact_sales f
# MAGIC JOIN dim_date d ON f.date_sk = d.date_sk
# MAGIC GROUP BY d.full_date, d.day_name;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW vw_sales_monthly AS
# MAGIC SELECT
# MAGIC     d.year, d.month, d.month_name,
# MAGIC     CONCAT(d.year, '-', LPAD(d.month, 2, '0')) AS year_month,
# MAGIC     SUM(f.quantity)        AS units,
# MAGIC     ROUND(SUM(f.net_amount), 2)   AS net_revenue,
# MAGIC     ROUND(SUM(f.discount_amount), 2) AS discount_given,
# MAGIC     ROUND(SUM(f.profit_amount), 2)   AS profit,
# MAGIC     ROUND(SUM(f.profit_amount) / NULLIF(SUM(f.net_amount),0) * 100, 2) AS margin_pct,
# MAGIC     COUNT(DISTINCT f.sale_id) AS orders,
# MAGIC     COUNT(DISTINCT f.customer_sk) AS unique_customers
# MAGIC FROM fact_sales f
# MAGIC JOIN dim_date d ON f.date_sk = d.date_sk
# MAGIC GROUP BY d.year, d.month, d.month_name;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW vw_sales_yoy AS
# MAGIC SELECT
# MAGIC     cur.year, cur.month, cur.month_name,
# MAGIC     cur.net_revenue                  AS net_revenue_current,
# MAGIC     prev.net_revenue                 AS net_revenue_prior_year,
# MAGIC     ROUND((cur.net_revenue - prev.net_revenue) / NULLIF(prev.net_revenue, 0) * 100, 2)
# MAGIC                                      AS yoy_growth_pct
# MAGIC FROM vw_sales_monthly cur
# MAGIC LEFT JOIN vw_sales_monthly prev
# MAGIC        ON cur.month = prev.month AND cur.year = prev.year + 1;
# MAGIC
# MAGIC =====================================================================
# MAGIC --  3.  PRODUCT PERFORMANCE
# MAGIC -- =====================================================================
# MAGIC CREATE OR REPLACE VIEW vw_product_performance AS
# MAGIC SELECT
# MAGIC     p.product_id, p.sku, p.product_name, p.category, p.sub_category,
# MAGIC     p.brand,
# MAGIC     SUM(f.quantity)                AS units_sold,
# MAGIC     ROUND(SUM(f.net_amount), 2)    AS net_revenue,
# MAGIC     ROUND(SUM(f.profit_amount), 2) AS profit,
# MAGIC     ROUND(SUM(f.profit_amount) / NULLIF(SUM(f.net_amount), 0) * 100, 2) AS margin_pct,
# MAGIC     COUNT(DISTINCT f.sale_id)      AS orders,
# MAGIC     COUNT(DISTINCT f.customer_sk)  AS unique_customers,
# MAGIC     ROUND(SUM(f.net_amount) / NULLIF(COUNT(DISTINCT f.sale_id), 0), 2) AS avg_order_value
# MAGIC FROM fact_sales f
# MAGIC JOIN dim_product p
# MAGIC   ON f.product_sk = p.product_sk
# MAGIC WHERE p.is_active = 'Y'
# MAGIC GROUP BY p.product_id, p.sku, p.product_name, p.category, p.sub_category, p.brand;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW vw_top10_products AS
# MAGIC SELECT *
# MAGIC FROM (
# MAGIC     SELECT *,
# MAGIC            ROW_NUMBER() OVER (ORDER BY net_revenue DESC) AS rnk
# MAGIC     FROM vw_product_performance
# MAGIC ) WHERE rnk <= 10;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW vw_category_performance AS
# MAGIC SELECT
# MAGIC     p.category,
# MAGIC     SUM(f.quantity)                AS units_sold,
# MAGIC     ROUND(SUM(f.net_amount), 2)    AS net_revenue,
# MAGIC     ROUND(SUM(f.profit_amount), 2) AS profit,
# MAGIC     ROUND(SUM(f.profit_amount) / NULLIF(SUM(f.net_amount), 0) * 100, 2) AS margin_pct,
# MAGIC     COUNT(DISTINCT p.product_id)   AS distinct_products
# MAGIC FROM fact_sales f
# MAGIC JOIN dim_product p
# MAGIC   ON f.product_sk = p.product_sk
# MAGIC WHERE p.is_active = 'Y'
# MAGIC GROUP BY p.category;
# MAGIC
# MAGIC
# MAGIC =====================================================================
# MAGIC --  4.  STORE PERFORMANCE
# MAGIC -- =====================================================================
# MAGIC CREATE OR REPLACE VIEW vw_store_performance AS
# MAGIC SELECT
# MAGIC     s.store_id, s.store_code, s.store_name, s.store_type,
# MAGIC     s.city, s.state, s.region_id,
# MAGIC     SUM(f.quantity)                AS units_sold,
# MAGIC     ROUND(SUM(f.net_amount), 2)    AS net_revenue,
# MAGIC     ROUND(SUM(f.profit_amount), 2) AS profit,
# MAGIC     COUNT(DISTINCT f.sale_id)      AS orders,
# MAGIC     COUNT(DISTINCT f.customer_sk)  AS unique_customers,
# MAGIC     ROUND(SUM(f.net_amount) / NULLIF(s.square_feet, 0), 2) AS revenue_per_sqft
# MAGIC FROM fact_sales f
# MAGIC JOIN dim_store s
# MAGIC   ON f.store_sk = s.store_sk
# MAGIC WHERE s.is_active = 'Y'
# MAGIC GROUP BY s.store_id, s.store_code, s.store_name, s.store_type,
# MAGIC          s.city, s.state, s.region_id, s.square_feet;
# MAGIC
# MAGIC  =====================================================================
# MAGIC --  5.  REGIONAL PERFORMANCE
# MAGIC -- =====================================================================
# MAGIC CREATE OR REPLACE VIEW vw_regional_performance AS
# MAGIC SELECT
# MAGIC     r.region_id, r.region_code, r.region_name, r.country,
# MAGIC     SUM(f.quantity)                AS units_sold,
# MAGIC     ROUND(SUM(f.net_amount), 2)    AS net_revenue,
# MAGIC     ROUND(SUM(f.profit_amount), 2) AS profit,
# MAGIC     ROUND(SUM(f.profit_amount) / NULLIF(SUM(f.net_amount), 0) * 100, 2) AS margin_pct,
# MAGIC     COUNT(DISTINCT f.sale_id)      AS orders,
# MAGIC     COUNT(DISTINCT f.customer_sk)  AS unique_customers,
# MAGIC     COUNT(DISTINCT f.store_sk)     AS active_stores
# MAGIC FROM fact_sales f
# MAGIC JOIN dim_region r ON f.region_sk = r.region_sk
# MAGIC GROUP BY r.region_id, r.region_code, r.region_name, r.country;
# MAGIC
# MAGIC  =====================================================================
# MAGIC --  6.  CUSTOMER 360 / SEGMENT ANALYTICS
# MAGIC -- =====================================================================
# MAGIC CREATE OR REPLACE VIEW vw_customer_360 AS
# MAGIC SELECT
# MAGIC     c.customer_id, c.customer_name, c.email, c.segment,
# MAGIC     c.city, c.state, c.country,
# MAGIC     COUNT(DISTINCT f.sale_id)      AS lifetime_orders,
# MAGIC     SUM(f.quantity)                AS lifetime_units,
# MAGIC     ROUND(SUM(f.net_amount), 2)    AS lifetime_value,
# MAGIC     ROUND(SUM(f.profit_amount), 2) AS lifetime_profit,
# MAGIC     ROUND(AVG(f.net_amount), 2)    AS avg_order_value,
# MAGIC     MIN(f.sale_date)               AS first_purchase_date,
# MAGIC     MAX(f.sale_date)               AS last_purchase_date,
# MAGIC     DATEDIFF(CURRENT_DATE(), MAX(f.sale_date)) AS days_since_last_purchase
# MAGIC FROM fact_sales f
# MAGIC JOIN refinedCustomer c
# MAGIC   ON f.customer_sk = c.customer_sk
# MAGIC WHERE c.is_active = 'Y'
# MAGIC GROUP BY c.customer_id, c.customer_name, c.email, c.segment,
# MAGIC          c.city, c.state, c.country;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW vw_customer_segment_perf AS
# MAGIC SELECT
# MAGIC     c.segment,
# MAGIC     COUNT(DISTINCT c.customer_id)  AS customers,
# MAGIC     COUNT(DISTINCT f.sale_id)      AS orders,
# MAGIC     ROUND(SUM(f.net_amount), 2)    AS net_revenue,
# MAGIC     ROUND(SUM(f.profit_amount), 2) AS profit,
# MAGIC     ROUND(SUM(f.net_amount) / NULLIF(COUNT(DISTINCT c.customer_id), 0), 2) AS revenue_per_customer
# MAGIC FROM fact_sales f
# MAGIC JOIN refinedCustomer c
# MAGIC   ON f.customer_sk = c.customer_sk
# MAGIC WHERE c.is_active = 'Y'
# MAGIC GROUP BY c.segment;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW vw_customer_rfm AS
# MAGIC WITH base AS (
# MAGIC     SELECT
# MAGIC         customer_id,
# MAGIC         customer_name,
# MAGIC         segment,
# MAGIC         days_since_last_purchase AS recency_days,
# MAGIC         lifetime_orders          AS frequency,
# MAGIC         lifetime_value           AS monetary
# MAGIC     FROM vw_customer_360
# MAGIC )
# MAGIC SELECT
# MAGIC     b.*,
# MAGIC     NTILE(5) OVER (ORDER BY recency_days ASC) AS r_score,
# MAGIC     NTILE(5) OVER (ORDER BY frequency DESC)   AS f_score,
# MAGIC     NTILE(5) OVER (ORDER BY monetary DESC)    AS m_score
# MAGIC FROM base b;
# MAGIC
# MAGIC
# MAGIC  =====================================================================
# MAGIC --  7.  DISCOUNT EFFECTIVENESS
# MAGIC -- =====================================================================
# MAGIC CREATE OR REPLACE VIEW vw_discount_effectiveness AS
# MAGIC SELECT
# MAGIC     d.discount_code, d.discount_name, d.discount_type, d.discount_value,
# MAGIC     d.applicable_segment, d.applicable_scategory,
# MAGIC     COUNT(DISTINCT f.sale_id)       AS orders_with_discount,
# MAGIC     SUM(f.quantity)                 AS units_sold,
# MAGIC     ROUND(SUM(f.gross_amount), 2)   AS gross_revenue,
# MAGIC     ROUND(SUM(f.discount_amount), 2) AS total_discount_given,
# MAGIC     ROUND(SUM(f.net_amount), 2)     AS net_revenue,
# MAGIC     ROUND(SUM(f.profit_amount), 2)  AS profit,
# MAGIC     ROUND(SUM(f.profit_amount) / NULLIF(SUM(f.net_amount), 0) * 100, 2) AS margin_pct,
# MAGIC     ROUND(SUM(f.discount_amount) / NULLIF(SUM(f.gross_amount), 0) * 100, 2)
# MAGIC                                     AS discount_pct_of_gross
# MAGIC FROM fact_sales f
# MAGIC JOIN dim_discount d
# MAGIC   ON f.discount_sk = d.discount_sk
# MAGIC WHERE d.is_active = 'Y'
# MAGIC GROUP BY d.discount_code, d.discount_name, d.discount_type, d.discount_value,
# MAGIC          d.applicable_segment, d.applicable_scategory;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW vw_discount_vs_nondiscount AS
# MAGIC SELECT
# MAGIC     CASE WHEN discount_sk IS NULL THEN 'NO_DISCOUNT' ELSE 'WITH_DISCOUNT' END AS group_type,
# MAGIC     COUNT(DISTINCT sale_id)        AS orders,
# MAGIC     SUM(quantity)                  AS units,
# MAGIC     ROUND(SUM(net_amount),     2)  AS net_revenue,
# MAGIC     ROUND(SUM(profit_amount),  2)  AS profit,
# MAGIC     ROUND(AVG(net_amount),     2)  AS avg_order_value,
# MAGIC     ROUND(SUM(profit_amount) / NULLIF(SUM(net_amount), 0) * 100, 2) AS margin_pct
# MAGIC FROM fact_sales
# MAGIC GROUP BY CASE WHEN discount_sk IS NULL THEN 'NO_DISCOUNT' ELSE 'WITH_DISCOUNT' END;
# MAGIC
# MAGIC
# MAGIC =====================================================================
# MAGIC --  8.  PAYMENT & CHANNEL ANALYTICS
# MAGIC -- =====================================================================
# MAGIC CREATE OR REPLACE VIEW vw_payment_method_perf AS
# MAGIC SELECT
# MAGIC     payment_method,
# MAGIC     COUNT(DISTINCT sale_id)        AS orders,
# MAGIC     ROUND(SUM(net_amount), 2)      AS net_revenue,
# MAGIC     ROUND(AVG(net_amount), 2)      AS avg_order_value
# MAGIC FROM fact_sales
# MAGIC GROUP BY payment_method;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW vw_channel_perf AS
# MAGIC SELECT
# MAGIC     channel,
# MAGIC     COUNT(DISTINCT sale_id)        AS orders,
# MAGIC     SUM(quantity)                  AS units,
# MAGIC     ROUND(SUM(net_amount), 2)      AS net_revenue,
# MAGIC     ROUND(SUM(profit_amount), 2)   AS profit,
# MAGIC     ROUND(SUM(profit_amount) / NULLIF(SUM(net_amount), 0) * 100, 2) AS margin_pct
# MAGIC FROM fact_sales
# MAGIC GROUP BY channel;
# MAGIC
# MAGIC
# MAGIC
# MAGIC  =====================================================================
# MAGIC --  9.  INVOICE / AR / COLLECTIONS DASHBOARDS
# MAGIC -- =====================================================================
# MAGIC CREATE OR REPLACE VIEW vw_invoice_status_summary AS
# MAGIC SELECT
# MAGIC     payment_status,
# MAGIC     COUNT(*)                         AS invoice_count,
# MAGIC     ROUND(SUM(total_amount), 2)      AS total_billed,
# MAGIC     ROUND(AVG(total_amount), 2)      AS avg_invoice_amount,
# MAGIC     ROUND(AVG(days_to_pay),  2)      AS avg_days_to_pay
# MAGIC FROM fact_invoice
# MAGIC GROUP BY payment_status;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW vw_invoice_overdue AS
# MAGIC SELECT
# MAGIC     fi.invoice_id, fi.invoice_number, fi.total_amount,
# MAGIC     fi.invoice_date, fi.due_date,
# MAGIC     DATEDIFF(CURRENT_DATE(), fi.due_date) AS days_overdue,
# MAGIC     c.customer_id, c.customer_name, c.email, c.segment
# MAGIC FROM fact_invoice fi
# MAGIC JOIN refinedCustomer c ON fi.customer_sk = c.customer_sk
# MAGIC WHERE fi.payment_status IN ('OVERDUE', 'PENDING')
# MAGIC   AND CURRENT_DATE() > fi.due_date;
# MAGIC
# MAGIC
# MAGIC   =====================================================================
# MAGIC --  10.  COHORT / RETENTION
# MAGIC -- =====================================================================
# MAGIC CREATE OR REPLACE VIEW vw_monthly_new_vs_returning AS
# MAGIC WITH first_order AS (
# MAGIC     SELECT customer_sk, MIN(sale_date) AS first_dt
# MAGIC     FROM fact_sales GROUP BY customer_sk
# MAGIC )
# MAGIC SELECT
# MAGIC     YEAR(f.sale_date)  AS year,
# MAGIC     MONTH(f.sale_date) AS month,
# MAGIC     SUM(CASE WHEN YEAR(fo.first_dt) = YEAR(f.sale_date)
# MAGIC               AND MONTH(fo.first_dt) = MONTH(f.sale_date) THEN 1 ELSE 0 END) AS new_customers,
# MAGIC     SUM(CASE WHEN YEAR(fo.first_dt) <> YEAR(f.sale_date)
# MAGIC               OR  MONTH(fo.first_dt) <> MONTH(f.sale_date) THEN 1 ELSE 0 END) AS returning_orders,
# MAGIC     ROUND(SUM(f.net_amount), 2) AS revenue
# MAGIC FROM fact_sales f
# MAGIC JOIN first_order fo ON f.customer_sk = fo.customer_sk
# MAGIC GROUP BY YEAR(f.sale_date), MONTH(f.sale_date);
# MAGIC
# MAGIC
# MAGIC