
# catlog
DROP CATALOG IF EXISTS postgres_catalog;

-- 用 postgres 用户创建 Catalog
CREATE CATALOG postgres_catalog PROPERTIES (
    "type" = "jdbc",
    "user" = "root",  -- 超级用户
    "password" = "Hjx11266733./",  -- 填写 postgres 用户的密码
    "jdbc_url" = "jdbc:postgresql://172.19.2.151:5432/spider_db",
    "driver_url" = "file:///opt/doris/apache-doris-2.1.6-bin-x64/be/lib/postgresql-42.6.0.jar",
    "driver_class" = "org.postgresql.Driver"
);

USE public;
SHOW TABLES;
DESC spider_lululemon_jd_product_info;
SELECT * FROM spider_lululemon_jd_product_info LIMIT 5;


# 将商品ID换成商品名
WITH  order_analysis_detail_product_dtl as(
SELECT
cc.order_date,
cc.window_start,
cc.win_end,
cc.gmv,
cc.product_id,
product_dtl.product_desc
from (
SELECT
bb.order_date,
bb.window_start,
bb.win_end,
bb.gmv,
product_id
FROM (
SELECT order_date, window_start, win_end, gmv, top5_product_ids
FROM (
SELECT order_date,
window_start,
str_to_date(window_end,'yyyy-MM-dd HH:mm:ss') AS win_end,
gmv,
top5_product_ids,
dense_rank() OVER (
PARTITION BY order_analysis_detail.order_date
ORDER BY window_end DESC
) AS rn
FROM order_analysis_detail
) AS aa
WHERE aa.rn = 1
) AS bb
LATERAL VIEW explode_split(top5_product_ids, ',') tmp AS product_id
)as cc LEFT JOIN postgres_catalog.public.spider_lululemon_jd_product_dtl as product_dtl on cc.product_id=product_dtl.product_id)
SELECT * from order_analysis_detail_product_dtl;


##环比同比
SELECT  *,( gmv-(LAG(gmv,1,0) OVER (ORDER BY win_end)) ) / LAG(gmv,1,0) OVER (ORDER BY win_end)*100 from (
WITH  order_analysis_detail_product_dtl as(
SELECT
cc.order_date,
cc.window_start,
cc.win_end,
cc.gmv,
cc.product_id,
product_dtl.product_desc
from (
SELECT
bb.order_date,
bb.window_start,
bb.win_end,
bb.gmv,
product_id
FROM (
SELECT order_date, window_start, win_end, gmv, top5_product_ids
FROM (
SELECT order_date,
window_start,
str_to_date(window_end,'yyyy-MM-dd HH:mm:ss') AS win_end,
gmv,
top5_product_ids,
dense_rank() OVER (
PARTITION BY order_analysis_detail.order_date
ORDER BY window_end DESC
) AS rn
FROM order_analysis_detail
) AS aa
WHERE aa.rn = 1
) AS bb
LATERAL VIEW explode_split(top5_product_ids, ',') tmp AS product_id
)as cc LEFT JOIN postgres_catalog.public.spider_lululemon_jd_product_dtl as product_dtl on cc.product_id=product_dtl.product_id)
SELECT
order_date,
window_start,
win_end,
gmv,
GROUP_CONCAT(product_desc, ',') as combined_products,
GROUP_CONCAT(product_id, ',') as product_id
FROM order_analysis_detail_product_dtl
GROUP BY order_date, window_start, win_end, gmv)as huan;







WITH daily_products AS (
SELECT
order_date,
window_start,
win_end,
gmv,
GROUP_CONCAT(product_desc, ',') as combined_products,
ARRAY_AGG(CAST(product_id AS BIGINT)) as product_ids_array
FROM (
WITH order_analysis_detail_product_dtl as (
SELECT
cc.order_date,
cc.window_start,
cc.win_end,
cc.gmv,
cc.product_id,
product_dtl.product_desc
FROM (
SELECT
bb.order_date,
bb.window_start,
bb.win_end,
bb.gmv,
product_id
FROM (
SELECT order_date, window_start, win_end, gmv, top5_product_ids
FROM (
SELECT
order_date,
window_start,
str_to_date(window_end,'yyyy-MM-dd HH:mm:ss') AS win_end,
gmv,
top5_product_ids,
dense_rank() OVER (
PARTITION BY order_analysis_detail.order_date
ORDER BY window_end DESC
) AS rn
FROM order_analysis_detail
) AS aa
WHERE aa.rn = 1
) AS bb
LATERAL VIEW explode_split(top5_product_ids, ',') tmp AS product_id
) as cc
LEFT JOIN postgres_catalog.public.spider_lululemon_jd_product_dtl as product_dtl
on cc.product_id = product_dtl.product_id
)
SELECT *
FROM order_analysis_detail_product_dtl
) as base
GROUP BY order_date, window_start, win_end, gmv
),

similarity_calculation AS (
SELECT
current_day.*,
(current_day.gmv - LAG(current_day.gmv, 1, 0) OVER (ORDER BY current_day.win_end)) /
LAG(current_day.gmv, 1, 0) OVER (ORDER BY current_day.win_end) * 100 as gmv_growth_rate,
-- 计算与前一天的商品相似度
(
SELECT COUNT(*) * 20  -- COUNT(*)/5*100 = COUNT(*)*20
FROM (
SELECT product_id
FROM UNNEST(current_day.product_ids_array) AS t(product_id)
INTERSECT
SELECT product_id
FROM UNNEST(LAG(current_day.product_ids_array) OVER (ORDER BY current_day.win_end)) AS t(product_id)
) AS common_products
) as similarity_with_previous_day
FROM daily_products current_day
)

SELECT * FROM similarity_calculation






