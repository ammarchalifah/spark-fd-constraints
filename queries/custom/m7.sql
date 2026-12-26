-- order-level FD: customer share then basket summary (ss_ticket_number -> ss_customer_sk)
WITH cust AS (
  SELECT ss_customer_sk, ss_ticket_number, ss_item_sk, ss_net_paid,
         SUM(ss_net_paid) OVER (PARTITION BY ss_customer_sk) AS cust_total
  FROM store_sales
  JOIN date_dim ON ss_sold_date_sk = d_date_sk
  WHERE d_year = 2001 AND ss_customer_sk IS NOT NULL),
baskets AS (
  SELECT *,
         SUM(ss_net_paid) OVER (PARTITION BY ss_ticket_number) AS basket_total
  FROM cust)
SELECT ss_customer_sk,
       COUNT(DISTINCT ss_ticket_number) AS baskets,
       SUM(ss_net_paid) AS total_paid,
       AVG(basket_total) AS avg_basket_total,
       MAX(cust_total) AS cust_total
FROM baskets
GROUP BY ss_customer_sk
