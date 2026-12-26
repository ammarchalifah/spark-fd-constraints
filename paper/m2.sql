-- alternating customer and household layers over line-level sales (four windows, one aggregate)
WITH sales AS (
  SELECT c_customer_sk, c_current_addr_sk, ca_state, ss_sold_date_sk, ss_ticket_number, ss_item_sk, ss_quantity, ss_net_paid, ss_net_profit
  FROM store_sales
  JOIN date_dim ON ss_sold_date_sk = d_date_sk
  JOIN customer ON ss_customer_sk = c_customer_sk
  JOIN customer_address ON c_current_addr_sk = ca_address_sk
  WHERE d_year = 2001),
customer_running AS (
  SELECT *, SUM(ss_net_paid) OVER (PARTITION BY c_customer_sk ORDER BY ss_sold_date_sk, ss_ticket_number, ss_item_sk
                                   ROWS UNBOUNDED PRECEDING) AS running_spend
  FROM sales),
household_rank AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY c_current_addr_sk ORDER BY ss_net_paid DESC, ss_ticket_number, ss_item_sk) AS household_rank,
         AVG(ss_net_paid) OVER (PARTITION BY c_current_addr_sk) AS household_avg
  FROM customer_running),
customer_flags AS (
  SELECT *, SUM(CASE WHEN ss_net_paid > household_avg THEN ss_net_paid ELSE 0 END) OVER (PARTITION BY c_customer_sk) AS above_avg_spend,
         MIN(household_rank) OVER (PARTITION BY c_customer_sk) AS best_rank
  FROM household_rank),
household_share AS (
  SELECT *, MAX(above_avg_spend) OVER (PARTITION BY c_current_addr_sk) AS household_best_above_avg,
         SUM(ss_net_profit) OVER (PARTITION BY c_current_addr_sk) AS household_profit
  FROM customer_flags)
SELECT c_customer_sk, ca_state, MAX(running_spend) AS spend, MIN(best_rank) AS best_rank,
       MAX(above_avg_spend) AS above_avg_spend, MAX(household_best_above_avg) AS household_best_above_avg,
       MAX(household_profit) AS household_profit, COUNT(DISTINCT ss_ticket_number) AS tickets, SUM(ss_quantity) AS units
FROM household_share
GROUP BY c_customer_sk, ca_state
