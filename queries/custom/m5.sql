-- net sales after returns, with household and customer layers
WITH net AS (
  SELECT ss_customer_sk, ss_ticket_number, ss_item_sk, ss_sold_date_sk, ss_net_paid,
         ss_net_paid - COALESCE(sr_return_amt, 0) AS net_paid,
         CASE WHEN sr_ticket_number IS NOT NULL THEN 1 ELSE 0 END AS returned
  FROM store_sales
  JOIN date_dim ON ss_sold_date_sk = d_date_sk
  LEFT JOIN store_returns ON ss_ticket_number = sr_ticket_number AND ss_item_sk = sr_item_sk
  WHERE d_year = 2001),
located AS (
  SELECT c_customer_sk, c_current_addr_sk, ca_state, net.*
  FROM net
  JOIN customer ON ss_customer_sk = c_customer_sk
  JOIN customer_address ON c_current_addr_sk = ca_address_sk),
household AS (
  SELECT *, SUM(net_paid) OVER (PARTITION BY c_current_addr_sk) AS household_net,
         AVG(returned) OVER (PARTITION BY c_current_addr_sk) AS household_return_rate
  FROM located),
customer_layer AS (
  SELECT *, SUM(returned) OVER (PARTITION BY c_customer_sk ORDER BY ss_sold_date_sk, ss_ticket_number, ss_item_sk
                                ROWS BETWEEN 20 PRECEDING AND CURRENT ROW) AS recent_returns
  FROM household)
SELECT c_customer_sk, ca_state, SUM(net_paid) AS net_paid, MAX(household_net) AS household_net,
       MAX(household_return_rate) AS household_return_rate, MAX(recent_returns) AS worst_streak,
       COUNT(DISTINCT ss_item_sk) AS items
FROM customer_layer
GROUP BY c_customer_sk, ca_state
