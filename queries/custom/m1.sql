-- household wallet: customer purchase history, household share, customer summary
WITH sales AS (
  SELECT c_customer_sk, c_current_addr_sk, ca_state, ca_city, d_date, ss_ticket_number, ss_item_sk, ss_net_paid, ss_net_profit
  FROM store_sales
  JOIN date_dim ON ss_sold_date_sk = d_date_sk
  JOIN customer ON ss_customer_sk = c_customer_sk
  JOIN customer_address ON c_current_addr_sk = ca_address_sk
  WHERE d_year = 2001),
history AS (
  SELECT *, SUM(ss_net_paid) OVER (PARTITION BY c_customer_sk) AS customer_spend,
         ROW_NUMBER() OVER (PARTITION BY c_customer_sk ORDER BY d_date DESC, ss_ticket_number DESC, ss_item_sk) AS recency
  FROM sales),
household AS (
  SELECT *, SUM(ss_net_paid) OVER (PARTITION BY c_current_addr_sk) AS household_spend,
         MAX(customer_spend) OVER (PARTITION BY c_current_addr_sk) AS top_member_spend
  FROM history)
SELECT c_customer_sk, ca_state, ca_city, MAX(customer_spend) AS customer_spend,
       MAX(household_spend) AS household_spend, MAX(top_member_spend) AS top_member_spend,
       COUNT(DISTINCT ss_ticket_number) AS tickets, COUNT(DISTINCT ss_item_sk) AS items,
       SUM(CASE WHEN recency <= 10 THEN ss_net_paid END) AS recent_spend, SUM(ss_net_profit) AS profit
FROM household
GROUP BY c_customer_sk, ca_state, ca_city
