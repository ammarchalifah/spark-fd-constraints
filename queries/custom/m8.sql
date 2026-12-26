-- multi-source composite PK FD: (ss_ticket_number, ss_item_sk) -> ss_quantity
SELECT ss_ticket_number, ss_item_sk, MAX(rn) AS max_rn, SUM(ss_net_paid) AS paid
FROM (
  SELECT ss_ticket_number, ss_item_sk, ss_quantity, ss_net_paid,
         ROW_NUMBER() OVER (PARTITION BY ss_ticket_number, ss_item_sk, ss_quantity ORDER BY ss_net_paid DESC) AS rn
  FROM store_sales
  JOIN date_dim ON ss_sold_date_sk = d_date_sk
  WHERE d_year = 2001
) t
GROUP BY ss_ticket_number, ss_item_sk
