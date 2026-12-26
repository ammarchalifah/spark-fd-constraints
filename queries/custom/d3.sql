SELECT /*+ MERGE(c), MERGE(ca) */ c_customer_sk, ss_ticket_number, ss_item_sk, ca_state,
       ss_net_paid / SUM(ss_net_paid) OVER (PARTITION BY c_customer_sk) AS spend_share
FROM store_sales ss
JOIN customer c ON ss_customer_sk = c_customer_sk
JOIN customer_address ca ON c_current_addr_sk = ca_address_sk
