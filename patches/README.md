# THE TPC SOFTWARE IS AVAILABLE WITHOUT CHARGE FROM TPC.

`dsdgen-order-nulls.patch` modifies the TPC-DS data generator, which is owned by the TPC. Everything in this folder is distributed under the [TPC End User License Agreement](TPC-EULA.txt), not under the Apache license of this repository.

The patch decides once per order, instead of once per line, whether order-level columns are NULL. It changes `tools/nulls.c`, `tools/nulls.h`, `tools/w_store_sales.c`, `tools/w_catalog_sales.c`, `tools/w_catalog_returns.c` and `tools/w_web_sales.c`.
