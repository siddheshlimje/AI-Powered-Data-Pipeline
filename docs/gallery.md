# Power BI report gallery

[Project overview](../README.md) · [Refresh instructions](runbook.md) · [Warehouse definitions](warehouse.md)

Each capture is a local report snapshot. The pages have independent filters and use different source tables. Click an image to inspect it at full resolution.

## Executive overview

[![Monthly sales, orders, growth and cumulative merchandise sales](power-bi/executive.png)](power-bi/executive.png)

The 24 monthly rows represent 98,666 distinct orders. Merchandise excludes freight. The earliest months have a small sales base and the final period may be incomplete. Compare complete months before interpreting the growth spike or the final decline.

## Products and sellers

[![Health Beauty leads sales, followed by Watches Gifts and Bed Bath Table](power-bi/sellers.png)](power-bi/sellers.png)

The report shows 3,095 active sellers and 32,951 distinct products. Freight was 16.57% of merchandise value overall. Bed Bath Table had a freight-to-sales ratio of 19.74%, compared with 8.34% for Watches Gifts. The state filter uses seller location.

The original Power BI capture showed a pending refresh for calculated objects. Its item, freight and merchandise totals agree with the executive snapshot. Refresh the model before relying on a new comparison.

## Delivery and logistics

[![Late deliveries by month, delivery outcomes and comparison of destinations](power-bi/delivery.png)](power-bi/delivery.png)

This page uses customer destination. A delivery is late if its receipt date falls after its promised calendar date. For the 96,470 scored orders, mean purchase-to-delivery time was 12.50 days. The 6,534 late orders represent 6.77% of scored orders. A delay average applies only to late deliveries.

## AI and anomalies

[![Validation metrics, final test outcomes and anomaly count for the verified batch](power-bi/models.png)](power-bi/models.png)

The validation comparison chart in this capture shows labels without visible bars. Read the individual model rows in the table. The total row combines column maxima across models and cannot describe a single classifier.

| Actual outcome | Predicted late | Predicted on time |
|---|---:|---:|
| Late | 0 | 674 |
| On time | 1 | 18,697 |

The final test had a 3.48% late rate. The model and the always-on-time baseline both round to 96.52% accuracy. Late recall was 0%. The anomaly count comes from a separate screening run and cannot be used as the delivery model's alert count.

Delivery run `20261225_112506_c4c6763e` · Anomaly run `20261225_112843_b80b450c`
