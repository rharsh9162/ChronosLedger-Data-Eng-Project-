# Olist source profile

Local snapshot before batch generation or validation. The four tables had no missing key components, repeated natural keys or exact duplicate rows after trimming whitespace. Keys were compared as text.

| Table | Rows | Columns | Natural key |
| --- | ---: | ---: | --- |
| orders | 99,441 | 8 | order_id |
| order_items | 112,650 | 7 | order_id, order_item_id |
| order_payments | 103,886 | 5 | order_id, payment_sequential |
| customers | 99,441 | 5 | customer_id |

## Relationships

All orders joined to customers. The 99,441 distinct customer IDs on orders represented 96,096 buyers, including 2,997 with multiple orders across all statuses. This counts order records, including cancellations.

| Child table | Distinct order IDs | Orders with multiple rows | Orders with no rows | Unmatched child rows |
| --- | ---: | ---: | ---: | ---: |
| Items | 98,666 | 9,803 | 775 | 0 |
| Payments | 99,440 | 2,961 | 1 | 0 |

## Input quality

- Purchase timestamps span September 4, 2016 through October 17, 2018. Local orders use month/day/year with hours and minutes. Item shipping limits use year-month-day with hours, minutes and seconds. All populated dates parsed.
- Missing timestamps include 160 approvals, 1,783 carrier handoffs and 2,965 customer deliveries. Eight of 96,478 orders marked delivered lack an actual delivery timestamp. SLA fields stay null when actual delivery is unknown.
- All prices, freight and payments parsed. None were negative. Nine payments were zero and fail the payment rule. Zero freight on 383 rows is allowed. All prices were positive.
- Keep source violations separate from synthetic errors when checking quarantine totals. No rows were removed during profiling.
