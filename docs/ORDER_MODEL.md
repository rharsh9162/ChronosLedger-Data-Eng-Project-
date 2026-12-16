# Phase 1.4 · Olist relationships

Run `.\.venv\Scripts\python.exe scripts/audit_joins.py` from the project root. This audit reads the raw source before validation. Payment totals include every status and do not represent recognized revenue.

```mermaid
erDiagram
    BUYER ||--o{ CUSTOMERS : customer_unique_id
    CUSTOMERS ||--|| ORDERS : customer_id
    ORDERS ||--o{ ORDER_ITEMS : order_id
    ORDERS o|--o{ ORDER_PAYMENTS : order_id
```

BUYER is a logical identity. Each customer ID links to one order in this snapshot. The optional order on a payment allows future orphan IDs. No source payments were orphans.

| Silver table | One row per | Natural key |
|---|---|---|
| orders | order | order_id |
| customers | purchase-specific customer | customer_id |
| order_items | item in an order | order_id, order_item_id |
| order_payments | payment in an order | order_id, payment_sequential |

## Join audit in Brazilian reais

The 775 orders without items comprise 603 unavailable, 164 canceled, five created, two invoiced and one shipped. Status alone cannot establish the cause. The single order without payments was marked delivered. There are 275 orders with multiple items and multiple payments.

| Payment sum | R$ |
|---|---:|
| All source rows | 16,008,872.12 |
| Once per payment on 98,665 IDs shared with items | 15,846,280.17 |
| After direct inner join, 117,601 rows | 20,308,134.71 |

The raw join counts each payment once per item. It repeats R$4,461,854.54 and omits R$162,591.95, overstating the overall sum by R$4,299,262.59.

## Planned Gold model

Group each child separately by order ID. Left join item totals to orders so orders without items survive. Full outer join payment totals to retain orphan payments. Attach customer attributes by customer_id. Check uniqueness after every join.

- fact_order_reconciliation has one row per ID in the union of orders and valid payments. Preserve order existence before defaulting missing totals to zero.
- agg_state_monthly_kpis has one row per purchase year, month and customer state. Count distinct buyers using customer_unique_id. Exclude orphan IDs from real order counts.
