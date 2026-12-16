# Deduplication

Duplicates come from retries, at-least-once delivery and overlapping extracts.

## Keep the latest row per key

```sql
select *
from (
    select *,
           row_number() over (partition by order_id order by updated_at desc, ingested_at desc) as rn
    from staging.orders
) t
where rn = 1;
```

Always add a tie-breaker to the `order by` so the result is deterministic.

## Spark

`dropDuplicates(["order_id"])` keeps an arbitrary row; use a window with
`row_number()` when the choice matters. In streaming, combine
`dropDuplicates` with a watermark to bound state.

## Measure

Log how many duplicates were removed; a spike is a symptom upstream.
