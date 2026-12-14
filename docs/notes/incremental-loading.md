# Incremental loading

Instead of reloading a full table, an incremental job only reads what changed
since the previous run.

## High-water mark

Store the largest `updated_at` (or id) processed, and read
`WHERE updated_at > :last_mark` next time. Persist the mark only after the load
commits, otherwise a failure loses data.

## Pitfalls

- **Clock skew and long transactions**: rows committed late can carry an older
  timestamp. Re-read a small overlap window (e.g. `> last_mark - 10 minutes`)
  and deduplicate.
- **Hard deletes are invisible**: they need CDC or a periodic full compare.
- **Updates without `updated_at`**: fall back to hashing the row.

## When to do a full refresh

Schema changes, logic changes in the transformation, or detected drift between
source and target counts.
