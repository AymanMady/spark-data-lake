# Time zones

## Store in UTC

Convert at ingestion and store `timestamptz` (PostgreSQL) or UTC timestamps.
Convert to local time only for display or for business calendars.

## Keep the original when it matters

If the source sends local time, keep the offset or the zone name in a separate
column; it cannot be recovered later.

## Daily aggregates

"Sales per day" depends on whose day. Define it explicitly (e.g. store local
time) and derive the date with
`(created_at at time zone 'Africa/Nouakchott')::date`.

## Spark

Set `spark.sql.session.timeZone=UTC` so results do not depend on the machine
running the job.
