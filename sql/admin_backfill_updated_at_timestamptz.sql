-- The backfill future-timestamp guard is for LWW-style updated_at columns:
-- only timestamp with time zone, the exact type apply requires for LWW
-- (spec section 8). Other updated_at types are ordinary data and must never
-- be cast to timestamptz or compared against the skew cutoff.
SELECT EXISTS (
  SELECT 1
    FROM pg_attribute a
    JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1
     AND c.relname = $2
     AND a.attname = 'updated_at'
     AND a.attnum > 0
     AND NOT a.attisdropped
     AND format_type(a.atttypid, a.atttypmod) = 'timestamp with time zone'
)
