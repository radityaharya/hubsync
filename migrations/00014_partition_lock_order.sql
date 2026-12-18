-- +goose Up
-- Create the outbox partition before the txn partition. Capture inserts into
-- hs_outbox and then locks hs_txn (hs_register), and the janitor repair/purge
-- take the parent locks in that order. Creating hs_txn first could close a
-- lock-order cycle with a capturing transaction that holds hs_outbox and is
-- about to write hs_txn, deadlocking (40P01) when the janitor creates a new
-- day's partitions while writers run.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_ensure_partitions(p_from date, p_days int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE d date; t text; n int := 0;
BEGIN
  FOR i IN 0 .. p_days - 1 LOOP
    d := p_from + i;
    FOREACH t IN ARRAY ARRAY['hs_outbox','hs_txn'] LOOP
      IF to_regclass(format('public.%I', t || '_' || to_char(d, 'YYYYMMDD'))) IS NULL THEN
        EXECUTE format('CREATE TABLE public.%I PARTITION OF public.%I FOR VALUES FROM (%L) TO (%L)',
                       t || '_' || to_char(d, 'YYYYMMDD'), t, d, d + 1);
        n := n + 1;
      END IF;
    END LOOP;
  END LOOP;
  RETURN n;
END $$;
-- +goose StatementEnd

-- +goose Down
-- Restore migration 00002's original hs_txn-then-hs_outbox order.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION hs_ensure_partitions(p_from date, p_days int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE d date; t text; n int := 0;
BEGIN
  FOR i IN 0 .. p_days - 1 LOOP
    d := p_from + i;
    FOREACH t IN ARRAY ARRAY['hs_txn','hs_outbox'] LOOP
      IF to_regclass(format('public.%I', t || '_' || to_char(d, 'YYYYMMDD'))) IS NULL THEN
        EXECUTE format('CREATE TABLE public.%I PARTITION OF public.%I FOR VALUES FROM (%L) TO (%L)',
                       t || '_' || to_char(d, 'YYYYMMDD'), t, d, d + 1);
        n := n + 1;
      END IF;
    END LOOP;
  END LOOP;
  RETURN n;
END $$;
-- +goose StatementEnd
