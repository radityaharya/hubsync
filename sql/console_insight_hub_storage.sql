-- Total bytes of hs_outbox and its attached daily partitions, and the number
-- of attached daily partitions (excluding the DEFAULT partition).
SELECT coalesce((
         SELECT sum(pg_total_relation_size(c.oid))::bigint
         FROM pg_inherits i
         JOIN pg_class c ON c.oid = i.inhrelid
         WHERE i.inhparent = 'hs_outbox'::regclass
       ), 0)::bigint,
       (SELECT count(*)::bigint
        FROM pg_inherits i
        WHERE i.inhparent = 'hs_outbox'::regclass
          AND i.inhrelid <> 'hs_outbox_default'::regclass)
