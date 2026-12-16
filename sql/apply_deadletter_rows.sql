SELECT coalesce(jsonb_agg(jsonb_build_object(
         'c', commit_no,
         'seq', seq,
         'origin', origin,
         't', table_name,
         'op', op::text,
         'pk', pk,
         'row', row_data
       ) ORDER BY seq), '[]'::jsonb)::text
  FROM hs_dl_full
 WHERE commit_no = $1
