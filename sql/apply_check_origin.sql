SELECT count(*)::bigint
  FROM hs_stage
 WHERE origin IS DISTINCT FROM $1
