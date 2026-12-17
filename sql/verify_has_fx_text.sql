-- True when migration 00007's hs_fx_text(anyelement) exists in this database.
SELECT to_regprocedure('hs_fx_text(anyelement)') IS NOT NULL
