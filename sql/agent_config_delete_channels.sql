DELETE FROM hs_channel c
 WHERE NOT EXISTS (
   SELECT 1
     FROM unnest($1::text[]) AS k(channel)
    WHERE k.channel = c.channel
 )
