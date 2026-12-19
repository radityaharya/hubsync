-- A snapshot load replaces the spoke's data; the hub numbers its batches anew
-- (the cursor row is rebuilt with a new epoch), so the position remembered for
-- the hub's earlier batches must go with the old data.
DELETE FROM hs_peer_position
 WHERE peer = 'hub'
