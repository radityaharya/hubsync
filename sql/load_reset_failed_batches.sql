-- A snapshot load clears the hub's record of this node (its position guard and
-- cursors), so a batch the hub refused or the agent gave up on before the load
-- is worth sending again. Without this the spoke's own failed batch to the hub
-- keeps the channel blocked until a separate `admin batch retry`.
UPDATE hs_batch
   SET status = 'ready',
       attempts = 0,
       last_error = NULL
 WHERE peer = 'hub'
   AND status = 'failed'
