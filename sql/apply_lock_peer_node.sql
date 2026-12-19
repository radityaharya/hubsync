-- Hub apply: share-lock the pushing node's hs_node row for the rest of the
-- transaction and return its status. admin node reload takes FOR UPDATE on the
-- same row, so a reload either waits for this batch to commit or runs first and
-- this batch sees needs_load. Without it a push that passed the handler's
-- status check could commit after the reload and write back the position row
-- the reload just deleted. $1 node.
SELECT status
  FROM hs_node
 WHERE node_id = $1
   FOR KEY SHARE
