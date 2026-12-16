-- Deliberately does not drop capture triggers or generated functions: agents
-- reinstall/remove them through admin capture install/verify/remove.
DELETE FROM hs_table
 WHERE table_name = $1
