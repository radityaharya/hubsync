SELECT EXISTS (SELECT 1 FROM hs_table WHERE table_name = $1)
