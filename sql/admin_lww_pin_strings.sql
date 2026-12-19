-- Tombstone primary-key names are embedded as SQL string literals in the
-- generated decoders; keep backslashes literal regardless of the admin
-- session or role default.
SET LOCAL standard_conforming_strings = 'on'
