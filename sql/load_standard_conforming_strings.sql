-- The per-table snapshot COPY SQL embeds column names (jsonb_build_object
-- keys) and route-filter literals as SQL string literals. Keep backslashes
-- literal even when the hub role or database defaults the GUC to off.
SET LOCAL standard_conforming_strings = 'on'
