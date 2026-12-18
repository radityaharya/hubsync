-- +goose Up
-- Domain B: declarative per-table ownership.
-- hs_node.owner_id is the id a node owns rows with; it defaults to node_id.
ALTER TABLE hs_node ADD COLUMN owner_id text;
UPDATE hs_node SET owner_id = node_id WHERE owner_id IS NULL;
ALTER TABLE hs_node ALTER COLUMN owner_id SET NOT NULL;

-- +goose StatementBegin
CREATE FUNCTION hs_node_default_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.owner_id IS NULL OR NEW.owner_id = '' THEN
    NEW.owner_id := NEW.node_id;
  END IF;
  RETURN NEW;
END $$;
-- +goose StatementEnd

CREATE TRIGGER hs_node_owner_default BEFORE INSERT ON hs_node
  FOR EACH ROW EXECUTE FUNCTION hs_node_default_owner();

-- hs_table.owner_key is the nullable column whose value must equal the
-- pushing node's owner_id on hub applies. NULL means no per-row ownership key.
ALTER TABLE hs_table ADD COLUMN owner_key text;

-- +goose Down
ALTER TABLE hs_table DROP COLUMN owner_key;
DROP TRIGGER IF EXISTS hs_node_owner_default ON hs_node;
DROP FUNCTION IF EXISTS hs_node_default_owner();
ALTER TABLE hs_node DROP COLUMN owner_id;
