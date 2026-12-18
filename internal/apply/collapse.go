package apply

import "strings"

// stageCollapse describes how the collapse statements (fast upsert, LWW upsert
// and conflict log, relay) pick one staged row per primary key.
//
// hs_stage.pk is jsonb, so grouping by it compares the key's text. For most key
// types the text is canonical. For a timestamptz the same instant is spelled
// "...T00:00:00+00:00" in a UTC session and "...T01:00:00+01:00" in another, so
// two spellings of one key looked like two keys: a later delete missed the row
// an earlier insert wrote, and an insert plus an update of the same key made one
// statement update a row twice (21000). The sequential path compares decoded
// column values and was always right. For a table whose key type has no single
// text form the collapse therefore groups by the decoded key columns.
type stageCollapse struct {
	from string // FROM clause, hs_stage possibly with a lateral decode of pk
	q    string // qualifier for hs_stage columns: "" or "s."
	key  string // grouping expression: pk, or the decoded key columns
}

// plainCollapse is the collapse for tables whose key text is canonical.
var plainCollapse = stageCollapse{from: "hs_stage", key: "pk"}

func (m *tableMeta) stageCollapse() stageCollapse {
	if !m.pkTyped {
		return plainCollapse
	}
	cols := make([]string, len(m.pkQuoted))
	for i, q := range m.pkQuoted {
		cols[i] = "k." + q
	}
	return stageCollapse{
		from: "hs_stage s, LATERAL jsonb_populate_record(NULL::" + m.quoted + ", s.pk) k",
		q:    "s.",
		key:  strings.Join(cols, ", "),
	}
}

// cols lists hs_stage columns, qualified when the FROM clause has a second
// relation whose column names could clash with them.
func (c stageCollapse) cols(names ...string) string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = c.q + n
	}
	return strings.Join(out, ", ")
}

// lastPerKey is the subquery body that returns the last staged row per key for
// $1 (the table name), newest commit_no and seq first.
func (c stageCollapse) lastPerKey(cols ...string) string {
	return "SELECT DISTINCT ON (" + c.key + ") " + c.cols(cols...) +
		" FROM " + c.from + " WHERE " + c.q + "table_name = $1" +
		" ORDER BY " + c.key + ", " + c.q + "commit_no DESC, " + c.q + "seq DESC"
}

// lwwOrder orders staged rows so that, with DISTINCT ON over the key, the first
// row per key is the one the sequential path leaves behind: the greatest
// (updated_at, updated_by COLLATE "C"), and among rows with an equal version the
// EARLIEST (commit_no, seq), because the sequential upsert replaces a row only on
// a strictly greater version. This keeps both paths identical when updated_at
// goes backwards inside one batch (spec section 8 LWW rule over collapse "last
// change wins"; D-028.2).
func (c stageCollapse) lwwOrder() string {
	return c.key + ", (" + c.q + `row_data->>'updated_at')::timestamptz DESC, (` +
		c.q + `row_data->>'updated_by') COLLATE "C" DESC, ` + c.q + "commit_no, " + c.q + "seq"
}

// lwwLastPerKey is lastPerKey with the LWW winner order.
func (c stageCollapse) lwwLastPerKey(cols ...string) string {
	return "SELECT DISTINCT ON (" + c.key + ") " + c.cols(cols...) +
		" FROM " + c.from + " WHERE " + c.q + "table_name = $1 ORDER BY " + c.lwwOrder()
}

// buildRelaySQL is the relay insert of a non-LWW table whose key text is not
// canonical; tables with a canonical key use sql/apply_relay_insert.sql.
func buildRelaySQL(m *tableMeta) string {
	sc := m.stageCollapse()
	return "WITH ins AS (\n" +
		"INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)\n" +
		"SELECT $2, c.origin, c.table_name, c.op, c.pk, c.row_data\n" +
		"  FROM (" + sc.lastPerKey("origin", "table_name", "op", "pk", "row_data", "commit_no", "seq") + ") c\n" +
		" ORDER BY c.commit_no, c.seq\n" +
		"RETURNING pg_column_size(row_data) AS sz\n" +
		")\n" +
		"SELECT count(*)::bigint, coalesce(sum(sz), 0)::bigint FROM ins"
}
