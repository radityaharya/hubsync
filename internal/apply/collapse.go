package apply

import "strings"

// stageCollapse describes how the collapse statements (fast upsert, LWW upsert
// and conflict log, relay) pick one staged row per primary key.
//
// hs_stage.pk is jsonb, so grouping by it compares the key's text, and one key
// can have several spellings: a timestamptz as "...T00:00:00+00:00" or
// "...T01:00:00+01:00", an int as 1 or "1", a numeric as 1.0 or 1.00. Two
// spellings looked like two keys: a later delete missed the row an earlier
// insert wrote, an insert plus an update made one statement touch a row twice
// (21000), and UPDATE ... FROM kept whichever of two rows the join met first.
// The sequential path compares decoded column values and was always right, so
// every table groups by the decoded key columns. The key is decoded with the key
// columns alone (jsonb_to_record): populating the whole table row from it would
// give every other column NULL and run its domain NOT NULL and CHECK on it.
type stageCollapse struct {
	from string // FROM clause, hs_stage with a lateral decode of pk
	q    string // qualifier for hs_stage columns: "s."
	key  string // grouping expression: the decoded key columns
}

func (m *tableMeta) stageCollapse() stageCollapse {
	cols := make([]string, len(m.pkQuoted))
	for i, q := range m.pkQuoted {
		cols[i] = "k." + q
	}
	return stageCollapse{
		from: "hs_stage s, LATERAL jsonb_to_record(s.pk) AS k(" + m.pkRecordDef + ")",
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

// buildRelaySQL is the relay insert of a non-LWW table.
func buildRelaySQL(m *tableMeta) string {
	sc := m.stageCollapse()
	return "INSERT INTO hs_outbox (channel, origin, table_name, op, pk, row_data)\n" +
		"SELECT $2, c.origin, c.table_name, c.op, c.pk, c.row_data\n" +
		"  FROM (" + sc.lastPerKey("origin", "table_name", "op", "pk", "row_data", "commit_no", "seq") + ") c\n" +
		" ORDER BY c.commit_no, c.seq"
}
