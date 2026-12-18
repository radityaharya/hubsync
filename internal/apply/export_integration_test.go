//go:build integration

package apply

// SwapCheckConstraintsSQLForTest replaces the forced deferred-constraint check
// statement for the duration of a test and returns a restore function.
func SwapCheckConstraintsSQLForTest(sql string) func() {
	old := checkConstraintsSQL
	checkConstraintsSQL = sql
	return func() { checkConstraintsSQL = old }
}
