package routing

import "testing"

func TestDirectOnlyReason(t *testing.T) {
	for _, statement := range []string{
		"  promote table t", "kill connection 7", "cancel 7",
		"SET BLOCK 0 0 IN t x = 'IF VERSION 9' IF VERSION -1",
		"delete block 0 0 from t if version $1",
		"SET BLOCK 0 0 IN t h=1e2IF VERSION 7",
		"SET BLOCK 0 0 IN t h=1.5e-2IF VERSION 7",
		"SET BLOCK 0 0 IN t h=1IF VERSION 7",
	} {
		if DirectOnlyReason(statement) == "" {
			t.Errorf("allowed on routed connection: %s", statement)
		}
	}
	for _, statement := range []string{
		"SET BLOCK 0 0 IN t x = 'a'' IF VERSION 7'",
		`SET BLOCK 0 0 IN t "IF VERSION 7" = 1 IF ABSENT`,
		"GET BLOCK 0 0 FROM t",
		"SET BLOCK 0 0 IN t h=1 IF version - 1 = 7",
		"SET BLOCK 0 0 IN t h=1 IF version -$1 = 7",
		"SET BLOCK 0 0 IN t h=1 IF version = 7",
	} {
		if reason := DirectOnlyReason(statement); reason != "" {
			t.Errorf("rejected %s: %s", statement, reason)
		}
	}
}
