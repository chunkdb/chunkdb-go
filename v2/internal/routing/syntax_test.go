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

func TestCutAfter(t *testing.T) {
	for statement, want := range map[string][2]string{
		"GET BLOCK 0 0 FROM t":                            {"", "GET BLOCK 0 0 FROM t"},
		"  after latest PING":                             {"after latest", "PING"},
		"AFTER LATEST WITHIN 5PING":                       {"AFTER LATEST WITHIN 5", "PING"},
		"AFTER POSITION'a''b'WITHIN 20 BEGIN READ ONLY":   {"AFTER POSITION'a''b'WITHIN 20", "BEGIN READ ONLY"},
		"AFTER\tPOSITION 'WITHIN 1 BEGIN' SHOW COMMIT $1": {"AFTER\tPOSITION 'WITHIN 1 BEGIN'", "SHOW COMMIT $1"},
	} {
		prefix, latest, rest, ok := CutAfter(statement)
		if !ok || prefix != want[0] || rest != want[1] || latest != (prefix != "" && Command(prefix) == "AFTER" && len(prefix) > 6 && (prefix[6] == 'L' || prefix[6] == 'l')) {
			t.Errorf("%s: %q %v %q %v", statement, prefix, latest, rest, ok)
		}
	}
	for _, statement := range []string{"AFTER", "AFTER LATEST", "AFTER LATEST WITHIN 5", "AFTER PING", "AFTER POSITION PING", "AFTER POSITION 'x", "AFTER POSITION 'x'", "AFTER LATEST AFTER LATEST PING"} {
		if _, _, _, ok := CutAfter(statement); ok {
			t.Errorf("accepted %s", statement)
		}
	}
}
