package chunkdb

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestTerminalReplyCodesAndReasons(t *testing.T) {
	for _, tc := range []struct {
		command, code, reason string
		closes                bool
	}{
		{"HELLO", CodeProtocol, "hello_required", true},
		{"AUTH", CodeProtocol, "auth_without_hello", true},
		{"HELLO", CodeProtocol, "hello_parameter_limit", true},
		{"HELLO", CodeProtocol, "hello_timeout", true},
		{"HELLO", CodeBusy, "handshake_limit", true},
		{"AUTH", CodeAuthFailed, "auth_failure_limit", true},
		{"HELLO", CodeRateLimited, "auth_ban", true},
		{"PING", CodeAuthRequired, "user_dropped", true},
		{"PING", CodeProtocol, "request_line_limit", true},
		{"SET BLOCK", CodeBusy, "request_line_budget", true},
		{"SET BLOCK", CodeBusy, "input_budget", true},
		{"SET BLOCK", CodeProtocol, "aggregate_input_limit", true},
		{"SET BLOCK", CodeInvalidArgument, "statement_parameter_limit", true},
		{"SET BLOCK", CodeProtocol, "statement_parameter_limit", true},
		{"SET BLOCK", CodeProtocol, "parameter_frame_limit", true},
		{"SET BLOCK", CodeProtocol, "parameter_framing", true},
		{"SET BLOCK", CodeProtocol, "parameter_timeout", true},
		{"KILL", CodeBusy, "closing_reply_budget", true},
		{"SET BLOCK", CodeCancelled, "connection_killed", true},
		{"BACKUP STREAM", CodeInvalidArgument, "backup_stream_pipeline", true},
		{"WATCH", CodeProtocol, "watch_protocol", true},
		{"WATCH", CodeNoTable, "watch_access_lost", true},
		{"WATCH", CodePermissionDenied, "watch_access_lost", true},
		{"WATCH", CodeNoTable, "watch_table_dropped", true},
		{"WATCH", CodeInternal, "watch_feed_failed", true},
		{"WATCH", CodeInternal, "slot_watch_failed", true},
		{"WATCH", CodeNoTable, "slot_watch_failed", true},
		{"WATCH", CodeOutOfRange, "slot_watch_failed", true},
		{"WATCH", CodeOutcomeUnknown, "slot_watch_failed", true},
		{"WATCH", CodeSlotLost, "slot_watch_failed", true},
		{"WATCH", CodeTimeout, "ack_timeout", true},
		{"WATCH", CodeKilled, "slot_takeover", true},
		{"HELLO", CodeProtocol, "", false},
		{"HELLO", CodeProtocol, "protocol", false},
		{"SET BLOCK", CodeProtocol, "", true},
		{"SET BLOCK", CodeProtocol, "protocol", true},
		{"SET BLOCK", CodeProtocol, "future_reason", false},
		{"WATCH", CodeKilled, "", true},
		{"WATCH", CodeKilled, "killed", true},
		{"SHOW CONNECTIONS", CodeBusy, "reply_budget", false},
		{"SET BLOCK", CodeInvalidArgument, "invalid_argument", false},
		{"SET BLOCK", CodeInvalidArgument, "", false},
		{"SET BLOCK", CodeSyntax, "", false},
		{"SET BLOCK", CodeCancelled, "cancelled", false},
		{"SET BLOCK", CodeCancelled, "", false},
		{"SET BLOCK", CodeBusy, "connection_killed", false},
		{"SET BLOCK", CodeBusy, "", false},
	} {
		t.Run(tc.command+"/"+tc.code+"/"+tc.reason, func(t *testing.T) {
			line := "-ERR " + tc.code
			if tc.reason != "" {
				line += " reason=" + tc.reason
			}
			reply := fakeserver.ReadOne(t, line+" changed diagnostic text\r\n")
			if got := terminalReply(tc.command, reply); got != tc.closes {
				t.Fatalf("closes = %t, want %t", got, tc.closes)
			}
		})
	}
}

func TestTerminalReplyIgnoresAggregateLimitDiagnostic(t *testing.T) {
	for _, prefix := range []string{"", "reason=invalid_argument "} {
		r := fakeserver.ReadOne(t, "-ERR INVALID_ARGUMENT "+prefix+"the parameters of one statement take at most 67117056 bytes together\r\n")
		if terminalReply("SET CHUNK", r) {
			t.Fatal("diagnostic changed connection classification")
		}
	}
}

func TestSelfKillUsesStructuredReplyReason(t *testing.T) {
	for _, tc := range []struct {
		command, reason string
		killed, closes  bool
	}{
		{"KILL", "self_kill", true, true},
		{"KILL", "self_kill", false, false},
		{"KILL", "", true, false},
		{selfKillCommand, "", true, true},
		{selfKillCommand, "future", true, false},
		{"PING", "self_kill", true, false},
	} {
		fields := []string{"killed", testfixture.RespBool(tc.killed), "future", testfixture.RespNull}
		if tc.reason != "" {
			fields = append(fields, "reason", testfixture.RespBulk(tc.reason))
		}
		if got := terminalReply(tc.command, fakeserver.ReadOne(t, testfixture.RespMap(fields...))); got != tc.closes {
			t.Fatalf("%+v: closes = %t", tc, got)
		}
	}
}

func TestUnknownOutcomeMarksOnlyLostRequestsThatMayApply(t *testing.T) {
	lost := connectionErrorf("", nil, "connection closed: EOF")
	marked, ok := unknownOutcome(lost, "SET BLOCK").(*Error)
	if !ok || marked.RetryClass != RetryUnknownOutcome || marked.Command != "SET BLOCK" || lost.RetryClass != "" {
		t.Fatalf("got %+v; the original is %+v", marked, lost)
	}
	for _, err := range []*Error{
		connectionErrorf("SET BLOCK", errNotExecuted, "the server closed the connection"),
		protocolErrorf("PING", "malformed reply"),
		newError(KindServer, PhaseResponse, "PING", "busy", nil),
	} {
		if got := unknownOutcome(err, "PING"); got != error(err) {
			t.Errorf("%v was marked: %v", err, got)
		}
	}
	for command, want := range map[string]bool{"HELLO": false, "AUTH": false, "BEGIN": false, "ROLLBACK": false, "COMMIT": true, "SET BLOCK": true, "PING": true} {
		if got := mayApply(command, false); got != want {
			t.Errorf("%s outside a transaction: got %v", command, got)
		}
	}
	if mayApply("SET BLOCK", true) || !mayApply("COMMIT", true) {
		t.Error("inside a transaction only COMMIT may apply")
	}
}

func TestTypedServerErrorsPreserveGuidance(t *testing.T) {
	for _, tc := range []struct {
		keys, right, table string
	}{
		{"right=WRITE table=world", "WRITE", "world"},
		{"right=MANAGES%20USERS table=", "MANAGES USERS", ""},
	} {
		const message = "denied; ask an administrator to grant this right"
		err := replyError(PhaseResponse, "SET BLOCK", fakeserver.ReadOne(t, "-ERR PERMISSION_DENIED reason=permission_denied "+tc.keys+" "+message+"\r\n"))
		var permission *PermissionDeniedError
		var underlying *Error
		if !errors.As(err, &permission) || !errors.As(err, &underlying) || !errors.Is(err, ErrPermissionDenied) || permission.Right != tc.right || permission.Table != tc.table || underlying.ServerMessage != message || !strings.Contains(err.Error(), "ask an administrator") {
			t.Fatal(err)
		}
	}
	err := replyError(PhaseResponse, "SET CHUNK", Reply{Kind: ReplyError, Code: CodeSchemaMismatch, Message: "current=7 schema changed; DESCRIBE the table and re-encode the chunk"})
	var schema *SchemaMismatchError
	if !errors.As(err, &schema) || schema.Current != 7 || !errors.Is(err, ErrSchemaMismatch) || !strings.Contains(err.Error(), "re-encode the chunk") {
		t.Fatal(err)
	}
}

func TestPermissionDeniedUsesStructuredScope(t *testing.T) {
	for _, tc := range []struct {
		wire, right, table string
		rights             []string
	}{
		{
			"-ERR PERMISSION_DENIED reason=watch_access_lost right=MANAGES%20USERS table= MONITOR or ADMIN on *, and MANAGES USERS for a watch that shows users\r\n",
			"MANAGES USERS", "", []string{"MANAGES USERS"},
		},
		{
			"-ERR PERMISSION_DENIED right=MANAGES%20USERS%20or%20%28BACKUP%20and%20ADMIN%29 table=* authorization syntax can change\r\n",
			"MANAGES USERS or (BACKUP and ADMIN)", "*", []string{"MANAGES USERS", "(BACKUP and ADMIN)"},
		},
		{
			"-ERR PERMISSION_DENIED right=MANAGES%20USERS%20or%20ADMIN%20on%20*%20or%20%28BACKUP%20and%20ADMIN%20on%20table%29 table=land authorization syntax can change\r\n",
			"MANAGES USERS or ADMIN on * or (BACKUP and ADMIN on table)", "land", []string{"MANAGES USERS", "ADMIN on *", "(BACKUP and ADMIN on table)"},
		},
		{
			"-ERR PERMISSION_DENIED MONITOR or ADMIN on *, and MANAGES USERS for a watch that shows users; ask an administrator\r\n",
			"", "", nil,
		},
		{
			"-ERR PERMISSION_DENIED MONITOR or ADMIN on *; ask an administrator\r\n",
			"", "", nil,
		},
	} {
		err := replyError(PhaseResponse, "WATCH", fakeserver.ReadOne(t, tc.wire))
		var denied *PermissionDeniedError
		if !errors.Is(err, ErrPermissionDenied) || !errors.As(err, &denied) ||
			denied.Right != tc.right || denied.Table != tc.table || !slices.Equal(denied.Rights, tc.rights) {
			t.Fatalf("%s: got %+v", tc.wire, denied)
		}
		if tc.right == "" && !strings.Contains(err.Error(), "ask an administrator") {
			t.Fatalf("lost server guidance: %v", err)
		}
	}
}

func TestMalformedPermissionScopeRetainsServerError(t *testing.T) {
	const message = "permission refused; ask an administrator"
	for _, keys := range []string{
		"right=READ%20or%20or%20WRITE table=world",
		"right=READ%20or%20%28WRITE table=world",
		"right=READ%29 table=world",
		"right=READ%20and%20%28%29 table=world",
		"right=READ%20or%20 table=world",
		"right=READ table=not%20a%20table",
	} {
		err := replyError(PhaseResponse, "GET BLOCK", fakeserver.ReadOne(t, "-ERR PERMISSION_DENIED "+keys+" "+message+"\r\n"))
		var denied *PermissionDeniedError
		var underlying *Error
		if !errors.As(err, &denied) || !errors.As(err, &underlying) || !errors.Is(err, ErrPermissionDenied) ||
			denied.Right != "" || denied.Table != "" || denied.Rights != nil ||
			underlying.ServerMessage != message || len(underlying.ServerKeys) != 2 || err.Error() != underlying.Error() {
			t.Fatalf("%s: got %+v", keys, err)
		}
	}
}

func TestEveryServerCodeDecodes(t *testing.T) {
	for code, class := range map[string]RetryClass{
		CodeProtocol: RetryFatal, CodeBadRequest: RetryFatal, CodeAuthRequired: RetryFatal, CodeAuthFailed: RetryFatal,
		CodePermissionDenied: RetryFatal, CodeSyntax: RetryFatal, CodeInvalidArgument: RetryFatal, CodeOutOfRange: RetryFatal,
		CodeNoTable: RetryFatal, CodeTableExists: RetryFatal, CodeUnknownCommand: RetryFatal, CodeCheckFailed: RetryFatal,
		CodeMigrationMismatch: RetryFatal, CodeSlotBusy: RetryFatal, CodeSlotLost: RetryFatal, CodeResyncRequired: RetryFatal,
		CodeCancelled: RetryFatal, CodeTimeout: RetryFatal, CodeKilled: RetryFatal, CodeInternal: RetryFatal,
		CodeVersionMismatch: RetryReread, CodeConditionFailed: RetryReread, CodeSchemaMismatch: RetryReread,
		CodeConflict: RetryRerun,
		CodeBusy:     RetryBackoff, CodeDiskFull: RetryBackoff, CodeRateLimited: RetryBackoff,
		CodeOutcomeUnknown: RetryUnknownOutcome,
	} {
		t.Run(code, func(t *testing.T) {
			err := replyError(PhaseResponse, "SHOW TABLES", Reply{Kind: ReplyError, Code: code, Message: "reason=why current=3 detail"})
			var typed *Error
			if !errors.As(err, &typed) || typed.ServerCode != code || typed.RetryClass != class || typed.Metadata.Reason != "why" {
				t.Fatalf("%v, %+v", err, typed)
			}
			if !IsCode(err, code) || IsCode(err, "OTHER") || !errors.Is(err, ErrServer) {
				t.Fatal("code predicates", err)
			}
			if wantAuth := code == CodeAuthRequired || code == CodeAuthFailed; errors.Is(err, ErrAuth) != wantAuth {
				t.Fatal("ErrAuth", code)
			}
		})
	}
	if IsCode(nil, CodeBusy) || IsCode(errors.New(CodeBusy), CodeBusy) {
		t.Fatal("IsCode matched a non-server error")
	}
}

func TestFoundationErrorKeysAndClasses(t *testing.T) {
	r := fakeserver.ReadOne(t, "-ERR VERSION_MISMATCH current=18446744073709551615 extra=a%20b%3Dc percent=%Q0 reread first\r\n")
	e := replyError(PhaseResponse, "SET BLOCK", r)
	var base *Error
	var mismatch *VersionMismatchError
	if !errors.As(e, &base) || !errors.As(e, &mismatch) || mismatch.Current != math.MaxUint64 || base.RetryClass != RetryReread || base.ServerKeys["extra"] != "a b=c" || base.ServerKeys["percent"] != "%Q0" || base.ServerMessage != "reread first" {
		t.Fatal(e, base)
	}
	for code, want := range map[string]RetryClass{CodeConditionFailed: RetryReread, CodeSchemaMismatch: RetryReread, CodeConflict: RetryRerun, CodeBusy: RetryBackoff, CodeDiskFull: RetryBackoff, CodeRateLimited: RetryBackoff, CodeOutcomeUnknown: RetryUnknownOutcome, CodeMigrationMismatch: RetryFatal, CodeSlotBusy: RetryFatal, CodeCancelled: RetryFatal, CodeTimeout: RetryFatal, CodeKilled: RetryFatal, "FUTURE_CODE": RetryFatal} {
		base := serverError(PhaseResponse, "DO", code, "CONFLICT backoff unknown_outcome")
		if base.RetryClass != want {
			t.Fatal(code, base.RetryClass, want)
		}
	}
	r = fakeserver.ReadOne(t, "-ERR FUTURE_CODE revision=18446744073709551616 connection_id=18446744073709551615 reason=future hello\r\n")
	e = replyError(PhaseResponse, "DO", r)
	if !errors.As(e, &base) || base.Metadata.Revision != nil || base.Metadata.ConnectionID == nil || *base.Metadata.ConnectionID != math.MaxUint64 || base.RetryClass != RetryFatal {
		t.Fatal(e, base)
	}
}

func TestClosingReasonsPreserveUnderlyingDiagnosis(t *testing.T) {
	for _, tc := range []struct {
		command, frame, reason, loginReason, slotReason string
	}{
		{"AUTH", "-ERR AUTH_FAILED reason=auth_failure_limit login_reason=channel_binding future_key=extra%20detail changed wording\r\n",
			"auth_failure_limit", "channel_binding", ""},
		{"WATCH", "-ERR SLOT_LOST reason=slot_watch_failed slot_reason=schema_filter future_key=extra%20detail changed wording\r\n",
			"slot_watch_failed", "", "schema_filter"},
	} {
		r := fakeserver.ReadOne(t, tc.frame)
		if !terminalReply(tc.command, r) {
			t.Fatal(tc.frame)
		}
		err := replyError(PhaseResponse, tc.command, r)
		var typed *Error
		if !errors.As(err, &typed) || typed.Metadata.Reason != tc.reason || typed.Metadata.LoginReason != tc.loginReason ||
			typed.Metadata.SlotReason != tc.slotReason || typed.ServerKeys["future_key"] != "extra detail" {
			t.Fatal(err, typed)
		}
	}

	// Leading diagnostic words do not stand in for structured reasons.
	r := fakeserver.ReadOne(t, "-ERR CONFLICT table_changed diagnostic only\r\n")
	var conflict *ConflictError
	if err := replyError(PhaseResponse, "COMMIT", r); !errors.As(err, &conflict) || conflict.Reason != "" {
		t.Fatal(err, conflict)
	}
}

func TestAuditErrorKeys(t *testing.T) {
	for _, raw := range []string{
		"-ERR OUT_OF_RANGE reason=area_entry_too_large chunk=-1,2,0 required=200 limit=100 extra=a%20b\r\n",
		"-ERR OUT_OF_RANGE reason=returning_limit bound=max_returning_rows limit=65536\r\n",
		"-ERR CHECK_FAILED check=valid_height reason=check_failed\r\n",
		"-ERR INVALID_ARGUMENT reason=feature_disabled feature=write_tags\r\n",
		"-ERR INVALID_ARGUMENT reason=option_value option=client_name\r\n",
		"-ERR INVALID_ARGUMENT reason=no_index columns=chunk.name,height\r\n",
		"-ERR CANCELLED applied=false reason=connection_killed\r\n",
	} {
		reply := fakeserver.ReadOne(t, raw)
		var err *Error
		if !errors.As(replyError(PhaseResponse, "TEST", reply), &err) {
			t.Fatal(raw)
		}
		m := err.Metadata
		switch m.Reason {
		case "area_entry_too_large":
			if m.Chunk != "-1,2,0" || m.Required == nil || *m.Required != 200 || m.Limit == nil || *m.Limit != 100 || err.ServerKeys["extra"] != "a b" {
				t.Fatal(err)
			}
		case "returning_limit":
			if m.Bound != "max_returning_rows" || m.Limit == nil || *m.Limit != 65536 {
				t.Fatal(err)
			}
		case "check_failed":
			if m.Check != "valid_height" {
				t.Fatal(err)
			}
		case "feature_disabled":
			if m.Feature != "write_tags" {
				t.Fatal(err)
			}
		case "option_value":
			if m.Option != "client_name" {
				t.Fatal(err)
			}
		case "no_index":
			if m.Columns != "chunk.name,height" {
				t.Fatal(err)
			}
		case "connection_killed":
			if m.Applied == nil || *m.Applied {
				t.Fatal(err)
			}
		default:
			t.Fatal(err)
		}
	}
}
