package chunkdb_test

import (
	"context"
	"errors"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

// idServer answers HELLO with request IDs and scripts the other statements.
// An empty answer closes the connection, as a lost reply does.
type idServer struct {
	*fakeserver.Server
	mu     sync.Mutex
	script map[string][]string
	seen   []string
	params [][][]byte
}

func newIDServer(t *testing.T, script map[string][]string) *idServer {
	t.Helper()
	s := &idServer{script: script}
	hello := strings.Replace(fakeserver.HelloReplyWith(testfixture.RespNull, "request_ids", "area_writes", "area_copy", "read_only_transactions"),
		testfixture.RespBulk("limits")+"%7\r\n", testfixture.RespBulk("limits")+"%9\r\n"+
			testfixture.RespBulk("request_id_window_ms")+testfixture.RespInt(600000)+
			testfixture.RespBulk("request_id_max_bytes")+testfixture.RespInt(1<<26), 1)
	s.Server = fakeserver.New(t, func(server *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			fakeserver.WriteRaw(conn, hello)
			return
		case "DESCRIBE space":
			fakeserver.WriteRaw(conn, testfixture.ModelDescription(2, false))
			return
		case "ROLLBACK":
			fakeserver.WriteSimple(conn, "OK")
			return
		}
		s.mu.Lock()
		s.seen = append(s.seen, line)
		s.params = append(s.params, server.ParamsOf(conn))
		answers := s.script[line]
		if len(answers) == 0 {
			s.mu.Unlock()
			fakeserver.WriteServerError(conn, "ERR SYNTAX unexpected statement "+line)
			return
		}
		s.script[line] = answers[1:]
		s.mu.Unlock()
		if answers[0] == "" {
			_ = conn.Close()
			return
		}
		fakeserver.WriteRaw(conn, answers[0])
	})
	return s
}

func (s *idServer) expect(t *testing.T, want ...string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Equal(s.seen, want) {
		t.Fatalf("statements = %q, want %q", s.seen, want)
	}
}

func commitMap(txn int64, versions ...string) string {
	return testfixture.RespMap("txn", testfixture.RespInt(txn), "versions", testfixture.RespMap(versions...))
}

func commitStatus(txn int64, versions ...string) string {
	return testfixture.RespMap("txn", testfixture.RespInt(txn), "versions", testfixture.RespMap(versions...), "durability", testfixture.RespBulk("synced"))
}

const (
	idSet       = "SET BLOCK 1 2 IN space n = $1 ID $2"
	idBegin     = "BEGIN ID $1"
	idStaged    = "SET BLOCK 1 2 IN space n = $1"
	showCommit  = "SHOW COMMIT $1"
	ok          = "+OK\r\n"
	unknownSync = "-ERR OUTCOME_UNKNOWN stage=transaction_commit_sync restart the writer\r\n"
)

func setN(ctx context.Context, c *Client, opts ...WriteOption) (uint64, error) {
	return c.SetBlock(ctx, "space", 1, 2, Record{"n": 9}, opts...)
}

func TestCommitReplies(t *testing.T) {
	version := func(n uint64) *uint64 { return &n }
	for _, tc := range []struct {
		name, reply string
		want        CommitResult
		bad         bool
	}{
		{name: "nothing", reply: "_\r\n"},
		{name: "one table", reply: ":42\r\n", want: CommitResult{Version: 42}},
		{name: "several tables", reply: commitMap(7, "terrain", ":42\r\n", "entities", ":15\r\n", "spare", "_\r\n"),
			want: CommitResult{Version: 42, Txn: 7, Versions: map[string]*uint64{"terrain": version(42), "entities": version(15), "spare": nil}}},
		{name: "no txn", reply: testfixture.RespMap("versions", testfixture.RespMap()), bad: true},
		{name: "bad version", reply: commitMap(7, "terrain", "+x\r\n"), bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newIDServer(t, map[string][]string{"BEGIN": {ok, ok}, "COMMIT": {tc.reply, tc.reply}})
			c := newTestClient(t, s.Server, nil)
			fn := func(*Tx) error { return nil }
			got, err := c.TransactionWithResult(t.Context(), fn)
			if tc.bad {
				if !errors.Is(err, ErrProtocol) {
					t.Fatal(err)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("%+v %v", got, err)
			}
			if n, err := c.Transaction(t.Context(), fn); err != nil || n != tc.want.Version {
				t.Fatal(n, err)
			}
		})
	}
}

func TestWriteIDWire(t *testing.T) {
	const full = "SET BLOCK 1 2 IN space n = $1 IF VERSION 4 RETURNING * PUBLISH 'c' $2 TAG $3 ID $4"
	repeated := testfixture.RespMap("applied", testfixture.RespBool(true), "version", testfixture.RespInt(5), "rows", testfixture.RespNull)
	s := newIDServer(t, map[string][]string{
		full:                                {repeated},
		"DELETE BLOCK 1 2 FROM space ID $1": {":6\r\n"},
		"SET CHUNK 0 0 IN space $1 ID $2":   {":7\r\n"},
		"BEGIN TAG $1 ID $2":                {ok},
		"COMMIT":                            {commitMap(3, "space", ":8\r\n")},
		showCommit:                          {commitStatus(3, "space", ":8\r\n"), "_\r\n"},
	})
	c := newTestClient(t, s.Server, nil)
	ctx := t.Context()
	if limits := c.ServerInfo().Limits; limits.RequestIDWindowMS != 600000 || limits.RequestIDMaxBytes != 1<<26 {
		t.Fatalf("%+v", limits)
	}
	id := WithID([]byte("a"))
	result, err := c.SetBlockReturning(ctx, "space", 1, 2, Record{"n": 9}, Returning{}, IfVersion(4), WithPublish("c", []byte("m")), WithTag(nil), id)
	if err != nil || !result.Applied || !result.Repeated || *result.Version != 5 || result.Rows != nil {
		t.Fatalf("%+v %v", result, err)
	}
	if params := s.LastParams(t); len(params) != 4 || string(params[3]) != "a" {
		t.Fatal(params)
	}
	if v, err := c.DeleteBlock(ctx, "space", 1, 2, id); err != nil || v != 6 {
		t.Fatal(v, err)
	}
	schema, err := c.Schema(ctx, "space")
	if err != nil {
		t.Fatal(err)
	}
	if v, err := c.SetChunk(ctx, "space", 0, 0, NewChunk(schema), id); err != nil || v != 7 {
		t.Fatal(v, err)
	}
	commit, err := c.TransactionWithResult(ctx, func(tx *Tx) error {
		for _, write := range []error{
			tx.SetBlock(ctx, "space", 1, 2, Record{"n": 9}, id),
			tx.SetChunkWithOptions(ctx, "space", 0, 0, NewChunk(schema), id),
		} {
			if !errors.Is(write, ErrProtocol) {
				t.Error("a write in a transaction took an ID:", write)
			}
		}
		return nil
	}, TxTag([]byte("t")), TxID([]byte("b")))
	if err != nil || commit.Txn != 3 || commit.Version != 8 {
		t.Fatalf("%+v %v", commit, err)
	}
	status, err := c.ShowCommit(ctx, []byte("b"))
	if err != nil || status == nil || status.Durability != "synced" || !reflect.DeepEqual(status.CommitResult, commit) {
		t.Fatalf("%+v %v", status, err)
	}
	if status, err := c.ShowCommit(ctx, []byte("c")); err != nil || status != nil {
		t.Fatal(status, err)
	}
	if a, b := NewRequestID(), NewRequestID(); len(a) != 16 || slices.Equal(a, b) {
		t.Fatal(a, b)
	}
}

func TestRequestIDValidation(t *testing.T) {
	s := newIDServer(t, nil)
	c := newTestClient(t, s.Server, nil)
	ctx := t.Context()
	fn := func(*Tx) error { return nil }
	for name, call := range map[string]func() error{
		"nil ID":              func() error { _, err := setN(ctx, c, WithID(nil)); return err },
		"long ID":             func() error { _, err := setN(ctx, c, WithID(make([]byte, 65))); return err },
		"retries without ID":  func() error { _, err := setN(ctx, c, WithIDRetries(1)); return err },
		"empty lookup":        func() error { _, err := c.ShowCommit(ctx, nil); return err },
		"tx without ID":       func() error { _, err := c.Transaction(ctx, fn, TxIDRetries(1)); return err },
		"read-only with ID":   func() error { _, err := c.Transaction(ctx, fn, TxReadOnly(), TxID([]byte("a"))); return err },
		"SET CHUNKS with ID":  func() error { _, err := c.SetChunks(ctx, "space", nil, WithID([]byte("a"))); return err },
		"transaction long ID": func() error { _, err := c.Transaction(ctx, fn, TxID(make([]byte, 65))); return err },
	} {
		if err := call(); !errors.Is(err, ErrProtocol) {
			t.Errorf("%s: %v", name, err)
		}
	}
	s.expect(t)

	// A server without the capability is refused before the statement.
	old := fakeserver.NewModelServer(t, 2, false)
	c = newTestClient(t, old, nil)
	_, write := setN(ctx, c, WithID([]byte("a")))
	_, tx := c.Transaction(ctx, fn, TxID([]byte("a")))
	_, lookup := c.ShowCommit(ctx, []byte("a"))
	for _, err := range []error{write, tx, lookup} {
		if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "request_ids") {
			t.Error(err)
		}
	}
	if v, err := setN(ctx, c); err != nil || v != 8 {
		t.Fatal(v, err)
	}
	for _, line := range old.Commands() {
		if strings.Contains(line, "ID $") || strings.Contains(line, "SHOW COMMIT") {
			t.Fatal(line)
		}
	}
}

func TestWriteIDRepeats(t *testing.T) {
	const mismatch = "-ERR VERSION_MISMATCH current=9 moved\r\n"
	for _, tc := range []struct {
		name    string
		answers []string
		retries int
		sent    int
		version uint64
		check   func(error) bool
	}{
		{name: "never by default", answers: []string{""}, sent: 1,
			check: func(err error) bool { return errors.Is(err, ErrConnection) }},
		{name: "lost reply", answers: []string{"", ":5\r\n"}, retries: 3, sent: 2, version: 5},
		{name: "unknown outcome", answers: []string{unknownSync, "", ":5\r\n"}, retries: 3, sent: 3, version: 5},
		{name: "waits", answers: []string{"", "-ERR CONFLICT reason=duration busy\r\n", "-ERR RATE_LIMITED reason=statements_per_sec retry_after_ms=1 wait\r\n", ":5\r\n"},
			retries: 3, sent: 4, version: 5},
		{name: "exhausted", answers: []string{"", unknownSync, unknownSync}, retries: 2, sent: 3,
			check: func(err error) bool { return errors.Is(err, ErrConnection) }},
		{name: "settled refusal", answers: []string{"", mismatch}, retries: 3, sent: 2,
			check: func(err error) bool { return errors.Is(err, ErrVersionMismatch) }},
		{name: "reused", answers: []string{"-ERR INVALID_ARGUMENT reason=id_reused other request\r\n"}, retries: 3, sent: 1,
			check: func(err error) bool { return IsReason(err, ReasonIDReused) }},
		{name: "refusal proves nothing", answers: []string{"", "-ERR PERMISSION_DENIED right=WRITE table=space no\r\n"}, retries: 3, sent: 2,
			check: func(err error) bool { return errors.Is(err, ErrConnection) && errors.Is(err, ErrPermissionDenied) }},
		{name: "first refusal", answers: []string{"-ERR BUSY reason=reply_budget later\r\n"}, retries: 3, sent: 1,
			check: func(err error) bool { return IsCode(err, CodeBusy) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newIDServer(t, map[string][]string{idSet: tc.answers})
			c := newTestClient(t, s.Server, nil)
			version, err := setN(t.Context(), c, WithID([]byte("a")), WithIDRetries(tc.retries))
			if tc.check == nil && err != nil || tc.check != nil && !tc.check(err) || version != tc.version {
				t.Fatal(version, err)
			}
			s.expect(t, slices.Repeat([]string{idSet}, tc.sent)...)
			for _, params := range s.params {
				if !reflect.DeepEqual(params, s.params[0]) {
					t.Fatal("a repeat changed its parameters")
				}
			}
			var typed *Error
			if errors.Is(err, ErrConnection) && (!errors.As(err, &typed) || typed.RetryClass != RetryUnknownOutcome) {
				t.Fatal("the unknown outcome was lost:", err)
			}
		})
	}
}

func TestIDRepeatsNeedOneDirectory(t *testing.T) {
	c, err := NewClient(Options{Addresses: []string{"127.0.0.1:1", "127.0.0.1:2"}, Table: "space"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fn := func(*Tx) error { return nil }
	if _, err := c.Transaction(t.Context(), fn, TxID([]byte("a")), TxIDRetries(1)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestTransactionIDSettles(t *testing.T) {
	applied := commitStatus(3, "space", ":8\r\n")
	committed := commitMap(3, "space", ":8\r\n")
	run := []string{idBegin, idStaged, "COMMIT"}
	for _, tc := range []struct {
		name    string
		commits []string
		lookups []string
		retries int
		want    []string
		calls   int
		check   func(error) bool
	}{
		{name: "never by default", commits: []string{""}, want: run, calls: 1,
			check: func(err error) bool { return errors.Is(err, ErrConnection) }},
		{name: "applied", commits: []string{""}, lookups: []string{applied}, retries: 2, want: slices.Concat(run, []string{showCommit}), calls: 1},
		{name: "recovering", commits: []string{unknownSync}, lookups: []string{unknownSync, applied}, retries: 2,
			want: slices.Concat(run, []string{showCommit, showCommit}), calls: 1},
		{name: "not applied", commits: []string{"", committed}, lookups: []string{"_\r\n"}, retries: 2,
			want: slices.Concat(run, []string{showCommit}, run), calls: 2},
		{name: "applied after the lookup", commits: []string{"", "-ERR INVALID_ARGUMENT reason=id_reused other\r\n"}, lookups: []string{"_\r\n", applied}, retries: 2,
			want: slices.Concat(run, []string{showCommit}, run, []string{showCommit}), calls: 2},
		{name: "exhausted", commits: []string{""}, lookups: []string{unknownSync}, retries: 1,
			want: slices.Concat(run, []string{showCommit}), calls: 1,
			check: func(err error) bool {
				var typed *Error
				return errors.As(err, &typed) && typed.RetryClass == RetryUnknownOutcome && errors.Is(err, ErrConnection)
			}},
		{name: "conflict keeps the ID", commits: []string{"-ERR CONFLICT reason=chunk_changed moved\r\n", committed}, want: slices.Concat(run, run), calls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newIDServer(t, map[string][]string{
				idBegin: {ok, ok}, idStaged: {"_\r\n", "_\r\n"}, "COMMIT": tc.commits, showCommit: tc.lookups,
			})
			c := newTestClient(t, s.Server, nil)
			calls := 0
			result, err := c.TransactionWithResult(t.Context(), func(tx *Tx) error {
				calls++
				return tx.SetBlock(t.Context(), "space", 1, 2, Record{"n": calls})
			}, TxID([]byte("a")), TxIDRetries(tc.retries))
			if tc.check != nil {
				if !tc.check(err) {
					t.Fatal(err)
				}
			} else if err != nil || result.Version != 8 || result.Txn != 3 {
				t.Fatalf("%+v %v", result, err)
			}
			if calls != tc.calls {
				t.Fatal("calls:", calls)
			}
			s.expect(t, tc.want...)
		})
	}
}

// COMMIT compares every statement of a repeat, so the client's schema cache
// must not change them.
func TestTransactionIDStatementsIgnoreTheCache(t *testing.T) {
	s := newIDServer(t, map[string][]string{
		idBegin: {ok, ok}, idStaged: {"_\r\n", "_\r\n", "_\r\n", "_\r\n"}, "COMMIT": {commitMap(3), commitMap(3)},
	})
	c := newTestClient(t, s.Server, nil)
	for range 2 {
		if _, err := c.Transaction(t.Context(), func(tx *Tx) error {
			for range 2 {
				if err := tx.SetBlock(t.Context(), "space", 1, 2, Record{"n": 9}); err != nil {
					return err
				}
			}
			return nil
		}, TxID([]byte("a"))); err != nil {
			t.Fatal(err)
		}
	}
	run := []string{idBegin, "DESCRIBE space", idStaged, idStaged, "COMMIT"}
	if got := s.Commands(); !slices.Equal(got, slices.Concat([]string{"HELLO 3"}, run, run)) {
		t.Fatal(got)
	}
}

func TestErrorReasons(t *testing.T) {
	for _, reason := range []string{ReasonIDTranscript, ReasonGroupRequired, ReasonGroupIncomplete, ReasonGroupPosition, ReasonSplitTransactions} {
		c := newTestClient(t, fakeserver.New(t, fakeserver.RespondWith("-ERR INVALID_ARGUMENT reason="+reason+" text\r\n")), nil)
		if _, err := c.Do(t.Context(), "APPLY $1", []byte("x")); !IsReason(err, reason) || IsReason(err, "text") {
			t.Error(reason, err)
		}
	}
	c := newTestClient(t, fakeserver.New(t, fakeserver.RespondWith("-ERR SLOT_LOST reason=slot_watch_failed slot_reason=slot_dropped gone\r\n")), nil)
	if _, err := c.Do(t.Context(), "SHOW SLOTS world"); !IsReason(err, ReasonSlotDropped) || !IsCode(err, CodeSlotLost) {
		t.Error(err)
	}
}

// The repeats of a write with an ID follow the leader of a managed group.
func TestManagedWriteIDRepeatFollowsLeader(t *testing.T) {
	g := &testGroup{monitor: true}
	var mu sync.Mutex
	var got []string
	g.handle = func(id string, conn net.Conn, statement string) bool {
		if !strings.HasPrefix(statement, "SET BLOCK") {
			return false
		}
		mu.Lock()
		got = append(got, id+" "+statement)
		first := len(got) == 1
		mu.Unlock()
		switch {
		case first:
			g.term.Store(2)
			fakeserver.WriteServerError(conn, "ERR OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed unknown")
		case id == "a":
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=not_leader leader_id=b leader_endpoint=chunks://"+g.b.Addr()+"/ moved")
		default:
			fakeserver.WriteRaw(conn, ":12\r\n")
		}
		return true
	}
	g.start(t)
	c := g.connect(t)
	version, err := c.SetBlock(t.Context(), "world", 0, 0, Record{"id": 1}, WithID([]byte("a")), WithIDRetries(3))
	if err != nil || version != 12 {
		t.Fatal(version, err, got)
	}
	const line = "SET BLOCK 0 0 IN world id = $1 ID $2"
	if want := []string{"a " + line, "b " + line}; !slices.Equal(got, want) {
		t.Fatal(got)
	}
}
