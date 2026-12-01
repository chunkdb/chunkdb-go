package chunkdb_test

import (
	"errors"
	"math"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestMigrateStatementsAndPool(t *testing.T) {
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, command string) {
		if strings.Contains(command, "'second'") {
			fakeserver.WriteSimple(conn, "skipped")
		} else {
			fakeserver.WriteSimple(conn, "applied")
		}
	}))
	c := newTestClient(t, s, nil)
	steps := []Migration{{Name: "first", Statement: " \tCREATE TABLE world (v u8) CHUNK 2 x 2\t "}, {Name: "second", Statement: "ALTER  TABLE world ADD COLUMN label text(16) NULL"}}
	want := []MigrationResult{{Name: "first", Status: "applied"}, {Name: "second", Status: "skipped"}}
	got, err := c.Migrate(t.Context(), steps)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	commands := s.Commands()
	if !reflect.DeepEqual(commands[1:], []string{"MIGRATE 'first' CREATE TABLE world (v u8) CHUNK 2 x 2", "MIGRATE 'second' ALTER  TABLE world ADD COLUMN label text(16) NULL"}) {
		t.Fatal(commands)
	}
	p, err := NewPool(PoolOptions{Options: Options{URI: s.URI("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if got, err := p.Migrate(t.Context(), steps); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	if s.AcceptedConns() != 2 {
		t.Fatal("pool did not reuse its leased connection", s.AcceptedConns())
	}
}

func TestMigrateStopsAndPreservesMismatch(t *testing.T) {
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, command string) {
		if strings.Contains(command, "'changed'") {
			fakeserver.WriteServerError(conn, "ERR MIGRATION_MISMATCH migration 'changed' has a different statement")
		} else {
			fakeserver.WriteSimple(conn, "applied")
		}
	}))
	c := newTestClient(t, s, nil)
	got, err := c.Migrate(t.Context(), []Migration{{Name: "first", Statement: "DROP TABLE old"}, {Name: "changed", Statement: "DROP TABLE world"}, {Name: "later", Statement: "DROP TABLE later"}})
	var step *MigrationError
	var underlying *Error
	var transaction *ConflictError
	if !reflect.DeepEqual(got, []MigrationResult{{Name: "first", Status: "applied"}}) || !errors.As(err, &step) || step.Index != 1 || step.Name != "changed" || errors.Is(err, ErrConflict) || !errors.Is(err, ErrServer) || !errors.As(err, &underlying) || underlying.ServerCode != CodeMigrationMismatch || underlying.RetryClass != RetryFatal || errors.As(err, &transaction) {
		t.Fatal(got, err)
	}
	if len(s.Commands()) != 3 || strings.Contains(s.LastCommand(t), "later") {
		t.Fatal(s.Commands())
	}
}

func TestMigrateStopsAfterTransportOrValidationFailure(t *testing.T) {
	for _, transport := range []bool{false, true} {
		s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, command string) {
			if strings.Contains(command, "'failed'") {
				conn.Close()
				return
			}
			fakeserver.WriteSimple(conn, "applied")
		}))
		c := newTestClient(t, s, nil)
		second := Migration{Name: "failed", Statement: "DROP TABLE other"}
		wantErr := ErrConnection
		wantCommands := 3
		if !transport {
			second.Statement = "DROP TABLE other\n"
			wantErr = ErrProtocol
			wantCommands = 2
		}
		got, err := c.Migrate(t.Context(), []Migration{{Name: "first", Statement: "DROP TABLE world"}, second, {Name: "later", Statement: "DROP TABLE later"}})
		var failed *MigrationError
		if !reflect.DeepEqual(got, []MigrationResult{{Name: "first", Status: "applied"}}) || !errors.Is(err, wantErr) || !errors.As(err, &failed) || failed.Index != 1 || failed.Name != "failed" || len(s.Commands()) != wantCommands {
			t.Fatal(got, err, s.Commands())
		}
	}
}

func TestMigrateRejectsInvalidStepBeforeSending(t *testing.T) {
	invalid := []Migration{{Name: "", Statement: "DROP TABLE world"}, {Name: "Upper", Statement: "DROP TABLE world"}, {Name: "bad'name", Statement: "DROP TABLE world"}, {Name: strings.Repeat("a", 64), Statement: "DROP TABLE world"}, {Name: "valid", Statement: " \t"}, {Name: "valid", Statement: "\nDROP TABLE world"}, {Name: "valid", Statement: "DROP TABLE world\r"}, {Name: "valid", Statement: "DROP TABLE world\x00"}}
	for _, step := range invalid {
		c, err := NewClient(Options{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Migrate(t.Context(), []Migration{step, {Name: "later", Statement: "DROP TABLE later"}})
		var named *MigrationError
		if len(got) != 0 || !errors.Is(err, ErrProtocol) || !errors.As(err, &named) || named.Index != 0 || named.Name != step.Name {
			t.Fatal(step, got, err)
		}
		c.Close()
	}
}

func TestMigrateMalformedRepliesAndEmptyList(t *testing.T) {
	for _, frame := range []string{"+OK\r\n", "+APPLIED\r\n", testfixture.RespBulk("applied"), testfixture.RespNull} {
		s := fakeserver.New(t, fakeserver.RespondWith(frame))
		c := newTestClient(t, s, nil)
		got, err := c.Migrate(t.Context(), []Migration{{Name: "first", Statement: "DROP TABLE world"}, {Name: "later", Statement: "DROP TABLE later"}})
		if len(got) != 0 || !errors.Is(err, ErrProtocol) || len(s.Commands()) != 2 {
			t.Fatal(got, err, s.Commands())
		}
	}
	c, _ := NewClient(Options{})
	defer c.Close()
	if got, err := c.Migrate(t.Context(), nil); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	p, _ := NewPool(PoolOptions{MaxConnections: 1})
	defer p.Close()
	if got, err := p.Migrate(t.Context(), nil); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	p.Close()
	got, err := p.Migrate(t.Context(), []Migration{{Name: "first", Statement: "DROP TABLE world"}})
	var named *MigrationError
	if len(got) != 0 || !errors.Is(err, ErrClosed) || !errors.As(err, &named) || named.Name != "first" || named.Index != 0 {
		t.Fatal(got, err)
	}
}

func TestMigrationUnitAndApplyReplies(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, statement string) {
		if strings.HasPrefix(statement, "MIGRATE") {
			fakeserver.WriteSimple(conn, "applied")
		} else {
			fakeserver.WriteSimple(conn, "skipped")
		}
	}))
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	result, err := c.MigrateUnit(ctx, "upgrade", " ALTER TABLE world ADD COLUMN title text(12) DEFAULT 'a;b' ", "ALTER TABLE world ADD COLUMN v u8")
	if err != nil || result != (MigrationResult{Name: "upgrade", Status: "applied"}) || server.LastCommand(t) != "MIGRATE 'upgrade' ALTER TABLE world ADD COLUMN title text(12) DEFAULT 'a;b'; ALTER TABLE world ADD COLUMN v u8" {
		t.Fatal(result, err, server.LastCommand(t))
	}
	applied, err := c.ApplyProgress(ctx, Position{Epoch: testfixture.WatchEpoch, Revision: math.MaxUint64})
	params := server.LastParams(t)
	if err != nil || applied != ApplySkipped || server.LastCommand(t) != "APPLY $1" || len(params) != 1 ||
		string(params[0]) != testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), "(18446744073709551615\r\n") {
		t.Fatal(applied, err, params)
	}
}

func TestGuardClauses(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, _ string) { fakeserver.WriteSimple(conn, "OK") }))
	client := newTestClient(t, server, nil)
	ctx := t.Context()
	spec := TableSpec{Columns: []ColumnDef{{Name: "v", Type: TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2}
	column := ColumnDef{Name: "c", Type: TypeUint(8)}
	for _, step := range []struct {
		run  func(...Guard) error
		bare string
		want Guard
	}{
		{func(g ...Guard) error { return client.CreateTable(ctx, "t", spec, g...) }, "CREATE TABLE t (v u8) CHUNK 2 x 2", IfNotExists},
		{func(g ...Guard) error { return client.DropTable(ctx, "t", g...) }, "DROP TABLE t", IfExists},
		{func(g ...Guard) error { return client.AddColumn(ctx, "t", column, g...) }, "ALTER TABLE t ADD COLUMN c u8", IfNotExists},
		{func(g ...Guard) error { return client.DropColumn(ctx, "t", "c", g...) }, "ALTER TABLE t DROP COLUMN c", IfExists},
		{func(g ...Guard) error { return client.AddChunkColumn(ctx, "t", column, g...) }, "ALTER TABLE t ADD CHUNK COLUMN c u8", IfNotExists},
		{func(g ...Guard) error { return client.DropChunkColumn(ctx, "t", "c", g...) }, "ALTER TABLE t DROP CHUNK COLUMN c", IfExists},
		{func(g ...Guard) error { return client.CreateUser(ctx, "bot", "secret", CreateUserOptions{}, g...) }, "CREATE USER bot VERIFIER $1", IfNotExists},
		{func(g ...Guard) error { return client.DropUser(ctx, "bot", g...) }, "DROP USER bot", IfExists},
		{func(g ...Guard) error { return client.DropSlot(ctx, "t", "consumer", g...) }, "DROP SLOT 'consumer' ON t", IfExists},
	} {
		if err := step.run(); err != nil {
			t.Fatal(err)
		}
		if got := server.LastCommand(t); got != step.bare {
			t.Fatalf("got %q, want %q", got, step.bare)
		}
		if err := step.run(step.want); err != nil {
			t.Fatal(err)
		}
		verb, rest := guardedParts(step.bare)
		if got, want := server.LastCommand(t), verb+" "+string(step.want)+" "+rest; got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		other := IfExists
		if step.want == IfExists {
			other = IfNotExists
		}
		sent := len(server.Commands())
		for _, wrong := range [][]Guard{{other}, {step.want, step.want}, {Guard("IF MAYBE")}} {
			if err := step.run(wrong...); !errors.Is(err, ErrProtocol) {
				t.Fatalf("%s with %q: %v", step.bare, wrong, err)
			}
		}
		if len(server.Commands()) != sent {
			t.Fatalf("%s: a refused guard sent a statement", step.bare)
		}
	}
}

// guardedParts splits a statement where its guard goes: after the object
// keyword of the verb.
func guardedParts(statement string) (string, string) {
	for _, verb := range []string{"ALTER TABLE t ADD CHUNK COLUMN", "ALTER TABLE t DROP CHUNK COLUMN", "ALTER TABLE t ADD COLUMN",
		"ALTER TABLE t DROP COLUMN", "CREATE TABLE", "DROP TABLE", "CREATE USER", "DROP USER", "DROP SLOT"} {
		if len(statement) > len(verb) && statement[:len(verb)+1] == verb+" " {
			return verb, statement[len(verb)+1:]
		}
	}
	return statement, ""
}

// schemaServer answers DESCRIBE with the current columns of a table whose
// column h a test can change.
type schemaServer struct {
	mu       sync.Mutex
	hType    string
	version  int64
	describe int
	sets     int
}

func (s *schemaServer) handle(_ *fakeserver.Server, conn net.Conn, command string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch routing.Command(command) {
	case "HELLO":
		fakeserver.AnswerHello(conn, command)
	case "DESCRIBE":
		s.describe++
		fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", s.version, []string{
			testfixture.FakeColumn(1, "id", "u10", false, false, testfixture.RespNull),
			testfixture.FakeColumn(2, "h", s.hType, false, false, testfixture.RespNull),
		}))
	case "SET BLOCK":
		s.sets++
		if s.hType == "f64" && strings.Contains(command, "h = $") && s.describe == 1 {
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT $1 for column h (f64) must be 8 bytes, got 4")
			return
		}
		fakeserver.WriteRaw(conn, testfixture.RespInt(9))
	case "ALTER TABLE":
		fakeserver.WriteSimple(conn, "OK")
	default:
		fakeserver.WriteServerError(conn, "ERR SYNTAX unexpected")
	}
}

func TestClientSetBlockRetriesOnceAfterAWrongSize(t *testing.T) {
	fake := &schemaServer{hType: "f32", version: 1}
	server := fakeserver.New(t, fake.handle)
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	if _, err := client.SetBlock(ctx, "world", 0, 0, Record{"h": 1.5}); err != nil {
		t.Fatalf("SetBlock: %v", err)
	}
	// Another client widens h to f64; this client's schema is now stale.
	fake.mu.Lock()
	fake.hType, fake.version = "f64", 2
	fake.mu.Unlock()

	version, err := client.SetBlock(ctx, "world", 0, 0, Record{"h": 2.5})
	if err != nil || version != 9 {
		t.Fatalf("got %d, %v; want the retried write's version", version, err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.describe != 2 || fake.sets != 3 {
		t.Fatalf("got %d DESCRIBE and %d SET BLOCK, want 2 and 3", fake.describe, fake.sets)
	}
	if params := server.LastParams(t); len(params) != 1 || len(params[0]) != 8 {
		t.Fatalf("got parameters %v, want one f64", params)
	}
}

func TestClientForgetsSchemaAfterTableStatements(t *testing.T) {
	fake := &schemaServer{hType: "f32", version: 1}
	server := fakeserver.New(t, fake.handle)
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	describes := func() int {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return fake.describe
	}
	if _, err := client.Schema(ctx, "world"); err != nil {
		t.Fatalf("Schema: %v", err)
	}
	if _, err := client.Schema(ctx, "world"); err != nil || describes() != 1 {
		t.Fatalf("got %v and %d DESCRIBE, want the cached schema", err, describes())
	}
	if err := client.AlterColumnType(ctx, "world", "h", TypeF64(), ConvertNone); err != nil {
		t.Fatalf("AlterColumnType: %v", err)
	}
	if _, err := client.Schema(ctx, "world"); err != nil || describes() != 2 {
		t.Fatalf("got %v and %d DESCRIBE, want a fresh schema after ALTER", err, describes())
	}
	if _, err := client.Do(ctx, "alter table world set checkpoint_updates = 1"); err != nil {
		t.Fatalf("Do: %v", err)
	}
	if _, err := client.Schema(ctx, "world"); err != nil || describes() != 3 {
		t.Fatalf("got %v and %d DESCRIBE, want a fresh schema after ALTER through Do", err, describes())
	}
	if _, err := client.Describe(ctx, "world"); err != nil || describes() != 4 {
		t.Fatalf("got %v and %d DESCRIBE, want Describe to ask the server", err, describes())
	}
}

func TestCreateTableChecksWire(t *testing.T) {
	const want = "CREATE TABLE IF NOT EXISTS world (n u8 CHECK (n < 100)) CHECK n_nonzero (n > 0)"
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, c net.Conn, line string) {
		if line != want {
			t.Errorf("got %q, want %q", line, want)
		}
		fakeserver.WriteSimple(c, "OK")
	}))
	c := newTestClient(t, s, nil)
	err := c.CreateTable(t.Context(), "world", TableSpec{
		Columns: []ColumnDef{{Name: "n", Type: TypeUint(8), Checks: []Check{{Expression: "n < 100"}}}},
		Checks:  []Check{{Name: "n_nonzero", Expression: "n > 0"}},
	}, IfNotExists)
	if err != nil {
		t.Fatal(err)
	}
}

func TestPrefixedIndexAndBuildProgressWire(t *testing.T) {
	ready := testfixture.RespMap("name", testfixture.RespBulk("by_n"), "column", testfixture.RespBulk("n"), "prefix", "_\r\n",
		"state", testfixture.RespBulk("ready"))
	building := testfixture.RespMap("name", testfixture.RespBulk("by_label"), "column", testfixture.RespBulk("label"), "prefix", ":2\r\n",
		"state", testfixture.RespBulk("building"), "chunks_done", ":7\r\n", "chunks_total", ":9\r\n", "future", "_\r\n")
	description := testfixture.ModelDescription(2, false)
	n := testfixture.FakeColumn(1, "n", "u8", false, false, ":0\r\n")
	label := testfixture.FakeColumn(2, "label", "text(16)", true, false, "_\r\n")
	description = strings.Replace(description, testfixture.RespArray(n), testfixture.RespArray(n, label), 1)
	description = strings.Replace(description, "%9\r\n", "%10\r\n", 1) +
		testfixture.RespBulk("indexes") + testfixture.RespArray(ready, building)
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, c net.Conn, line string) {
		switch line {
		case "CREATE INDEX IF NOT EXISTS by_label ON space (label PREFIX 2)":
			fakeserver.WriteSimple(c, "OK")
		case "DESCRIBE space":
			fakeserver.WriteRaw(c, description)
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(c, "unexpected")
		}
	}))
	c := newTestClient(t, s, nil)
	if err := c.CreateIndexWithOptions(t.Context(), "space", "by_label", "label", IndexOptions{Prefix: 2}, IfNotExists); err != nil {
		t.Fatal(err)
	}
	schema, err := c.Describe(t.Context(), "space")
	want := []IndexDef{
		{Name: "by_n", Column: "n", State: "ready"},
		{Name: "by_label", Column: "label", Prefix: 2, State: "building", ChunksDone: 7, ChunksTotal: 9},
	}
	if err != nil || !reflect.DeepEqual(schema.Indexes, want) {
		t.Fatal(schema, err)
	}
}
