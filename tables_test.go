package chunkdb

import (
	"errors"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestChunkModelDescribeGeometryBounds(t *testing.T) {
	base := readOne(t, describeReply("t", 7, []string{testfixture.FakeColumn(1, "n", "u8", false, false, testfixture.RespInt(0))}))
	base = replaceMapValue(base, "dims", readOne(t, testfixture.RespInt(3)))
	base = replaceMapValue(base, "chunk", readOne(t, testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2), testfixture.RespInt(2))))
	base = replaceMapValue(base, "large", readOne(t, testfixture.RespArray(testfixture.RespInt(1000000), testfixture.RespInt(8), testfixture.RespInt(9))))
	schema, err := parseSchema(base)
	if err != nil || schema.BlockCount() != 8 || schema.LargeWidth != 1000000 || schema.LargeDepth != 9 {
		t.Fatalf("valid geometry %+v: %v", schema, err)
	}
	for _, tc := range []struct{ name, field, wire string }{
		{"chunk axis", "chunk", testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2), testfixture.RespInt(4097))},
		{"chunk product", "chunk", testfixture.RespArray(testfixture.RespInt(4096), testfixture.RespInt(4096), testfixture.RespInt(2))},
		{"large axis", "large", testfixture.RespArray(testfixture.RespInt(1000001), testfixture.RespInt(8), testfixture.RespInt(9))},
		{"large depth", "large", testfixture.RespArray(testfixture.RespInt(8), testfixture.RespInt(8), testfixture.RespInt(1000001))},
		{"missing depth", "chunk", testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2))},
		{"zero depth", "chunk", testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2), testfixture.RespInt(0))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseSchema(replaceMapValue(base, tc.field, readOne(t, tc.wire))); !errors.Is(err, ErrProtocol) {
				t.Fatalf("malformed geometry accepted: %v", err)
			}
		})
	}
}

func TestURITable(t *testing.T) {
	for path, want := range map[string]string{"/": "", "": "", "/terrain": "terrain"} {
		got, err := URI{Path: path}.Table()
		if err != nil || got != want {
			t.Fatalf("Table(%q) = %q, %v; want %q", path, got, err, want)
		}
	}
	if _, err := TableFromPath("/a/b"); !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v, want a connection error for a two-segment path", err)
	}
	if _, err := NewClient(Options{URI: "chunk://h:1/a/b"}); err == nil {
		t.Fatal("NewClient accepted a two-segment path")
	}
}

func TestTableStatementTarget(t *testing.T) {
	cases := map[string]string{
		"CREATE TABLE land (id u8) CHUNK 4 x 4":                "land",
		"create table land(id u8) CHUNK 4 x 4":                 "land",
		"ALTER TABLE world DROP COLUMN d":                      "world",
		"DROP TABLE world":                                     "world",
		"DROP TABLE IF EXISTS world":                           "world",
		"drop table if exists world":                           "world",
		"CREATE TABLE IF NOT EXISTS land (id u8) CHUNK 4 x 4":  "land",
		"create table if not exists land(id u8)":               "land",
		"MIGRATE 'm1' DROP TABLE IF EXISTS world":              "world",
		"MIGRATE 'm2' CREATE TABLE IF NOT EXISTS land (id u8)": "land",
		"ALTER TABLE world ADD COLUMN IF NOT EXISTS d u8":      "world",
		"DROP TABLE IF world":                                  "",
		"CREATE TABLE IF EXISTS land (id u8)":                  "",
		"DROP TABLE IF NOT world":                              "",
		"CREATE TABLE IF EXISTS x land (id u8)":                "",
		"DROP TABLE IF EXISTS":                                 "",
		"DESCRIBE world":                                       "",
		"DROP COLUMN x y":                                      "",
	}
	for statement, want := range cases {
		var targets []string
		if want != "" {
			targets = []string{want}
		}
		if got := tableStatementTargets(statement); !slices.Equal(got, targets) {
			t.Fatalf("%q: got %q, want %q", statement, got, targets)
		}
	}
}

func TestDoInvalidatesEveryAffectedTableSchema(t *testing.T) {
	restored := func(table string) string {
		return testfixture.RespMap("table", testfixture.RespBulk(table), "epoch", testfixture.RespBulk(replacementWatchEpoch),
			"parent_epoch", testfixture.RespBulk(testfixture.WatchEpoch), "fork_revision", testfixture.RespInt(10), "files", testfixture.RespInt(2), "bytes", testfixture.RespInt(4096))
	}
	for _, tc := range []struct {
		statement string
		reply     string
		forgotten []string
	}{
		{"ALTER TABLE world RENAME TO land", "+OK\r\n", []string{"world", "land"}},
		{"SWAP TABLES world,land", "+OK\r\n", []string{"world", "land"}},
		{"RESTORE TABLE world FROM 'backup AS unused''; path' AS land", restored("land"), []string{"land"}},
		{"RESTORE TABLE world FROM 'backup AS land'", restored("world"), []string{"world"}},
		{"RECOVER TABLE world", "+OK\r\n", []string{"world"}},
		{"MIGRATE 'two_steps' GRANT WRITE ON world TO bob; ALTER TABLE world ADD COLUMN note text(64) DEFAULT 'a; DROP TABLE unused'", "+applied\r\n", []string{"world"}},
	} {
		t.Run(tc.statement, func(t *testing.T) {
			server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, statement string) {
				if statement == tc.statement {
					writeRaw(conn, tc.reply)
					return
				}
				genericHandler(s, conn, statement)
			}))
			c := newTestClient(t, server, nil)
			tables := []string{"world", "land", "unused"}
			for _, table := range tables {
				if _, err := c.Schema(t.Context(), table); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := c.Do(t.Context(), tc.statement); err != nil {
				t.Fatal(err)
			}
			for _, table := range tables {
				if got, want := c.cachedSchema(table) == nil, slices.Contains(tc.forgotten, table); got != want {
					t.Errorf("schema for %q forgotten = %t, want %t", table, got, want)
				}
			}
		})
	}
}

func TestSwapCannotBeUndoneByALateDescribe(t *testing.T) {
	for _, staleMissing := range []bool{false, true} {
		name := "old schema"
		if staleMissing {
			name = "old NO_TABLE"
		}
		t.Run(name, func(t *testing.T) {
			var swapped atomic.Bool
			server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, command string) {
				switch command {
				case "DESCRIBE world":
					switch {
					case swapped.Load():
						writeRaw(conn, epochDescription(replacementWatchEpoch, 1, "new"))
					case staleMissing:
						writeServerError(conn, "ERR NO_TABLE reason=no_table table does not exist")
					default:
						writeRaw(conn, epochDescription(testfixture.WatchEpoch, 1, "old"))
					}
				case "SWAP TABLES world, land":
					swapped.Store(true)
					writeSimple(conn, "OK")
				}
			}))
			c := newTestClient(t, server, func(opts *Options) { opts.PipelineDepth = 2 })
			ctx := t.Context()
			generation := c.beginSchemaFetch("world")
			reply, err := c.call(ctx, "DESCRIBE world", nil)
			// Let SWAP and a new DESCRIBE finish before publishing the old response.
			if _, swapErr := c.Do(ctx, "SWAP TABLES world, land"); swapErr != nil {
				t.Fatal(swapErr)
			}
			fresh, freshErr := c.Schema(ctx, "world")
			if freshErr != nil || fresh.Epoch != replacementWatchEpoch {
				t.Fatalf("fresh schema: %+v, %v", fresh, freshErr)
			}
			stale, staleErr := c.keepSchema("world", generation, reply, err)
			if staleMissing {
				if !IsCode(staleErr, CodeNoTable) {
					t.Fatal(staleErr)
				}
			} else if staleErr != nil || stale.Epoch != testfixture.WatchEpoch {
				t.Fatalf("old reply: %+v, %v", stale, staleErr)
			}
			if schema := c.cachedSchema("world"); schema == nil || schema.Epoch != replacementWatchEpoch {
				t.Fatalf("late DESCRIBE changed the current cache: %+v", schema)
			}
		})
	}
}

func TestGuardClauses(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, _ string) { writeSimple(conn, "OK") }))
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
		if got := server.lastCommand(t); got != step.bare {
			t.Fatalf("got %q, want %q", got, step.bare)
		}
		if err := step.run(step.want); err != nil {
			t.Fatal(err)
		}
		verb, rest := guardedParts(step.bare)
		if got, want := server.lastCommand(t), verb+" "+string(step.want)+" "+rest; got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		other := IfExists
		if step.want == IfExists {
			other = IfNotExists
		}
		sent := len(server.commands())
		for _, wrong := range [][]Guard{{other}, {step.want, step.want}, {Guard("IF MAYBE")}} {
			if err := step.run(wrong...); !errors.Is(err, ErrProtocol) {
				t.Fatalf("%s with %q: %v", step.bare, wrong, err)
			}
		}
		if len(server.commands()) != sent {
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

func TestFoundationDescribeMetadata(t *testing.T) {
	r := readOne(t, describeReply("world", 1, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0))}))
	r.Map = append(r.Map, MapEntry{readOne(t, testfixture.RespBulk("epoch")), readOne(t, testfixture.RespBulk(testfixture.WatchEpoch))}, MapEntry{readOne(t, testfixture.RespBulk("revision")), readOne(t, "(18446744073709551615\r\n")}, MapEntry{readOne(t, testfixture.RespBulk("dims")), readOne(t, testfixture.RespInt(2))}, MapEntry{readOne(t, testfixture.RespBulk("chunk_columns")), readOne(t, testfixture.RespArray(testfixture.FakeColumn(2, "meta", "future", false, false, testfixture.RespBulk("value"))))})
	schema, err := parseSchema(r)
	if err != nil || schema.Epoch != testfixture.WatchEpoch || (schema.Revision == nil || *schema.Revision != math.MaxUint64) || schema.Dims != 2 || string(schema.ChunkColumns[0].Default.([]byte)) != "value" {
		t.Fatal(schema, err)
	}
	clone := schema.clone()
	clone.ChunkColumns[0].Default.([]byte)[0] = 'x'
	if string(schema.ChunkColumns[0].Default.([]byte)) != "value" {
		t.Fatal("chunk default aliases schema")
	}
	for _, key := range []string{"epoch", "dims", "chunk_columns"} {
		bad := cloneReply(r)
		for i := range bad.Map {
			if string(bad.Map[i].Key.Bulk) == key {
				bad.Map[i].Value = Reply{Kind: ReplyNull}
			}
		}
		if _, err := parseSchema(bad); !errors.Is(err, ErrProtocol) {
			t.Fatal(key, err)
		}
	}
}

// withMapEntry adds one key and value to an encoded RESP3 map.
func withMapEntry(t *testing.T, m, key, value string) string {
	t.Helper()
	header, rest, ok := strings.Cut(m, "\r\n")
	count, err := strconv.Atoi(strings.TrimPrefix(header, "%"))
	if !ok || err != nil || !strings.HasPrefix(header, "%") {
		t.Fatalf("not a map: %q", header)
	}
	return "%" + strconv.Itoa(count+1) + "\r\n" + rest + testfixture.RespBulk(key) + value
}

func TestDescribeFencedReason(t *testing.T) {
	wire := withMapEntry(t, withMapEntry(t, describeReply("world", 1, worldColumns), "revision", testfixture.RespNull), "fenced", testfixture.RespBulk("recovery_failed"))
	schema, err := parseSchema(readOne(t, wire))
	if err != nil || schema.Fenced == nil || *schema.Fenced != "recovery_failed" || schema.Revision != nil {
		t.Fatalf("%+v %v", schema, err)
	}
	cloned := schema.clone()
	*cloned.Fenced = "changed"
	if *schema.Fenced != "recovery_failed" {
		t.Fatal("a clone shares the fence reason")
	}
	if schema, err := parseSchema(readOne(t, describeReply("world", 1, worldColumns))); err != nil || schema.Fenced != nil {
		t.Fatalf("a table in service: %+v %v", schema, err)
	}
	if _, err := parseSchema(readOne(t, withMapEntry(t, describeReply("world", 1, worldColumns), "fenced", testfixture.RespInt(1)))); !errors.Is(err, ErrProtocol) {
		t.Fatalf("a numeric fence reason: %v", err)
	}
}

func TestTableOptionsAndDiskFullReplies(t *testing.T) {
	columns := testfixture.RespArray(testfixture.FakeColumn(1, "stamp", "u64", false, false, testfixture.RespBulk("COMMIT_TIME")),
		testfixture.FakeColumn(2, "expiry", "u64", true, false, testfixture.RespNull),
		testfixture.FakeColumn(3, "label", "text(16)", false, false, testfixture.RespBulk("COMMIT_TIME")))
	description := testfixture.RespMap("table", testfixture.RespBulk("world"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch), "version", testfixture.RespInt(1), "columns", columns,
		"chunk", testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2)), "large", testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2)),
		"options", testfixture.RespMap("follower", testfixture.RespBool(true), "expire_column", testfixture.RespBulk("expiry"), "max_disk_bytes", "(18446744073709551615\r\n"))
	schema, err := parseSchema(readOne(t, description))
	if err != nil || !schema.Follower || !schema.Columns[0].DefaultCommitTime || schema.Columns[0].Default != nil ||
		schema.Columns[2].DefaultCommitTime || schema.Columns[2].Default != "COMMIT_TIME" || schema.Options.ExpireColumn != "expiry" ||
		schema.Options.MaxDiskBytes != math.MaxUint64 {
		t.Fatalf("%+v, %v", schema, err)
	}
	for _, wire := range []string{
		"-ERR DISK_FULL reason=min_free_disk available=12 limit=20 below floor\r\n",
		"-ERR DISK_FULL reason=max_disk_bytes table=world used=12 limit=10 above budget\r\n",
		"-ERR DISK_FULL reason=disk_full no space\r\n",
	} {
		err := replyError(PhaseResponse, "SET BLOCK", readOne(t, wire))
		var result *Error
		if !errors.As(err, &result) || result.ServerCode != CodeDiskFull || result.RetryClass != RetryBackoff {
			t.Fatal(err)
		}
		m := result.Metadata
		switch m.Reason {
		case "min_free_disk":
			if m.Available == nil || *m.Available != 12 || m.Limit == nil || *m.Limit != 20 || m.Used != nil {
				t.Fatal(m)
			}
		case "max_disk_bytes":
			if m.Used == nil || *m.Used != 12 || m.Limit == nil || *m.Limit != 10 || m.Available != nil || m.Table != "world" {
				t.Fatal(m)
			}
		case "disk_full":
			if m.Available != nil || m.Used != nil || m.Limit != nil {
				t.Fatal(m)
			}
		default:
			t.Fatal(m)
		}
	}
}
