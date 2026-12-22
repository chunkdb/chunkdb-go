package chunkdb

import (
	"context"
	"errors"
	"math"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestPoolSwapInvalidatesWarmedLeasesAndPendingFetches(t *testing.T) {
	ctx := t.Context()
	describe := func(table, typ string) string {
		return fakeserver.DescribeReply(table, 1, []string{testfixture.FakeColumn(1, "v", typ, false, false, testfixture.RespNull)})
	}
	var swapped atomic.Bool
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, line string) {
		switch line {
		case "DESCRIBE a", "DESCRIBE b":
			table := strings.TrimPrefix(line, "DESCRIBE ")
			typ := "u64"
			if (table == "b") != swapped.Load() {
				typ = "f64"
			}
			fakeserver.WriteRaw(cn, describe(table, typ))
		case "swap tables a, b":
			swapped.Store(true)
			fakeserver.WriteSimple(cn, "OK")
		default:
			t.Error("unexpected send", line)
			fakeserver.WriteServerError(cn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	pool := newTestPool(t, server, func(o *PoolOptions) { o.MinConnections = 2 })
	err := pool.WithClient(ctx, func(ctx context.Context, held *Client) error {
		for _, name := range []string{"a", "b"} {
			if _, err := held.Schema(ctx, name); err != nil {
				return err
			}
			if _, err := pool.Describe(ctx, name); err != nil {
				return err
			}
		}
		generation := held.beginSchemaFetch("a")
		if _, err := pool.Do(ctx, "swap tables a, b"); err != nil {
			return err
		}
		if _, err := held.keepSchema("a", generation, fakeserver.ReadOne(t, describe("a", "u64")), nil); err != nil {
			return err
		}
		if held.cachedSchema("a") != nil || held.cachedSchema("b") != nil {
			t.Fatal("swap left a stale schema on another lease")
		}
		if _, err := held.SetBlock(ctx, "a", 0, 0, Record{"v": uint64(1)}); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "float") {
			t.Fatalf("wrong type after swap: %v", err)
		}
		_, err := withSchema(ctx, held, "a", func(context.Context, *Schema) (int, error) {
			// A mutation cannot start between schema selection and the send.
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if unlock, err := pool.schemaOps.enter(cancelled, true); !errors.Is(err, ErrTimeout) {
				if unlock != nil {
					unlock()
				}
				t.Fatal("mutation could overlap a typed send", err)
			}
			return 0, nil
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRawRecreateInvalidatesTableNamedIf(t *testing.T) {
	ctx := t.Context()
	var recreated atomic.Bool
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, line string) {
		switch line {
		case "DESCRIBE if":
			typ := "u64"
			if recreated.Load() {
				typ = "f64"
			}
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("if", 1, []string{testfixture.FakeColumn(1, "v", typ, false, false, testfixture.RespNull)}))
		case "DROP TABLE if":
			fakeserver.WriteSimple(cn, "OK")
		case "CREATE TABLE if (v f64)":
			recreated.Store(true)
			fakeserver.WriteSimple(cn, "OK")
		default:
			t.Error("unexpected send", line)
			fakeserver.WriteServerError(cn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	pool := newTestPool(t, server, func(o *PoolOptions) { o.MinConnections = 2 })
	err := pool.WithClient(ctx, func(ctx context.Context, held *Client) error {
		for _, statement := range []string{"DROP TABLE if", "CREATE TABLE if (v f64)"} {
			if _, err := held.Schema(ctx, "if"); err != nil {
				return err
			}
			if _, err := pool.Do(ctx, statement); err != nil {
				return err
			}
			if held.cachedSchema("if") != nil {
				t.Fatalf("%s left a stale schema on another lease", statement)
			}
		}
		if _, err := held.SetBlock(ctx, "if", 0, 0, Record{"v": uint64(1)}); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "float") {
			t.Fatalf("wrong type after recreate: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestIndexDDLAndCachedDescribe(t *testing.T) {
	const committedMessage = "index definition committed; run RECOVER TABLE before using the table"
	plain := fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns)
	index := testfixture.RespMap("name", testfixture.RespBulk("by_id"), "column", testfixture.RespBulk("id"),
		"prefix", testfixture.RespNull, "state", testfixture.RespBulk("ready"), "future", testfixture.RespBool(true))
	indexed := strings.Replace(plain, "%6\r\n", "%7\r\n", 1) + testfixture.RespBulk("indexes") + testfixture.RespArray(index)
	var exists atomic.Bool
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "CREATE INDEX IF NOT EXISTS by_id ON world (id)":
			exists.Store(true)
			fakeserver.WriteSimple(conn, "OK")
		case "CREATE INDEX by_id ON world (id)":
			exists.Store(true)
			fakeserver.WriteServerError(conn, "ERR INTERNAL reason=index_ddl_committed "+committedMessage)
		case "drop index if exists by_id on world":
			exists.Store(false)
			fakeserver.WriteSimple(conn, "OK")
		case "DROP INDEX IF EXISTS by_id ON world", "RECOVER TABLE world":
			fakeserver.WriteSimple(conn, "OK")
		case "DESCRIBE world":
			if exists.Load() {
				fakeserver.WriteRaw(conn, indexed)
			} else {
				fakeserver.WriteRaw(conn, plain)
			}
		default:
			t.Error("unexpected statement", line)
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	c := newTestClient(t, server, func(o *Options) { o.Table = "world" })
	ctx := t.Context()
	if schema, err := c.Schema(ctx, ""); err != nil || schema.Indexes != nil {
		t.Fatal(schema, err)
	}
	if err := c.CreateIndex(ctx, "", "by_id", "id", IfNotExists); err != nil {
		t.Fatal(err)
	}
	want := []IndexDef{{Name: "by_id", Column: "id", State: "ready"}}
	schema, err := c.Schema(ctx, "")
	if err != nil || schema.Version != 1 || !slices.Equal(schema.Indexes, want) {
		t.Fatal(schema, err)
	}
	schema.Indexes[0].Name = "mutated"
	if cached, err := c.Schema(ctx, ""); err != nil || !slices.Equal(cached.Indexes, want) {
		t.Fatal(cached, err)
	}
	if _, err := c.Do(ctx, "drop index if exists by_id on world"); err != nil {
		t.Fatal(err)
	}
	if schema, err := c.Schema(ctx, ""); err != nil || schema.Indexes != nil {
		t.Fatal(schema, err)
	}
	var committed *Error
	if err := c.CreateIndex(ctx, "", "by_id", "id"); !IsCode(err, CodeInternal) ||
		!errors.As(err, &committed) || committed.Metadata.Reason != "index_ddl_committed" || committed.ServerMessage != committedMessage {
		t.Fatal(err)
	}
	if c.cachedSchema("world") != nil {
		t.Fatal("kept the stale schema after a committed index change")
	}
	if err := c.RecoverTable(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if schema, err := c.Schema(ctx, ""); err != nil || !slices.Equal(schema.Indexes, want) {
		t.Fatal(schema, err)
	}
	pool := newTestPool(t, server, nil)
	if err := pool.DropIndex(ctx, "world", "by_id", IfExists); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateIndex(ctx, "", "by-id", "id"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if err := c.DropIndex(ctx, "", "by_id", IfNotExists); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}

	catalogPush := func(revision int64, data string) string {
		return testfixture.Push(testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch),
			testfixture.RespInt(revision), testfixture.RespInt(1000), testfixture.RespNull,
			testfixture.RespArray(testfixture.CatalogEntry("table", "alter", "world", testfixture.RespNull, data)),
			testfixture.RespNull, testfixture.RespBool(false))
	}
	w := &Watch{catalog: true}
	for i, data := range []string{indexed, plain} {
		event, err := w.decode(ctx, fakeserver.ReadOne(t, catalogPush(int64(6+i), data)))
		if err != nil {
			t.Fatal(err)
		}
		change := event.(*CatalogEvent).Events[0]
		schema, err := change.TableSchema()
		if err != nil || change.Action == nil || *change.Action != "alter" || (i == 0 && !slices.Equal(schema.Indexes, want)) ||
			(i == 1 && schema.Indexes != nil) {
			t.Fatal(change, schema, err)
		}
	}
	if _, err := parseSchema(fakeserver.ReadOne(t, strings.Replace(indexed, testfixture.RespBulk("ready"), testfixture.RespNull, 1))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestIndexBuildProgressWire(t *testing.T) {
	progress := testfixture.RespMap("files_done", testfixture.RespInt(0), "files_total", testfixture.RespInt(0),
		"bytes_done", testfixture.RespInt(0), "bytes_total", testfixture.RespInt(0), "chunks_done", testfixture.RespInt(9),
		"chunks_total", "(18446744073709551615\r\n", "future", testfixture.RespNull)
	row := testfixture.RespMap("id", testfixture.RespInt(1), "user", testfixture.RespBulk("admin"),
		"peer", testfixture.RespBulk("127.0.0.1:42"), "state", testfixture.RespBulk("running"),
		"statement", testfixture.RespBulk("CREATE INDEX by_id ON world (id)"), "progress", progress)
	connections, err := parseConnections(fakeserver.ReadOne(t, testfixture.RespArray(row)))
	want := RestoreProgress{ChunksDone: 9, ChunksTotal: ^uint64(0)}
	if err != nil || len(connections) != 1 || connections[0].Progress == nil || *connections[0].Progress != want {
		t.Fatal(connections, err)
	}
	malformed := strings.Replace(row, testfixture.RespBulk("chunks_done")+testfixture.RespInt(9), testfixture.RespBulk("chunks_done")+testfixture.RespInt(-1), 1)
	if _, err := parseConnections(fakeserver.ReadOne(t, testfixture.RespArray(malformed))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestMigrateInvalidatesSchemaIncludingSkippedAndRaw(t *testing.T) {
	s := fakeserver.New(t, fakeserver.RespondWith("+skipped\r\n"))
	c := newTestClient(t, s, nil)
	for _, statement := range []string{"ALTER TABLE world ADD COLUMN v u8", "DROP TABLE world", "CREATE TABLE world (v u8) CHUNK 2 x 2"} {
		c.schemas["world"] = &Schema{}
		if _, err := c.Migrate(t.Context(), []Migration{{"first", statement}}); err != nil || c.cachedSchema("world") != nil {
			t.Fatal(statement, err)
		}
	}
	c.schemas["world"] = &Schema{}
	if _, err := c.Do(t.Context(), "MIGRATE 'raw' ALTER TABLE world ADD COLUMN v u8"); err != nil || c.cachedSchema("world") != nil {
		t.Fatal(err)
	}
}

func TestShowMigrationUnitWire(t *testing.T) {
	first := "ALTER TABLE world ADD COLUMN title text(12) DEFAULT 'a;b'"
	second := "ALTER TABLE world ADD COLUMN n u8"
	unit := first + "; " + second
	record := func(name, stmt, steps string) string {
		return testfixture.RespMap("name", testfixture.RespBulk(name), "applied_ms", testfixture.RespInt(123),
			"user", testfixture.RespNull, "statement", testfixture.RespBulk(stmt), "outcome", testfixture.RespBulk("applied"), "steps", steps)
	}
	server := fakeserver.New(t, fakeserver.RespondWith(testfixture.RespArray(
		record("upgrade", unit, testfixture.RespArray(testfixture.RespBulk(first), testfixture.RespBulk(second))),
		record("single", "DROP TABLE old", testfixture.RespArray(testfixture.RespBulk("DROP TABLE old"))),
		record("legacy", "old syntax", testfixture.RespNull),
	)))
	p, err := NewPool(PoolOptions{Options: Options{URI: server.URI("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	got, err := p.Migrations(t.Context())
	want := []MigrationRecord{
		{Name: "upgrade", AppliedMS: 123, Statement: unit, Outcome: "applied", Steps: []string{first, second}},
		{Name: "single", AppliedMS: 123, Statement: "DROP TABLE old", Outcome: "applied", Steps: []string{"DROP TABLE old"}},
		{Name: "legacy", AppliedMS: 123, Statement: "old syntax", Outcome: "applied"},
	}
	if err != nil || !reflect.DeepEqual(got, want) || server.LastCommand(t) != "SHOW MIGRATIONS" {
		t.Fatal(got, err, server.Commands())
	}
	malformed := record("upgrade", unit, testfixture.RespArray(testfixture.RespInt(1)))
	if _, err := parseMigrations(fakeserver.ReadOne(t, testfixture.RespArray(malformed))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestChunkModelDescribeGeometryBounds(t *testing.T) {
	base := fakeserver.ReadOne(t, fakeserver.DescribeReply("t", 7, []string{testfixture.FakeColumn(1, "n", "u8", false, false, testfixture.RespInt(0))}))
	base = replaceMapValue(base, "dims", fakeserver.ReadOne(t, testfixture.RespInt(3)))
	base = replaceMapValue(base, "chunk", fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2), testfixture.RespInt(2))))
	base = replaceMapValue(base, "large", fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespInt(1000000), testfixture.RespInt(8), testfixture.RespInt(9))))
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
			if _, err := parseSchema(replaceMapValue(base, tc.field, fakeserver.ReadOne(t, tc.wire))); !errors.Is(err, ErrProtocol) {
				t.Fatalf("malformed geometry accepted: %v", err)
			}
		})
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
		"DROP TABLE if":                                        "if",
		"CREATE TABLE if (v f64)":                              "if",
		"CREATE TABLE if(v f64)":                               "if",
		"MIGRATE 'm3' CREATE TABLE if (v u64)":                 "if",
		"DROP TABLE IF EXISTS if":                              "if",
		"CREATE TABLE IF NOT EXISTS if (v u64)":                "if",
		"CREATE INDEX if ON world (id)":                        "world",
		"DROP INDEX if ON world":                               "world",
		"DROP INDEX IF EXISTS if ON world":                     "world",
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
			server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, statement string) {
				if statement == tc.statement {
					fakeserver.WriteRaw(conn, tc.reply)
					return
				}
				fakeserver.GenericHandler(s, conn, statement)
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
			server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, command string) {
				switch command {
				case "DESCRIBE world":
					switch {
					case swapped.Load():
						fakeserver.WriteRaw(conn, fakeserver.EpochDescription(replacementWatchEpoch, 1, "new"))
					case staleMissing:
						fakeserver.WriteServerError(conn, "ERR NO_TABLE reason=no_table table does not exist")
					default:
						fakeserver.WriteRaw(conn, fakeserver.EpochDescription(testfixture.WatchEpoch, 1, "old"))
					}
				case "SWAP TABLES world, land":
					swapped.Store(true)
					fakeserver.WriteSimple(conn, "OK")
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

func TestFoundationDescribeMetadata(t *testing.T) {
	r := fakeserver.ReadOne(t, fakeserver.DescribeReply("world", 1, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0))}))
	r.Map = append(r.Map,
		MapEntry{Key: bulkReply("epoch"), Value: bulkReply(testfixture.WatchEpoch)},
		MapEntry{Key: bulkReply("revision"), Value: fakeserver.ReadOne(t, "(18446744073709551615\r\n")},
		MapEntry{Key: bulkReply("dims"), Value: fakeserver.ReadOne(t, testfixture.RespInt(2))},
		MapEntry{Key: bulkReply("chunk_columns"), Value: fakeserver.ReadOne(t, testfixture.RespArray(testfixture.FakeColumn(2, "meta", "future", false, false, testfixture.RespBulk("value"))))},
	)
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

func TestDescribeFencedReason(t *testing.T) {
	wire := testfixture.WithMapEntry(t, testfixture.WithMapEntry(t, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns), "revision", testfixture.RespNull), "fenced", testfixture.RespBulk("recovery_failed"))
	schema, err := parseSchema(fakeserver.ReadOne(t, wire))
	if err != nil || schema.Fenced == nil || *schema.Fenced != "recovery_failed" || schema.Revision != nil {
		t.Fatalf("%+v %v", schema, err)
	}
	cloned := schema.clone()
	*cloned.Fenced = "changed"
	if *schema.Fenced != "recovery_failed" {
		t.Fatal("a clone shares the fence reason")
	}
	if schema, err := parseSchema(fakeserver.ReadOne(t, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))); err != nil || schema.Fenced != nil {
		t.Fatalf("a table in service: %+v %v", schema, err)
	}
	if _, err := parseSchema(fakeserver.ReadOne(t, testfixture.WithMapEntry(t, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns), "fenced", testfixture.RespInt(1)))); !errors.Is(err, ErrProtocol) {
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
	schema, err := parseSchema(fakeserver.ReadOne(t, description))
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
		err := replyError(PhaseResponse, "SET BLOCK", fakeserver.ReadOne(t, wire))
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
