package chunkdb

import (
	"errors"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestIndexDDLAndCachedDescribe(t *testing.T) {
	const committedMessage = "index definition committed; run RECOVER TABLE before using the table"
	plain := describeReply("world", 1, worldColumns)
	index := testfixture.RespMap("name", testfixture.RespBulk("by_id"), "column", testfixture.RespBulk("id"),
		"prefix", testfixture.RespNull, "state", testfixture.RespBulk("ready"), "future", testfixture.RespBool(true))
	indexed := strings.Replace(plain, "%6\r\n", "%7\r\n", 1) + testfixture.RespBulk("indexes") + testfixture.RespArray(index)
	var exists atomic.Bool
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		switch line {
		case "CREATE INDEX IF NOT EXISTS by_id ON world (id)":
			exists.Store(true)
			writeSimple(conn, "OK")
		case "CREATE INDEX by_id ON world (id)":
			exists.Store(true)
			writeServerError(conn, "ERR INTERNAL reason=index_ddl_committed "+committedMessage)
		case "drop index if exists by_id on world":
			exists.Store(false)
			writeSimple(conn, "OK")
		case "DROP INDEX IF EXISTS by_id ON world", "RECOVER TABLE world":
			writeSimple(conn, "OK")
		case "DESCRIBE world":
			if exists.Load() {
				writeRaw(conn, indexed)
			} else {
				writeRaw(conn, plain)
			}
		default:
			t.Error("unexpected statement", line)
			writeServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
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
			testfixture.RespArray(catalogEntry("table", "alter", "world", testfixture.RespNull, data)),
			testfixture.RespNull, testfixture.RespBool(false))
	}
	w := &Watch{catalog: true}
	for i, data := range []string{indexed, plain} {
		event, err := w.decode(ctx, readOne(t, catalogPush(int64(6+i), data)))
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
	if _, err := parseSchema(readOne(t, strings.Replace(indexed, testfixture.RespBulk("ready"), testfixture.RespNull, 1))); !errors.Is(err, ErrProtocol) {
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
	connections, err := parseConnections(readOne(t, testfixture.RespArray(row)))
	want := RestoreProgress{ChunksDone: 9, ChunksTotal: ^uint64(0)}
	if err != nil || len(connections) != 1 || connections[0].Progress == nil || *connections[0].Progress != want {
		t.Fatal(connections, err)
	}
	malformed := strings.Replace(row, testfixture.RespBulk("chunks_done")+testfixture.RespInt(9), testfixture.RespBulk("chunks_done")+testfixture.RespInt(-1), 1)
	if _, err := parseConnections(readOne(t, testfixture.RespArray(malformed))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}
