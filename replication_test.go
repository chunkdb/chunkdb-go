package chunkdb

import (
	"errors"
	"net"
	"reflect"
	"slices"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestWatchReplicationAndApplyWire(t *testing.T) {
	epoch := testfixture.RespBulk(testfixture.WatchEpoch)
	col := testfixture.FakeColumn(1, "n", "u64", false, false, testfixture.RespNull)
	memo := testfixture.FakeColumn(2, "memo", "text(16)", true, false, testfixture.RespNull)
	meta := testfixture.FakeColumn(3, "owner", "text(16)", true, false, testfixture.RespNull)
	check := testfixture.RespMap("name", testfixture.RespBulk("positive"), "expression", testfixture.RespBulk("n > 0"))
	defaultBytes := "\x01\x00\x00\x00\x00\x00\x00\x00"
	schema := testfixture.Push(testfixture.RespBulk("schema"), testfixture.RespMap(
		"epoch", epoch, "revision", testfixture.RespInt(11), "schema_version", testfixture.RespInt(2),
		"dims", testfixture.RespInt(3), "columns", testfixture.RespArray(col, memo), "chunk_columns", testfixture.RespArray(meta),
		"checks", testfixture.RespArray(check), "step", testfixture.RespArray(testfixture.RespMap(
			"kind", testfixture.RespBulk("retype"), "column_id", testfixture.RespInt(1),
			"default", testfixture.RespBulk(defaultBytes), "conversion", testfixture.RespBulk("exact"),
		)),
	))
	commit := func(rev int64, user string, chunks ...string) string {
		return testfixture.Push(testfixture.RespBulk("replication"), epoch, testfixture.RespInt(rev), testfixture.RespInt(123),
			user, testfixture.RespInt(2), testfixture.RespArray(chunks...),
			testfixture.RespNull, testfixture.RespNull, testfixture.RespNull)
	}
	rowCommit := commit(12, testfixture.RespBulk("writer"),
		testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(0), testfixture.RespInt(1),
			testfixture.RespInt(12), testfixture.RespBulk("rows"), testfixture.RespArray(
				testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(0), testfixture.RespInt(2),
					testfixture.RespArray(testfixture.RespBulk(defaultBytes), testfixture.RespNull))),
				testfixture.RespArray(testfixture.RespBulk("")),
			)))

	formSchema := &Schema{Version: 2, Dims: 3, ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 2,
		Columns:      []Column{{ID: 1, Name: "n", Type: TypeUint(64)}, {ID: 2, Name: "memo", Type: TypeText(16), Null: true}},
		ChunkColumns: []Column{{ID: 3, Name: "owner", Type: TypeText(16), Null: true}}}
	chunk := NewChunk(formSchema)
	chunk.SetBlock3D(0, 0, 0, Record{"n": uint64(2), "memo": "hi"})
	chunk.Version, chunk.CommitTimeMS = 13, 123
	form, err := EncodeChunk(formSchema, chunk)
	if err != nil {
		t.Fatal(err)
	}
	formCommit := commit(13, testfixture.RespNull,
		testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(1),
			testfixture.RespInt(13), testfixture.RespBulk("form"), testfixture.RespBulk(string(form))),
		testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0), testfixture.RespInt(1),
			testfixture.RespInt(13), testfixture.RespBulk("form"), testfixture.RespNull))
	collect := testfixture.Push(testfixture.RespBulk("collect"), epoch, testfixture.RespInt(14),
		testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0), testfixture.RespInt(1),
			testfixture.RespInt(13), testfixture.RespInt(123))))
	compact := testfixture.Push(testfixture.RespBulk("compact"), epoch, testfixture.RespInt(15), testfixture.RespInt(14))
	progress := testfixture.Push(testfixture.RespBulk("progress"), epoch, testfixture.RespInt(16))
	resync := testfixture.Push(testfixture.RespBulk("resync"), epoch, testfixture.RespInt(17), testfixture.RespNull, testfixture.RespNull)
	frames := schema + rowCommit + formCommit + collect + compact + progress + resync

	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch verbOf(line) {
		case "HELLO":
			writeRaw(conn, helloReplyWith(testfixture.RespNull, "replication_watch", "replication_apply"))
		case "WATCH":
			writeRaw(conn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+frames)
		case "APPLY":
			writeSimple(conn, "applied")
		case "UNWATCH":
			writeSimple(conn, "OK")
		default:
			writeServerError(conn, "ERR PERMISSION_DENIED right=READ table=world access denied")
		}
	})
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	after := Position{testfixture.WatchEpoch, 10}
	w, err := c.WatchReplication(ctx, "world", &after)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.Start() != after || !slices.Equal(server.commands(), []string{"HELLO 3", "HELLO 3", "WATCH world REPLICATION AFTER " + after.Epoch + " 10"}) {
		t.Fatal(w.Start(), server.commands())
	}
	if err := w.Ack(ctx, 10); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := w.ReplaceAreas(ctx, Area{}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}

	se := nextWatch(t, w).(*ReplicationSchemaEvent)
	if se.Dims != 3 || se.Version != 2 || len(se.Columns) != 2 || len(se.ChunkColumns) != 1 ||
		!reflect.DeepEqual(se.Checks, []Check{{Name: "positive", Expression: "n > 0"}}) ||
		!reflect.DeepEqual(se.Steps, []ReplicationSchemaStep{{Kind: "retype", ColumnID: 1, Default: []byte(defaultBytes), Conversion: "exact"}}) {
		t.Fatalf("schema: %+v", se)
	}
	re := nextWatch(t, w).(*ReplicationEvent)
	if re.Position.Revision != 12 || re.CommitTimeMs != 123 || re.User == nil || *re.User != "writer" || re.SchemaVersion != 2 || len(re.Chunks) != 1 {
		t.Fatalf("row commit: %+v", re)
	}
	change := re.Chunks[0]
	if change.Kind != "rows" || change.CX != -1 || change.CY != 0 || change.CZ == nil || *change.CZ != 1 || change.Version != 12 ||
		len(change.Blocks) != 1 || !reflect.DeepEqual(change.ChunkRow, [][]byte{{}}) {
		t.Fatalf("row chunk: %+v", change)
	}
	block := change.Blocks[0]
	if block.X != -1 || block.Y != 0 || block.Z == nil || *block.Z != 2 || !reflect.DeepEqual(block.After, [][]byte{[]byte(defaultBytes), nil}) {
		t.Fatalf("block: %+v", block)
	}
	if outcome, err := c.Apply(ctx, re.ApplyBytes()); err != nil || outcome != ApplyApplied {
		t.Fatal(outcome, err)
	}
	if params := server.lastParams(t); len(params) != 1 || string(params[0]) != rowCommit {
		t.Fatal("APPLY changed the commit frame")
	}

	re = nextWatch(t, w).(*ReplicationEvent)
	if len(re.Chunks) != 2 || re.Chunks[0].Kind != "form" || !slices.Equal(re.Chunks[0].Form, form) ||
		re.Chunks[1].Kind != "form" || re.Chunks[1].Form != nil || string(re.ApplyBytes()) != formCommit {
		t.Fatalf("form commit: %+v", re)
	}
	ce := nextWatch(t, w).(*ReplicationCollectEvent)
	if ce.Position.Revision != 14 || len(ce.Chunks) != 1 || ce.Chunks[0].CX != 1 || ce.Chunks[0].CZ == nil ||
		*ce.Chunks[0].CZ != 1 || ce.Chunks[0].Version != 13 || ce.Chunks[0].CommitTimeMs != 123 {
		t.Fatalf("collect: %+v", ce)
	}
	if e := nextWatch(t, w).(*ReplicationCompactEvent); e.Position.Revision != 15 || e.Before != 14 {
		t.Fatal(e)
	}
	if e := nextWatch(t, w).(*ProgressEvent); e.Position.Revision != 16 {
		t.Fatal(e)
	}
	if e := nextWatch(t, w).(*ResyncEvent); e.Position.Revision != 17 {
		t.Fatal(e)
	}
	if err := w.Close(); err != nil || server.lastCommand(t) != "UNWATCH" {
		t.Fatal(err, server.commands())
	}
}

func TestWatchReplicationRequiresCapability(t *testing.T) {
	server := fakeCatalogServer(t, helloReply, "")
	p, err := NewPool(PoolOptions{Options: Options{URI: server.uri("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.WatchReplication(t.Context(), "world", nil); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if !slices.Equal(server.commands(), []string{"HELLO 3"}) {
		t.Fatal(server.commands())
	}
}

func TestReplicationDeleteRowWire(t *testing.T) {
	revision := ":18446744073709551615\r\n"
	wire := testfixture.Push(testfixture.RespBulk("replication"), testfixture.RespBulk(testfixture.WatchEpoch),
		revision, testfixture.RespInt(124), testfixture.RespNull, testfixture.RespInt(1),
		testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(-2), testfixture.RespInt(-1), revision,
			testfixture.RespBulk("rows"), testfixture.RespArray(
				testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(-4), testfixture.RespInt(-2), testfixture.RespNull)),
				testfixture.RespNull,
			))),
		testfixture.RespNull, testfixture.RespNull, testfixture.RespNull)
	w := &Watch{replication: true}
	event, err := w.decode(t.Context(), readOne(t, wire))
	if err != nil {
		t.Fatal(err)
	}
	e := event.(*ReplicationEvent)
	change := e.Chunks[0]
	block := change.Blocks[0]
	if change.CZ != nil || change.ChunkRow != nil || block.Z != nil || block.After != nil ||
		block.X != -4 || block.Y != -2 || string(e.ApplyBytes()) != wire {
		t.Fatalf("delete: %+v", e)
	}
}

func TestWatchReplicationRejectsOrdinaryAndMalformedPushes(t *testing.T) {
	w := &Watch{replication: true}
	epoch := testfixture.RespBulk(testfixture.WatchEpoch)
	wires := []string{
		testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespNull),
		testfixture.WatchSchemaPush(testfixture.WatchEpoch, 11, 1, worldColumns...),
		testfixture.Push(testfixture.RespBulk("collect"), epoch, testfixture.RespInt(11), testfixture.RespNull),
		testfixture.Push(testfixture.RespBulk("replication"), epoch, testfixture.RespInt(11), testfixture.RespInt(123),
			testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray(testfixture.RespArray(
				testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(11), testfixture.RespBulk("rows"),
				testfixture.RespArray(testfixture.RespArray(), testfixture.RespArray(testfixture.RespInt(1))),
			)), testfixture.RespNull, testfixture.RespNull, testfixture.RespNull),
	}
	for _, wire := range wires {
		if event, err := w.decode(t.Context(), readOne(t, wire)); event != nil || !errors.Is(err, ErrProtocol) {
			t.Fatal(event, err)
		}
	}
}

func TestWatchReplicationIgnoresUnknownTrailingFields(t *testing.T) {
	w := &Watch{replication: true}
	epoch := testfixture.RespBulk(testfixture.WatchEpoch)
	revision := testfixture.RespInt(11)
	extra := testfixture.RespMap("future", testfixture.RespArray(testfixture.RespBool(true)))
	for _, fields := range [][]string{
		{testfixture.RespBulk("replication"), epoch, revision, testfixture.RespInt(123), testfixture.RespNull,
			testfixture.RespInt(1), testfixture.RespArray(), testfixture.RespNull, testfixture.RespNull, testfixture.RespNull},
		{testfixture.RespBulk("collect"), epoch, revision, testfixture.RespArray()},
		{testfixture.RespBulk("compact"), epoch, revision, testfixture.RespInt(9)},
	} {
		want, err := w.decode(t.Context(), readOne(t, testfixture.Push(fields...)))
		if err != nil {
			t.Fatal(err)
		}
		got, err := w.decode(t.Context(), readOne(t, testfixture.Push(append(fields, extra)...)))
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatal(got, want, err)
		}
	}
}
