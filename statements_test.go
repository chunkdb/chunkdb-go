package chunkdb

import (
	"encoding/hex"
	"errors"
	"math"
	"net"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestBlockWriteClause(t *testing.T) {
	clause, err := blockWriteClause("SET BLOCK", []WriteOption{If("coins >= $1"), WithArgs(Arg{"coins", 3})})
	if err != nil || clause.text != " IF coins >= $1" || !reflect.DeepEqual(clause.args, []Arg{{"coins", 3}}) {
		t.Fatalf("%+v %v", clause, err)
	}
	clause, err = blockWriteClause("SET BLOCK", []WriteOption{IfVersion(7)})
	if err != nil || clause.text != " IF VERSION 7" {
		t.Fatalf("%+v %v", clause, err)
	}
	for _, opts := range [][]WriteOption{
		{If("a = 1"), IfVersion(1)},
		{If(" ")},
		{IfAbsent()},
	} {
		if _, err := blockWriteClause("SET BLOCK", opts); !errors.Is(err, ErrProtocol) {
			t.Fatalf("accepted %v", err)
		}
	}
	if _, err := writeClause("SET CHUNK", []WriteOption{If("a = 1")}, true); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := writeClause("SET CHUNK", []WriteOption{WithArgs(Arg{"a", 1})}, true); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestEncodeArgs(t *testing.T) {
	schema := &Schema{Table: "t", Columns: []Column{{Name: "h", Type: TypeInt(16)}, {Name: "n", Type: TypeUint(8), Null: true}},
		ChunkColumns: []Column{{Name: "biome", Type: TypeUint(32)}}}
	params, err := encodeArgs("AGGREGATE", schema, []Arg{{"h", -2}, {"n", nil}, {"chunk.biome", 7}})
	if err != nil || !reflect.DeepEqual(params, [][]byte{{0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, nil, {7, 0, 0, 0, 0, 0, 0, 0}}) {
		t.Fatalf("%v %v", params, err)
	}
	if _, err := encodeArgs("AGGREGATE", schema, []Arg{{"missing", 1}}); err == nil {
		t.Fatal("accepted an unknown column")
	}
	if _, err := encodeArgs("AGGREGATE", schema, []Arg{{"h", 1 << 20}}); err == nil {
		t.Fatal("accepted a value outside the column")
	}
}

func TestAggregateStatementWhere(t *testing.T) {
	got, err := aggregateStatement("t", ChunkSelector{Chunk: &ChunkCoord{}}, []AggregateFunction{CountAll()}, Where("h > $1", Arg{"h", 1}), true)
	if err != nil || got != "AGGREGATE CHUNK 0 0 FROM t COUNT(*) WHERE h > $1 BY CHUNK" {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := aggregateStatement("t", ChunkSelector{Chunk: &ChunkCoord{}}, []AggregateFunction{CountAll()}, Where(""), false); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestDecodeFilteredScanPage(t *testing.T) {
	schema, err := parseSchema(readOne(t, modelDescription(3, false)))
	if err != nil {
		t.Fatal(err)
	}
	base := readOne(t, scanReply(testfixture.RespArray(), false, testfixture.RespInt(5), 2))
	epoch, _ := base.Lookup("epoch")
	point := func(axes ...int64) Reply {
		r := Reply{Kind: ReplyArray}
		for _, a := range axes {
			r.Array = append(r.Array, intReply(a))
		}
		return r
	}
	page := func(more bool, after Reply, rows ...Reply) Reply {
		return mapReply("chunks", Reply{Kind: ReplyArray, Array: rows}, "more", Reply{Kind: ReplyBoolean, Bool: more}, "after", after,
			"epoch", epoch, "position", intReply(5), "retained_deletion_floor", intReply(2))
	}
	empty, err := decodeScanPage(schema, page(true, point(1, 2, 0)), 3, nil, 1, nil, false, nil, "", true, scanEntry3D)
	if err != nil || len(empty.Chunks) != 0 || !empty.More || !reflect.DeepEqual(empty.After, &ChunkCoord3D{1, 2, 0}) {
		t.Fatalf("%+v %v", empty, err)
	}
	last, err := decodeScanPage(schema, page(false, Reply{Kind: ReplyNull}, point(3, 0, 0, 4)), 3, []int64{1, 2, 0}, 0, nil, false, nil, "", true, scanEntry3D)
	if err != nil || len(last.Chunks) != 1 || last.After != nil {
		t.Fatalf("%+v %v", last, err)
	}
	for name, reply := range map[string]Reply{
		"more without after":  page(true, Reply{Kind: ReplyNull}),
		"after without more":  page(false, point(2, 0, 0)),
		"after not advancing": page(true, point(1, 2, 0)),
		"after before a row":  page(true, point(2, 0, 0), point(3, 0, 0, 4)),
		"wrong arity":         page(true, point(2, 0)),
	} {
		if _, err := decodeScanPage(schema, reply, 3, []int64{1, 2, 0}, 0, nil, false, nil, "", true, scanEntry3D); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%s accepted: %v", name, err)
		}
	}
	missing := readOne(t, scanReply(testfixture.RespArray(), false, testfixture.RespInt(5), 2))
	if _, err := decodeScanPage(schema, missing, 3, nil, 0, nil, false, nil, "", true, scanEntry3D); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestExprOnlyInSetBlockValues(t *testing.T) {
	if _, err := normalize("label", TypeText(16), Expr("label")); !errors.Is(err, ErrProtocol) {
		t.Fatalf("a text column took an Expr: %v", err)
	}
	schema := &Schema{Table: "t", Columns: []Column{{Name: "label", Type: TypeText(16)}}}
	if _, err := encodeArgs("SET BLOCK", schema, []Arg{{"label", Expr("label")}}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("an argument took an Expr: %v", err)
	}
	if _, err := normalizedFormValue(schema.Columns[0], Expr("label")); !errors.Is(err, ErrProtocol) {
		t.Fatalf("a chunk block took an Expr: %v", err)
	}
}

func TestTxBlockClause(t *testing.T) {
	if clause, err := txBlockClause("SET BLOCK", []WriteOption{If("a = $1"), WithArgs(Arg{"a", 1})}); err != nil || clause.text != " IF a = $1" {
		t.Fatalf("%+v %v", clause, err)
	}
	for _, opt := range []WriteOption{IfVersion(1), IfAbsent()} {
		if _, err := txBlockClause("SET BLOCK", []WriteOption{opt}); !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
}

const (
	// CKCF bytes laid out by the server's section directory. The block at
	// (1,0,1) is present, and the block at (1,1,1) has a NULL kind.
	wireFullChunk = "434b4346010000002a0000000000000007000000000000000b0000000000000005000000" +
		"010000006000000001000000" + "020000006100000010000000" + "030000007100000001000000" +
		"050000007200000018000000" + "060000008a00000034000000" +
		"a0" + "000000000009000b0000000000070000" + "20" +
		"010000000100000000000000140000000400000062617365" +
		"02000000010000000800000000000000080000000000000000000000020000000800000008000000080000000000000001000000"
	wireProjectedChunkBody = "a0" + "000000000009000b" + "010000000100000000000000140000000400000062617365" +
		"01000000010000000800000000000000080000000000000000000000"
	wireProjectedChunkDirectory = "010000005400000001000000" + "020000005500000008000000" +
		"050000005d00000018000000" + "06000000750000001c000000"
	wireProjectedChunk = "434b4346010001002a0000000000000007000000000000000b0000000000000004000000" +
		wireProjectedChunkDirectory + wireProjectedChunkBody
	wirePrivateChunk = "434b43460100030000000000000000000700000000000000000000000000000004000000" +
		wireProjectedChunkDirectory + wireProjectedChunkBody
	wireScaledChunk = "434b4346010001002a0000000000000007000000000000000b0000000000000005000000" +
		"010000006000000001000000" + "020000006100000008000000" + "050000006900000018000000" +
		"06000000810000001c000000" + "070000009d00000008000000" + wireProjectedChunkBody + "0200000004000000"
)

func wireChunkBulk(t *testing.T, form string) string {
	t.Helper()
	data, err := hex.DecodeString(form)
	if err != nil {
		t.Fatal(err)
	}
	return testfixture.RespBulk(string(data))
}

func TestChunkReplyWireForms(t *testing.T) {
	schema := &Schema{
		Table: "space", Version: 7, Dims: 3, ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 2,
		Columns:      []Column{{ID: 1, Name: "n", Type: TypeUint(8)}, {ID: 2, Name: "kind", Type: TypeUint(8), Null: true}},
		ChunkColumns: []Column{{ID: 1, Name: "title", Type: TypeText(8), Null: true}},
	}
	for _, tc := range []struct {
		name, form    string
		want          Record
		projected     bool
		private       bool
		scaled        bool
		version, time uint64
	}{
		{"full", wireFullChunk, Record{"n": uint64(9), "kind": uint64(7)}, false, false, false, 42, 11},
		{"projected", wireProjectedChunk, Record{"n": uint64(9)}, true, false, false, 42, 11},
		{"private", wirePrivateChunk, Record{"n": uint64(9)}, true, true, false, 0, 0},
		{"scaled", wireScaledChunk, Record{"n": uint64(9)}, true, false, true, 42, 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var columns []string
			if tc.projected {
				columns = []string{"n"}
			}
			form := readOne(t, wireChunkBulk(t, tc.form)).Bulk
			var chunk *Chunk
			var err error
			if tc.scaled {
				full := *schema
				full.ChunkWidth, full.ChunkHeight, full.ChunkDepth = 4, 4, 4
				chunk, err = DecodeScaledChunk(&full, form, columns...)
				if err == nil && (chunk.Scale != 2 || chunk.Reduction != ReduceFirst || len(chunk.UnknownSections) != 0) {
					t.Fatal(chunk)
				}
			} else {
				chunk, err = DecodeChunk(schema, form, columns...)
			}
			if err != nil || chunk.Version != tc.version || chunk.CommitTimeMS != tc.time || chunk.SchemaVersion != 7 ||
				chunk.Width != 2 || chunk.Height != 2 || chunk.Depth != 2 || chunk.Projected != tc.projected || chunk.Private != tc.private {
				t.Fatal(chunk, err)
			}
			if !reflect.DeepEqual(chunk.Block3D(1, 0, 1), tc.want) || chunk.Block3D(1, 0, 0) != nil ||
				!reflect.DeepEqual(chunk.Metadata, Record{"title": "base"}) {
				t.Fatal(chunk)
			}
			if !tc.projected && !reflect.DeepEqual(chunk.Block3D(1, 1, 1), Record{"n": uint64(11), "kind": nil}) {
				t.Fatal("present block lost its NULL value", chunk.Block3D(1, 1, 1))
			}
		})
	}
	form := readOne(t, wireChunkBulk(t, wireProjectedChunk)).Bulk
	if _, err := DecodeScaledChunk(schema, form, "n"); !errors.Is(err, ErrProtocol) {
		t.Fatal("SCALE decoder accepted a form without section 7", err)
	}
}

func TestAreaReplyWireEnvelopes(t *testing.T) {
	const area = "GET AREA -1 2 0 TO -1 2 0 FROM "
	const plain = area + "space COLUMNS n"
	const withSchema = area + "space COLUMNS n WITH SCHEMA"
	const withScale = area + "volume COLUMNS n LIMIT 1 WITH SCHEMA SCALE 2 USING FIRST"
	row := testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(0), wireChunkBulk(t, wireProjectedChunk))
	scaled := testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(0), wireChunkBulk(t, wireScaledChunk))
	description := modelDescription(3, false)
	volume := strings.Replace(description, testfixture.RespBulk("space"), testfixture.RespBulk("volume"), 1)
	volume = strings.Replace(volume, testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2), testfixture.RespInt(2)), testfixture.RespArray(testfixture.RespInt(4), testfixture.RespInt(4), testfixture.RespInt(4)), 1)
	frames := map[string]string{
		"DESCRIBE space":  description,
		"DESCRIBE volume": volume,
		plain:             testfixture.RespArray(row),
		withSchema:        testfixture.RespArray(testfixture.RespInt(7), testfixture.RespArray(row)),
		withScale:         testfixture.RespArray(testfixture.RespInt(7), areaPageWire([]string{scaled}, false, nil)),
	}
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		if verbOf(line) == "HELLO" {
			writeRaw(conn, helloReplyWith(testfixture.RespNull, "area_paging", "area_scale"))
		} else if frame, ok := frames[line]; ok {
			writeRaw(conn, frame)
		} else {
			writeServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	})
	client := newTestClient(t, server, nil)
	ctx := t.Context()
	check := func(chunks []AreaChunk3D, scale int, err error) {
		t.Helper()
		if err != nil || len(chunks) != 1 {
			t.Fatal(chunks, err)
		}
		row := chunks[0]
		if row.CX != -1 || row.CY != 2 || row.CZ != 0 || row.Chunk == nil || row.Chunk.Scale != scale || row.Chunk.Metadata["title"] != "base" ||
			!reflect.DeepEqual(row.Chunk.Block3D(1, 0, 1), Record{"n": uint64(9)}) {
			t.Fatal(row)
		}
	}
	chunks, err := client.GetArea3D(ctx, "space", -1, 2, 0, -1, 2, 0, "n")
	check(chunks, 0, err)
	read, err := client.GetArea3DWithSchema(ctx, "space", -1, 2, 0, -1, 2, 0, "n")
	check(read.Chunks, 0, err)
	page, err := client.GetAreaPage3D(ctx, "volume", -1, 2, 0, -1, 2, 0, AreaPageOptions3D{Limit: 1, Scale: 2, Reduction: ReduceFirst}, "n")
	check(page.Chunks, 2, err)
	if read.SchemaVersion != 7 || page.SchemaVersion != 7 || page.More || page.After != nil {
		t.Fatal(read, page)
	}
}

func TestFilteredScanTransactionWire(t *testing.T) {
	const first = "SCAN CHUNKS FROM space LIMIT 2 WHERE n > $1 WITH DATA COLUMNS n"
	const second = "SCAN CHUNKS FROM space AFTER 0 1 0 LIMIT 2 WHERE n > $1 WITH DATA COLUMNS n"
	const last = "SCAN CHUNKS FROM space AFTER 1 0 0 LIMIT 2 WHERE n > $1 WITH DATA COLUMNS n"
	row := testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(42), wireChunkBulk(t, wireProjectedChunk))
	page := func(rows string, more bool, after string) string {
		return testfixture.RespMap("chunks", rows, "more", testfixture.RespBool(more), "after", after, "epoch", testfixture.RespBulk("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
			"position", testfixture.RespInt(43), "retained_deletion_floor", testfixture.RespInt(12))
	}
	frames := map[string]string{
		"BEGIN READ ONLY": "+OK\r\n",
		"DESCRIBE space":  modelDescription(3, false),
		"COMMIT":          testfixture.RespNull,
		first:             page(testfixture.RespArray(row), true, testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(1), testfixture.RespInt(0))),
		second:            page(testfixture.RespArray(), true, testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0), testfixture.RespInt(0))),
		last:              page(testfixture.RespArray(), false, testfixture.RespNull),
	}
	// Integer parameters use eight little-endian bytes even for a u8 column.
	wantParams := [][]byte{{4, 0, 0, 0, 0, 0, 0, 0}}
	s := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, line string) {
		if line == first || line == second || line == last {
			if params := s.paramsOf(conn); !reflect.DeepEqual(params, wantParams) {
				t.Errorf("%s: parameter frames %x, want %x", line, params, wantParams)
				writeServerError(conn, "ERR INVALID_ARGUMENT wrong scan parameter")
				return
			}
		}
		if frame, ok := frames[line]; ok {
			writeRaw(conn, frame)
		} else {
			writeServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	c := newTestClient(t, s, nil)
	ctx := t.Context()
	version, err := c.Transaction(ctx, func(tx *Tx) error {
		opts := ScanOptions3D{Limit: 2, Where: Where("n > $1", Arg{"n", 4}), WithData: true, Columns: []string{"n"}}
		for i, want := range []*ChunkCoord3D{{CY: 1}, {CX: 1}, nil} {
			got, err := tx.ScanChunks3DWithOptions(ctx, "space", opts)
			if err != nil {
				return err
			}
			if !reflect.DeepEqual(got.After, want) || got.More != (want != nil) || got.Position == nil || *got.Position != 43 || got.RetainedDeletionFloor != 12 {
				t.Errorf("page %d: %+v", i, got)
			}
			if i == 0 {
				if len(got.Chunks) != 1 || got.Chunks[0].Version != 42 || got.Chunks[0].Chunk == nil || got.Chunks[0].Chunk.Metadata["title"] != "base" {
					t.Errorf("first page: %+v", got)
				}
			} else if len(got.Chunks) != 0 {
				t.Errorf("page %d returned rows: %+v", i, got.Chunks)
			}
			opts.After, opts.Epoch = got.After, got.Epoch
		}
		return nil
	}, TxReadOnly())
	if err != nil || version != 0 {
		t.Fatal(version, err)
	}
	if got := s.commands(); len(got) == 0 || verbOf(got[0]) != "HELLO" || !slices.Equal(got[1:], []string{"BEGIN READ ONLY", "DESCRIBE space", first, second, last, "COMMIT"}) {
		t.Fatal(got)
	}
}

func TestAggregateAndReturningTransactionWire(t *testing.T) {
	const set = "SET BLOCK -1 2 0 IN space n = $1 RETURNING n"
	const del = "DELETE BLOCK -1 2 0 FROM space IF n > $1 RETURNING OLD n"
	const aggregate = "AGGREGATE CHUNK -1 2 0 FROM space COUNT(*), SUM(n)"
	const byChunk = "AGGREGATE CHUNK -1 2 0 FROM space COUNT(*) WHERE n > $1 BY CHUNK"
	returned := testfixture.RespMap("applied", testfixture.RespBool(true), "version", testfixture.RespNull,
		"rows", testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(9))))
	frames := map[string]string{
		"BEGIN":          "+OK\r\n",
		"DESCRIBE space": modelDescription(3, false),
		"ROLLBACK":       "+OK\r\n",
		set:              returned,
		del:              testfixture.RespMap("applied", testfixture.RespBool(false), "version", testfixture.RespNull, "rows", testfixture.RespArray()),
		aggregate:        testfixture.RespMap("count(*)", testfixture.RespInt(1), "sum(n)", testfixture.RespInt(9)),
		byChunk:          testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(1))),
	}
	s := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		if frame, ok := frames[line]; ok {
			writeRaw(conn, frame)
		} else {
			writeServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	c := newTestClient(t, s, nil)
	ctx := t.Context()
	rollback := errors.New("discard staged changes")
	_, err := c.Transaction(ctx, func(tx *Tx) error {
		r := Returning{Columns: []string{"n"}}
		result, err := tx.SetBlock3DReturning(ctx, "space", -1, 2, 0, Record{"n": 9}, r)
		if err != nil {
			return err
		}
		if !result.Applied || result.Version != nil || !reflect.DeepEqual(result.Rows, []ReturnedRow{{X: -1, Y: 2, Values: Record{"n": uint64(9)}}}) {
			t.Error(result)
		}
		r.Old = true
		refused, err := tx.DeleteBlock3DReturning(ctx, "space", -1, 2, 0, r, If("n > $1"), WithArgs(Arg{"n", 20}))
		if err != nil {
			return err
		}
		if refused.Applied || refused.Version != nil || len(refused.Rows) != 0 {
			t.Error(refused)
		}
		selector := ChunkSelector{Chunk3D: &ChunkCoord3D{CX: -1, CY: 2}}
		summary, err := tx.Aggregate(ctx, "space", selector, CountAll(), SumOf("n"))
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(summary.Values, []any{int64(1), int64(9)}) {
			t.Error(summary)
		}
		rows, err := tx.AggregateByChunkWhere(ctx, "space", selector, Where("n > $1", Arg{"n", 4}), CountAll())
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(rows, []AggregateRow{{CX: -1, CY: 2, Values: []any{int64(1)}}}) {
			t.Error(rows)
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	want := []string{"BEGIN", "DESCRIBE space", set, del, aggregate, byChunk, "ROLLBACK"}
	if got := s.commands(); len(got) == 0 || verbOf(got[0]) != "HELLO" || !slices.Equal(got[1:], want) {
		t.Fatal(got)
	}
}

func TestReturningColumnKeyword(t *testing.T) {
	for _, column := range []string{"old", "new"} {
		r := Returning{Columns: []string{column}}
		if clause, err := r.clause("SET BLOCK", false); err != nil || clause != " RETURNING NEW "+column {
			t.Fatal(clause, err)
		}
	}
}

func TestShowSlotsPeerAndLastAckWire(t *testing.T) {
	peer := "[127.0.0.1]:51234"
	zero, maxTime := uint64(0), uint64(math.MaxUint64)
	for _, tc := range []struct {
		name, peer, ack string
		wantPeer        *string
		wantAck         *uint64
		attached        bool
		invalid         bool
	}{
		{"older server", "", "", nil, nil, false, false},
		{"detached", testfixture.RespNull, testfixture.RespNull, nil, nil, false, false},
		{"before first ACK", testfixture.RespBulk(peer), testfixture.RespNull, &peer, nil, true, false},
		{"redacted peer", testfixture.RespNull, testfixture.RespInt(0), nil, &zero, true, false},
		{"big elapsed time", testfixture.RespBulk(peer), "(18446744073709551615\r\n", &peer, &maxTime, true, false},
		{"bad peer", testfixture.RespInt(1), testfixture.RespNull, nil, nil, true, true},
		{"bad elapsed time", testfixture.RespNull, testfixture.RespInt(-1), nil, nil, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := testfixture.RespMap("table", testfixture.RespBulk("space"), "name", testfixture.RespBulk("consumer"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch),
				"acked", testfixture.RespInt(12), "revision", testfixture.RespInt(42), "lag_revisions", testfixture.RespInt(30), "retained_bytes", testfixture.RespInt(50),
				"attached", testfixture.RespBool(tc.attached), "lost", testfixture.RespBool(false), "lost_reason", testfixture.RespNull, "filters", slotFiltersReply(), "owner", testfixture.RespNull)
			if tc.peer != "" {
				row = withMapEntry(t, withMapEntry(t, row, "peer", tc.peer), "last_ack_ms", tc.ack)
			}
			client := newTestClient(t, newFakeServer(t, respondWith(testfixture.RespArray(row))), nil)
			slots, err := client.SlotsWithPrefix(t.Context(), "space", "con")
			if tc.invalid {
				if !errors.Is(err, ErrProtocol) {
					t.Fatal(slots, err)
				}
				return
			}
			if err != nil || len(slots) != 1 {
				t.Fatal(slots, err)
			}
			slot := slots[0]
			if !reflect.DeepEqual(slot.Peer, tc.wantPeer) || !reflect.DeepEqual(slot.LastAckMS, tc.wantAck) ||
				slot.LagRevisions != 30 || slot.Attached != tc.attached || slot.Owner != nil || slot.Filters == nil || len(slot.Filters.Area) != 6 {
				t.Fatal(slot)
			}
		})
	}
}

func TestFoundationRejectedParametersKeepConnection(t *testing.T) {
	server := newFakeServer(t, func(s *fakeServer, conn net.Conn, statement string) {
		switch verbOf(statement) {
		case "HELLO":
			writeRaw(conn, foundationHelloReply())
		case "PING":
			writeSimple(conn, "PONG")
		default:
			if len(s.paramsOf(conn)) != 2 {
				t.Errorf("incorrect lexical framing: %v", s.paramsOf(conn))
			}
			writeRaw(conn, "-ERR SYNTAX reason=parameter_refs Future-Key=retained diagnostic\r\n")
		}
	})
	c := newTestClient(t, server, nil)
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := c.Do(t.Context(), "bad $1 $1", []byte("one"), []byte("two"))
	var typed *Error
	if !errors.As(err, &typed) || typed.ServerCode != CodeSyntax || typed.ServerKeys["Future-Key"] != "retained" {
		t.Fatal(err)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	hellos := 0
	for _, statement := range server.commands() {
		if verbOf(statement) == "HELLO" {
			hellos++
		}
	}
	if hellos != 1 {
		t.Fatal("rejection caused reconnect", server.commands())
	}
}
