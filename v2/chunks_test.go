package chunkdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/chunkform"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

// worldSchema has a column of every type, with ids that are not 1..n as after
// ALTER, and chunks of 2x2 blocks.
func worldSchema() *Schema {
	return &Schema{
		Table: "world", Version: 3, ChunkWidth: 2, ChunkHeight: 2,
		Columns: []Column{
			{ID: 1, Name: "id", Type: TypeUint(10), Required: true},
			{ID: 3, Name: "temp", Type: TypeInt(8), Null: true},
			{ID: 4, Name: "solid", Type: TypeBool()},
			{ID: 5, Name: "h", Type: TypeF32(), Default: float32(1.5)},
			{ID: 6, Name: "d", Type: TypeF64()},
			{ID: 7, Name: "mask", Type: TypeBits(3), Null: true},
			{ID: 9, Name: "name", Type: TypeText(16), Null: true},
			{ID: 12, Name: "blob", Type: TypeBytes(4)},
		},
		Options: TableOptions{VarMaxChunkBytes: 1 << 20},
	}
}

func TestChunkFormLayout(t *testing.T) {
	schema := &Schema{
		Table: "t", Version: 1, ChunkWidth: 2, ChunkHeight: 2,
		Columns: []Column{
			{ID: 1, Name: "a", Type: TypeUint(64)},
			{ID: 2, Name: "b", Type: TypeInt(8), Null: true},
			{ID: 3, Name: "c", Type: TypeText(10), Null: true},
			{ID: 4, Name: "d", Type: TypeBits(5)},
		},
	}
	chunk := NewChunk(schema)
	d, _ := ParseBits("11001")
	chunk.SetBlock(0, 0, Record{"a": uint64(math.MaxUint64), "b": -3, "c": "hi", "d": d})
	chunk.Version = 2

	form, err := EncodeChunk(schema, chunk)
	if err != nil {
		t.Fatalf("EncodeChunk: %v", err)
	}
	// The public encoder emits the checked envelope and stable descriptors.
	parsed, err := parseSectionedForm(form, uint64(len(form)), true)
	if err != nil || parsed.Header.Schema != 1 || parsed.Header.Version != 2 ||
		!bytes.Equal(parsed.Section(chunkform.Presence), []byte{1}) {
		t.Fatalf("checked form: %+v, %v", parsed, err)
	}
	spans, err := parseFormBlockSpans(parsed, 4)
	if err != nil || len(spans) != 3 || spans[0].ID != 1 || spans[1].ID != 2 || spans[2].ID != 4 {
		t.Fatalf("stable descriptors: %+v, %v", spans, err)
	}

	decoded, err := DecodeChunk(schema, form)
	if err != nil {
		t.Fatalf("DecodeChunk: %v", err)
	}
	if decoded.Version != 2 || decoded.SchemaVersion != 1 || !reflect.DeepEqual(decoded.Present, []bool{true, false, false, false}) {
		t.Fatalf("got %+v", decoded)
	}
	block := decoded.Block(0, 0)
	if block["a"] != uint64(math.MaxUint64) || block["b"] != int64(-3) || block["c"] != "hi" || !block["d"].(Bits).Equal(d) {
		t.Fatalf("got %v", block)
	}
	if decoded.Block(1, 0) != nil {
		t.Fatal("an absent block has values")
	}
}

// A form read with COLUMNS holds the sections of the named columns in that
// order, then their text and bytes values.
func TestDecodeChunkWithColumns(t *testing.T) {
	schema := worldSchema()
	chunk := NewChunk(schema)
	chunk.SetBlock(1, 0, Record{"id": 5, "name": "x", "blob": []byte{9}, "temp": -1})
	form, err := encodeSectionedChunk(schema, chunk, "name", "temp")
	if err != nil {
		t.Fatal(err)
	}

	decoded, err := DecodeChunk(schema, form, "name", "temp")
	if err != nil {
		t.Fatalf("DecodeChunk: %v", err)
	}
	if len(decoded.Columns) != 2 || decoded.Columns["temp"][1] != int64(-1) || decoded.Columns["name"][1] != "x" {
		t.Fatalf("got %v", decoded.Columns)
	}
}

func TestSectionedDenseDecodedCellsAreBounded(t *testing.T) {
	schema := &Schema{Dims: 2, Version: 1, ChunkWidth: 4096, ChunkHeight: 2}
	for i := range 513 {
		schema.Columns = append(schema.Columns, Column{ID: uint32(i + 1), Name: fmt.Sprintf("v%d", i), Type: TypeText(8), Null: true})
	}
	form := chunkform.Form{
		Header: chunkform.Header{Schema: 1, Version: 1},
		Sections: []chunkform.Section{
			{Kind: chunkform.Presence, Body: make([]byte, 1024)},
			{Kind: chunkform.BlockSpans, Body: make([]byte, 4)},
		},
	}
	data, err := serializeSectionedForm(form, math.MaxUint32)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeSectionedChunk(schema, data); err == nil || !strings.Contains(err.Error(), "column values") {
		t.Fatal("unbounded dense decode", err)
	}
	form.Header.Flags = chunkform.Projected
	data, err = serializeSectionedForm(form, math.MaxUint32)
	if err != nil {
		t.Fatal(err)
	}
	chunk, err := decodeSectionedChunk(schema, data, "v0")
	if err != nil || len(chunk.Columns) != 1 || len(chunk.Columns["v0"]) != 8192 {
		t.Fatal(chunk, err)
	}
}

func TestChunkModelThreeDimensionalWire(t *testing.T) {
	server := fakeserver.NewModelServer(t, 3, true)
	client := newTestClient(t, server, nil)
	schema, err := client.Describe(t.Context(), "space")
	if err != nil {
		t.Fatal(err)
	}
	chunk := NewChunk(schema)
	chunk.SetBlock3D(1, 0, 1, Record{"n": 9})
	chunk.Metadata = Record{"title": "base"}
	form, err := encodeSectionedChunk(schema, chunk)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, want string
		run        func() error
	}{
		{"get", "GET BLOCK -1 2 0 FROM space COLUMNS n", func() error { _, err := client.GetBlock3D(t.Context(), "space", -1, 2, 0); return err }},
		{"metadata", "GET BLOCK -1 2 -9223372036854775808 FROM space COLUMNS n WITH VERSION WITH SCHEMA", func() error {
			read, err := client.GetBlock3DWithMetadata(t.Context(), "space", -1, 2, math.MinInt64)
			if err == nil && (read.Version == nil || *read.Version != 9 || read.SchemaVersion != 7) {
				t.Fatal(read)
			}
			return err
		}},
		{"set", "SET BLOCK 1 2 0 IN space n = $1 IF VERSION 9", func() error {
			_, err := client.SetBlock3D(t.Context(), "space", 1, 2, 0, Record{"n": 7}, IfVersion(9))
			return err
		}},
		{"delete", "DELETE BLOCK 1 2 -3 FROM space IF VERSION 9", func() error { _, err := client.DeleteBlock3D(t.Context(), "space", 1, 2, -3, IfVersion(9)); return err }},
		{"chunk", "GET CHUNK 1 2 0 FROM space COLUMNS n", func() error { _, err := client.GetChunk3D(t.Context(), "space", 1, 2, 0); return err }},
		{"raw", "GET CHUNK 1 2 -3 FROM space", func() error { _, err := client.GetChunkRaw3D(t.Context(), "space", 1, 2, -3); return err }},
		{"replace", "SET CHUNK 1 2 0 IN space $1 IF ABSENT", func() error {
			_, err := client.SetChunk3D(t.Context(), "space", 1, 2, 0, chunk, IfAbsent())
			return err
		}},
		{"raw replace", "SET CHUNK 1 2 3 IN space $1 IF VERSION 9", func() error {
			_, err := client.SetChunkRaw3D(t.Context(), "space", 1, 2, 3, form, IfVersion(9))
			return err
		}},
		{"box", "GET AREA -1 -2 -3 TO 4 5 0 FROM space COLUMNS n", func() error { _, err := client.GetArea3D(t.Context(), "space", -1, -2, -3, 4, 5, 0); return err }},
		{"box schema", "GET AREA 0 0 0 TO 1 2 3 FROM space COLUMNS n WITH SCHEMA", func() error {
			read, err := client.GetArea3DWithSchema(t.Context(), "space", 0, 0, 0, 1, 2, 3)
			if err == nil && read.SchemaVersion != 7 {
				t.Fatal(read)
			}
			return err
		}},
		{"ball", "GET AREA AROUND 1 2 0 RADIUS 4 FROM space COLUMNS n", func() error { _, err := client.GetAreaAround3D(t.Context(), "space", 1, 2, 0, 4); return err }},
		{"meta", "SET CHUNK 1 2 0 IN space META title = $1 IF ABSENT", func() error {
			_, err := client.SetChunkMetadata3D(t.Context(), "space", 1, 2, 0, Record{"title": nil}, IfAbsent())
			if err == nil {
				params := server.LastParams(t)
				if len(params) != 1 || params[0] != nil {
					t.Fatal(params)
				}
			}
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := test.run(); err != nil {
				t.Fatal(err)
			}
			if got := server.LastCommand(t); got != test.want {
				t.Fatalf("wire %q, want %q", got, test.want)
			}
		})
	}
	// A block-only form must not synthesize or overwrite required metadata.
	chunk.Metadata = nil
	if _, err := client.SetChunkColumns3D(t.Context(), "space", 1, 2, 0, []string{"n"}, chunk, IfVersion(9)); err != nil {
		t.Fatal(err)
	}
	if got := server.LastCommand(t); got != "SET CHUNK 1 2 0 IN space COLUMNS n $1 IF VERSION 9" {
		t.Fatal(got)
	}
	params := server.LastParams(t)
	partial, err := parseSectionedForm(params[0], uint64(len(params[0])), true)
	if err != nil || partial.Header.Flags&chunkform.Projected == 0 || partial.Section(chunkform.ChunkColumns) != nil {
		t.Fatalf("metadata was replaced: %+v %v", partial, err)
	}
	spans, err := parseFormBlockSpans(partial, 8)
	if err != nil || len(spans) != 1 || !bytes.Equal(spans[0].Values, []byte{0, 0, 0, 0, 0, 9, 0, 0}) {
		t.Fatalf("projection: %+v %v", spans, err)
	}
	before := len(server.Commands())
	if _, err := client.SetChunk3D(t.Context(), "space", 0, 0, 0, chunk, IfAbsent(), IfVersion(1)); err == nil {
		t.Fatal("conflicting conditions accepted")
	}
	if _, err := client.SetBlock3D(t.Context(), "space", 0, 0, 0, Record{"n": 1}, IfAbsent()); err == nil {
		t.Fatal("block IF ABSENT ignored")
	}
	if _, err := client.SetBlock(t.Context(), "space", 0, 0, Record{"n": 1}, IfAbsent()); err == nil {
		t.Fatal("two-axis block IF ABSENT ignored")
	}
	if len(server.Commands()) != before {
		t.Fatal("invalid mutation reached the wire")
	}
}

func TestChunkModelThreeDimensionalFeedFilters(t *testing.T) {
	epoch := strings.Repeat("a", 32)
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch routing.Command(line) {
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, testfixture.ModelDescription(3, false))
		case "WATCH":
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(epoch, testfixture.RespInt(0)))
		default:
			fakeserver.WriteSimple(conn, "OK")
		}
	}))
	client := newTestClient(t, server, nil)
	area := &Area3D{CX0: -1, CY0: -2, CZ0: 0, CX1: 3, CY1: 4, CZ1: 0}
	if err := client.CreateSlotWithOptions(t.Context(), "space", "reader", SlotOptions{Area3D: area, Columns: []string{"n"}, NoBefore: true, Chunks: true}); err != nil {
		t.Fatal(err)
	}
	if got := server.LastCommand(t); got != "CREATE SLOT 'reader' ON space AREA -1 -2 0 TO 3 4 0 COLUMNS (n) NO BEFORE CHUNKS" {
		t.Fatal(got)
	}
	watch, err := client.Watch(t.Context(), "space", WatchOptions{Area3D: area, Columns: []string{"n"}, Chunks: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := server.Commands(); len(got) < 3 || !slices.Equal(got[len(got)-3:], []string{"WATCH space AREA -1 -2 0 TO 3 4 0 COLUMNS (n) CHUNKS", "HELLO 3", "DESCRIBE space"}) {
		t.Fatal(got)
	}
	if err := watch.Close(); err != nil {
		t.Fatal(err)
	}
	before := len(server.Commands())
	if _, err := client.Watch(t.Context(), "space", WatchOptions{Area: &Area{}, Area3D: area}); err == nil {
		t.Fatal("ambiguous dimensions accepted")
	}
	if err := client.CreateSlotWithOptions(t.Context(), "space", "bad", SlotOptions{Area3D: &Area3D{CZ0: 1, CZ1: 0}}); err == nil {
		t.Fatal("inverted z accepted")
	}
	if len(server.Commands()) != before {
		t.Fatal("invalid feed filters reached the wire")
	}
	filters, err := parseSlotFilters(fakeserver.ReadOne(t, testfixture.RespMap("area", testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(-2), testfixture.RespInt(0), testfixture.RespInt(3), testfixture.RespInt(4), testfixture.RespInt(0)),
		"columns", testfixture.RespNull, "column_ids", testfixture.RespNull, "no_before", testfixture.RespBool(false), "chunks", testfixture.RespBool(false))))
	if err != nil || len(filters.Area) != 6 || filters.Area[2] != 0 || filters.Area[5] != 0 {
		t.Fatalf("filters %+v %v", filters, err)
	}
}

func TestSectionedMetadataRefusalBoundsAllocation(t *testing.T) {
	schema := &Schema{Table: "space", Version: 1, Dims: 3, ChunkWidth: 1, ChunkHeight: 1, ChunkDepth: 1,
		Columns: []Column{{ID: 1, Name: "n", Type: TypeUint(8)}}, Options: TableOptions{VarMaxChunkBytes: 13}}
	metadata := Record{}
	shared := make([]byte, 64*1024)
	for i := 0; i < 128; i++ {
		name := fmt.Sprintf("v%d", i)
		schema.ChunkColumns = append(schema.ChunkColumns, Column{ID: uint32(i + 1), Name: name, Type: TypeBytes(len(shared)), Null: true})
		metadata[name] = shared
	}
	chunk := NewChunk(schema)
	chunk.Metadata = metadata
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := encodeSectionedChunk(schema, chunk)
	runtime.ReadMemStats(&after)
	if err == nil || !strings.Contains(err.Error(), "variable data") {
		t.Fatal(err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 4*1024*1024 {
		t.Fatalf("refused metadata expanded repeated payloads: allocated %d bytes", allocated)
	}
}

func TestSectionedRawBoundAfterQuotaReduction(t *testing.T) {
	schema := &Schema{Table: "space", Version: 1, Dims: 3, ChunkWidth: 1, ChunkHeight: 1, ChunkDepth: 1,
		Columns:      []Column{{ID: 1, Name: "n", Type: TypeUint(8)}},
		ChunkColumns: []Column{{ID: 1, Name: "title", Type: TypeText(1024), Null: true}},
		Options:      TableOptions{VarMaxChunkBytes: 1 << 20}}
	chunk := NewChunk(schema)
	chunk.Metadata = Record{"title": strings.Repeat("x", 512)}
	form, err := encodeSectionedChunk(schema, chunk)
	if err != nil {
		t.Fatal(err)
	}
	schema.Options.VarMaxChunkBytes = 13
	limit, err := sectionedChunkFormLimit(schema)
	if err != nil || limit < uint64(len(form)) {
		t.Fatal(limit, len(form), err)
	}
	if _, err := decodeSectionedChunk(schema, form); err != nil {
		t.Fatal(err)
	}
}

func TestChunkModelTypedRequestsDeferLoweredQuota(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch routing.Command(line) {
		case "DESCRIBE":
			description := strings.Replace(testfixture.ModelDescription(3, false), testfixture.FakeColumn(1, "n", "u8", false, false, testfixture.RespInt(0)), testfixture.FakeColumn(1, "n", "text(1024)", false, false, testfixture.RespBulk("")), 1)
			description = strings.ReplaceAll(description, testfixture.RespBulk("text(8)"), testfixture.RespBulk("text(1024)"))
			description = strings.Replace(description, testfixture.RespInt(1<<20), testfixture.RespInt(13), 1)
			fakeserver.WriteRaw(conn, description)
		case "SET CHUNK":
			fakeserver.WriteRaw(conn, testfixture.RespInt(8))
		default:
			fakeserver.WriteSimple(conn, "OK")
		}
	}))
	client := newTestClient(t, server, nil)
	schema, err := client.Describe(t.Context(), "space")
	if err != nil {
		t.Fatal(err)
	}
	chunk := NewChunk(schema)
	chunk.SetBlock3D(0, 0, 0, Record{"n": strings.Repeat("x", 512)})
	chunk.Metadata = Record{"title": strings.Repeat("y", 512)}
	if _, err := encodeSectionedChunk(schema, chunk); err == nil {
		t.Fatal("standalone configured budget ignored")
	}
	for _, partial := range []bool{false, true} {
		var err error
		if partial {
			_, err = client.SetChunkColumns3D(t.Context(), "space", 0, 0, 0, []string{"n"}, chunk)
		} else {
			_, err = client.SetChunk3D(t.Context(), "space", 0, 0, 0, chunk)
		}
		if err != nil {
			t.Fatal(partial, err)
		}
		frames := server.LastParams(t)
		if len(frames) != 1 || len(frames[0]) <= 512 {
			t.Fatal("typed request not sent intact")
		}
	}
	if schema.Options.VarMaxChunkBytes != 13 {
		t.Fatal("cached quota changed")
	}
}

func typedSectionFixture() (*Schema, []chunkform.Section) {
	schema := &Schema{Table: "t", Dims: 2, Version: 7, ChunkWidth: 3, ChunkHeight: 1,
		Columns: []Column{{ID: 20, Name: "left", Type: TypeUint(3)},
			{ID: 17, Name: "future", Type: ColumnType{Kind: ColumnUnknown, RawType: "future"}, Null: true},
			{ID: 4, Name: "right", Type: TypeUint(8)}}}
	spans := make([]byte, 76)
	binary.LittleEndian.PutUint32(spans, 3)
	for i, fields := range [][]uint32{{20, 3, 0, 2, 0, 0}, {17, 9, 2, 4, 0, 1}, {4, 8, 6, 3, 0, 0}} {
		for j, v := range fields {
			binary.LittleEndian.PutUint32(spans[4+24*i+4*j:], v)
		}
	}
	return schema, []chunkform.Section{{Kind: 1, Body: []byte{7}}, {Kind: 2, Body: []byte{0xe9, 1, 0xff, 1, 6, 0, 11, 22, 33}},
		{Kind: 3, Body: []byte{5}}, {Kind: 6, Body: spans}, {Kind: 99, Body: []byte{0xad}}}
}

func TestTypedSectionedUnknownColumnKeepsKnownNeighbours(t *testing.T) {
	schema, sections := typedSectionFixture()
	data := sectionFixture(sections)
	chunk, err := decodeSectionedChunk(schema, data)
	if err != nil {
		t.Fatal(err)
	}
	if chunk.Version != 42 || chunk.SchemaVersion != 7 || chunk.CommitTimeMS != 11 || chunk.Depth != 1 {
		t.Fatalf("identity %+v", chunk)
	}
	if !reflect.DeepEqual(chunk.Columns["left"], []any{uint64(1), uint64(5), uint64(7)}) ||
		!reflect.DeepEqual(chunk.Columns["right"], []any{uint64(11), uint64(22), uint64(33)}) {
		t.Fatalf("known columns: %+v", chunk.Columns)
	}
	unknown := chunk.Columns["future"]
	if !bytes.Equal(unknown[0].([]byte), []byte{0xff, 1}) || unknown[1] != nil || !bytes.Equal(unknown[2].([]byte), []byte{1, 0}) {
		t.Fatalf("opaque values: %+v", unknown)
	}
	if !bytes.Equal(chunk.UnknownSections[99], []byte{0xad}) {
		t.Fatal("unknown section lost")
	}
	data[len(data)-1] = 0
	if !bytes.Equal(chunk.UnknownSections[99], []byte{0xad}) {
		t.Fatal("opaque section aliases input")
	}
	binary.LittleEndian.PutUint32(sections[3].Body[8:], 4)
	if _, err := decodeSectionedChunk(schema, sectionFixture(sections)); err == nil {
		t.Fatal("schema width mismatch accepted")
	}
}

func metadataSection(emptyText bool) []byte {
	body := make([]byte, 4+3*16)
	binary.LittleEndian.PutUint32(body, 3)
	for i, id := range []uint32{2, 7, 8} {
		binary.LittleEndian.PutUint32(body[4+16*i:], id)
	}
	binary.LittleEndian.PutUint32(body[12:], 52)
	binary.LittleEndian.PutUint32(body[16:], 2)
	if !emptyText {
		binary.LittleEndian.PutUint16(body[24:], 1)
	}
	binary.LittleEndian.PutUint32(body[28:], 54)
	binary.LittleEndian.PutUint32(body[44:], 54)
	return append(body, 3, 0)
}

func TestTypedSectionedMetadataAndCombinedVariableBudget(t *testing.T) {
	schema, sections := typedSectionFixture()
	schema.Columns = append(schema.Columns, Column{ID: 9, Name: "label", Type: TypeText(10), Null: true})
	schema.ChunkColumns = []Column{{ID: 2, Name: "status", Type: TypeUint(10)},
		{ID: 7, Name: "title", Type: TypeText(10), Null: true}, {ID: 8, Name: "empty", Type: TypeBytes(3)}}
	vars := binary.LittleEndian.AppendUint32(nil, 9)
	vars = binary.LittleEndian.AppendUint32(vars, 0)
	vars = binary.LittleEndian.AppendUint32(vars, 2)
	vars = append(vars, 'h', 'i')
	sections = []chunkform.Section{sections[0], sections[1], sections[2], {Kind: 4, Body: vars}, {Kind: 5, Body: metadataSection(true)}, sections[3]}
	schema.Options.VarMaxChunkBytes = 26
	chunk, err := decodeSectionedChunk(schema, sectionFixture(sections))
	if err != nil {
		t.Fatal(err)
	}
	if chunk.Metadata["status"] != uint64(3) || chunk.Metadata["title"] != "" || !reflect.DeepEqual(chunk.Metadata["empty"], []byte{}) || chunk.Columns["label"][0] != "hi" {
		t.Fatalf("metadata %+v / columns %+v", chunk.Metadata, chunk.Columns)
	}
	schema.Options.VarMaxChunkBytes = 25
	if _, err := decodeSectionedChunk(schema, sectionFixture(sections)); err != nil {
		t.Fatalf("stored values became unreadable after lowering the write quota: %v", err)
	}
	sections[4].Body = metadataSection(false)
	schema.Options.VarMaxChunkBytes = 14
	chunk, err = decodeSectionedChunk(schema, sectionFixture(sections))
	if err != nil || chunk.Metadata["title"] != nil {
		t.Fatalf("NULL metadata: %+v %v", chunk, err)
	}
	sections[3].Body[len(vars)-1] = 0xff
	if _, err := decodeSectionedChunk(schema, sectionFixture(sections)); err == nil {
		t.Fatal("invalid text accepted")
	}
}

func TestSectionedReadUsesCombinedHardVariableLimit(t *testing.T) {
	const hard = 64 * 1024 * 1024
	schema := &Schema{Table: "t", Dims: 2, Version: 7, ChunkWidth: 1, ChunkHeight: 1,
		Columns:      []Column{{ID: 1, Name: "n", Type: TypeUint(1)}, {ID: 2, Name: "data", Type: TypeBytes(hard)}},
		ChunkColumns: []Column{{ID: 3, Name: "title", Type: TypeBytes(1), Null: true}}}
	schema.Options.VarMaxChunkBytes = 25
	spans := make([]byte, 28)
	for i, field := range []uint32{1, 1, 1, 0, 1, 0, 0} {
		binary.LittleEndian.PutUint32(spans[4*i:], field)
	}
	vars := make([]byte, hard-12)
	binary.LittleEndian.PutUint32(vars, 2)
	binary.LittleEndian.PutUint32(vars[8:], uint32(len(vars)-12))
	row := make([]byte, 20)
	binary.LittleEndian.PutUint32(row, 1)
	binary.LittleEndian.PutUint32(row[4:], 3)
	binary.LittleEndian.PutUint32(row[12:], 20)
	sections := []chunkform.Section{{Kind: 1, Body: []byte{1}}, {Kind: 2, Body: []byte{0}}, {Kind: 4, Body: vars}, {Kind: 5, Body: row}, {Kind: 6, Body: spans}}
	chunk, err := decodeSectionedChunk(schema, sectionFixture(sections))
	if err != nil || len(chunk.Columns["data"][0].([]byte)) != hard-24 {
		t.Fatalf("exact combined hard limit rejected: %v", err)
	}
	// A nullable empty value costs 12 bytes, and one byte makes the sum overflow.
	row = append(row, 0)
	binary.LittleEndian.PutUint32(row[16:], 1)
	sections[3].Body = row
	if _, err := decodeSectionedChunk(schema, sectionFixture(sections)); err == nil || !strings.Contains(err.Error(), "hard byte limit") {
		t.Fatalf("combined hard limit ignored: %v", err)
	}
	sections[2].Body = make([]byte, hard+1)
	if _, err := decodeSectionedChunk(schema, sectionFixture(sections)); err == nil || !strings.Contains(err.Error(), "hard byte limit") {
		t.Fatalf("raw variable hard limit ignored: %v", err)
	}
}

func TestSectionedEncoderThreeDimensionalGolden(t *testing.T) {
	schema := &Schema{Table: "t", Dims: 3, Version: 7, ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 2,
		Columns: []Column{{ID: 1, Name: "n", Type: TypeUint(8)}}}
	chunk := NewChunk(schema)
	chunk.Version, chunk.CommitTimeMS = 42, 11
	chunk.SetBlock3D(1, 0, 1, Record{"n": uint64(9)})
	data, err := encodeSectionedChunk(schema, chunk)
	if err != nil {
		t.Fatal(err)
	}
	descriptors, err := hex.DecodeString("01000000010000000800000000000000080000000000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	want := sectionFixture([]chunkform.Section{{Kind: 1, Body: []byte{0x20}}, {Kind: 2, Body: []byte{0, 0, 0, 0, 0, 9, 0, 0}}, {Kind: 6, Body: descriptors}})
	if !bytes.Equal(data, want) {
		t.Fatalf("3D form got %x want %x", data, want)
	}
	decoded, err := decodeSectionedChunk(schema, data)
	if err != nil || decoded.Block3D(1, 0, 1)["n"] != uint64(9) {
		t.Fatalf("3D read %+v %v", decoded, err)
	}
}

func TestSectionedEncoderValuesMetadataAndProjection(t *testing.T) {
	schema := worldSchema()
	schema.ChunkColumns = []Column{{ID: 3, Name: "status", Type: TypeUint(10), Default: 3},
		{ID: 5, Name: "title", Type: TypeText(10), Null: true}, {ID: 9, Name: "empty", Type: TypeBytes(3)}}
	chunk := NewChunk(schema)
	chunk.SetBlock(0, 0, Record{"id": uint64(23), "temp": int8(-3), "solid": true, "name": "hi"})
	chunk.Metadata = Record{"title": ""}
	data, err := encodeSectionedChunk(schema, chunk)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeSectionedChunk(schema, data)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Block(0, 0)["id"] != uint64(23) || decoded.Block(0, 0)["temp"] != int64(-3) || decoded.Block(0, 0)["h"] != float32(1.5) || decoded.Block(0, 0)["name"] != "hi" {
		t.Fatalf("values %+v", decoded.Block(0, 0))
	}
	if decoded.Metadata["status"] != uint64(3) || decoded.Metadata["title"] != "" || !reflect.DeepEqual(decoded.Metadata["empty"], []byte{}) {
		t.Fatalf("metadata %+v", decoded.Metadata)
	}
	form, err := parseSectionedForm(data, uint64(len(data)), false)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := parseFormChunkColumns(form)
	if err != nil || !bytes.Equal(rows[0].Value, []byte{3, 0}) {
		t.Fatalf("packed metadata: %+v %v", rows, err)
	}
	projected, err := encodeSectionedChunk(schema, chunk, "name")
	if err != nil {
		t.Fatal(err)
	}
	partial, err := decodeSectionedChunk(schema, projected, "name")
	if err != nil || !partial.Projected || len(partial.Columns) != 1 || partial.Columns["name"][0] != "hi" || !reflect.DeepEqual(partial.Metadata, decoded.Metadata) {
		t.Fatalf("projection %+v %v", partial, err)
	}
	if _, err := decodeSectionedChunk(schema, projected); err == nil {
		t.Fatal("projection accepted as a full form")
	}
	schema.Options.VarMaxChunkBytes = 25 // block hi:14; nullable empty title:12.
	if _, err := encodeSectionedChunk(schema, chunk); err == nil {
		t.Fatal("combined variable budget ignored")
	}
	schema.Options.VarMaxChunkBytes = 26
	if _, err := encodeSectionedChunk(schema, chunk); err != nil {
		t.Fatal(err)
	}
	chunk.UnknownSections = map[uint16][]byte{99: {1}}
	if _, err := encodeSectionedChunk(schema, chunk); err == nil {
		t.Fatal("unknown section republished")
	}
	chunk.UnknownSections = nil
	chunk.Private = true
	chunk.Version = 1
	if _, err := encodeSectionedChunk(schema, chunk); err == nil {
		t.Fatal("private producing version accepted")
	}
	chunk.Version = 0
	chunk.CommitTimeMS = 0
	if _, err := encodeSectionedChunk(schema, chunk); err != nil {
		t.Fatal(err)
	}
	chunk.Metadata["status"] = 1024
	if _, err := encodeSectionedChunk(schema, chunk); err == nil {
		t.Fatal("out-of-range metadata accepted")
	}
}

func TestSectionedMetadataDefaultsAndExplicitNull(t *testing.T) {
	schema := &Schema{Table: "t", Dims: 2, Version: 7, ChunkWidth: 1, ChunkHeight: 1,
		Columns:      []Column{{ID: 1, Name: "n", Type: TypeUint(8)}},
		ChunkColumns: []Column{{ID: 2, Name: "title", Type: TypeText(10), Null: true, Default: "base"}}}
	chunk := NewChunk(schema)
	read := func() *Chunk {
		t.Helper()
		data, err := encodeSectionedChunk(schema, chunk)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := decodeSectionedChunk(schema, data)
		if err != nil {
			t.Fatal(err)
		}
		return decoded
	}
	if read().Metadata["title"] != "base" {
		t.Fatal("missing nullable metadata did not use its default")
	}
	chunk.Metadata = Record{"title": nil}
	if read().Metadata["title"] != nil {
		t.Fatal("explicit NULL did not override the default")
	}
	schema.ChunkColumns[0].Required = true
	schema.ChunkColumns[0].Default = nil
	chunk.Metadata = nil
	if _, err := encodeSectionedChunk(schema, chunk); err == nil {
		t.Fatal("missing REQUIRED nullable metadata accepted")
	}
	chunk.Metadata = Record{"title": nil}
	if read().Metadata["title"] != nil {
		t.Fatal("explicit nullable value was treated as missing")
	}
}

func TestSectionedBlockMutationPreservesRequiredMetadata(t *testing.T) {
	schema := &Schema{Table: "t", Dims: 2, Version: 7, ChunkWidth: 1, ChunkHeight: 1,
		Columns:      []Column{{ID: 1, Name: "n", Type: TypeUint(8)}},
		ChunkColumns: []Column{{ID: 2, Name: "title", Type: TypeText(10), Required: true}}}
	chunk := NewChunk(schema)
	chunk.SetBlock(0, 0, Record{"n": 9})
	data, err := encodeSectionedBlockMutation(schema, chunk, "n")
	if err != nil {
		t.Fatal(err)
	}
	form, err := parseSectionedForm(data, uint64(len(data)), true)
	if err != nil {
		t.Fatal(err)
	}
	if form.Header.Flags&chunkform.Projected == 0 || form.Section(chunkform.ChunkColumns) != nil {
		t.Fatal("block-only mutation replaces metadata")
	}
	spans, err := parseFormBlockSpans(form, 1)
	if err != nil || len(spans) != 1 || !bytes.Equal(spans[0].Values, []byte{9}) {
		t.Fatalf("spans: %+v %v", spans, err)
	}
	if _, err := decodeSectionedChunk(schema, data, "n"); err == nil {
		t.Fatal("incomplete mutation row accepted as a read")
	}
}

// Build malformed inputs independently of the validating serializer.
func sectionFixture(sections []chunkform.Section) []byte {
	data := make([]byte, 36+12*len(sections))
	copy(data, "CKCF")
	binary.LittleEndian.PutUint16(data[4:], 1)
	binary.LittleEndian.PutUint64(data[8:], 42)
	binary.LittleEndian.PutUint64(data[16:], 7)
	binary.LittleEndian.PutUint64(data[24:], 11)
	binary.LittleEndian.PutUint16(data[32:], uint16(len(sections)))
	for i, section := range sections {
		at := 36 + 12*i
		binary.LittleEndian.PutUint16(data[at:], section.Kind)
		binary.LittleEndian.PutUint32(data[at+4:], uint32(len(data)))
		binary.LittleEndian.PutUint32(data[at+8:], uint32(len(section.Body)))
		data = append(data, section.Body...)
	}
	return data
}

func TestRawChunkWriteAdmission(t *testing.T) {
	for _, mode := range []string{"client", "pool", "transaction"} {
		for _, scenario := range []string{"unknown", "oversize", "known"} {
			t.Run(mode+"/"+scenario, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				columns := []Column{
					{ID: 1, Name: "id", Type: TypeUint(9), Null: true},
					{ID: 2, Name: "label", Type: TypeText(16), Null: true},
					{ID: 3, Name: "blob", Type: TypeBytes(16)},
				}
				schema := &Schema{Table: "world", Dims: 2, Version: 1, ChunkWidth: 2, ChunkHeight: 2,
					Columns: columns, Options: TableOptions{VarMaxChunkBytes: 64}}
				chunk := NewChunk(schema)
				chunk.SetBlock(0, 0, Record{"id": 7, "label": "river", "blob": []byte{0, '\r', '\n', 255}})
				form, err := EncodeChunk(schema, chunk)
				if err != nil {
					t.Fatal(err)
				}
				wireColumns := []string{
					testfixture.FakeColumn(1, "id", "u9", true, false, testfixture.RespNull),
					testfixture.FakeColumn(2, "label", "text(16)", true, false, testfixture.RespNull),
					testfixture.FakeColumn(3, "blob", "bytes(16)", false, false, testfixture.RespNull),
				}
				if scenario == "unknown" {
					wireColumns[1] = testfixture.FakeColumn(2, "future", "future_fixed(19)", false, false, testfixture.RespNull)
				}
				server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, cn net.Conn, command string) {
					switch routing.Command(command) {
					case "DESCRIBE":
						description := fakeserver.DescribeReply("world", 1, wireColumns)
						description = strings.Replace(description, testfixture.RespBulk("var_max_chunk_bytes")+testfixture.RespInt(1<<20),
							testfixture.RespBulk("var_max_chunk_bytes")+testfixture.RespInt(64), 1)
						fakeserver.WriteRaw(cn, description)
					case "GET CHUNK":
						fakeserver.WriteRaw(cn, testfixture.RespBulk(string(form)))
					case "GET BLOCK":
						label := "river"
						if scenario == "unknown" {
							label = "opaque\x00bytes"
						}
						fakeserver.WriteRaw(cn, testfixture.RespArray(testfixture.RespInt(7), testfixture.RespBulk(label), testfixture.RespBulk("")))
					case "SET CHUNK":
						if scenario != "known" {
							t.Errorf("%s: refused SET CHUNK and its parameter reached the server", scenario)
						}
						params := s.ParamsOf(cn)
						if len(params) != 1 || !bytes.Equal(params[0], form) {
							t.Errorf("raw SET changed its bytes: %x", params)
						}
						if mode == "transaction" {
							fakeserver.WriteRaw(cn, testfixture.RespNull)
						} else {
							fakeserver.WriteRaw(cn, testfixture.RespInt(7))
						}
					case "BEGIN", "ROLLBACK":
						fakeserver.WriteSimple(cn, "OK")
					case "COMMIT":
						fakeserver.WriteRaw(cn, testfixture.RespInt(42))
					default:
						t.Errorf("unexpected request %s", command)
						fakeserver.WriteServerError(cn, "INVALID_ARGUMENT reason=unexpected_request")
					}
				}))
				exercise := func(read func() ([]byte, error), write func([]byte) error, probe func() (Record, error)) error {
					raw, err := read()
					if err != nil || !bytes.Equal(raw, form) {
						t.Fatalf("raw GET retention: %x, %v", raw, err)
					}
					if scenario == "oversize" {
						// Structural admission uses the hard variable ceiling after quota changes.
						limit, err := chunkFormLimit(schema)
						if err != nil {
							t.Fatal(err)
						}
						raw = make([]byte, limit+1)
					}
					err = write(raw)
					if scenario == "known" {
						if err != nil {
							t.Fatalf("known variable-width raw write: %v", err)
						}
					} else {
						if !errors.Is(err, ErrProtocol) {
							t.Fatalf("local %s refusal: %v", scenario, err)
						}
						if scenario == "unknown" && (!strings.Contains(err.Error(), "future") || !strings.Contains(err.Error(), "future_fixed(19)")) {
							t.Fatalf("refusal must name column and retained type: %v", err)
						}
						if scenario == "oversize" && !strings.Contains(err.Error(), "at most ") {
							t.Fatalf("wrong full-form bound: %v", err)
						}
					}
					// The completed row is a wire barrier after admission/refusal and
					// proves the same client/lease/transaction can still make progress.
					row, err := probe()
					if err != nil || row["id"] != uint64(7) {
						t.Fatalf("known neighbor/connection continuation: %v, %v", row, err)
					}
					if scenario == "unknown" && !bytes.Equal(row["future"].([]byte), []byte("opaque\x00bytes")) {
						t.Fatalf("unknown row bytes changed: %v", row)
					}
					return nil
				}
				switch mode {
				case "pool":
					pool := newTestPool(t, server, func(o *PoolOptions) { o.MaxConnections = 1 })
					err = exercise(func() ([]byte, error) { return pool.GetChunkRaw(ctx, "world", 0, 0) },
						func(raw []byte) error { _, err := pool.SetChunkRaw(ctx, "world", 0, 0, raw); return err },
						func() (Record, error) { return pool.GetBlock(ctx, "world", 0, 0) })
				case "transaction":
					client := newTestClient(t, server, nil)
					var version uint64
					version, err = client.Transaction(ctx, func(tx *Tx) error {
						return exercise(func() ([]byte, error) { return tx.GetChunkRaw(ctx, "world", 0, 0) },
							func(raw []byte) error { return tx.SetChunkRaw(ctx, "world", 0, 0, raw) },
							func() (Record, error) { return tx.GetBlock(ctx, "world", 0, 0) })
					})
					if err == nil && version != 42 {
						t.Fatalf("transaction continuation COMMIT: got %d", version)
					}
				default:
					client := newTestClient(t, server, nil)
					err = exercise(func() ([]byte, error) { return client.GetChunkRaw(ctx, "world", 0, 0) },
						func(raw []byte) error { _, err := client.SetChunkRaw(ctx, "world", 0, 0, raw); return err },
						func() (Record, error) { return client.GetBlock(ctx, "world", 0, 0) })
				}
				if err != nil {
					t.Fatal(err)
				}
				sets, describes := 0, 0
				for _, command := range server.Commands() {
					switch routing.Command(command) {
					case "SET CHUNK":
						sets++
					case "DESCRIBE":
						describes++
					}
				}
				wantSets := 0
				if scenario == "known" {
					wantSets = 1
				}
				if sets != wantSets || describes != 1 || server.AcceptedConns() != 1 {
					t.Fatalf("got SET=%d DESCRIBE=%d connections=%d; want %d, 1, 1", sets, describes, server.AcceptedConns(), wantSets)
				}
			})
		}
	}
}

func TestRawChunkFormLimit(t *testing.T) {
	schema := &Schema{Table: "world", Dims: 2, ChunkWidth: 3, ChunkHeight: 3,
		Columns: []Column{{Name: "id", Type: TypeUint(9), Null: true}, {Name: "solid", Type: TypeBool()},
			{Name: "label", Type: TypeText(16), Null: true}, {Name: "blob", Type: TypeBytes(16)}},
		Options: TableOptions{VarMaxChunkBytes: 64}}
	if limit, err := chunkFormLimit(schema); err != nil || limit != 67109041 {
		t.Fatalf("rounded sections and variable budget: %d, %v; want 67109041", limit, err)
	}
	for _, scenario := range []string{"dimensions", "geometry", "unknown", "fixed overflow", "budget overflow"} {
		t.Run(scenario, func(t *testing.T) {
			copy := schema.clone()
			switch scenario {
			case "dimensions":
				copy.Dims = 3
			case "geometry":
				copy.ChunkWidth = 0
			case "unknown":
				copy.Columns[0].Type = ColumnType{Kind: ColumnUnknown, RawType: "future9"}
			case "fixed overflow":
				copy.ChunkWidth, copy.ChunkHeight = 1<<30, 1<<30
				copy.Columns[0].Type = TypeUint(64)
			case "budget overflow":
				copy.Options.VarMaxChunkBytes = math.MaxUint64
			}
			if _, err := chunkFormLimit(copy); !errors.Is(err, ErrProtocol) {
				t.Fatalf("%s: want local refusal, got %v", scenario, err)
			}
		})
	}
}

func TestFoundationUnknownWidthKnownProjection(t *testing.T) {
	schema, err := parseSchema(fakeserver.ReadOne(t, fakeserver.DescribeReply("world", 1, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0)), testfixture.FakeColumn(2, "future", "new_type", false, false, testfixture.RespBulk("raw")), testfixture.FakeColumn(3, "flag", "bool", false, false, testfixture.RespBool(false))})))
	if err != nil {
		t.Fatal(err)
	}
	projected := schema.clone()
	projected.Columns = []Column{schema.Columns[0], schema.Columns[2]}
	chunk := NewChunk(projected)
	chunk.SetBlock(0, 0, Record{"id": 7, "flag": true})
	form, err := EncodeChunk(projected, chunk)
	if err != nil {
		t.Fatal(err)
	}
	form[6] = byte(chunkform.Projected)
	decoded, err := DecodeChunk(schema, form, "id", "flag")
	if err != nil || decoded.Block(0, 0)["id"] != uint64(7) || decoded.Block(0, 0)["flag"] != true {
		t.Fatal(decoded, err)
	}
}

func TestFakeWorldFormsMatchEncoder(t *testing.T) {
	schema := worldSchema()
	schema.Version = 1
	for i := range schema.Columns {
		schema.Columns[i].ID = uint32(i + 1)
	}
	chunk := NewChunk(schema)
	chunk.Version = 7

	for _, columns := range [][]string{nil, {"temp"}, {"name", "blob"}, {"mask", "h", "id"}} {
		want, err := encodeSectionedChunk(schema, chunk, columns...)
		if err != nil {
			t.Fatal(err)
		}
		if got := fakeserver.EmptyWorldForm(columns...); got != string(want) {
			t.Fatalf("fixture for %v differs from the encoder", columns)
		}
	}
}
