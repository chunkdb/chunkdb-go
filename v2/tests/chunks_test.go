package chunkdb_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"slices"
	"strings"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/chunkform"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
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

func TestChunkRoundTripEveryType(t *testing.T) {
	schema := worldSchema()
	chunk := NewChunk(schema)
	mask, _ := ParseBits("101")
	chunk.SetBlock(0, 0, Record{
		"id": 1023, "temp": int8(-128), "solid": true, "h": float32(-0.25), "d": math.Inf(1),
		"mask": mask, "name": "it's\r\n", "blob": []byte{0, '\r', '\n', 0xff},
	})
	// Unset columns take the default, NULL, or zero.
	chunk.SetBlock(1, 1, Record{"id": 7, "name": ""})
	chunk.SetBlock(0, 1, Record{"id": 0, "temp": 127, "d": math.NaN()})
	chunk.SetBlock(1, 0, Record{"id": 1})
	chunk.DeleteBlock(1, 0)

	form, err := EncodeChunk(schema, chunk)
	if err != nil {
		t.Fatalf("EncodeChunk: %v", err)
	}
	decoded, err := DecodeChunk(schema, form)
	if err != nil {
		t.Fatalf("DecodeChunk: %v", err)
	}
	first := decoded.Block(0, 0)
	if first["id"] != uint64(1023) || first["temp"] != int64(-128) || first["solid"] != true || first["h"] != float32(-0.25) ||
		first["d"] != math.Inf(1) || !first["mask"].(Bits).Equal(mask) || first["name"] != "it's\r\n" ||
		!bytes.Equal(first["blob"].([]byte), []byte{0, '\r', '\n', 0xff}) {
		t.Fatalf("got %v", first)
	}
	last := decoded.Block(1, 1)
	if last["id"] != uint64(7) || last["temp"] != nil || last["solid"] != false || last["h"] != float32(1.5) ||
		last["mask"] != nil || last["name"] != "" || !bytes.Equal(last["blob"].([]byte), []byte{}) {
		t.Fatalf("got %v", last)
	}
	if third := decoded.Block(0, 1); third["temp"] != int64(127) || !math.IsNaN(third["d"].(float64)) {
		t.Fatalf("got %v", third)
	}
	if decoded.Block(1, 0) != nil {
		t.Fatal("a deleted block is present")
	}
	// Encoding the decoded chunk gives the same form.
	again, err := EncodeChunk(schema, decoded)
	if err != nil || !bytes.Equal(again, form) {
		t.Fatalf("re-encoding: %v; the form changed", err)
	}
}

func TestDecodeChunkRejectsBadForms(t *testing.T) {
	schema := worldSchema()
	chunk := NewChunk(schema)
	chunk.SetBlock(0, 0, Record{"id": 1, "name": "abc"})
	form, _ := EncodeChunk(schema, chunk)
	var variableOffset int
	for i := 0; i < int(binary.LittleEndian.Uint16(form[32:])); i++ {
		entry := form[36+12*i:]
		if binary.LittleEndian.Uint16(entry) == chunkform.Variable {
			variableOffset = int(binary.LittleEndian.Uint32(entry[4:]))
			break
		}
	}
	if variableOffset == 0 {
		t.Fatal("missing variable section")
	}
	unknownID := bytes.Clone(form)
	binary.LittleEndian.PutUint32(unknownID[variableOffset:], 99)
	absentBlock := bytes.Clone(form)
	binary.LittleEndian.PutUint32(absentBlock[variableOffset+4:], 3)
	blockOver := bytes.Clone(form)
	binary.LittleEndian.PutUint32(blockOver[variableOffset+4:], 0xffffffff)
	lengthOver := bytes.Clone(form)
	binary.LittleEndian.PutUint32(lengthOver[variableOffset+8:], 0xffffffff)
	otherSchema := bytes.Clone(form)
	binary.LittleEndian.PutUint64(otherSchema[16:], 2)
	cases := map[string][]byte{
		"too short": form[:16], "other schema": otherSchema,
		"cut in a column": form[:100], "cut in a header": form[:variableOffset+6],
		"cut in a value":    form[:variableOffset+12+2],
		"unknown column id": unknownID, "absent block": absentBlock,
		"block over int32": blockOver, "length over int32": lengthOver,
	}
	for name, bad := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodeChunk(schema, bad); !errors.Is(err, ErrProtocol) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
		})
	}
	if _, err := DecodeChunk(schema, form, "nope"); err == nil {
		t.Fatal("DecodeChunk accepted an unknown column")
	}
}

func TestEncodeChunkRejects(t *testing.T) {
	schema := worldSchema()
	cases := map[string]func(*Chunk){
		"required without value": func(c *Chunk) { c.SetBlock(0, 0, Record{"temp": 1}) },
		"value out of range":     func(c *Chunk) { c.SetBlock(0, 0, Record{"id": 1024}) },
		"unknown column":         func(c *Chunk) { c.SetBlock(0, 0, Record{"id": 1, "nope": 1}) },
		"missing column":         func(c *Chunk) { delete(c.Columns, "blob") },
		"wrong size":             func(c *Chunk) { c.Width = 4 },
		"short column":           func(c *Chunk) { c.Columns["id"] = c.Columns["id"][:2] },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			chunk := NewChunk(schema)
			change(chunk)
			if _, err := EncodeChunk(schema, chunk); !errors.Is(err, ErrProtocol) {
				t.Fatalf("got %v, want a request error", err)
			}
		})
	}

	small := worldSchema()
	small.Options.VarMaxChunkBytes = 20
	chunk := NewChunk(small)
	chunk.SetBlock(0, 0, Record{"id": 1, "name": "0123456789"})
	if _, err := EncodeChunk(small, chunk); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v, want an error over var_max_chunk_bytes", err)
	}
	if _, err := EncodeChunk(small, nil); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v, want an error for a nil chunk", err)
	}
}

func TestSchemaLocate(t *testing.T) {
	schema := &Schema{ChunkWidth: 16, ChunkHeight: 8}
	cases := []struct {
		x, y   int64
		cx, cy int64
		lx, ly int
	}{
		{0, 0, 0, 0, 0, 0},
		{17, 9, 1, 1, 1, 1},
		{-1, -1, -1, -1, 15, 7},
		{-16, -9, -1, -2, 0, 7},
		{math.MinInt64, math.MaxInt64, math.MinInt64 / 16, math.MaxInt64 / 8, 0, 7},
	}
	for _, c := range cases {
		cx, cy, lx, ly := schema.Locate(c.x, c.y)
		if cx != c.cx || cy != c.cy || lx != c.lx || ly != c.ly {
			t.Fatalf("Locate(%d, %d) = %d %d %d %d", c.x, c.y, cx, cy, lx, ly)
		}
	}
}

func TestChunkModelPoolAndTransactionThreeDimensionalWire(t *testing.T) {
	server := fakeserver.NewModelServer(t, 3, true)
	pool := newTestPool(t, server, nil)
	if _, err := pool.SetBlock3D(t.Context(), "space", 1, 2, 0, Record{"n": 4}); err != nil {
		t.Fatal(err)
	}
	if server.LastCommand(t) != "SET BLOCK 1 2 0 IN space n = $1" {
		t.Fatal(server.LastCommand(t))
	}
	if _, err := pool.SetChunkMetadata3D(t.Context(), "space", 1, 2, 0, Record{"title": "base"}); err != nil {
		t.Fatal(err)
	}
	if server.LastCommand(t) != "SET CHUNK 1 2 0 IN space META title = $1" {
		t.Fatal(server.LastCommand(t))
	}
	_, err := pool.Transaction(t.Context(), func(tx *Tx) error {
		if err := tx.SetBlock3D(t.Context(), "space", 3, 4, 0, Record{"n": 4}); err != nil {
			return err
		}
		if _, err := tx.GetBlock3DWithMetadata(t.Context(), "space", 3, 4, 0); err != nil {
			return err
		}
		if err := tx.SetChunkMetadata3D(t.Context(), "space", 3, 4, 0, Record{"title": nil}); err != nil {
			return err
		}
		_, err := tx.GetArea3DWithSchema(t.Context(), "space", 0, 0, 0, 1, 1, 1)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	commands := strings.Join(server.Commands(), "\n")
	for _, expected := range []string{"BEGIN", "SET BLOCK 3 4 0 IN space n = $1", "GET BLOCK 3 4 0 FROM space COLUMNS n WITH VERSION WITH SCHEMA", "SET CHUNK 3 4 0 IN space META title = $1", "GET AREA 0 0 0 TO 1 1 1 FROM space COLUMNS n WITH SCHEMA", "COMMIT"} {
		if !strings.Contains(commands, expected) {
			t.Fatalf("missing %q in %s", expected, commands)
		}
	}
}

type chunkReader interface {
	GetChunk(context.Context, string, int64, int64, ...string) (*Chunk, error)
	GetChunkRaw(context.Context, string, int64, int64, ...string) ([]byte, error)
}

func TestNeverWrittenChunkNull(t *testing.T) {
	for _, mode := range []string{"client", "pool", "transaction"} {
		t.Run(mode, func(t *testing.T) {
			server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, c net.Conn, command string) {
				switch {
				case strings.HasPrefix(command, "GET CHUNK 8 8 "):
					fakeserver.WriteRaw(c, testfixture.RespNull)
				case command == "BEGIN" || command == "ROLLBACK":
					fakeserver.WriteSimple(c, "OK")
				case command == "COMMIT":
					fakeserver.WriteRaw(c, testfixture.RespNull)
				default:
					fakeserver.GenericHandler(s, c, command)
				}
			}))
			check := func(r chunkReader) error {
				chunk, err := r.GetChunk(t.Context(), "world", 8, 8)
				if err != nil || chunk != nil {
					t.Fatalf("never-written typed chunk: %+v, %v", chunk, err)
				}
				raw, err := r.GetChunkRaw(t.Context(), "world", 8, 8)
				if err != nil || raw != nil {
					t.Fatalf("never-written raw chunk: %v, %v", raw, err)
				}
				chunk, err = r.GetChunk(t.Context(), "world", 9, 9)
				if err != nil || chunk == nil || chunk.Version != 7 || slices.Contains(chunk.Present, true) {
					t.Fatalf("versioned empty chunk: %+v, %v", chunk, err)
				}
				raw, err = r.GetChunkRaw(t.Context(), "world", 9, 9)
				if err != nil || string(raw) != fakeserver.EmptyWorldForm() {
					t.Fatalf("versioned empty raw chunk: %v", err)
				}
				return nil
			}
			if mode == "pool" {
				_ = check(newTestPool(t, server, nil))
				return
			}
			client := newTestClient(t, server, nil)
			if mode == "client" {
				_ = check(client)
				return
			}
			if _, err := client.Transaction(t.Context(), func(tx *Tx) error { return check(tx) }); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestChunkLocalThreeDimensionalOrder(t *testing.T) {
	schema := &Schema{Dims: 3, ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 2, Columns: []Column{{ID: 1, Name: "n", Type: TypeUint(8)}}}
	chunk := NewChunk(schema)
	if schema.BlockCount() != 8 || chunk.Index3D(1, 0, 1) != 5 || chunk.Depth != 2 {
		t.Fatalf("geometry %+v", chunk)
	}
	chunk.SetBlock3D(1, 0, 1, Record{"n": uint64(9)})
	if chunk.Block3D(1, 0, 1)["n"] != uint64(9) || chunk.Block(1, 0) != nil {
		t.Fatal("z addressing changed another layer")
	}
	chunk.DeleteBlock3D(1, 0, 1)
	if chunk.Block3D(1, 0, 1) != nil {
		t.Fatal("3D delete retained a block")
	}
	cx, cy, cz, x, y, z := schema.Locate3D(-1, -3, -5)
	if cx != -1 || cy != -2 || cz != -3 || x != 1 || y != 1 || z != 1 {
		t.Fatalf("negative address: %d,%d,%d / %d,%d,%d", cx, cy, cz, x, y, z)
	}
}

func TestChunkBlockEditsWire(t *testing.T) {
	const write = "SET CHUNK -1 0 0 IN space BLOCKS (SET -2 0 0 n = $1), (DELETE -1 1 0)"
	const staged = "SET CHUNK -1 0 0 IN space BLOCKS (SET -2 0 0 n = $1)"
	const guarded = write + " IF VERSION 11 PUBLISH 'world.changes' $2 TAG $3"
	s := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, c net.Conn, line string) {
		switch line {
		case "DESCRIBE space":
			fakeserver.WriteRaw(c, testfixture.ModelDescription(3, false))
		case "BEGIN":
			fakeserver.WriteSimple(c, "OK")
		case "COMMIT":
			fakeserver.WriteRaw(c, ":13\r\n")
		case guarded, staged:
			params := s.ParamsOf(c)
			if len(params) == 0 || !slices.Equal(params[0], []byte{9, 0, 0, 0, 0, 0, 0, 0}) {
				t.Errorf("unexpected value frames %v", params)
			}
			if line == staged {
				if len(params) != 1 {
					t.Error(params)
				}
				fakeserver.WriteRaw(c, "_\r\n")
			} else {
				if len(params) != 3 || string(params[1]) != "changed" || params[2] == nil || len(params[2]) != 0 {
					t.Error(params)
				}
				fakeserver.WriteRaw(c, ":12\r\n")
			}
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(c, "unexpected")
		}
	}))
	c := newTestClient(t, s, nil)
	edits := []ChunkBlockEdit3D{
		{Point: BlockPoint3D{X: -2}, Values: Record{"n": 9}},
		{Point: BlockPoint3D{X: -1, Y: 1}, Delete: true},
	}
	version, err := c.SetChunkBlocks3D(t.Context(), "space", -1, 0, 0, edits,
		IfVersion(11), WithPublish("world.changes", []byte("changed")), WithTag([]byte{}))
	if err != nil || version != 12 {
		t.Fatal(version, err)
	}
	version, err = c.Transaction(t.Context(), func(tx *Tx) error {
		return tx.SetChunkBlocks3D(t.Context(), "space", -1, 0, 0, edits[:1])
	})
	if err != nil || version != 13 {
		t.Fatal(version, err)
	}
	if _, err := c.SetChunkBlocks3D(t.Context(), "space", -1, 0, 0, nil); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestChunkBlockEditsCheckRequestBudgets(t *testing.T) {
	payload := make([]byte, 16<<20)
	description := fakeserver.DescribeReply("world", 1, []string{
		testfixture.FakeColumn(1, "payload", "bytes(16777216)", false, false, "_\r\n"),
		testfixture.FakeColumn(2, "n", "u8", false, false, "_\r\n"),
	})
	description = strings.Replace(description, testfixture.RespBulk("chunk")+"*2\r\n:2\r\n:2\r\n",
		testfixture.RespBulk("chunk")+"*2\r\n:4\r\n:4\r\n", 1)
	for _, tc := range []struct {
		name, limitKey, limit, message string
		edits                          []ChunkBlockEdit
		opts                           []WriteOption
	}{
		{name: "payload bytes", message: "assignment limit", edits: []ChunkBlockEdit{
			{Point: BlockPoint{X: 0, Y: 0}, Values: Record{"payload": payload}},
			{Point: BlockPoint{X: 1, Y: 0}, Values: Record{"payload": payload}},
			{Point: BlockPoint{X: 0, Y: 1}, Values: Record{"payload": payload}},
			{Point: BlockPoint{X: 1, Y: 1}, Values: Record{"payload": payload}},
			{Point: BlockPoint{X: 0, Y: 2}, Values: Record{"payload": payload}},
		}},
		{name: "parameter count including metadata", limitKey: "max_parameters", limit: ":2\r\n", message: "2-parameter limit",
			edits: []ChunkBlockEdit{{Values: Record{"n": 1}}}, opts: []WriteOption{WithPublish("edits", []byte{}), WithTag([]byte{})}},
		{name: "line bytes", limitKey: "max_line_bytes", limit: ":40\r\n", message: "40-byte line limit",
			edits: []ChunkBlockEdit{{Values: Record{"n": 1, "payload": []byte{}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hello := fakeserver.HelloReply
			if tc.limitKey != "" {
				old := testfixture.RespBulk(tc.limitKey) + ":65536\r\n"
				if tc.limitKey == "max_parameters" {
					old = testfixture.RespBulk(tc.limitKey) + ":65535\r\n"
				}
				hello = strings.Replace(hello, old, testfixture.RespBulk(tc.limitKey)+tc.limit, 1)
			}
			server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
				switch line {
				case "HELLO 3":
					fakeserver.WriteRaw(conn, hello)
				case "DESCRIBE world":
					fakeserver.WriteRaw(conn, description)
				default:
					t.Errorf("oversized batch sent: %q", line)
					fakeserver.WriteRaw(conn, ":1\r\n")
				}
			})
			c := newTestClient(t, server, nil)
			_, err := c.SetChunkBlocks(t.Context(), "world", 0, 0, tc.edits, tc.opts...)
			var rejected *Error
			if !errors.As(err, &rejected) || rejected.Phase != PhaseRequest || !strings.Contains(err.Error(), tc.message) {
				t.Fatal(err)
			}
		})
	}
}
