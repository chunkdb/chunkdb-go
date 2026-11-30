package chunkdb

import (
	"errors"
	"net"
	"slices"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestWriteTagParameterOrder(t *testing.T) {
	ctx := t.Context()
	const block = "SET BLOCK -1 2 IN space n = $2 IF n = $1 RETURNING n PUBLISH 'space.changed' $3 TAG $4"
	const deleteBlock = "DELETE BLOCK 0 1 FROM space TAG $1"
	const chunk = "SET CHUNK 0 1 IN space $1 IF ABSENT TAG $2"
	const columns = "SET CHUNK 0 1 IN space COLUMNS n $1 TAG $2"
	const metadata = "SET CHUNK 0 1 IN space META title = $1 TAG $2"
	desc := modelDescription(2, false)
	schema, err := parseSchema(readOne(t, desc))
	if err != nil {
		t.Fatal(err)
	}
	data := NewChunk(schema)
	form, err := EncodeChunk(schema, data)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := encodeSectionedBlockMutation(schema, data, "n")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][][]byte{
		block:       {{17, 0, 0, 0, 0, 0, 0, 0}, {23, 0, 0, 0, 0, 0, 0, 0}, {'p'}, {0, 255}},
		deleteBlock: {{}},
		chunk:       {form, {'t'}},
		columns:     {projected, {'t'}},
		metadata:    {[]byte("a"), {'t'}},
	}
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, line string) {
		if line == "DESCRIBE space" {
			writeRaw(conn, desc)
			return
		}
		params := want[line]
		if params == nil || !slices.EqualFunc(params, s.paramsOf(conn), func(a, b []byte) bool {
			return (a == nil) == (b == nil) && slices.Equal(a, b)
		}) {
			t.Error(line, s.paramsOf(conn))
		}
		if line == block {
			row := testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(23))
			writeRaw(conn, testfixture.RespMap("applied", testfixture.RespBool(true), "version", testfixture.RespInt(8), "rows", testfixture.RespArray(row)))
		} else {
			writeRaw(conn, testfixture.RespInt(8))
		}
	}))
	c := newTestClient(t, server, nil)
	tag := []byte{0, 255}
	opt := WithTag(tag)
	tag[0] = 10
	result, err := c.SetBlockReturning(ctx, "space", -1, 2, Record{"n": 23}, Returning{Columns: []string{"n"}},
		If("n = $1"), WithArgs(Arg{Column: "n", Value: 17}), WithPublish("space.changed", []byte("p")), opt)
	if err != nil || !result.Applied || result.Version == nil || *result.Version != 8 || len(result.Rows) != 1 || result.Rows[0].Values["n"] != uint64(23) {
		t.Fatal(result, err)
	}
	if _, err := c.DeleteBlock(ctx, "space", 0, 1, WithTag(nil)); err != nil {
		t.Fatal(err)
	}
	opt = WithTag([]byte("t"))
	if _, err := c.SetChunkRaw(ctx, "space", 0, 1, form, IfAbsent(), opt); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetChunkColumns(ctx, "space", 0, 1, []string{"n"}, data, opt); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetChunkMetadata(ctx, "space", 0, 1, Record{"title": "a"}, opt); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteBlock(ctx, "space", 0, 1, WithTag(make([]byte, 257))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if got := server.commands(); !slices.Equal(got, []string{"HELLO 3", "DESCRIBE space", block, deleteBlock, chunk, columns, metadata}) {
		t.Fatal(got)
	}
}

func TestTransactionTagAndExplicitEmpty(t *testing.T) {
	const begin = "BEGIN TAG $1"
	const staged = "DELETE BLOCK 0 1 FROM space TAG $1"
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, line string) {
		switch line {
		case begin, staged:
			if params := s.paramsOf(conn); len(params) != 1 || params[0] == nil || len(params[0]) != 0 {
				t.Error("expected explicit empty bulk", params)
			}
			if line == begin {
				writeSimple(conn, "OK")
			} else {
				writeRaw(conn, testfixture.RespNull)
			}
		case "COMMIT":
			writeRaw(conn, testfixture.RespInt(9))
		default:
			t.Error("unexpected statement", line)
			writeServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	fn := func(tx *Tx) error { return tx.DeleteBlock(ctx, "space", 0, 1, WithTag(nil)) }
	if version, err := c.Transaction(ctx, fn, TxTag(nil)); err != nil || version != 9 {
		t.Fatal(version, err)
	}
	if _, err := c.Transaction(ctx, fn, TxReadOnly(), TxTag(nil)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := c.Transaction(ctx, fn, TxTag(make([]byte, 257))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if got := server.commands(); !slices.Equal(got, []string{"HELLO 3", begin, staged, "COMMIT"}) {
		t.Fatal(got)
	}
}

func TestWriteTagChangeAndChunksPushes(t *testing.T) {
	schema, err := parseSchema(readOne(t, modelDescription(2, false)))
	if err != nil {
		t.Fatal(err)
	}
	w := &Watch{}
	w.cacheSchema(schema)
	chunk := NewChunk(schema)
	chunk.SetBlock(0, 1, Record{"n": 7})
	chunk.Version = 8
	form, err := EncodeChunk(schema, chunk)
	if err != nil {
		t.Fatal(err)
	}
	blockRow := testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(1), testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(7)))
	chunkRow := testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(8), testfixture.RespBulk(string(form)))
	for _, tc := range []struct {
		wire string
		want []byte
	}{
		{testfixture.RespNull, nil},
		{testfixture.RespBulk(""), []byte{}},
		{testfixture.RespBulk("\x00\xff"), []byte{0, 255}},
	} {
		for _, kind := range []string{"change", "chunks"} {
			row := chunkRow
			if kind == "change" {
				row = blockRow
			}
			fields := []string{testfixture.RespBulk(kind), testfixture.RespBulk(schema.Epoch),
				testfixture.RespInt(8), testfixture.RespInt(1000), testfixture.RespNull, testfixture.RespInt(7),
				testfixture.RespArray(row), tc.wire, testfixture.RespNull}
			if kind == "change" {
				fields = append(fields, testfixture.RespArray())
			}
			event, err := w.decode(t.Context(), readOne(t, testfixture.Push(fields...)))
			if err != nil {
				t.Fatal(err)
			}
			var tag []byte
			switch e := event.(type) {
			case *ChangeEvent:
				tag = e.Tag
			case *ChunksEvent:
				tag = e.Tag
			default:
				t.Fatalf("unexpected event %T", event)
			}
			if (tag == nil) != (tc.want == nil) || !slices.Equal(tag, tc.want) {
				t.Fatal(kind, tag, tc.want)
			}
		}
	}
}
