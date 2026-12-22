package chunkdb_test

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func areaResult(chunks, blocks int64, versions string, rows ...string) string {
	fields := []string{"chunks", testfixture.RespInt(chunks), "blocks", testfixture.RespInt(blocks), "versions", versions}
	if rows != nil {
		fields = append(fields, "rows", testfixture.RespArray(rows...))
	}
	return testfixture.RespMap(fields...)
}

func ints(values ...int64) string {
	items := make([]string, len(values))
	for i, v := range values {
		items[i] = testfixture.RespInt(v)
	}
	return testfixture.RespArray(items...)
}

func TestAreaWritesWire(t *testing.T) {
	const (
		set    = "SET AREA -1 0 TO 0 0 IN space n = n + $2 WHERE n > $1 RETURNING n TAG $3"
		plain  = "SET AREA AROUND 0 0 RADIUS 1 IN space n = $1"
		remove = "DELETE BLOCKS 0 0 TO 1 0 FROM space WHERE n = 12 RETURNING OLD *"
		all    = "DELETE AREA 0 0 TO 1 1 FROM space"
		chunks = "SET CHUNKS IN space (0 0 $1 IF VERSION 17), (-1 0 $2 IF ABSENT) TAG $3"
	)
	two := areaResult(2, 2, testfixture.RespArray(ints(-1, 0, 42), ints(0, 0, 42)), ints(-1, 0, 12), ints(0, 0, 12))
	s := newIDServer(t, map[string][]string{
		set: {two}, plain: {areaResult(0, 0, testfixture.RespArray())},
		remove: {areaResult(1, 1, testfixture.RespNull, ints(0, 0, 12))},
		all:    {areaResult(1, 4, testfixture.RespArray(ints(0, 0, 43)))},
		chunks: {areaResult(2, 0, testfixture.RespArray(ints(-1, 0, 44), ints(0, 0, 44))),
			"-ERR VERSION_MISMATCH reason=if_version chunk=0,0 current=42 moved\r\n"},
		"SET CHUNKS IN space (0 0 $1)": {areaResult(1, 0, testfixture.RespNull)},
		"BEGIN ID $1":                  {ok}, "COMMIT": {commitMap(1, "space", ":45\r\n")},
	})
	c := newTestClient(t, s.Server, nil)
	ctx := t.Context()
	got, err := c.SetArea(ctx, "space", ChunkSelector{Area: &Area{CX0: -1}}, Record{"n": Expr("n + $2")}, AreaWriteOptions{
		Where: Where("n > $1", Arg{Column: "n", Value: 3}), Args: []Arg{{Column: "n", Value: 1}},
		Returning: &Returning{Columns: []string{"n"}}, Tag: []byte{}})
	want := AreaWriteResult{Chunks: 2, Blocks: 2, Versions: []ChunkVersion{{CX: -1, Version: 42}, {Version: 42}},
		Rows: []ReturnedRow{{X: -1, Values: Record{"n": uint64(12)}}, {Values: Record{"n": uint64(12)}}}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v %v", got, err)
	}
	if params := s.LastParams(t); len(params) != 3 || params[0][0] != 3 || params[1][0] != 1 || params[2] == nil || len(params[2]) != 0 {
		t.Fatal(params)
	}
	got, err = c.SetArea(ctx, "space", ChunkSelector{Around: &Around{Radius: 1}}, Record{"n": 5}, AreaWriteOptions{})
	if err != nil || got.Chunks != 0 || got.Versions == nil || got.Rows != nil {
		t.Fatalf("%+v %v", got, err)
	}
	if got, err = c.DeleteArea(ctx, "space", ChunkSelector{Area: &Area{CX1: 1, CY1: 1}}, AreaWriteOptions{}); err != nil || got.Blocks != 4 {
		t.Fatalf("%+v %v", got, err)
	}

	schema, err := c.Schema(ctx, "space")
	if err != nil {
		t.Fatal(err)
	}
	version, form := uint64(17), []byte(nil)
	if form, err = EncodeChunk(schema, NewChunk(schema)); err != nil {
		t.Fatal(err)
	}
	writes := []ChunkWrite{{Chunk: NewChunk(schema), IfVersion: &version}, {CX: -1, Form: form, IfAbsent: true}}
	got, err = c.SetChunks(ctx, "space", writes, WithTag([]byte("x")))
	if err != nil || got.Chunks != 2 || got.Versions[1] != (ChunkVersion{Version: 44}) {
		t.Fatalf("%+v %v", got, err)
	}
	var mismatch *VersionMismatchError
	if _, err = c.SetChunks(ctx, "space", writes, WithTag([]byte("x"))); !errors.As(err, &mismatch) || mismatch.Current != 42 || mismatch.Err.Metadata.Chunk != "0,0" {
		t.Fatal(err)
	}

	// A transaction gives the counts now and the version at COMMIT.
	_, err = c.Transaction(ctx, func(tx *Tx) error {
		got, err := tx.DeleteArea(ctx, "space", ChunkSelector{Blocks: &BlockRange{X1: 1}}, AreaWriteOptions{Where: Where("n = 12"), Returning: &Returning{Old: true}})
		if err != nil || got.Versions != nil || len(got.Rows) != 1 {
			t.Errorf("%+v %v", got, err)
		}
		if _, err := tx.SetChunks(ctx, "space", writes); !errors.Is(err, ErrProtocol) {
			t.Error("a transaction took a condition:", err)
		}
		_, err = tx.SetChunks(ctx, "space", []ChunkWrite{{Form: form}})
		return err
	}, TxID([]byte("a")))
	if err != nil {
		t.Fatal(err)
	}
}

func TestAreaWritesRefusedEarly(t *testing.T) {
	s := newIDServer(t, nil)
	c := newTestClient(t, s.Server, nil)
	ctx := t.Context()
	area := ChunkSelector{Area: &Area{}}
	z := int64(1)
	for name, call := range map[string]func() error{
		"one chunk": func() error {
			_, err := c.DeleteArea(ctx, "space", ChunkSelector{Chunk: &ChunkCoord{}}, AreaWriteOptions{})
			return err
		},
		"no values": func() error { _, err := c.SetArea(ctx, "space", area, nil, AreaWriteOptions{}); return err },
		"delete returning new": func() error {
			_, err := c.DeleteArea(ctx, "space", area, AreaWriteOptions{Returning: &Returning{}})
			return err
		},
		"no chunks": func() error { _, err := c.SetChunks(ctx, "space", nil); return err },
		"repeated": func() error {
			_, err := c.SetChunks(ctx, "space", []ChunkWrite{{Form: []byte{}}, {Form: []byte{}}})
			return err
		},
		"mixed dimensions": func() error {
			_, err := c.SetChunks(ctx, "space", []ChunkWrite{{Form: []byte{}}, {CX: 1, CZ: &z, Form: []byte{}}})
			return err
		},
		"no form": func() error { _, err := c.SetChunks(ctx, "space", []ChunkWrite{{}}); return err },
		"shared condition": func() error {
			_, err := c.SetChunks(ctx, "space", []ChunkWrite{{Form: []byte{}}}, IfAbsent())
			return err
		},
	} {
		if err := call(); !errors.Is(err, ErrProtocol) {
			t.Errorf("%s: %v", name, err)
		}
	}
	s.expect(t)

	c = newTestClient(t, fakeserver.NewModelServer(t, 2, false), nil)
	_, set := c.SetArea(ctx, "space", area, Record{"n": 1}, AreaWriteOptions{})
	_, del := c.DeleteArea(ctx, "space", area, AreaWriteOptions{})
	for _, err := range []error{set, del} {
		if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "area_writes") {
			t.Error(err)
		}
	}
}
