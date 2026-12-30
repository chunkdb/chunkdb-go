package chunkdb_test

import (
	"errors"
	"net"
	"reflect"
	"slices"
	"strings"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

// plansDescription describes a source table. Its n is wider than the n of
// "space", and only it has the column wide.
func plansDescription(version int64) string {
	return fakeserver.DescribeReply("plans", version, []string{
		testfixture.FakeColumn(1, "wide", "u32", false, false, testfixture.RespInt(0)),
		testfixture.FakeColumn(2, "n", "u16", false, false, testfixture.RespInt(0)),
	})
}

func TestAreaCopyWire(t *testing.T) {
	const (
		full   = "COPY BLOCKS 0 0 TO 9 4 FROM plans INTO space AT -5 40 CLEAR ABSENT WHERE n > $1 AND wide = $2 RETURNING n TAG $3"
		ball   = "COPY AREA AROUND 1 2 RADIUS 3 FROM plans INTO space AT 0 0 RETURNING OLD *"
		plain  = "COPY AREA 0 0 TO 1 1 FROM space INTO space AT 4 4"
		move   = "MOVE BLOCKS -5 30 TO 4 34 IN space AT -3 31 WHERE n = $1 RETURNING * TAG $2"
		deep   = "MOVE AREA 0 0 0 TO 1 1 1 IN space AT 1 2 -3"
		around = "COPY AREA AROUND 0 0 0 RADIUS 1 FROM plans INTO space AT 0 0 0"
		box    = "COPY BLOCKS 0 0 0 TO 1 1 1 FROM plans INTO space AT 0 0 9 CLEAR ABSENT"
	)
	one := testfixture.RespArray(ints(-1, 0, 42))
	empty := areaResult(0, 0, testfixture.RespArray())
	s := newIDServer(t, map[string][]string{
		"DESCRIBE plans": {plansDescription(1)},
		full:             {areaResult(1, 2, one, ints(-5, 40, 12), ints(-4, 40, 13))},
		ball:             {areaResult(1, 1, one, ints(-2, 1, 7))},
		plain:            {empty}, deep: {empty}, around: {empty}, box: {empty},
		move: {areaResult(1, 2, one, ints(-3, 31, 5))},
	})
	c := newTestClient(t, s.Server, nil)
	ctx := t.Context()
	got, err := c.CopyArea(ctx, "plans", "space", ChunkSelector{Blocks: &BlockRange{X1: 9, Y1: 4}}, BlockPoint3D{X: -5, Y: 40}, AreaCopyOptions{
		ClearAbsent: true, Where: Where("n > $1 AND wide = $2", Arg{Column: "n", Value: 300}, Arg{Column: "wide", Value: 1}),
		Returning: &Returning{Columns: []string{"n"}}, Tag: []byte("a")})
	want := AreaWriteResult{Chunks: 1, Blocks: 2, Versions: []ChunkVersion{{CX: -1, Version: 42}},
		Rows: []ReturnedRow{{X: -5, Y: 40, Values: Record{"n": uint64(12)}}, {X: -4, Y: 40, Values: Record{"n": uint64(13)}}}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v %v", got, err)
	}
	// 300 fits only the column of the source table.
	if params := s.LastParams(t); len(params) != 3 || !slices.Equal(params[0], []byte{44, 1, 0, 0, 0, 0, 0, 0}) || !slices.Equal(params[1], []byte{1, 0, 0, 0, 0, 0, 0, 0}) || string(params[2]) != "a" {
		t.Fatal(params)
	}
	// RETURNING * has the columns of the target table.
	got, err = c.CopyArea(ctx, "plans", "space", ChunkSelector{Around: &Around{CX: 1, CY: 2, Radius: 3}}, BlockPoint3D{}, AreaCopyOptions{Returning: &Returning{Old: true}})
	if err != nil || len(got.Rows) != 1 || !reflect.DeepEqual(got.Rows[0], ReturnedRow{X: -2, Y: 1, Values: Record{"n": uint64(7)}}) {
		t.Fatalf("%+v %v", got, err)
	}
	if got, err = c.CopyArea(ctx, "space", "space", ChunkSelector{Area: &Area{CX1: 1, CY1: 1}}, BlockPoint3D{X: 4, Y: 4}, AreaCopyOptions{}); err != nil || got.Versions == nil || got.Rows != nil {
		t.Fatalf("%+v %v", got, err)
	}
	if got, err = c.MoveArea(ctx, "space", ChunkSelector{Blocks: &BlockRange{X0: -5, Y0: 30, X1: 4, Y1: 34}}, BlockPoint3D{X: -3, Y: 31}, AreaCopyOptions{
		Where: Where("n = $1", Arg{Column: "n", Value: 5}), Returning: &Returning{}, Tag: []byte{}}); err != nil || got.Blocks != 2 || len(got.Rows) != 1 {
		t.Fatalf("%+v %v", got, err)
	}
	if params := s.LastParams(t); len(params) != 2 || !slices.Equal(params[0], []byte{5, 0, 0, 0, 0, 0, 0, 0}) || params[1] == nil || len(params[1]) != 0 {
		t.Fatal(params)
	}
	p := newTestPool(t, s.Server, nil)
	if _, err = p.MoveArea(ctx, "space", ChunkSelector{Area3D: &Area3D{CX1: 1, CY1: 1, CZ1: 1}}, BlockPoint3D{X: 1, Y: 2, Z: -3}, AreaCopyOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = p.CopyArea(ctx, "plans", "space", ChunkSelector{Around3D: &Around3D{Radius: 1}}, BlockPoint3D{}, AreaCopyOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = c.CopyArea(ctx, "plans", "space", ChunkSelector{Blocks3D: &BlockRange3D{X1: 1, Y1: 1, Z1: 1}}, BlockPoint3D{Z: 9}, AreaCopyOptions{ClearAbsent: true}); err != nil {
		t.Fatal(err)
	}
	s.expect(t, "DESCRIBE plans", full, ball, plain, move, deep, around, box)
}

func TestAreaCopyInTransaction(t *testing.T) {
	const (
		stage = "COPY BLOCKS 0 0 TO 0 0 FROM plans INTO space AT 1 0 WHERE wide = $1 RETURNING n"
		moved = "MOVE AREA 0 0 TO 0 0 IN space AT 2 0"
	)
	staged := areaResult(1, 1, testfixture.RespNull, ints(1, 0, 12))
	s := newIDServer(t, map[string][]string{
		"BEGIN": {ok}, "DESCRIBE plans": {plansDescription(1)}, stage: {staged},
		moved:    {areaResult(1, 2, testfixture.RespNull)},
		"COMMIT": {testfixture.RespInt(45)},
	})
	c := newTestClient(t, s.Server, nil)
	block := ChunkSelector{Blocks: &BlockRange{}}
	version, err := c.Transaction(t.Context(), func(tx *Tx) error {
		got, err := tx.CopyArea(t.Context(), "plans", "space", block, BlockPoint3D{X: 1}, AreaCopyOptions{
			Where: Where("wide = $1", Arg{Column: "wide", Value: 70000}), Returning: &Returning{Columns: []string{"n"}}})
		if err != nil || got.Versions != nil || len(got.Rows) != 1 || got.Rows[0].Values["n"] != uint64(12) {
			t.Errorf("%+v %v", got, err)
		}
		_, err = tx.MoveArea(t.Context(), "space", ChunkSelector{Area: &Area{}}, BlockPoint3D{X: 2}, AreaCopyOptions{})
		return err
	})
	if err != nil || version != 45 {
		t.Fatal(version, err)
	}
	s.expect(t, "BEGIN", "DESCRIBE plans", stage, moved, "COMMIT")
}

func TestAreaCopyRefusedEarly(t *testing.T) {
	s := newIDServer(t, nil)
	c := newTestClient(t, s.Server, nil)
	ctx := t.Context()
	area := ChunkSelector{Area: &Area{}}
	for name, call := range map[string]func() error{
		"one chunk": func() error {
			_, err := c.CopyArea(ctx, "plans", "space", ChunkSelector{Chunk: &ChunkCoord{}}, BlockPoint3D{}, AreaCopyOptions{})
			return err
		},
		"no selection": func() error {
			_, err := c.MoveArea(ctx, "space", ChunkSelector{}, BlockPoint3D{}, AreaCopyOptions{})
			return err
		},
		"no source": func() error {
			_, err := c.CopyArea(ctx, "", "space", area, BlockPoint3D{}, AreaCopyOptions{})
			return err
		},
		"no target": func() error {
			_, err := c.CopyArea(ctx, "plans", "", area, BlockPoint3D{}, AreaCopyOptions{})
			return err
		},
		"flat with Z": func() error {
			_, err := c.CopyArea(ctx, "plans", "space", area, BlockPoint3D{Z: 1}, AreaCopyOptions{})
			return err
		},
		"empty condition": func() error {
			_, err := c.CopyArea(ctx, "plans", "space", area, BlockPoint3D{}, AreaCopyOptions{Where: Where(" ")})
			return err
		},
		"long tag": func() error {
			_, err := c.MoveArea(ctx, "space", area, BlockPoint3D{}, AreaCopyOptions{Tag: make([]byte, 257)})
			return err
		},
	} {
		if err := call(); !errors.Is(err, ErrProtocol) {
			t.Errorf("%s: %v", name, err)
		}
	}
	p := newTestPool(t, s.Server, nil)
	for _, tables := range [][2]string{{"", "space"}, {"plans", ""}} {
		if _, err := p.CopyArea(ctx, tables[0], tables[1], area, BlockPoint3D{}, AreaCopyOptions{}); !errors.Is(err, ErrProtocol) {
			t.Error(tables, err)
		}
	}
	s.expect(t)

	c = newTestClient(t, fakeserver.NewModelServer(t, 2, false), nil)
	_, copied := c.CopyArea(ctx, "space", "space", area, BlockPoint3D{X: 1}, AreaCopyOptions{Returning: &Returning{}})
	_, moved := c.MoveArea(ctx, "space", area, BlockPoint3D{X: 1}, AreaCopyOptions{})
	for _, err := range []error{copied, moved} {
		if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "area_copy") {
			t.Error(err)
		}
	}
}

func TestAreaCopyErrors(t *testing.T) {
	const statement = "COPY AREA 0 0 TO 0 0 FROM plans INTO space AT 0 0 WHERE wide = $1"
	version := testfixture.RespArray(ints(0, 0, 8))
	s := newIDServer(t, map[string][]string{
		"DESCRIBE plans": {plansDescription(1), plansDescription(1), plansDescription(2)},
		statement: {
			"-ERR INVALID_ARGUMENT reason=incompatible_columns column wide\r\n",
			"-ERR CONFLICT reason=table_changed the table was replaced\r\n",
			"-ERR INVALID_ARGUMENT parameter 1 has another size\r\n",
			areaResult(1, 1, version),
			areaResult(2, 1, version),
			testfixture.RespMap("chunks", testfixture.RespInt(1), "versions", version),
			areaResult(1, 1, testfixture.RespNull),
			testfixture.RespInt(1),
		},
	})
	c := newTestClient(t, s.Server, nil)
	run := func() (AreaWriteResult, error) {
		return c.CopyArea(t.Context(), "plans", "space", ChunkSelector{Area: &Area{}}, BlockPoint3D{}, AreaCopyOptions{
			Where: Where("wide = $1", Arg{Column: "wide", Value: 1})})
	}
	if _, err := run(); !IsReason(err, ReasonIncompatibleColumns) {
		t.Fatal(err)
	}
	var conflict *ConflictError
	if _, err := run(); !errors.As(err, &conflict) || conflict.Reason != ConflictTableChanged {
		t.Fatal(err)
	}
	// The conflict drops the cached schema, and the refusal finds a newer one.
	if got, err := run(); err != nil || got.Versions[0].Version != 8 {
		t.Fatal(got, err)
	}
	for range 4 {
		if _, err := run(); !errors.Is(err, ErrProtocol) {
			t.Error(err)
		}
	}
	describe := "DESCRIBE plans"
	s.expect(t, describe, statement, statement, describe, statement, describe, statement, statement, statement, statement, statement)
}

func TestAreaCopyRowsOfAnotherSchema(t *testing.T) {
	const statement = "MOVE AREA 0 0 TO 0 0 IN space AT 1 0 RETURNING *"
	s := newIDServer(t, map[string][]string{statement: {areaResult(1, 2, testfixture.RespArray(ints(0, 0, 8)), ints(1, 0, 12, 13))}})
	c := newTestClient(t, s.Server, nil)
	got, err := c.MoveArea(t.Context(), "space", ChunkSelector{Area: &Area{}}, BlockPoint3D{X: 1}, AreaCopyOptions{Returning: &Returning{}})
	if !errors.Is(err, ErrProtocol) || got.Blocks != 2 || got.Versions[0].Version != 8 {
		t.Fatalf("%+v %v", got, err)
	}
	s.expect(t, statement)
}

func TestManagedAreaCopyUsesLeader(t *testing.T) {
	const statement = "MOVE AREA 0 0 TO 0 0 IN world AT 1 0"
	g := &testGroup{monitor: true}
	g.handle = func(id string, conn net.Conn, line string) bool {
		if line != statement {
			return false
		}
		if id == "a" {
			g.term.Store(2)
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=not_leader refused")
			return true
		}
		fakeserver.WriteRaw(conn, areaResult(0, 0, testfixture.RespArray()))
		return true
	}
	g.start(t)
	g.opts.Group.ReadPreference = ReadPreferFollower
	c := g.connect(t)
	if _, err := c.MoveArea(t.Context(), "world", ChunkSelector{Area: &Area{}}, BlockPoint3D{X: 1}, AreaCopyOptions{}); err != nil {
		t.Fatal(err, g.a.Commands(), g.b.Commands())
	}
	if !slices.Contains(g.a.Commands(), statement) || !slices.Contains(g.b.Commands(), statement) {
		t.Fatal(g.a.Commands(), g.b.Commands())
	}
}
