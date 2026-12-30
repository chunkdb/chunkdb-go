package rangemap

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/big"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/areastate"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// wideInt is a number, or a string above the exact range of JSON readers.
type wideInt int64

func (n *wideInt) UnmarshalJSON(data []byte) error {
	value, err := strconv.ParseInt(strings.Trim(string(data), `"`), 10, 64)
	*n = wideInt(value)
	return err
}

type pointVector [3]wideInt

func (p pointVector) point() Point { return Point{int64(p[0]), int64(p[1]), int64(p[2])} }

type areaVector struct {
	Dims                int
	First, Last, Center *pointVector
	Radius              wideInt
}

func (v areaVector) area() Area {
	dims := max(v.Dims, 2)
	if v.Center == nil {
		return BoxArea(dims, v.First.point(), v.Last.point())
	}
	area := BallArea(dims, v.Center.point(), int64(v.Radius))
	if v.First != nil {
		area.Box = Box{First: v.First.point(), Last: v.Last.point()}
	}
	return area
}

type changes map[string]any

type testVectors struct {
	Base changes
	Maps []struct {
		Changes changes
		Parts   [][4]json.RawMessage
	}
	Finds   [][3]json.RawMessage
	Covers  []coverVector
	Refused []struct {
		Reason  string
		Changes changes
	}
	Versions []struct {
		Note   string
		Update changes
		Moved  *struct {
			Range uint64
			Next  []Successor
			Split *struct {
				Axis int
				At   int64
			}
		}
		Change *[3][]any
		Error  string
		Owner  uint64
	}
	Transactions []struct {
		Note  string
		Map   changes
		Steps []struct {
			Add []struct {
				areaVector
				Table string
			}
			Range uint64
			Error string
		}
	}
	Merges []struct {
		Note   string
		Areas  []areaVector
		After  *pointVector
		Rows   int
		Bytes  int64
		Pages  [][3]json.RawMessage
		Result [2]json.RawMessage
		Error  string
	}
	Aggregates [][4]any
}

type coverVector struct {
	areaVector
	Map    int
	Pieces [][2]any
}

func parse(t *testing.T, data []byte, value any) {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(value); err != nil {
		t.Fatal(err)
	}
}

// The JavaScript client tests the same file.
func load(t *testing.T) testVectors {
	t.Helper()
	data, err := os.ReadFile("testdata/range-map-vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v testVectors
	parse(t, data, &v)
	return v
}

func integerReply(text string) wire.Reply {
	n, _ := new(big.Int).SetString(text, 10)
	if magnitude := new(big.Int).Abs(n); magnitude.IsUint64() {
		return wire.NewInteger(n.Sign() < 0, magnitude.Uint64())
	}
	return wire.Reply{Kind: wire.ReplyBigNumber, BigNumber: n}
}

func reply(value any) wire.Reply {
	switch v := value.(type) {
	case nil:
		return wire.Reply{Kind: wire.ReplyNull}
	case string:
		return wire.Reply{Kind: wire.ReplyBulk, Bulk: []byte(v)}
	case json.Number:
		return integerReply(v.String())
	case int:
		return integerReply(strconv.Itoa(v))
	case []any:
		out := wire.Reply{Kind: wire.ReplyArray}
		for _, item := range v {
			out.Array = append(out.Array, reply(item))
		}
		return out
	case map[string]any:
		if text, ok := v["int"].(string); ok {
			return integerReply(text)
		}
		out := wire.Reply{Kind: wire.ReplyMap}
		for key, item := range v {
			out.Map = append(out.Map, wire.MapEntry{Key: reply(key), Value: reply(item)})
		}
		return out
	}
	panic(fmt.Sprintf("unexpected %T", value))
}

func (v testVectors) reply(c changes) wire.Reply {
	fields := maps.Clone(map[string]any(v.Base))
	for key, value := range c {
		if fields[key] = value; value == "absent" {
			delete(fields, key)
		}
	}
	return reply(fields)
}

func (v testVectors) decode(t *testing.T, c changes) *Map {
	t.Helper()
	m, err := Decode(v.reply(c))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func (v testVectors) group(i int) string {
	return v.Base["groups"].([]any)[i].(map[string]any)["id"].(string)
}

func wantError(t *testing.T, err error, text string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), text) {
		t.Fatalf("got %v, want %q", err, text)
	}
}

func TestMapsHaveTheRangesOfTheirReply(t *testing.T) {
	v := load(t)
	for i, vector := range v.Maps {
		parts := v.decode(t, vector.Changes).Parts()
		if len(parts) != len(vector.Parts) {
			t.Fatalf("map %d: %v", i, parts)
		}
		for j, item := range vector.Parts {
			var want Part
			var first, last pointVector
			parse(t, item[0], &want.Range)
			parse(t, item[1], &want.Group)
			parse(t, item[2], &first)
			parse(t, item[3], &last)
			want.Box = Box{First: first.point(), Last: last.point()}
			if parts[j] != want {
				t.Fatalf("map %d: got %v, want %v", i, parts[j], want)
			}
		}
	}
	m := v.decode(t, nil)
	group, ok := m.Group(strings.Repeat("02", 16))
	if m.Cluster != strings.Repeat("c1", 16) || m.Version != 1 || m.Name != "terrain" || !slices.Equal(m.Tables(), []string{"world", "ore"}) ||
		!ok || group.Name != "b" || !slices.Equal(group.Endpoints, []string{"chunks://b1.example:4242", "chunks://[::2]:4242/"}) {
		t.Fatal(m, group)
	}
	for _, find := range v.Finds {
		var i int
		var chunk pointVector
		var want uint64
		parse(t, find[0], &i)
		parse(t, find[1], &chunk)
		parse(t, find[2], &want)
		if got := v.decode(t, v.Maps[i].Changes).Find(chunk.point()); got.Range != want {
			t.Fatalf("map %d, chunk %v: got %d, want %d", i, chunk, got.Range, want)
		}
	}
}

func TestAreasHaveTheOwnersOfTheirChunks(t *testing.T) {
	v := load(t)
	for _, vector := range v.Covers {
		pieces, err := v.decode(t, v.Maps[vector.Map].Changes).Cover(vector.area())
		if err != nil {
			t.Fatal(err)
		}
		got, want := []string{}, []string{}
		for _, piece := range pieces {
			got = append(got, fmt.Sprint(piece.Range, " ", piece.Area.Clause()))
			if piece.Area.Clipped() != strings.Contains(piece.Area.Clause(), "WITHIN") {
				t.Fatal(piece)
			}
		}
		for _, piece := range vector.Pieces {
			want = append(want, fmt.Sprint(piece[0], " ", piece[1]))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%v:\ngot  %q\nwant %q", vector.area(), got, want)
		}
	}
	_, err := v.decode(t, changes{"dimensions": 3}).Cover(BoxArea(2, Point{}, Point{1, 1}))
	wantError(t, err, "fewer axes")
	for _, bad := range []struct {
		text string
		area Area
	}{
		{"reversed", BoxArea(2, Point{1}, Point{0})},
		{"third coordinate", BoxArea(2, Point{}, Point{0, 0, 1})},
		{"third coordinate", BallArea(2, Point{0, 0, 1}, 1)},
		{"radius", BallArea(2, Point{}, -1)},
		{"two or three dimensions", BoxArea(4, Point{}, Point{})},
	} {
		_, err := v.decode(t, nil).Cover(bad.area)
		wantError(t, err, bad.text)
	}
}

func TestReplyThatIsNotAMapIsRefused(t *testing.T) {
	v := load(t)
	for _, vector := range v.Refused {
		if _, err := Decode(v.reply(vector.Changes)); err == nil || !strings.Contains(err.Error(), vector.Reason) {
			t.Errorf("%v: got %v, want %q", vector.Changes, err, vector.Reason)
		}
	}
	_, err := Decode(wire.Reply{Kind: wire.ReplyNull})
	wantError(t, err, "expected a map")
	twice := v.reply(nil)
	twice.Map = append(twice.Map, wire.MapEntry{Key: reply("version"), Value: reply(2)})
	_, err = Decode(twice)
	wantError(t, err, "repeated field version")
	v.decode(t, changes{"later": []any{"field"}})
}

func TestLargestMapHasNoLimitOfDepth(t *testing.T) {
	v := load(t)
	group := v.group(0)
	var nodes []any
	for id := 1; id < maxRanges; id++ {
		nodes = append(nodes, []any{0, id}, []any{3, id, group})
	}
	nodes = append(nodes, []any{3, maxRanges, group})
	m := v.decode(t, changes{"nodes": nodes})
	for x, want := range map[int64]uint64{0: 1, 4000: 4001, math.MaxInt64: 4096} {
		if got := m.Find(Point{x}).Range; got != want {
			t.Fatalf("chunk %d: got %d, want %d", x, got, want)
		}
	}
	if pieces, err := m.Cover(BoxArea(2, Point{math.MinInt64}, Point{math.MaxInt64})); err != nil || len(pieces) != maxRanges {
		t.Fatal(len(pieces), err)
	}
	_, err := m.Replace(Move{Range: 4096, Axis: 1, Next: []Successor{{Range: 5000, Group: group}, {Range: 5001, Group: group}}})
	wantError(t, err, "at most 4096")
	_, err = Decode(v.reply(changes{"nodes": slices.Concat(nodes, nodes)}))
	wantError(t, err, "nodes needs an array")
}

// Ten chunks on each axis, around zero or at one end of int64.
const side = 10

type world struct {
	Box
	dims int
}

func randomWorld(random *rand.Rand) world {
	w := world{dims: 2 + random.IntN(2)}
	for axis := range w.dims {
		w.First[axis] = []int64{-5, -5, math.MinInt64, math.MaxInt64 - side + 1}[random.IntN(4)]
		w.Last[axis] = w.First[axis] + side - 1
	}
	return w
}

func (w world) chunks() []Point {
	var all []Point
	for x := range int64(side) {
		for y := range int64(side) {
			for z := range w.Last[2] - w.First[2] + 1 {
				all = append(all, Point{w.First[0] + x, w.First[1] + y, w.First[2] + z})
			}
		}
	}
	return all
}

func (w world) point(random *rand.Rand) Point {
	point := w.First
	for axis := range w.dims {
		point[axis] += random.Int64N(side)
	}
	return point
}

func (v testVectors) randomMap(t *testing.T, random *rand.Rand, w world, dims int) *Map {
	m, last := v.decode(t, changes{"dimensions": dims}), uint64(1)
	for range random.IntN(14) {
		parts := m.Parts()
		old := parts[random.IntN(len(parts))]
		move := Move{Range: old.Range, Axis: random.IntN(dims)}
		move.At = w.point(random)[move.Axis]
		count := 1
		if random.IntN(4) != 0 {
			if move.At <= old.Box.First[move.Axis] || move.At > old.Box.Last[move.Axis] {
				continue
			}
			count = 2
		}
		for range count {
			last++
			move.Next = append(move.Next, Successor{Range: last, Group: v.group(random.IntN(3))})
		}
		next, err := m.Replace(move)
		if err != nil {
			t.Fatal(err)
		}
		m = next
	}
	return m
}

func (w world) area(random *rand.Rand) Area {
	a, b := w.point(random), w.point(random)
	for axis := range a {
		a[axis], b[axis] = min(a[axis], b[axis]), max(a[axis], b[axis])
	}
	kind := random.IntN(3)
	if kind == 0 {
		return BoxArea(w.dims, a, b)
	}
	area := BallArea(w.dims, w.point(random), random.Int64N(7))
	if kind == 1 {
		area.Box = Box{First: a, Last: b}
	}
	return area
}

// selected is the definition of an area, without the code under test.
func selected(area Area, chunk Point) bool {
	sum := int64(0)
	for axis, value := range chunk {
		if value < area.Box.First[axis] || value > area.Box.Last[axis] {
			return false
		}
		if area.Round {
			sum += (value - area.Center[axis]) * (value - area.Center[axis])
		}
	}
	return !area.Round || sum <= area.Radius*area.Radius
}

func TestRandomMapsAndAreasAgreeWithEveryChunk(t *testing.T) {
	v := load(t)
	random := rand.New(rand.NewPCG(490, 1))
	for range 200 {
		// A table with three axes can use a map over two.
		w := randomWorld(random)
		dims := w.dims
		if random.IntN(3) == 0 {
			dims = 2
		}
		m := v.randomMap(t, random, w, dims)
		parts, chunks := m.Parts(), w.chunks()
		for _, chunk := range chunks {
			owners := slices.DeleteFunc(slices.Clone(parts), func(part Part) bool { return !part.Box.Contains(chunk) })
			if len(owners) != 1 || owners[0] != m.Find(chunk) {
				t.Fatalf("chunk %v: owners %v, found %v", chunk, owners, m.Find(chunk))
			}
		}
		for range 6 {
			wanted := w.area(random)
			pieces, err := m.Cover(wanted)
			if err != nil {
				t.Fatal(err)
			}
			met := map[uint64]bool{}
			for _, chunk := range chunks {
				if wanted.Contains(chunk) != selected(wanted, chunk) {
					t.Fatalf("%+v: chunk %v", wanted, chunk)
				}
				var owners, want []uint64
				for _, piece := range pieces {
					if selected(piece.Area, chunk) {
						owners = append(owners, piece.Range)
						met[piece.Range] = true
					}
				}
				if selected(wanted, chunk) {
					want = []uint64{m.Find(chunk).Range}
				}
				if !slices.Equal(owners, want) {
					t.Fatalf("%+v: chunk %v has the pieces %v, want %v", wanted, chunk, owners, want)
				}
			}
			for _, piece := range pieces {
				owner := parts[slices.IndexFunc(parts, func(part Part) bool { return part.Range == piece.Range })]
				if piece.Group != owner.Group || !owner.Box.Contains(piece.Area.Box.First) || !owner.Box.Contains(piece.Area.Box.Last) {
					t.Fatalf("%+v is not in %+v", piece, owner)
				}
			}
			// A ball can reach over the end of this world, but not over that of int64.
			bounds, ok := wanted, true
			if wanted.Round {
				bounds.Box = wanted.ballBounds()
			}
			for axis := range w.dims {
				ok = ok && bounds.Box.First[axis] >= w.First[axis] && bounds.Box.Last[axis] <= w.Last[axis]
			}
			if ok && len(met) != len(pieces) {
				t.Fatalf("%+v: only %v of %+v have a chunk", wanted, met, pieces)
			}
		}
	}
}

func TestNewerMapWins(t *testing.T) {
	v := load(t)
	var known Maps
	if change, err := known.Moved("terrain", Move{Range: 1}); known.Table("world") != nil || change.Applied || err != nil {
		t.Fatal(change, err)
	}
	for i, step := range v.Versions {
		var change Change
		var err error
		if step.Moved == nil {
			change, err = known.Update(v.decode(t, step.Update))
		} else {
			move := Move{Range: step.Moved.Range, Next: step.Moved.Next}
			if step.Moved.Split != nil {
				move.Axis, move.At = step.Moved.Split.Axis, step.Moved.Split.At
			}
			change, err = known.Moved("terrain", move)
		}
		if step.Error != "" {
			wantError(t, err, step.Error)
		} else if err != nil || change.Applied != (step.Change != nil) {
			t.Fatalf("step %d: %+v, %v", i, change, err)
		}
		if step.Change != nil {
			got := [3][]any{{}, {}, {}}
			for _, part := range change.Ended {
				got[0] = append(got[0], json.Number(fmt.Sprint(part.Range)))
			}
			for _, part := range change.Begun {
				got[1] = append(got[1], json.Number(fmt.Sprint(part.Range)))
			}
			for _, id := range change.Groups {
				got[2] = append(got[2], id)
			}
			if !reflect.DeepEqual(got, *step.Change) {
				t.Fatalf("step %d: got %v, want %v", i, got, *step.Change)
			}
		}
		if got := known.Table("world").Find(Point{}).Range; got != step.Owner {
			t.Fatalf("step %d: owner %d, want %d", i, got, step.Owner)
		}
	}
}

func TestMapNeverChangesARange(t *testing.T) {
	v := load(t)
	update := func(known *Maps, c changes) error {
		t.Helper()
		_, err := known.Update(v.decode(t, c))
		return err
	}
	var known Maps
	if err := update(&known, nil); err != nil {
		t.Fatal(err)
	}
	for _, nodes := range [][]any{
		{[]any{3, 1, v.group(1)}},
		{[]any{0, 0}, []any{3, 1, v.group(0)}, []any{3, 2, v.group(1)}},
	} {
		wantError(t, update(&known, changes{"version": 2, "nodes": nodes}), "box or the group of range 1")
	}
	// The table is now in another map.
	if err := update(&known, changes{"version": 3, "map": "other", "nodes": []any{[]any{3, 9, v.group(1)}}}); err != nil {
		t.Fatal(err)
	}
	if got := known.Table("ore").Name; got != "other" {
		t.Fatal(got)
	}
	for i := range maxMaps - 1 {
		if err := update(&known, changes{"version": 4 + i, "map": fmt.Sprint("m", i), "tables": []any{fmt.Sprint("t", i)}}); err != nil {
			t.Fatal(err)
		}
	}
	if got := known.Table("world").Name; got != "other" {
		t.Fatal(got)
	}
	if err := update(&known, changes{"version": 99, "map": "last", "tables": []any{}}); err != nil {
		t.Fatal(err)
	}
	if known.Table("world") != nil || known.Table("t0") == nil || len(known.maps) != maxMaps {
		t.Fatal("the oldest map stays")
	}
}

func TestTransactionUsesOneRange(t *testing.T) {
	v := load(t)
	for _, vector := range v.Transactions {
		m := v.decode(t, vector.Map)
		var transaction Transaction
		for i, step := range vector.Steps {
			var statements []Statement
			for _, statement := range step.Add {
				if statement.Table == "plain" {
					statements = append(statements, Statement{Table: "plain"})
					continue
				}
				statements = append(statements, Statement{statement.Table, m, statement.area()})
			}
			part, err := transaction.Add(statements...)
			if step.Error != "" {
				wantError(t, err, step.Error)
				var cross *CrossRangeError
				if !errors.As(err, &cross) {
					t.Fatalf("%T", err)
				}
			} else if err != nil || part.Range != step.Range {
				t.Fatalf("%s, step %d: got %d, %v, want %d", vector.Note, i, part.Range, err, step.Range)
			}
		}
	}
	// A newer map does not turn the statements of an open transaction away from its owner.
	old := v.decode(t, nil)
	next, err := old.Replace(Move{Range: 1, Next: []Successor{{Range: 2, Group: v.group(0)}}})
	if err != nil {
		t.Fatal(err)
	}
	var transaction, later Transaction
	chunk := BoxArea(2, Point{}, Point{})
	if _, err := transaction.Add(Statement{"world", old, chunk}); err != nil {
		t.Fatal(err)
	}
	if part, err := transaction.Add(Statement{"world", next, chunk}); err != nil || part.Range != 1 {
		t.Fatal(part, err)
	}
	if part, err := later.Add(Statement{"world", next, chunk}); err != nil || part.Range != 2 {
		t.Fatal(part, err)
	}
}

func rowsOf(t *testing.T, data []byte) []Row[string] {
	t.Helper()
	var vectors [][4]int64
	parse(t, data, &vectors)
	rows := make([]Row[string], len(vectors))
	for i, v := range vectors {
		rows[i] = Row[string]{Point{v[0], v[1], v[2]}, v[3], fmt.Sprint(v[:3])}
	}
	return rows
}

func positionOf(t *testing.T, data []byte) *Point {
	t.Helper()
	var after *pointVector
	parse(t, data, &after)
	if after == nil {
		return nil
	}
	point := after.point()
	return &point
}

func TestPagesOfSeveralOwnersBecomeOnePage(t *testing.T) {
	v := load(t)
	for i, vector := range v.Merges {
		areas := make([]Area, len(vector.Areas))
		for j, area := range vector.Areas {
			areas[j] = area.area()
		}
		var after *Point
		if vector.After != nil {
			point := vector.After.point()
			after = &point
		}
		merge, err := NewMerge[string](areas, after, Limits{vector.Rows, vector.Bytes})
		if err != nil {
			t.Fatal(err)
		}
		for _, page := range vector.Pages {
			var want int
			parse(t, page[0], &want)
			if got, ok := merge.Next(); !ok || got != want {
				t.Fatalf("case %d %s: asked for %d, want %d", i, vector.Note, got, want)
			}
			if err = merge.Add(want, Page[string]{rowsOf(t, page[1]), positionOf(t, page[2])}); err != nil {
				break
			}
		}
		if vector.Error != "" {
			if err == nil {
				_, err = merge.Page()
			}
			wantError(t, err, vector.Error)
			continue
		}
		if index, ok := merge.Next(); ok {
			t.Fatalf("case %d %s: asked for %d", i, vector.Note, index)
		}
		page, pageErr := merge.Page()
		if err != nil || pageErr != nil || !slices.Equal(page.Rows, rowsOf(t, vector.Result[0])) || !reflect.DeepEqual(page.After, positionOf(t, vector.Result[1])) {
			t.Fatalf("case %d %s: got %v, %v, %v", i, vector.Note, page, err, pageErr)
		}
	}
	for _, limits := range []Limits{{0, 1}, {1, 0}} {
		_, err := NewMerge[string](nil, nil, limits)
		wantError(t, err, "positive limits")
	}
	merge, err := NewMerge[string]([]Area{BoxArea(2, Point{}, Point{1, 1})}, nil, Limits{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	wantError(t, merge.Add(0, Page[string]{}), "did not ask")
	wantError(t, merge.Divide(0, nil), "did not ask")
	merge.Next()
	wantError(t, merge.Divide(0, []Area{{Dims: 4}}), "two or three dimensions")
}

func TestRandomPagesGiveEachChunkOnceAndInOrder(t *testing.T) {
	v := load(t)
	random := rand.New(rand.NewPCG(491, 1))
	for range 300 {
		w := randomWorld(random)
		m, wanted := v.randomMap(t, random, w, w.dims), w.area(random)
		cells := slices.DeleteFunc(w.chunks(), func(chunk Point) bool { return !selected(wanted, chunk) })
		var rows []Row[string]
		for _, chunk := range cells {
			if random.IntN(3) != 0 {
				rows = append(rows, Row[string]{chunk, random.Int64N(10), fmt.Sprint(chunk)})
			}
		}
		pieces, err := m.Cover(wanted)
		if err != nil {
			t.Fatal(err)
		}
		areas := make([]Area, len(pieces))
		for i, piece := range pieces {
			areas[i] = piece.Area
		}
		limits := Limits{1 + random.IntN(12), 1 + random.Int64N(40)}
		// An owner looks at some of its next cells, also at empty ones.
		read := func(area Area, after *Point) Page[string] {
			var left []Point
			for _, chunk := range cells {
				if selected(area, chunk) && (after == nil || areastate.ComparePoints(chunk, *after) > 0) {
					left = append(left, chunk)
				}
			}
			var page Page[string]
			if count := 1 + random.IntN(limits.Rows); count < len(left) {
				left = left[:count]
				page.After = &left[count-1]
			}
			for _, row := range rows {
				if slices.Contains(left, row.Point) {
					page.Rows = append(page.Rows, row)
				}
			}
			return page
		}
		var all []Row[string]
		var after *Point
		// Each page passes at least one cell.
		for pages := 0; ; pages++ {
			if pages > len(cells) {
				t.Fatal("the pages do not end")
			}
			merge, err := NewMerge[string](areas, after, limits)
			if err != nil {
				t.Fatal(err)
			}
			parts := slices.Clone(areas)
			for parallel := 1 + random.IntN(3); ; {
				var asked []int
				for range parallel {
					if i, ok := merge.Next(); ok {
						asked = append(asked, i)
					}
				}
				if len(asked) == 0 {
					break
				}
				for _, i := range slices.Backward(asked) {
					// The owner refuses, because its range was divided.
					if low, high := parts[i], parts[i]; random.IntN(4) == 0 && low.Box.First[1] < low.Box.Last[1] {
						low.Box.Last[1] = low.Box.First[1]
						high.Box.First[1]++
						if err := merge.Divide(i, []Area{low, high}); err != nil {
							t.Fatal(err)
						}
						parts = append(parts, low, high)
						continue
					}
					if err := merge.Add(i, read(parts[i], after)); err != nil {
						t.Fatal(err)
					}
				}
			}
			page, err := merge.Page()
			if err != nil {
				t.Fatal(err)
			}
			size := int64(0)
			for _, row := range page.Rows {
				size += row.Size
			}
			if len(page.Rows) > limits.Rows || len(page.Rows) > 1 && size > limits.Bytes {
				t.Fatalf("%d rows with %d bytes, limits %v", len(page.Rows), size, limits)
			}
			all = append(all, page.Rows...)
			if page.After == nil {
				break
			}
			if after != nil && areastate.ComparePoints(*page.After, *after) <= 0 {
				t.Fatalf("position %v after %v", *page.After, *after)
			}
			after = page.After
		}
		if !slices.Equal(all, rows) {
			t.Fatalf("%+v: got %v, want %v", wanted, all, rows)
		}
	}
}

func TestResultsOfSeveralOwnersCombine(t *testing.T) {
	value := func(vector any) any {
		fields, ok := vector.(map[string]any)
		if !ok {
			return nil
		}
		if text, ok := fields["float"].(string); ok {
			f, err := strconv.ParseFloat(text, 64)
			if err != nil {
				t.Fatal(err)
			}
			return f
		}
		n, _ := new(big.Int).SetString(fields["int"].(string), 10)
		if n.IsInt64() {
			return n.Int64()
		}
		return n
	}
	for _, vector := range load(t).Aggregates {
		a, b := value(vector[1]), value(vector[2])
		var got any
		var err error
		if vector[0] == "avg" {
			got, err = Average(a, b)
		} else {
			got, err = Combine(map[any]Op{"sum": Sum, "min": Min, "max": Max}[vector[0]], a, b)
		}
		if vector[3] == "error" {
			wantError(t, err, "different types")
			continue
		}
		if want := value(vector[3]); err != nil || fmt.Sprintf("%T %v", got, got) != fmt.Sprintf("%T %v", want, want) {
			t.Fatalf("%v: got %v, %v", vector, got, err)
		}
	}
}
