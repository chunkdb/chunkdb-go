package areastate

import (
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
)

func box(x0, y0, x1, y1 int64) Box { return Box{Point{x0, y0}, Point{x1, y1}} }

func data(x int64, version uint64) Chunk {
	return Chunk{Point: Point{x}, Version: version, Form: []byte(strconv.FormatUint(version, 10))}
}

func empty(x int64, version uint64) Chunk { return Chunk{Point: Point{x}, Version: version} }

func page(position uint64, last *Point, changed map[Point]uint64, chunks ...Chunk) Page {
	p := Page{Chunks: chunks, Last: last, Position: position, Changed: changed, Through: position}
	for _, version := range changed {
		p.Through = max(p.Through, version)
	}
	for _, chunk := range chunks {
		p.Through = max(p.Through, chunk.Version)
	}
	return p
}

func versions(chunks []Chunk) map[int64]uint64 {
	out := map[int64]uint64{}
	for _, chunk := range chunks {
		out[chunk.Point[0]] = chunk.Version
	}
	return out
}

func want(t *testing.T, chunks []Chunk, expected map[int64]uint64) {
	t.Helper()
	got := versions(chunks)
	if len(got) != len(expected) {
		t.Fatalf("got %v, want %v", got, expected)
	}
	for x, version := range expected {
		if got[x] != version {
			t.Fatalf("got %v, want %v", got, expected)
		}
	}
}

func points(boxes ...Box) []Point {
	var all []Point
	for _, b := range boxes {
		for x := b.First[0]; x <= b.Last[0]; x++ {
			for y := b.First[1]; y <= b.Last[1]; y++ {
				for z := b.First[2]; z <= b.Last[2]; z++ {
					all = append(all, Point{x, y, z})
				}
			}
		}
	}
	slices.SortFunc(all, ComparePoints)
	return all
}

func TestBoxesSubtractWithoutGapsOrOverlaps(t *testing.T) {
	whole := Box{Point{0, 0, 0}, Point{4, 4, 2}}
	for _, hole := range []Box{{Point{1, 1, 1}, Point{2, 2, 1}}, {Point{-3, -3, 0}, Point{0, 9, 9}}, {Point{9, 9, 9}, Point{9, 9, 9}}, whole} {
		parts := whole.Subtract(hole)
		if shared, ok := whole.Intersect(hole); ok {
			parts = append(parts, shared)
		}
		if got := points(parts...); !slices.Equal(got, points(whole)) {
			t.Fatalf("subtract %v: %v", hole, parts)
		}
	}
	edge := Box{Point{math.MinInt64}, Point{math.MaxInt64}}.Subtract(Box{Point{0}, Point{math.MaxInt64}})
	if len(edge) != 1 || edge[0] != (Box{Point{math.MinInt64}, Point{-1}}) {
		t.Fatal(edge)
	}
	if n := len(points(Disjoint([]Box{box(0, 0, 2, 2), box(1, 1, 3, 3)})...)); n != 14 {
		t.Fatal(n)
	}
}

func TestPushAppliesAboveItsPage(t *testing.T) {
	s := New([]Box{box(0, 0, 3, 0)}, 10)
	s.Next()
	// All of these wait for the page, whichever of them it already includes.
	if changed := s.Push(12, []Chunk{data(0, 11), data(1, 12)}); changed != nil {
		t.Fatal(changed)
	}
	s.Push(14, []Chunk{data(1, 14), empty(2, 13), data(3, 14)})
	want(t, s.Finish(page(12, nil, nil, data(0, 11), data(1, 12), data(2, 9))), map[int64]uint64{0: 11, 1: 14, 3: 14})
	if !s.Consistent() || s.Len() != 3 {
		t.Fatal(s.Chunks())
	}
}

func TestOlderPushDoesNotBringBackAnEmptyChunk(t *testing.T) {
	s := New([]Box{box(0, 0, 3, 0)}, 10)
	s.Next()
	// The page has position 12. Chunk 0 was emptied at 14 and chunk 1 was
	// emptied and written again at 15, both after that position.
	s.Finish(page(12, nil, map[Point]uint64{{0}: 14, {1}: 15}))
	if !s.Complete() || s.Consistent() {
		t.Fatal("the feed has not passed the page")
	}
	want(t, s.Push(13, []Chunk{data(0, 13), data(1, 13)}), nil)
	want(t, s.Push(14, []Chunk{empty(0, 14), empty(1, 14)}), nil)
	want(t, s.Push(15, []Chunk{data(1, 15), data(2, 15)}), map[int64]uint64{1: 15, 2: 15})
	if !s.Consistent() {
		t.Fatal("the feed passed the page")
	}
}

func TestPagesKeepTheirPositions(t *testing.T) {
	s := New([]Box{box(0, 0, 3, 0)}, 10)
	s.Next()
	s.Finish(page(12, &Point{1}, nil, data(0, 3), data(1, 12)))
	if _, after, ok := s.Next(); !ok || *after != (Point{1}) {
		t.Fatal(after)
	}
	want(t, s.Push(13, []Chunk{data(0, 13), data(3, 13)}), map[int64]uint64{0: 13})
	s.Finish(page(20, nil, nil, data(2, 20)))
	want(t, s.Push(15, []Chunk{data(1, 15), data(3, 15)}), map[int64]uint64{1: 15})

	// A later page does not bound the chunks of a settled one.
	s = New([]Box{box(0, 0, 3, 0)}, 10)
	s.Next()
	s.Finish(page(10, &Point{1}, nil, data(1, 3)))
	s.Next()
	s.Finish(page(12, nil, nil))
	want(t, s.Push(11, []Chunk{data(0, 11)}), map[int64]uint64{0: 11})
}

func TestMoveKeepsSharedChunksAndSplitsThePage(t *testing.T) {
	s := New([]Box{box(0, 0, 9, 0)}, 1)
	s.Next()
	s.Finish(page(1, &Point{4}, nil, data(0, 1), data(4, 1)))
	s.Next()
	s.Push(2, []Chunk{data(8, 2)})
	// The page for 5 through 9 is on its way while the area moves.
	if released := s.Move([]Box{box(4, 0, 6, 0), box(8, 0, 12, 0)}); len(released) != 1 || released[0] != (Point{0}) {
		t.Fatal(released)
	}
	want(t, s.Finish(page(1, nil, nil, data(5, 1), data(7, 1))), map[int64]uint64{5: 1, 8: 2})
	if next, _, ok := s.Next(); !ok || next != box(10, 0, 12, 0) {
		t.Fatal(next)
	}
	s.Finish(page(2, nil, nil))
	want(t, s.Chunks(), map[int64]uint64{4: 1, 5: 1, 8: 2})
	// A chunk that left and came back follows its new page.
	s.Move([]Box{box(8, 0, 9, 0)})
	s.Move([]Box{box(4, 0, 9, 0)})
	want(t, s.Chunks(), map[int64]uint64{8: 2})
	if s.Complete() {
		t.Fatal("chunks came back without a page")
	}
}

func TestSizes(t *testing.T) {
	s := New([]Box{box(0, 0, 3, 0)}, 0)
	s.Next()
	s.Push(1, []Chunk{{Point{0}, 1, []byte("12345")}})
	s.Push(2, []Chunk{{Point{0}, 2, []byte("123")}, empty(1, 2)})
	if s.WaitingBytes() != 2*Overhead+3 {
		t.Fatal(s.WaitingBytes())
	}
	s.Cancel()
	s.Next()
	s.Finish(page(2, nil, nil, Chunk{Point{0}, 2, []byte("123")}))
	if s.WaitingBytes() != 0 || s.Bytes() != Overhead+3 {
		t.Fatal(s.WaitingBytes(), s.Bytes())
	}
	s.Push(3, []Chunk{{Point{0}, 3, []byte("1")}})
	if s.Bytes() != Overhead+1 {
		t.Fatal(s.Bytes())
	}
	s.Push(4, []Chunk{empty(0, 4)})
	if s.Bytes() != 0 {
		t.Fatal(s.Bytes())
	}
}

// model is a server whose pages are not snapshots: writes run between the
// rows of a page, as they do outside a transaction.
type model struct {
	t        *testing.T
	random   *rand.Rand
	seed     uint64
	three    bool
	revision uint64
	live     map[Point]Chunk
	history  []push
	queue    []push
	boxes    []Box
	state    *State
	target   *Box
	after    *Point
	page     *Page
	// seen has the newest version of each covered chunk that was shown.
	seen map[Point]uint64
}

type push struct {
	revision uint64
	chunks   []Chunk
}

func (m *model) covers(boxes []Box, point Point) bool {
	return slices.ContainsFunc(boxes, func(b Box) bool { return b.Contains(point) })
}

func (m *model) pick(n int) int { return m.random.IntN(n) }

func (m *model) area() []Box {
	boxes := make([]Box, 1+m.pick(2))
	for i := range boxes {
		first := Point{int64(m.pick(5)), int64(m.pick(5))}
		last := Point{first[0] + int64(m.pick(4)), first[1] + int64(m.pick(4))}
		if m.three {
			first[2] = int64(m.pick(2))
			last[2] = first[2] + int64(m.pick(2))
		}
		boxes[i] = Box{first, last}
	}
	return Disjoint(boxes)
}

func (m *model) commit() {
	m.revision += uint64(1 + m.pick(3))
	changes := map[Point]Chunk{}
	for range 1 + m.pick(4) {
		point := Point{int64(m.pick(9)), int64(m.pick(9))}
		if m.three {
			point[2] = int64(m.pick(3))
		}
		change := Chunk{Point: point, Version: m.revision, Form: []byte(strconv.FormatUint(m.revision, 10))}
		if m.live[point].Form != nil && m.pick(2) == 0 {
			change.Form = nil
		}
		changes[point] = change
	}
	entry := push{revision: m.revision}
	var kept []Chunk
	for point, change := range changes {
		m.live[point] = change
		entry.chunks = append(entry.chunks, change)
		if m.covers(m.boxes, point) {
			kept = append(kept, change)
		}
	}
	m.history = append(m.history, entry)
	if kept != nil {
		m.queue = append(m.queue, push{m.revision, kept})
	}
}

func (m *model) deliver() {
	if len(m.queue) == 0 {
		if m.pick(2) == 0 {
			m.state.Advance(m.revision)
		}
		return
	}
	next := m.queue[0]
	m.queue = m.queue[1:]
	// A lagging watch merges pushes and keeps the newest form of a chunk.
	for len(m.queue) != 0 && m.pick(3) == 0 {
		later := m.queue[0]
		m.queue = m.queue[1:]
		merged := map[Point]Chunk{}
		for _, chunk := range append(slices.Clone(next.chunks), later.chunks...) {
			merged[chunk.Point] = chunk
		}
		next = push{revision: later.revision}
		for _, chunk := range merged {
			next.chunks = append(next.chunks, chunk)
		}
	}
	for _, change := range m.state.Push(next.revision, next.chunks) {
		if last, ok := m.seen[change.Point]; ok && change.Version <= last {
			m.t.Fatalf("seed %d: %v went back to %d", m.seed, change.Point, change.Version)
		}
		m.seen[change.Point] = change.Version
	}
}

func (m *model) read(writes bool) {
	position := m.revision
	inPage := func(point Point) bool {
		return m.target.Contains(point) && (m.after == nil || ComparePoints(point, *m.after) > 0)
	}
	var candidates []Point
	for point := range m.live {
		if inPage(point) {
			candidates = append(candidates, point)
		}
	}
	slices.SortFunc(candidates, ComparePoints)
	var rows []Chunk
	var last *Point
	limit := 1 + m.pick(6)
	for _, point := range candidates {
		if writes && m.pick(4) == 0 {
			m.commit()
		}
		row := m.live[point]
		if row.Form == nil {
			continue
		}
		if len(rows) == limit {
			last = &rows[limit-1].Point
			break
		}
		rows = append(rows, row)
	}
	if writes && m.pick(2) == 0 {
		m.commit()
	}
	changed := map[Point]uint64{}
	for point, chunk := range m.live {
		if chunk.Version > position && inPage(point) && (last == nil || ComparePoints(point, *last) <= 0) {
			changed[point] = chunk.Version
		}
	}
	result := page(position, last, changed, rows...)
	m.page = &result
}

func (m *model) step(writes bool) {
	switch action := m.pick(10); {
	case action < 3 && writes:
		m.commit()
	case action < 6:
		m.deliver()
	case action == 6 && writes && m.pick(3) == 0:
		// WATCH AREA drains the old pushes. They can still wait in the client.
		if m.pick(2) == 0 {
			m.boxes = m.area()
		} else {
			m.boxes = slices.Clone(m.boxes)
			for i := range m.boxes {
				m.boxes[i].First[0]++
				m.boxes[i].Last[0]++
			}
		}
		m.state.Move(m.boxes)
		for point := range m.seen {
			if !m.covers(m.boxes, point) {
				delete(m.seen, point)
			}
		}
	case action == 7 && m.target != nil && m.pick(4) == 0:
		m.state.Cancel()
		m.target, m.page = nil, nil
	case m.target == nil:
		if target, after, ok := m.state.Next(); ok {
			m.target, m.after = &target, after
		}
	case m.page == nil:
		m.read(writes)
	default:
		for _, chunk := range m.state.Finish(*m.page) {
			m.seen[chunk.Point] = chunk.Version
		}
		m.target, m.page = nil, nil
	}
	m.check()
}

// check compares a consistent state with the server at the same revision.
func (m *model) check() {
	if !m.state.Consistent() {
		return
	}
	expected := map[Point]Chunk{}
	for _, entry := range m.history {
		for _, chunk := range entry.chunks {
			if entry.revision > m.state.Revision() || !m.covers(m.boxes, chunk.Point) {
				continue
			}
			if chunk.Form == nil {
				delete(expected, chunk.Point)
			} else {
				expected[chunk.Point] = chunk
			}
		}
	}
	got := m.state.Chunks()
	if len(got) != len(expected) {
		m.t.Fatalf("seed %d at %d: got %v, want %v", m.seed, m.state.Revision(), got, expected)
	}
	for _, chunk := range got {
		if other, ok := expected[chunk.Point]; !ok || other.Version != chunk.Version {
			m.t.Fatalf("seed %d at %d: chunk %v, want %v", m.seed, m.state.Revision(), chunk, other)
		}
	}
}

func TestRandomSchedulesConverge(t *testing.T) {
	for seed := uint64(1); seed <= 2000; seed++ {
		m := &model{t: t, random: rand.New(rand.NewPCG(seed, 1)), seed: seed, three: seed%4 == 0, live: map[Point]Chunk{}, seen: map[Point]uint64{}}
		m.boxes = m.area()
		for range 20 {
			m.commit()
		}
		m.queue = nil
		m.state = New(m.boxes, m.revision)
		for range 250 {
			m.step(true)
		}
		for i := 0; !m.state.Consistent() || len(m.queue) != 0; i++ {
			if i > 10000 {
				t.Fatalf("seed %d did not settle", seed)
			}
			m.step(false)
		}
		m.state.Advance(m.revision)
		m.check()
	}
}
