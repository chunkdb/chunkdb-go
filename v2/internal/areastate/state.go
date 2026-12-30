// Package areastate builds the chunks of an area from scan pages and the
// pushes of one watch.
//
// The watch is attached before the first page is read, so a change is in a
// page, in a push, or in both. Versions decide: a push changes a chunk only
// above the version that the page has for it. A page does not list empty
// chunks, so for a chunk that is absent from it the bound is the version of its
// last change after the page's position, or else that position.
package areastate

import (
	"slices"
)

// Point is a chunk in scan order. The third axis is zero in two dimensions.
type Point [3]int64

// Box is an inclusive range of chunks.
type Box struct{ First, Last Point }

// Chunk is one state of a chunk. A nil Form in a push means that it became empty.
type Chunk struct {
	Point   Point
	Version uint64
	Form    []byte
}

// Page is a scan page of one box, with what orders it against the feed.
type Page struct {
	Chunks []Chunk
	// Last is the last chunk that the page covers, or nil at the end of its box.
	Last *Point
	// Position: the page includes every change up to this revision.
	Position uint64
	// Changed has the chunks that changed after Position. A push below this
	// version is older than the page.
	Changed map[Point]uint64
	// Through: the page includes no change above this revision.
	Through uint64
}

type loadedPage struct {
	last     *Point
	position uint64
	changed  map[Point]uint64
}

type part struct {
	box   Box
	after *Point
	done  bool
	pages []loadedPage
}

// Overhead is the size that counts for a chunk on top of its form.
const Overhead = 256

// State is not safe for concurrent use.
type State struct {
	boxes    []Box
	revision uint64
	// The pages read so far include no change above this revision.
	through uint64
	chunks  map[Point]Chunk
	bytes   int64

	parts        []*part
	reading      []*part
	waiting      map[Point]Chunk
	waitingBytes int64
}

// New starts an empty state for disjoint boxes at the start of a watch.
func New(boxes []Box, revision uint64) *State {
	s := &State{boxes: boxes, revision: revision, chunks: map[Point]Chunk{}, waiting: map[Point]Chunk{}}
	for _, box := range boxes {
		s.parts = append(s.parts, &part{box: box})
	}
	return s
}

func ComparePoints(left, right Point) int { return slices.Compare(left[:], right[:]) }

func (b Box) Contains(point Point) bool {
	for axis, value := range point {
		if value < b.First[axis] || value > b.Last[axis] {
			return false
		}
	}
	return true
}

// Intersect reports false when the boxes have no chunk in common.
func (b Box) Intersect(other Box) (Box, bool) {
	for axis := range b.First {
		b.First[axis] = max(b.First[axis], other.First[axis])
		b.Last[axis] = min(b.Last[axis], other.Last[axis])
		if b.First[axis] > b.Last[axis] {
			return Box{}, false
		}
	}
	return b, true
}

// Subtract returns the parts of the box outside hole, at most two for each axis.
func (b Box) Subtract(hole Box) []Box {
	shared, ok := b.Intersect(hole)
	if !ok {
		return []Box{b}
	}
	var parts []Box
	for axis := range b.First {
		if b.First[axis] < shared.First[axis] {
			below := b
			below.Last[axis] = shared.First[axis] - 1
			parts = append(parts, below)
		}
		if b.Last[axis] > shared.Last[axis] {
			above := b
			above.First[axis] = shared.Last[axis] + 1
			parts = append(parts, above)
		}
		b.First[axis], b.Last[axis] = shared.First[axis], shared.Last[axis]
	}
	return parts
}

func without(boxes, holes []Box) []Box {
	rest := slices.Clone(boxes)
	for _, hole := range holes {
		var next []Box
		for _, box := range rest {
			next = append(next, box.Subtract(hole)...)
		}
		rest = next
	}
	return rest
}

// Disjoint returns boxes that cover the same chunks without overlaps.
func Disjoint(boxes []Box) []Box {
	var disjoint []Box
	for _, box := range boxes {
		disjoint = append(disjoint, without([]Box{box}, disjoint)...)
	}
	return disjoint
}

// Revision is the last revision that the feed passed.
func (s *State) Revision() uint64 { return s.revision }

// Bytes counts the chunks, and WaitingBytes the pushes that wait for a page.
func (s *State) Bytes() int64        { return s.bytes }
func (s *State) WaitingBytes() int64 { return s.waitingBytes }

// Len is the number of chunks.
func (s *State) Len() int { return len(s.chunks) }

func (s *State) Chunk(point Point) (Chunk, bool) {
	chunk, ok := s.chunks[point]
	return chunk, ok
}

// Chunks returns the chunks in scan order.
func (s *State) Chunks() []Chunk {
	chunks := make([]Chunk, 0, len(s.chunks))
	for _, chunk := range s.chunks {
		chunks = append(chunks, chunk)
	}
	sortChunks(chunks)
	return chunks
}

func sortChunks(chunks []Chunk) {
	slices.SortFunc(chunks, func(left, right Chunk) int { return ComparePoints(left.Point, right.Point) })
}

// Complete reports whether every chunk of the area has been read.
func (s *State) Complete() bool {
	return !slices.ContainsFunc(s.parts, func(p *part) bool { return !p.done })
}

// Consistent reports whether the chunks equal the area on the server at Revision.
func (s *State) Consistent() bool { return s.revision >= s.through && s.Complete() }

func (s *State) covers(point Point) bool {
	return slices.ContainsFunc(s.boxes, func(box Box) bool { return box.Contains(point) })
}

// Next starts a page. Pushes for its box wait until Finish or Cancel.
func (s *State) Next() (box Box, after *Point, ok bool) {
	at := slices.IndexFunc(s.parts, func(p *part) bool { return !p.done })
	if at < 0 {
		return Box{}, nil, false
	}
	s.Cancel()
	s.reading = []*part{s.parts[at]}
	return s.parts[at].box, s.parts[at].after, true
}

// Cancel drops the page being read. A later page includes the pushes that waited.
func (s *State) Cancel() {
	s.reading = nil
	clear(s.waiting)
	s.waitingBytes = 0
}

// Finish adds the page and the pushes that waited for it. It returns the
// chunks that it loaded, in scan order.
func (s *State) Finish(page Page) []Chunk {
	reading := s.reading
	// A move can have split the box of the page or left a part of it.
	for _, p := range reading {
		p.after, p.done = page.Last, page.Last == nil
		p.pages = append(p.pages, loadedPage{page.Last, page.Position, page.Changed})
	}
	loaded := map[Point]bool{}
	for _, chunk := range page.Chunks {
		if slices.ContainsFunc(reading, func(p *part) bool { return p.box.Contains(chunk.Point) }) {
			s.put(chunk)
			loaded[chunk.Point] = true
		}
	}
	s.through = max(s.through, page.Through)
	waiting := s.waiting
	s.waiting = map[Point]Chunk{}
	s.Cancel()
	for _, push := range waiting {
		if s.apply(push) {
			loaded[push.Point] = true
		}
	}
	s.settle()
	var chunks []Chunk
	for point := range loaded {
		if chunk, ok := s.chunks[point]; ok {
			chunks = append(chunks, chunk)
		}
	}
	sortChunks(chunks)
	return chunks
}

// Push applies the chunks of a push and returns those that it changed.
func (s *State) Push(revision uint64, chunks []Chunk) []Chunk {
	var changed []Chunk
	for _, chunk := range chunks {
		if s.apply(chunk) {
			changed = append(changed, chunk)
		}
	}
	s.Advance(revision)
	return changed
}

// Advance records that the feed passed revision.
func (s *State) Advance(revision uint64) {
	s.revision = max(s.revision, revision)
	s.settle()
}

// Move switches to new disjoint boxes after the watch did. Chunks inside both
// areas keep their state, since the watch has covered them without a break.
// It returns the chunks that left, in scan order.
func (s *State) Move(boxes []Box) []Point {
	var parts, reading []*part
	for _, old := range s.parts {
		for _, box := range boxes {
			shared, ok := old.box.Intersect(box)
			if !ok {
				continue
			}
			kept := &part{box: shared, after: old.after, done: old.done, pages: slices.Clone(old.pages)}
			parts = append(parts, kept)
			if slices.Contains(s.reading, old) {
				reading = append(reading, kept)
			}
		}
	}
	covered := make([]Box, len(parts))
	for i, p := range parts {
		covered[i] = p.box
	}
	for _, box := range without(boxes, covered) {
		parts = append(parts, &part{box: box})
	}
	s.boxes, s.parts, s.reading = boxes, parts, reading
	var released []Point
	for point := range s.chunks {
		if !s.covers(point) {
			released = append(released, point)
			s.remove(point)
		}
	}
	slices.SortFunc(released, ComparePoints)
	s.settle()
	return released
}

func (s *State) apply(push Chunk) bool {
	at := slices.IndexFunc(s.parts, func(p *part) bool { return p.box.Contains(push.Point) })
	if at < 0 {
		return false
	}
	p := s.parts[at]
	if !p.done && (p.after == nil || ComparePoints(push.Point, *p.after) > 0) {
		// The next page starts after this push arrived and includes it. Only
		// the page being read can be older. The newest form replaces earlier ones.
		if slices.Contains(s.reading, p) {
			s.wait(push)
		}
		return false
	}
	known, exists := s.chunks[push.Point]
	switch {
	case exists && push.Version <= known.Version:
		return false
	case !exists && (push.Form == nil || push.Version <= p.bound(push.Point)):
		return false
	case push.Form == nil:
		s.remove(push.Point)
	default:
		s.put(push)
	}
	return true
}

// bound is the newest version that the page of an absent chunk already
// accounts for. The change that the server listed after the page counts as
// new: if it emptied the chunk, its push has no form and changes nothing.
func (p *part) bound(point Point) uint64 {
	for _, page := range p.pages {
		if page.last != nil && ComparePoints(point, *page.last) > 0 {
			continue
		}
		if version, ok := page.changed[point]; ok {
			return version - 1
		}
		return page.position
	}
	return 0
}

func (s *State) wait(push Chunk) {
	known, exists := s.waiting[push.Point]
	if exists && known.Version >= push.Version {
		return
	}
	if !exists {
		s.waitingBytes += Overhead
	}
	s.waitingBytes += int64(len(push.Form)) - int64(len(known.Form))
	s.waiting[push.Point] = push
}

func (s *State) put(chunk Chunk) {
	s.remove(chunk.Point)
	s.chunks[chunk.Point] = chunk
	s.bytes += int64(len(chunk.Form)) + Overhead
}

func (s *State) remove(point Point) {
	if known, ok := s.chunks[point]; ok {
		delete(s.chunks, point)
		s.bytes -= int64(len(known.Form)) + Overhead
	}
}

// Later pushes are above the feed position, so bounds below it are spent.
func (s *State) settle() {
	if s.revision < s.through {
		return
	}
	if s.Complete() {
		s.parts = make([]*part, len(s.boxes))
		for i, box := range s.boxes {
			s.parts[i] = &part{box: box, done: true}
		}
		return
	}
	for _, p := range s.parts {
		p.pages = nil
		if !p.done && p.after != nil {
			// A later page of the same box must not bound the chunks of these.
			p.pages = []loadedPage{{last: p.after}}
		}
	}
}
