package rangemap

import (
	"errors"
	"slices"

	"github.com/chunkdb/chunkdb-go/v2/internal/areastate"
)

// Row is one chunk of a page. Size is what counts toward the byte limit.
type Row[T any] struct {
	Point Point
	Size  int64
	Value T
}

// Page has the rows up to After in coordinate order. After is nil at the end of
// the area.
type Page[T any] struct {
	Rows  []Row[T]
	After *Point
}

// Limits bound a merged page. One row can be above Bytes.
type Limits struct {
	Rows  int
	Bytes int64
}

type progress uint8

const (
	idle progress = iota
	asked
	added
)

// Merge makes one page from the pages of several owners. Every owner gets the
// same AFTER, also outside its area, which needs the feature area_within. The
// page ends at the lowest position that an unfinished owner reached. Rows above
// it are read again with the next page, so the merge never holds more than one
// page and the page being added.
//
// It is not safe for concurrent use.
type Merge[T any] struct {
	areas  []Area
	after  *Point
	limits Limits
	// The areas that nobody asked for yet, by their lowest corner.
	order []int
	state []progress
	rows  []Row[T]
	bytes int64
	cut   *Point
}

// NewMerge starts a page after a position. The areas are disjoint, as Cover
// returns them.
func NewMerge[T any](areas []Area, after *Point, limits Limits) (*Merge[T], error) {
	if limits.Rows < 1 || limits.Bytes < 1 {
		return nil, errors.New("a merged page needs positive limits")
	}
	m := &Merge[T]{areas: areas, limits: limits, order: make([]int, len(areas)), state: make([]progress, len(areas))}
	if after != nil {
		position := *after
		m.after = &position
	}
	for i, area := range areas {
		if err := area.check(); err != nil {
			return nil, err
		}
		m.order[i] = i
	}
	m.sort()
	return m, nil
}

func (m *Merge[T]) sort() {
	slices.SortStableFunc(m.order, func(a, b int) int {
		return areastate.ComparePoints(m.areas[a].Box.First, m.areas[b].Box.First)
	})
}

// Divide puts the parts of an area in its place, because its owner refused the
// request. The parts follow the known areas in the numbers that Next returns.
func (m *Merge[T]) Divide(i int, parts []Area) error {
	if i < 0 || i >= len(m.areas) || m.state[i] != asked {
		return errors.New("a merged page did not ask for this area")
	}
	for _, part := range parts {
		if err := part.check(); err != nil {
			return err
		}
	}
	m.state[i] = added
	for j := range parts {
		m.order = append(m.order, len(m.areas)+j)
	}
	m.areas = slices.Concat(m.areas, parts)
	m.state = append(m.state, make([]progress, len(parts))...)
	m.sort()
	return nil
}

// open reports whether the area can have a row of this page.
func (m *Merge[T]) open(i int) bool {
	box := m.areas[i].Box
	return (m.after == nil || areastate.ComparePoints(box.Last, *m.after) > 0) &&
		(m.cut == nil || areastate.ComparePoints(box.First, *m.cut) <= 0)
}

// Next returns the index of an area whose page is needed, the lowest areas
// first. Pages can be read in parallel or one after another. In the second case
// a page that ends early saves the requests to the owners above it.
func (m *Merge[T]) Next() (int, bool) {
	for len(m.order) != 0 {
		i := m.order[0]
		m.order = m.order[1:]
		// The end of the page only comes closer, so a skipped area stays out.
		if m.open(i) {
			m.state[i] = asked
			return i, true
		}
	}
	return 0, false
}

// Add takes the page of an area, read with the limits and the position of the
// merge.
func (m *Merge[T]) Add(i int, page Page[T]) error {
	if i < 0 || i >= len(m.areas) || m.state[i] != asked {
		return errors.New("a merged page did not ask for this area")
	}
	if len(page.Rows) > m.limits.Rows {
		return errors.New("a page has more rows than its limit")
	}
	previous := m.after
	for j := range page.Rows {
		row := &page.Rows[j]
		if row.Size < 0 || !m.areas[i].Contains(row.Point) || previous != nil && areastate.ComparePoints(row.Point, *previous) <= 0 {
			return errors.New("the rows of a page are outside its area or not in order")
		}
		previous = &row.Point
	}
	if after := page.After; after != nil {
		if !m.areas[i].Contains(*after) || m.after != nil && areastate.ComparePoints(*after, *m.after) <= 0 ||
			len(page.Rows) != 0 && areastate.ComparePoints(*after, *previous) < 0 {
			return errors.New("the position of a page does not advance in its area")
		}
		if m.cut == nil || areastate.ComparePoints(*after, *m.cut) < 0 {
			position := *after
			m.cut = &position
		}
	}
	m.state[i] = added
	m.merge(page.Rows)
	return nil
}

func (m *Merge[T]) merge(rows []Row[T]) {
	old := m.rows
	// A new slice lets go of the rows above the end of the page.
	m.rows, m.bytes = make([]Row[T], 0, min(len(old)+len(rows), m.limits.Rows)), 0
	for len(old) != 0 || len(rows) != 0 {
		from := &old
		if len(old) == 0 || len(rows) != 0 && areastate.ComparePoints(rows[0].Point, old[0].Point) < 0 {
			from = &rows
		}
		row := (*from)[0]
		if m.cut != nil && areastate.ComparePoints(row.Point, *m.cut) > 0 {
			return
		}
		if len(m.rows) == m.limits.Rows || len(m.rows) != 0 && row.Size > m.limits.Bytes-m.bytes {
			last := m.rows[len(m.rows)-1].Point
			m.cut = &last
			return
		}
		m.rows, m.bytes = append(m.rows, row), m.bytes+row.Size
		*from = (*from)[1:]
	}
}

// Page returns the merged page once every needed area has one.
func (m *Merge[T]) Page() (Page[T], error) {
	for i, state := range m.state {
		if state != added && m.open(i) {
			return Page[T]{}, errors.New("a merged page misses the page of an owner")
		}
	}
	return Page[T]{m.rows, m.cut}, nil
}
