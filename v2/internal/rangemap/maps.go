package rangemap

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
)

const maxMaps = 64

// Change says what a newer map changed.
type Change struct {
	// Applied is false if the known map stays.
	Applied bool
	// Ended has the ranges that the newer map no longer has, and Begun the new
	// ones. A split or a move always gives new IDs.
	Ended, Begun []Part
	// Groups has the IDs of the groups that are new, gone, or have other
	// endpoints, in ascending order.
	Groups []string
}

// Maps keeps the newest known maps of one cluster.
type Maps struct {
	mu      sync.Mutex
	cluster string
	maps    map[string]*Map
}

// Update takes a map if its version is higher than the known one.
func (s *Maps) Update(m *Map) (Change, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cluster != "" && s.cluster != m.Cluster {
		return Change{}, errors.New("the range map belongs to another cluster")
	}
	known := s.maps[m.Name]
	if known != nil && known.Version >= m.Version {
		return Change{}, nil
	}
	change, err := difference(known, m)
	if err != nil {
		return Change{}, err
	}
	s.cluster = m.Cluster
	if s.maps == nil {
		s.maps = map[string]*Map{}
	}
	// Maps can come and go in a long life of a client. The oldest one is only a
	// request away.
	if known == nil && len(s.maps) == maxMaps {
		var oldest *Map
		for _, candidate := range s.maps {
			if oldest == nil || candidate.Version < oldest.Version {
				oldest = candidate
			}
		}
		delete(s.maps, oldest.Name)
	}
	s.maps[m.Name] = m
	return change, nil
}

// Moved puts the successors in place of a range that its owner no longer
// serves. The published map can name the old range for some time after that.
func (s *Maps) Moved(name string, move Move) (Change, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	known := s.maps[name]
	if known == nil {
		return Change{}, nil
	}
	next, err := known.Replace(move)
	if next == nil || err != nil {
		return Change{}, err
	}
	change, err := difference(known, next)
	if err != nil {
		return Change{}, err
	}
	s.maps[name] = next
	return change, nil
}

// Table returns the map of a table, or nil if no known map has it.
func (s *Maps) Table(table string) *Map {
	s.mu.Lock()
	defer s.mu.Unlock()
	var found *Map
	for _, m := range s.maps {
		// A table can be created again in another map.
		if slices.Contains(m.tables, table) && (found == nil || m.Version > found.Version) {
			found = m
		}
	}
	return found
}

// Named returns the known map with this name, or nil.
func (s *Maps) Named(name string) *Map {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maps[name]
}

// All returns the known maps.
func (s *Maps) All() []*Map {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Collect(maps.Values(s.maps))
}

func difference(old, m *Map) (Change, error) {
	change := Change{Applied: true, Begun: m.Parts()}
	groups := map[string]bool{}
	for id := range m.groups {
		groups[id] = true
	}
	if old != nil {
		begun := make(map[uint64]Part, len(change.Begun))
		for _, part := range change.Begun {
			begun[part.Range] = part
		}
		for _, part := range old.Parts() {
			same, ok := begun[part.Range]
			if !ok {
				change.Ended = append(change.Ended, part)
				continue
			}
			if same != part {
				return Change{}, fmt.Errorf("a newer range map changes the box or the group of range %d", part.Range)
			}
			delete(begun, part.Range)
		}
		change.Begun = slices.DeleteFunc(change.Begun, func(part Part) bool {
			_, ok := begun[part.Range]
			return !ok
		})
		for id, group := range old.groups {
			groups[id] = !slices.Equal(group.Endpoints, m.groups[id].Endpoints)
		}
	}
	for id, changed := range groups {
		if changed {
			change.Groups = append(change.Groups, id)
		}
	}
	slices.Sort(change.Groups)
	return change, nil
}

// Statement is a statement of a transaction. A table without a map has none.
type Statement struct {
	Table string
	Map   *Map
	Area  Area
}

// CrossRangeError refuses a statement before it is sent. A range is never
// merged with another one, so an old map cannot be the reason.
type CrossRangeError struct {
	Table string
	// Ranges of the transaction with this statement. Range 0 stands for tables
	// without a map.
	Ranges []uint64
}

func (e *CrossRangeError) Error() string {
	names := make([]string, len(e.Ranges))
	for i, id := range e.Ranges {
		names[i] = fmt.Sprintf("range %d", id)
		if id == 0 {
			names[i] = "tables without a range map"
		}
	}
	return fmt.Sprintf("a transaction uses one range, but with this statement on table %s it needs %s", e.Table, strings.Join(names, " and "))
}

// Transaction binds the statements of a transaction to one owner. It is not
// safe for concurrent use.
type Transaction struct {
	bound bool
	m     *Map
	part  Part
}

// Add binds statements that are sent together, all or none. The range of the
// result is 0 for tables without a map and before the first chunk.
//
// The transaction keeps the map of its first statement. After a move its owner
// answers CONFLICT, and a new transaction starts with the newer map.
func (t *Transaction) Add(statements ...Statement) (Part, error) {
	next := *t
	for _, statement := range statements {
		if err := next.add(statement); err != nil {
			return Part{}, err
		}
	}
	*t = next
	return t.part, nil
}

func (t *Transaction) add(statement Statement) error {
	m := statement.Map
	if m == nil {
		if t.bound && t.m != nil {
			return &CrossRangeError{statement.Table, []uint64{t.part.Range, 0}}
		}
		t.bound = true
		return nil
	}
	if t.m != nil && t.m.Cluster == m.Cluster && t.m.Name == m.Name {
		m = t.m
	}
	pieces, err := m.Cover(statement.Area)
	if err != nil {
		return err
	}
	for _, piece := range pieces {
		if t.bound && t.part.Range != piece.Range {
			return &CrossRangeError{statement.Table, []uint64{t.part.Range, piece.Range}}
		}
		if !t.bound {
			t.bound, t.m, t.part = true, m, m.Find(piece.Area.Box.First)
		}
	}
	return nil
}
