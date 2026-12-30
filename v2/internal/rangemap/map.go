// Package rangemap finds the owners of the chunks of a sharded table.
//
// A map divides chunk space into boxes. Each box is one range on one
// replication group. A client sends every statement to one owner, so it divides
// an area between the owners and merges their replies.
package rangemap

import (
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/chunkdb/chunkdb-go/v2/internal/areastate"
)

// Point is a chunk in scan order. The third axis is zero in two dimensions.
type Point = areastate.Point

// Box is an inclusive range of chunks.
type Box = areastate.Box

const (
	maxRanges = 4096
	leafAxis  = 3
)

// everything is the box of a map with one range. A map over two axes leaves z
// unlimited, so that a table with three axes can use it too.
var everything = Box{
	First: Point{math.MinInt64, math.MinInt64, math.MinInt64},
	Last:  Point{math.MaxInt64, math.MaxInt64, math.MaxInt64},
}

// Part is one range. Its box and its group never change.
type Part struct {
	Range uint64
	Group string
	Box   Box
}

// Group is a replication group of the cluster.
type Group struct {
	ID, Name  string
	Endpoints []string
}

// node is a leaf with a range and its group, or a split. The child after a
// split in preorder has the coordinates below at, the other one the rest.
type node struct {
	axis  int
	at    int64
	rng   uint64
	group string
}

// Map is one version of a map. It never changes, so it needs no lock.
type Map struct {
	Cluster string
	// Version counts the changes of the whole cluster.
	Version uint64
	Name    string
	Dims    int
	tables  []string
	groups  map[string]Group
	nodes   []node
	// Of a split, the index of its upper child.
	upper []int
}

// setNodes accepts exactly the trees without a gap or an overlap.
func (m *Map) setNodes(nodes []node) error {
	if len(nodes) > 2*maxRanges-1 {
		return errors.New("a map has at most 4096 ranges")
	}
	type open struct {
		box    Box
		parent int
	}
	stack := []open{{everything, -1}}
	upper := make([]int, len(nodes))
	ranges := make(map[uint64]bool, len(nodes)/2+1)
	for i, n := range nodes {
		if len(stack) == 0 {
			return errors.New("a node follows the last leaf")
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if top.parent >= 0 {
			upper[top.parent] = i
		}
		if n.axis == leafAxis {
			if n.rng == 0 {
				return errors.New("a range has no ID")
			}
			if ranges[n.rng] {
				return fmt.Errorf("range %d has two leaves", n.rng)
			}
			if _, ok := m.groups[n.group]; !ok {
				return fmt.Errorf("the group of range %d is unknown", n.rng)
			}
			ranges[n.rng] = true
			continue
		}
		if n.axis < 0 || n.axis >= m.Dims {
			return errors.New("invalid axis of a split")
		}
		if n.at <= top.box.First[n.axis] || n.at > top.box.Last[n.axis] {
			return errors.New("a split leaves one side without a chunk")
		}
		lower, rest := split(top.box, n)
		stack = append(stack, open{rest, i}, open{lower, -1})
	}
	if len(stack) != 0 {
		return errors.New("a leaf is missing")
	}
	m.nodes, m.upper = nodes, upper
	return nil
}

func split(box Box, n node) (lower, upper Box) {
	lower, upper = box, box
	lower.Last[n.axis] = n.at - 1
	upper.First[n.axis] = n.at
	return lower, upper
}

// Tables returns the names of the tables that use the map.
func (m *Map) Tables() []string { return slices.Clone(m.tables) }

// Group returns the group with this ID.
func (m *Map) Group(id string) (Group, bool) {
	group, ok := m.groups[id]
	group.Endpoints = slices.Clone(group.Endpoints)
	return group, ok
}

// Find returns the owner of a chunk.
func (m *Map) Find(point Point) Part {
	box, i := everything, 0
	for m.nodes[i].axis != leafAxis {
		n := m.nodes[i]
		lower, upper := split(box, n)
		if point[n.axis] < n.at {
			box, i = lower, i+1
		} else {
			box, i = upper, m.upper[i]
		}
	}
	return Part{m.nodes[i].rng, m.nodes[i].group, box}
}

// Parts returns all ranges in the order of the tree.
func (m *Map) Parts() []Part { return m.visit(everything) }

// visit returns the ranges that have a chunk of the box. A tree can be as deep as it is
// large, so nothing here recurses over it.
func (m *Map) visit(wanted Box) []Part {
	type open struct {
		index int
		box   Box
	}
	var parts []Part
	stack := []open{{0, everything}}
	for len(stack) != 0 {
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		n := m.nodes[top.index]
		if n.axis == leafAxis {
			parts = append(parts, Part{n.rng, n.group, top.box})
			continue
		}
		lower, upper := split(top.box, n)
		if wanted.Last[n.axis] >= n.at {
			stack = append(stack, open{m.upper[top.index], upper})
		}
		if wanted.First[n.axis] < n.at {
			stack = append(stack, open{top.index + 1, lower})
		}
	}
	return parts
}

// Piece is the part of an area that one owner has.
type Piece struct {
	Range uint64
	Group string
	Area  Area
}

// Cover divides an area between the owners of its chunks. The pieces are
// disjoint, miss no chunk, and each has at least one. An area without a chunk
// has no piece. If an owner refuses its piece, a newer map divides the area of
// that piece again.
func (m *Map) Cover(area Area) ([]Piece, error) {
	if err := area.check(); err != nil {
		return nil, err
	}
	if area.Dims < m.Dims {
		return nil, errors.New("the area has fewer axes than the map")
	}
	wanted, ok := area.bounds()
	if !ok {
		return nil, nil
	}
	var pieces []Piece
	for _, part := range m.visit(wanted) {
		clip, _ := part.Box.Intersect(wanted)
		piece := area
		piece.Box = clip
		// A ball can miss a corner of its bounds. It meets the clip exactly if it
		// has the chunk there that is closest to its center.
		if area.Round {
			closest := area.Center
			for axis := range closest {
				closest[axis] = min(max(closest[axis], clip.First[axis]), clip.Last[axis])
			}
			if !piece.Contains(closest) {
				continue
			}
		}
		pieces = append(pieces, Piece{part.Range, part.Group, piece})
	}
	return pieces, nil
}

// Successor is a range that takes the place of another one.
type Successor struct {
	Range    uint64
	Group    string
	Endpoint string
}

// Move is the end of a range: one successor has its box, or two divide it at a
// value of an axis, the lower one first.
type Move struct {
	Range uint64
	Next  []Successor
	Axis  int
	At    int64
}

// replace returns the map after a move, with the same version, because the
// published map with this move has a higher one. It returns nil if the map does
// not have the range.
func (m *Map) replace(move Move) (*Map, error) {
	at := slices.IndexFunc(m.nodes, func(n node) bool { return n.axis == leafAxis && n.rng == move.Range })
	if at < 0 {
		return nil, nil
	}
	var place []node
	switch len(move.Next) {
	case 1:
	case 2:
		if move.Axis == leafAxis {
			return nil, errors.New("invalid axis of a split")
		}
		place = append(place, node{axis: move.Axis, at: move.At})
	default:
		return nil, errors.New("a range has one or two successors")
	}
	next := *m
	next.groups = make(map[string]Group, len(m.groups)+len(move.Next))
	for id, group := range m.groups {
		next.groups[id] = group
	}
	for _, successor := range move.Next {
		if _, ok := next.groups[successor.Group]; !ok {
			if !validID(successor.Group) || !validEndpoint(successor.Endpoint) {
				return nil, errors.New("invalid group of a successor")
			}
			if len(next.groups) == maxGroups {
				return nil, errors.New("a cluster has at most 256 groups")
			}
			next.groups[successor.Group] = Group{ID: successor.Group, Endpoints: []string{successor.Endpoint}}
		}
		place = append(place, node{axis: leafAxis, rng: successor.Range, group: successor.Group})
	}
	if err := next.setNodes(slices.Concat(m.nodes[:at], place, m.nodes[at+1:])); err != nil {
		return nil, err
	}
	return &next, nil
}
