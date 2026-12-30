package rangemap

import (
	"errors"
	"math"
	"math/bits"
	"strconv"
	"strings"
)

// Area selects chunks: all of its box or, if it is round, those of the box
// within the radius of the center.
type Area struct {
	Dims   int
	Box    Box
	Round  bool
	Center Point
	Radius int64
}

// BoxArea selects the chunks between two corners, both included.
func BoxArea(dims int, first, last Point) Area {
	return Area{Dims: dims, Box: Box{First: first, Last: last}}
}

// BallArea selects the chunks within a Euclidean radius.
func BallArea(dims int, center Point, radius int64) Area {
	area := Area{Dims: dims, Box: everything, Round: true, Center: center, Radius: radius}
	if dims == 2 {
		area.Box.First[2], area.Box.Last[2] = 0, 0
	}
	return area
}

func (a Area) check() error {
	if a.Dims != 2 && a.Dims != 3 {
		return errors.New("an area has two or three dimensions")
	}
	if a.Dims == 2 && (a.Box.First[2] != 0 || a.Box.Last[2] != 0 || a.Center[2] != 0) {
		return errors.New("an area with two dimensions has a third coordinate")
	}
	if a.Radius < 0 {
		return errors.New("the radius of an area is negative")
	}
	for axis := range a.Box.First {
		if a.Box.First[axis] > a.Box.Last[axis] {
			return errors.New("the corners of an area are reversed")
		}
	}
	return nil
}

// ballBounds is the smallest box around the whole ball.
func (a Area) ballBounds() Box {
	bounds := Box{First: a.Center, Last: a.Center}
	for axis := range a.Dims {
		if a.Center[axis] < math.MinInt64+a.Radius {
			bounds.First[axis] = math.MinInt64
		} else {
			bounds.First[axis] -= a.Radius
		}
		if a.Center[axis] > math.MaxInt64-a.Radius {
			bounds.Last[axis] = math.MaxInt64
		} else {
			bounds.Last[axis] += a.Radius
		}
	}
	return bounds
}

// bounds holds every chunk of the area. It reports false if there is none
// because the ball does not reach the box.
func (a Area) bounds() (Box, bool) {
	if !a.Round {
		return a.Box, true
	}
	return a.Box.Intersect(a.ballBounds())
}

// Contains reports whether the area has the chunk.
func (a Area) Contains(point Point) bool {
	if !a.Box.Contains(point) {
		return false
	}
	if !a.Round {
		return true
	}
	radius := uint64(a.Radius)
	var high, low uint64
	for axis, value := range point {
		distance := uint64(value) - uint64(a.Center[axis])
		if value < a.Center[axis] {
			distance = -distance
		}
		// The sum of three squares then fits 128 bits.
		if distance > radius {
			return false
		}
		h, l := bits.Mul64(distance, distance)
		var carry uint64
		low, carry = bits.Add64(low, l, 0)
		high += h + carry
	}
	h, l := bits.Mul64(radius, radius)
	return high < h || high == h && low <= l
}

// Clipped reports whether the clause has WITHIN, which needs the feature
// area_within.
func (a Area) Clipped() bool {
	if !a.Round {
		return false
	}
	ball := a.ballBounds()
	clip, ok := a.Box.Intersect(ball)
	return !ok || clip != ball
}

// Clause is the area in a statement.
func (a Area) Clause() string {
	var text strings.Builder
	write := func(word string, point Point) {
		text.WriteString(word)
		for _, value := range point[:a.Dims] {
			text.WriteByte(' ')
			text.WriteString(strconv.FormatInt(value, 10))
		}
	}
	if !a.Round {
		write("AREA", a.Box.First)
		write(" TO", a.Box.Last)
		return text.String()
	}
	write("AREA AROUND", a.Center)
	text.WriteString(" RADIUS " + strconv.FormatInt(a.Radius, 10))
	if a.Clipped() {
		write(" WITHIN", a.Box.First)
		write(" TO", a.Box.Last)
	}
	return text.String()
}
