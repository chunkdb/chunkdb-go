package rangemap

import (
	"errors"
	"math"
	"math/big"
)

// Op combines the results of one function over disjoint areas.
type Op uint8

// Functions of AGGREGATE. Sum also combines the counts of COUNT and of writes.
const (
	Sum Op = iota
	Min
	Max
)

var errAggregate = errors.New("the owners returned different types for one result")

// Combine takes values as AGGREGATE returns them: nil without a value, int64 or
// *big.Int, or float64. The order of the owners matters only for the last digits
// of a float sum.
func Combine(op Op, a, b any) (any, error) {
	if a == nil {
		a, b = b, a
	}
	if x, ok := a.(float64); ok {
		if b == nil {
			return x, nil
		}
		y, ok := b.(float64)
		if !ok {
			return nil, errAggregate
		}
		return combineFloats(op, x, y), nil
	}
	if a == nil {
		return nil, nil
	}
	x, ok := integer(a)
	if !ok {
		return nil, errAggregate
	}
	if b == nil {
		return a, nil
	}
	y, ok := integer(b)
	if !ok {
		return nil, errAggregate
	}
	switch {
	case op == Sum:
		x = new(big.Int).Add(x, y)
	case (x.Cmp(y) > 0) == (op == Min):
		x = y
	}
	if x.IsInt64() {
		return x.Int64(), nil
	}
	return x, nil
}

// The server orders NaN above every other value.
func combineFloats(op Op, x, y float64) float64 {
	if op == Sum {
		return x + y
	}
	below := y < x || math.IsNaN(x) && !math.IsNaN(y)
	if below == (op == Min) {
		return y
	}
	return x
}

func integer(value any) (*big.Int, bool) {
	switch n := value.(type) {
	case int64:
		return big.NewInt(n), true
	case *big.Int:
		return n, n != nil
	}
	return nil, false
}

// Average is AVG over several owners. The count has to leave out NULL, as the
// sum does: COUNT(*) counts these blocks too, unless the condition of the
// statement excludes them.
func Average(sum, count any) (any, error) {
	n, ok := integer(count)
	if !ok || n.Sign() < 0 {
		return nil, errAggregate
	}
	if n.Sign() == 0 || sum == nil {
		return nil, nil
	}
	total, ok := sum.(float64)
	if !ok {
		exact, ok := integer(sum)
		if !ok {
			return nil, errAggregate
		}
		total, _ = new(big.Float).SetInt(exact).Float64()
	}
	divisor, _ := new(big.Float).SetInt(n).Float64()
	return total / divisor, nil
}
