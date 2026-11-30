package integration_test

import (
	"bytes"
	"math"
	"regexp"
	"testing"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
)

// typesSpec is a table with a column of every type, chunks of 4x4 blocks.
var typesSpec = chunkdb.TableSpec{
	Columns: []chunkdb.ColumnDef{
		{Name: "id", Type: chunkdb.TypeUint(64), Required: true},
		{Name: "small", Type: chunkdb.TypeUint(3), Default: 5},
		{Name: "temp", Type: chunkdb.TypeInt(64), Null: true},
		{Name: "solid", Type: chunkdb.TypeBool()},
		{Name: "h", Type: chunkdb.TypeF32(), Default: float32(1.5)},
		{Name: "d", Type: chunkdb.TypeF64(), Null: true},
		{Name: "mask", Type: chunkdb.TypeBits(10), Null: true},
		{Name: "name", Type: chunkdb.TypeText(32), Null: true},
		{Name: "blob", Type: chunkdb.TypeBytes(8)},
	},
	ChunkWidth:  4,
	ChunkHeight: 4,
}

func createTable(t *testing.T, client *chunkdb.Client, name string, spec chunkdb.TableSpec) {
	t.Helper()
	if err := client.CreateTable(t.Context(), name, spec); err != nil {
		t.Fatalf("CreateTable(%s): %v", name, err)
	}
}

func mustBits(t *testing.T, digits string) chunkdb.Bits {
	t.Helper()
	b, err := chunkdb.ParseBits(digits)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// sameRecord compares records by value, []byte and Bits included.
func sameRecord(got, want chunkdb.Record) bool {
	if len(got) != len(want) {
		return false
	}
	for name, value := range want {
		other, ok := got[name]
		if !ok {
			return false
		}
		switch v := value.(type) {
		case []byte:
			o, ok := other.([]byte)
			if !ok || !bytes.Equal(o, v) {
				return false
			}
		case chunkdb.Bits:
			o, ok := other.(chunkdb.Bits)
			if !ok || !o.Equal(v) {
				return false
			}
		case float64:
			o, ok := other.(float64)
			if !ok || (o != v && !(math.IsNaN(o) && math.IsNaN(v))) {
				return false
			}
		default:
			if other != value {
				return false
			}
		}
	}
	return true
}

var epochPattern = regexp.MustCompile(`^[0-9a-fA-F]{32}$`)
