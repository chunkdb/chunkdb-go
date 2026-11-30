package chunkdb

import (
	"reflect"
	"testing"
)

func TestEncodeArgs(t *testing.T) {
	schema := &Schema{Table: "t", Columns: []Column{{Name: "h", Type: TypeInt(16)}, {Name: "n", Type: TypeUint(8), Null: true}},
		ChunkColumns: []Column{{Name: "biome", Type: TypeUint(32)}}}
	params, err := encodeArgs("AGGREGATE", schema, []Arg{{"h", -2}, {"n", nil}, {"chunk.biome", 7}})
	if err != nil || !reflect.DeepEqual(params, [][]byte{{0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, nil, {7, 0, 0, 0, 0, 0, 0, 0}}) {
		t.Fatalf("%v %v", params, err)
	}
	if _, err := encodeArgs("AGGREGATE", schema, []Arg{{"missing", 1}}); err == nil {
		t.Fatal("accepted an unknown column")
	}
	if _, err := encodeArgs("AGGREGATE", schema, []Arg{{"h", 1 << 20}}); err == nil {
		t.Fatal("accepted a value outside the column")
	}
}

const (
	// CKCF bytes laid out by the server's section directory. The block at
	// (1,0,1) is present, and the block at (1,1,1) has a NULL kind.
	wireFullChunk = "434b4346010000002a0000000000000007000000000000000b0000000000000005000000" +
		"010000006000000001000000" + "020000006100000010000000" + "030000007100000001000000" +
		"050000007200000018000000" + "060000008a00000034000000" +
		"a0" + "000000000009000b0000000000070000" + "20" +
		"010000000100000000000000140000000400000062617365" +
		"02000000010000000800000000000000080000000000000000000000020000000800000008000000080000000000000001000000"
	wireProjectedChunkBody = "a0" + "000000000009000b" + "010000000100000000000000140000000400000062617365" +
		"01000000010000000800000000000000080000000000000000000000"
	wireProjectedChunkDirectory = "010000005400000001000000" + "020000005500000008000000" +
		"050000005d00000018000000" + "06000000750000001c000000"
	wireProjectedChunk = "434b4346010001002a0000000000000007000000000000000b0000000000000004000000" +
		wireProjectedChunkDirectory + wireProjectedChunkBody
	wirePrivateChunk = "434b43460100030000000000000000000700000000000000000000000000000004000000" +
		wireProjectedChunkDirectory + wireProjectedChunkBody
	wireScaledChunk = "434b4346010001002a0000000000000007000000000000000b0000000000000005000000" +
		"010000006000000001000000" + "020000006100000008000000" + "050000006900000018000000" +
		"06000000810000001c000000" + "070000009d00000008000000" + wireProjectedChunkBody + "0200000004000000"
)
