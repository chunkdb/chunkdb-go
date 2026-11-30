package chunkdb

import (
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

func TestValidateColumnTypeRejectsOversize(t *testing.T) {
	for _, size := range []int64{1 << 31, math.MaxUint32} {
		if int64(int(size)) == size && (TypeText(int(size)).validate() == nil || TypeBytes(int(size)).validate() == nil) {
			t.Fatalf("size %d was accepted", size)
		}
	}
}

func TestDecodeValue(t *testing.T) {
	cases := []struct {
		typ   ColumnType
		reply Reply
		want  any
	}{
		{TypeUint(64), wire.NewInteger(false, math.MaxUint64), uint64(math.MaxUint64)},
		{TypeInt(8), wire.NewInteger(true, 128), int64(-128)},
		{TypeBool(), Reply{Kind: ReplyBoolean, Bool: true}, true},
		{TypeF32(), Reply{Kind: ReplyDouble, Double: 0.1}, float32(0.1)},
		{TypeText(4), Reply{Kind: ReplyBulk, Bulk: []byte("ab")}, "ab"},
		{TypeUint(8), Reply{Kind: ReplyNull}, nil},
	}
	for _, testCase := range cases {
		got, err := decodeValue(testCase.typ, testCase.reply)
		if err != nil || got != testCase.want {
			t.Fatalf("%s: got %v, %v; want %v", testCase.typ, got, err, testCase.want)
		}
	}
	for _, bad := range []struct {
		typ   ColumnType
		reply Reply
	}{
		{TypeUint(8), wire.NewInteger(false, 256)},
		{TypeUint(8), wire.NewInteger(true, 1)},
		{TypeInt(8), wire.NewInteger(false, 128)},
		{TypeBits(9), Reply{Kind: ReplyBulk, Bulk: []byte{1}}},
		{TypeBool(), wire.NewInteger(false, 1)},
		{TypeBytes(4), Reply{Kind: ReplySimple, Text: "OK"}},
	} {
		if _, err := decodeValue(bad.typ, bad.reply); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%s %+v: got %v, want ErrProtocol", bad.typ, bad.reply, err)
		}
	}
}

func TestLiteral(t *testing.T) {
	mask, _ := ParseBits("011")
	cases := map[string]any{
		"NULL":                 nil,
		"18446744073709551615": uint64(math.MaxUint64),
		"-5":                   int64(-5),
		"TRUE":                 true,
		"1.5":                  float32(1.5),
		"0.1":                  float32(0.1),
		"1e+300":               1e300,
		"nan":                  math.NaN(),
		"-inf":                 math.Inf(-1),
		"b'011'":               mask,
		"'it''s'":              "it's",
		"x'00ff'":              []byte{0, 0xff},
	}
	for want, value := range cases {
		if got := literal(value); got != want {
			t.Fatalf("literal(%v) = %q, want %q", value, got, want)
		}
	}
}

func TestValueRangeGuidance(t *testing.T) {
	cases := map[ColumnType]struct {
		value any
		want  string
	}{
		TypeUint(8):  {300, "300 is out of range; u8 holds 0 to 255"},
		TypeUint(64): {-1, "-1 is out of range; u64 holds 0 to 18446744073709551615"},
		TypeInt(8):   {-129, "-129 is out of range; i8 holds -128 to 127"},
		TypeF32():    {1e39, "f32 holds magnitudes up to 3.4028234663852886e+38, use f64 for more"},
	}
	for columnType, c := range cases {
		_, err := normalize("tile", columnType, c.value)
		if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), c.want) {
			t.Errorf("normalize(%v, %v) = %v, want %q", columnType, c.value, err, c.want)
		}
	}
}
