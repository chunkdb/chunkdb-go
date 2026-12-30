package wire

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"math"
	"math/big"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func readOne(t *testing.T, input string) Reply {
	t.Helper()
	reply, err := ReadReply(bufio.NewReader(strings.NewReader(input)))
	if err != nil {
		t.Fatalf("readReply(%q): %v", input, err)
	}
	return reply
}

func TestReadReplyScalars(t *testing.T) {
	if r := readOne(t, "+PONG\r\n"); r.Kind != ReplySimple || r.Text != "PONG" {
		t.Fatalf("got %+v", r)
	}
	if r := readOne(t, "+OK\n"); r.Kind != ReplySimple || r.Text != "OK" {
		t.Fatalf("bare LF: got %+v", r)
	}
	if r := readOne(t, "-ERR SYNTAX column 1: unknown statement 'FOO'\r\n"); r.Kind != ReplyError ||
		r.Code != "SYNTAX" || r.Message != "column 1: unknown statement 'FOO'" {
		t.Fatalf("got %+v", r)
	}
	if r := readOne(t, "-ERR BUSY\r\n"); r.Code != "BUSY" || r.Message != "" {
		t.Fatalf("got %+v", r)
	}
	if r := readOne(t, "-WRONG thing\r\n"); r.Code != "ERR" || r.Message != "WRONG thing" {
		t.Fatalf("got %+v", r)
	}
	if r := readOne(t, "#t\r\n"); r.Kind != ReplyBoolean || !r.Bool {
		t.Fatalf("got %+v", r)
	}
	if r := readOne(t, "#f\r\n"); r.Kind != ReplyBoolean || r.Bool {
		t.Fatalf("got %+v", r)
	}
	if r := readOne(t, "_\r\n"); r.Kind != ReplyNull {
		t.Fatalf("got %+v", r)
	}
	if r := readOne(t, "$-1\r\n"); r.Kind != ReplyNull {
		t.Fatalf("got %+v", r)
	}
}

func TestReadReplyIntegers(t *testing.T) {
	cases := []struct {
		input   string
		i64     int64
		i64OK   bool
		u64     uint64
		u64OK   bool
		comment string
	}{
		{":0\r\n", 0, true, 0, true, "zero"},
		{":-0\r\n", 0, true, 0, true, "negative zero"},
		{":1043\r\n", 1043, true, 1043, true, "small"},
		{":-3\r\n", -3, true, 0, false, "negative"},
		{":9223372036854775807\r\n", math.MaxInt64, true, math.MaxInt64, true, "i64 max"},
		{":-9223372036854775808\r\n", math.MinInt64, true, 0, false, "i64 min"},
		{":9223372036854775808\r\n", 0, false, 1 << 63, true, "above i64"},
		{":18446744073709551615\r\n", 0, false, math.MaxUint64, true, "u64 max"},
	}
	for _, testCase := range cases {
		r := readOne(t, testCase.input)
		i64, i64OK := r.Int64()
		u64, u64OK := r.Uint64()
		if r.Kind != ReplyInteger || i64 != testCase.i64 || i64OK != testCase.i64OK || u64 != testCase.u64 || u64OK != testCase.u64OK {
			t.Fatalf("%s: got %d %v, %d %v", testCase.comment, i64, i64OK, u64, u64OK)
		}
	}
	for _, input := range []string{":18446744073709551616\r\n", ":-9223372036854775809\r\n", ":\r\n", ":+1\r\n", ":1x\r\n"} {
		if _, err := ReadReply(bufio.NewReader(strings.NewReader(input))); !isFramingError(err) {
			t.Fatalf("%q: got %v, want ErrProtocol", input, err)
		}
	}
}

func TestReadReplyDoubles(t *testing.T) {
	cases := map[string]float64{
		",1.5\r\n":                    1.5,
		",-2e-3\r\n":                  -2e-3,
		",inf\r\n":                    math.Inf(1),
		",-inf\r\n":                   math.Inf(-1),
		",3.4028234663852886e+38\r\n": math.MaxFloat32,
	}
	for input, want := range cases {
		if r := readOne(t, input); r.Kind != ReplyDouble || r.Double != want {
			t.Fatalf("%q: got %+v", input, r)
		}
	}
	if r := readOne(t, ",nan\r\n"); r.Kind != ReplyDouble || !math.IsNaN(r.Double) {
		t.Fatalf("got %+v", r)
	}
	if _, err := ReadReply(bufio.NewReader(strings.NewReader(",x\r\n"))); !isFramingError(err) {
		t.Fatalf("got %v, want ErrProtocol", err)
	}
}

func TestReadReplyBulkIsBinary(t *testing.T) {
	payload := "a\r\nb\x00\n\r"
	r := readOne(t, "$7\r\n"+payload+"\r\n")
	if r.Kind != ReplyBulk || string(r.Bulk) != payload {
		t.Fatalf("got %+v", r)
	}
	if r := readOne(t, "$0\r\n\r\n"); r.Kind != ReplyBulk || r.Bulk == nil || len(r.Bulk) != 0 {
		t.Fatalf("got %+v", r)
	}
}

func TestReadReplyAggregates(t *testing.T) {
	r := readOne(t, "*3\r\n*3\r\n:0\r\n:-1\r\n$2\r\nab\r\n_\r\n*0\r\n")
	if r.Kind != ReplyArray || len(r.Array) != 3 || len(r.Array[0].Array) != 3 ||
		string(r.Array[0].Array[2].Bulk) != "ab" || r.Array[1].Kind != ReplyNull || len(r.Array[2].Array) != 0 {
		t.Fatalf("got %+v", r)
	}

	m := readOne(t, "%2\r\n$6\r\nchunks\r\n*1\r\n*2\r\n:1\r\n:2\r\n+more\r\n#t\r\n")
	if m.Kind != ReplyMap || len(m.Map) != 2 {
		t.Fatalf("got %+v", m)
	}
	chunks, ok := m.Lookup("chunks")
	if !ok || len(chunks.Array) != 1 {
		t.Fatalf("got %+v", chunks)
	}
	if more, ok := m.Lookup("more"); !ok || !more.Bool {
		t.Fatalf("got %+v", more)
	}
	if _, ok := m.Lookup("missing"); ok {
		t.Fatal("found a missing key")
	}
}

func TestReadReplySequence(t *testing.T) {
	reader := bufio.NewReader(strings.NewReader("+OK\r\n:7\r\n$1\r\nx\r\n"))
	for _, want := range []ReplyKind{ReplySimple, ReplyInteger, ReplyBulk} {
		r, err := ReadReply(reader)
		if err != nil || r.Kind != want {
			t.Fatalf("got %+v, %v; want kind %d", r, err, want)
		}
	}
	if _, err := ReadReply(reader); !errors.Is(err, io.EOF) {
		t.Fatalf("got %v, want EOF", err)
	}
}

func TestReadReplyRejectsBadInput(t *testing.T) {
	cases := map[string]string{
		"unknown prefix":   "!x\r\n",
		"bad bulk length":  "$x\r\n",
		"negative bulk":    "$-2\r\n",
		"huge bulk":        "$999999999999\r\n",
		"bad terminator":   "$1\r\nxyz",
		"bad array length": "*-1\r\n",
		"bad map length":   "%x\r\n",
		"bad boolean":      "#x\r\n",
		"bad null":         "_x\r\n",
		"deep nesting":     strings.Repeat("*1\r\n", maxReplyDepth+2) + ":1\r\n",
		"nested error":     "*2\r\n:1\r\n-ERR INTERNAL boom\r\n",
		"error map value":  "%1\r\n+k\r\n-ERR INTERNAL boom\r\n",
		"error in push":    ">2\r\n+change\r\n-ERR INTERNAL boom\r\n",
	}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := ReadReply(bufio.NewReader(strings.NewReader(input))); !isFramingError(err) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
		})
	}
	if _, err := ReadReply(bufio.NewReader(strings.NewReader("$5\r\nab"))); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v, want an I/O error for a cut-off bulk", err)
	}
}

func TestEncodeRequest(t *testing.T) {
	wire, err := EncodeRequest("SET BLOCK", "SET BLOCK 0 0 IN t a = $1, b = $2, c = $3", [][]byte{[]byte("a\r\nb"), nil, {}})
	if err != nil {
		t.Fatalf("encodeRequest: %v", err)
	}
	want := "SET BLOCK 0 0 IN t a = $1, b = $2, c = $3\r\n$4\r\na\r\nb\r\n$-1\r\n$0\r\n\r\n"
	if !bytes.Equal(wire, []byte(want)) {
		t.Fatalf("got %q, want %q", wire, want)
	}
	for _, statement := range []string{"PING\r\n", "PING\nPING", "a\rb"} {
		if _, err := EncodeRequest("PING", statement, nil); !isFramingError(err) {
			t.Fatalf("%q: got %v, want ErrProtocol", statement, err)
		}
	}
}

type areaHeaderOnly struct {
	text     string
	bodyRead bool
}

func (r *areaHeaderOnly) Read(target []byte) (int, error) {
	if r.text == "" {
		r.bodyRead = true
		return 0, io.ErrUnexpectedEOF
	}
	n := copy(target, r.text)
	r.text = r.text[n:]
	return n, nil
}

func TestAreaReadBudgetBeforeBodyAndAggregateAllocation(t *testing.T) {
	for _, test := range []struct {
		wire    string
		options AreaReplyOptions
		cap     uint64
	}{
		{"*1\r\n*3\r\n:0\r\n:0\r\n$33554432\r\n", AreaReplyOptions{KnownShape: true}, 80},
		{"*123", AreaReplyOptions{KnownShape: true}, 4},
		{"*3\r\n", AreaReplyOptions{KnownShape: true}, 100},
		{"%3\r\n+chunks\r\n*3\r\n", AreaReplyOptions{KnownShape: true, Page: true}, 100},
		{"*2\r\n:1\r\n%3\r\n+chunks\r\n*3\r\n", AreaReplyOptions{KnownShape: true, Page: true, WithSchema: true}, 100},
		{"%4\r\n+extra\r\n*10000000\r\n", AreaReplyOptions{KnownShape: true, Page: true}, 64 << 20},
	} {
		t.Run(test.wire, func(t *testing.T) {
			input := &areaHeaderOnly{text: test.wire}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := ReadReplyLimited(bufio.NewReader(input), &AreaReplyLimits{MaxBytes: test.cap, MaxChunks: 2, AreaReplyOptions: test.options})
			runtime.ReadMemStats(&after)
			if !isFramingError(err) || !strings.Contains(err.Error(), "negotiated") || input.bodyRead || after.TotalAlloc-before.TotalAlloc > 4*1024*1024 {
				t.Fatalf("budget did not refuse before allocation/body: %v body_read=%v allocated=%d", err, input.bodyRead, after.TotalAlloc-before.TotalAlloc)
			}
		})
	}
}

func TestAreaReadBudgetPreservesPipelineFraming(t *testing.T) {
	page := testfixture.RespMap("chunks", testfixture.RespArray(), "more", testfixture.RespBool(false), "after", testfixture.RespNull)
	for _, test := range []struct {
		wire    string
		options AreaReplyOptions
	}{
		{page, AreaReplyOptions{KnownShape: true, Page: true}},
		{testfixture.RespArray(testfixture.RespInt(1), page), AreaReplyOptions{KnownShape: true, Page: true, WithSchema: true}},
		{testfixture.RespArray(), AreaReplyOptions{KnownShape: true}},
	} {
		limits := &AreaReplyLimits{MaxBytes: uint64(len(test.wire)), MaxChunks: 2, AreaReplyOptions: test.options}
		reader := bufio.NewReader(strings.NewReader(">1\r\n+future\r\n" + test.wire + "+PONG\r\n"))
		if pushReply, err := ReadReplyLimited(reader, limits); err != nil || pushReply.Kind != ReplyPush {
			t.Fatal(pushReply, err)
		}
		if _, err := ReadReplyLimited(reader, limits); err != nil {
			t.Fatal("exact-fitting area", err)
		}
		if pong, err := ReadReply(reader); err != nil || pong.Kind != ReplySimple || pong.Text != "PONG" {
			t.Fatal("pipeline tail lost", pong, err)
		}
		limits.MaxBytes--
		if _, err := ReadReplyLimited(bufio.NewReader(strings.NewReader(test.wire)), limits); !isFramingError(err) {
			t.Fatal("short budget accepted", err)
		}
	}
	reader := bufio.NewReader(strings.NewReader("-ERR OUT_OF_RANGE detail\r\n+PONG\r\n"))
	if reply, err := ReadReplyLimited(reader, &AreaReplyLimits{MaxBytes: 1, MaxChunks: 1}); err != nil || reply.Kind != ReplyError {
		t.Fatal(reply, err)
	}
	if pong, err := ReadReply(reader); err != nil || pong.Text != "PONG" {
		t.Fatal(pong, err)
	}
}

func TestFoundationBigNumbers(t *testing.T) {
	for _, text := range []string{"-170141183460469231731687303715884105728", "-9223372036854775809", "-9223372036854775808", "0", "9223372036854775807", "9223372036854775808", "18446744073709551615", "18446744073709551616", "170141183460469231731687303715884105727"} {
		r := readOne(t, "("+text+"\r\n")
		exact, _ := new(big.Int).SetString(text, 10)
		value, ok := r.BigInt()
		if !ok || value.Cmp(exact) != 0 {
			t.Fatal(text, r)
		}
		i, iok := r.Int64()
		u, uok := r.Uint64()
		if iok != exact.IsInt64() || (iok && i != exact.Int64()) || uok != exact.IsUint64() || (uok && u != exact.Uint64()) {
			t.Fatal(text, i, iok, u, uok)
		}
		value.SetInt64(9)
		again, _ := r.BigInt()
		if again.Cmp(exact) != 0 {
			t.Fatal("BigInt accessor leaked storage")
		}
	}
	for _, text := range []string{"", "+1", " 1", "1x", "--1", "0x10", "1.0"} {
		_, err := ReadReply(bufio.NewReader(strings.NewReader("(" + text + "\r\n")))
		if !isFramingError(err) {
			t.Fatal(text, err)
		}
	}
	if v, ok := readOne(t, ":-9223372036854775808\r\n").BigInt(); !ok || v.Int64() != math.MinInt64 {
		t.Fatal(v, ok)
	}
}

func TestFoundationParameterOccurrences(t *testing.T) {
	for statement, want := range map[string]int{
		"bad $1 $1": 2, "bad $3": 1, "bad $0 $999999999999999999999999999999": 2,
		`bad '$9' "$8" $2 $1`: 2, `bad 'a''$8' x'$7' b'$6' $1`: 1,
		`bad "a""$8" $1`: 1, `bad '$9 $1`: 0, `bad "unterminated $1`: 0,
		"bad! $1 nonsense $2": 2, "bad $ $x": 0,
	} {
		if got := ParameterOccurrences(statement); got != want {
			t.Fatal(statement, got, want)
		}
		frames := make([][]byte, want)
		if _, err := EncodeRequest("BAD", statement, frames); err != nil {
			t.Fatal(statement, err)
		}
		if _, err := EncodeRequest("BAD", statement, append(frames, []byte("extra"))); !isFramingError(err) {
			t.Fatal(statement, err)
		}
	}
	wire, err := EncodeRequest("BAD", "bad $2 $1", [][]byte{[]byte("one"), []byte("two")})
	if err != nil || string(wire) != "bad $2 $1\r\n$3\r\none\r\n$3\r\ntwo\r\n" {
		t.Fatal(string(wire), err)
	}
}

func isFramingError(err error) bool {
	var framing *FramingError
	return errors.As(err, &framing)
}

func TestReadMessageTakesAnAttributeBeforeEveryReply(t *testing.T) {
	const attribute = "|2\r\n$8\r\nposition\r\n$1\r\nx\r\n+later\r\n*2\r\n_\r\n#t\r\n"
	bounded := &AreaReplyLimits{MaxBytes: 32, MaxChunks: 4}
	for _, reply := range []string{"+OK\r\n", "-ERR BUSY full\r\n", ":1\r\n", "(18446744073709551615\r\n", ",1.5\r\n", "#t\r\n",
		"_\r\n", "$2\r\nab\r\n", "*1\r\n:1\r\n", "%1\r\n+a\r\n:1\r\n", ">1\r\n+change\r\n"} {
		for _, limits := range []*AreaReplyLimits{nil, bounded} {
			reader := bufio.NewReader(oneByte{strings.NewReader(attribute + reply + reply)})
			found, first, err := ReadMessage(reader, limits)
			if err != nil || len(found) != 2 || string(found[0].Value.Bulk) != "x" {
				t.Fatalf("%q: %+v %v", reply, found, err)
			}
			found, second, err := ReadMessage(reader, limits)
			if err != nil || found != nil || !reflect.DeepEqual(first, second) {
				t.Fatalf("%q: %+v %+v %v", reply, first, second, err)
			}
		}
	}
	// The limits of an area reply bound the reply behind the attribute.
	if _, _, err := ReadMessage(bufio.NewReader(strings.NewReader(attribute+"$40\r\n"+strings.Repeat("a", 40)+"\r\n")), bounded); err == nil {
		t.Fatal("the reply limit was not applied")
	}
	for _, input := range []string{"|-1\r\n+OK\r\n", "|1\r\n+a\r\n-ERR BUSY\r\n+OK\r\n", "|0\r\n|0\r\n+OK\r\n", "*1\r\n|0\r\n:1\r\n",
		"|1\r\n+a\r\n$70000\r\n", "|99999999\r\n", "|1\r\n+a\r\n"} {
		if _, _, err := ReadMessage(bufio.NewReader(strings.NewReader(input)), nil); err == nil {
			t.Fatalf("accepted %q", input)
		}
	}
}

// oneByte delivers one byte per read.

type oneByte struct{ r io.Reader }

func (o oneByte) Read(p []byte) (int, error) { return o.r.Read(p[:min(1, len(p))]) }
