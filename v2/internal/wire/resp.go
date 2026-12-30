package wire

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unsafe"
)

// MaxBulkBytes bounds a single bulk string the client accepts. A chunk form
// holds at most 64 MiB of payload and 64 MiB of text and bytes values; the
// bound keeps a corrupt or hostile length header from triggering an
// unbounded allocation.
const MaxBulkBytes = 160 << 20

// MaxBlockBatchPoints is the protocol limit for a point-list GET BLOCKS.
const MaxBlockBatchPoints = 1024

// maxReplyLineBytes bounds simple-string, error, and header lines.
const maxReplyLineBytes = 1 << 20

// maxReplyDepth bounds the nesting of arrays and maps in one reply.
const maxReplyDepth = 32

// ReplyKind is the RESP3 type of a [Reply].
type ReplyKind int

const (
	// ReplySimple holds a simple string.
	ReplySimple ReplyKind = iota + 1
	// ReplyError holds a server error.
	ReplyError
	// ReplyInteger holds an integer; read it with [Reply.Int64] or [Reply.Uint64].
	ReplyInteger
	// ReplyDouble holds a floating-point value, including infinities and NaN.
	ReplyDouble
	// ReplyBoolean holds a boolean.
	ReplyBoolean
	// ReplyNull means NULL or an absent block.
	ReplyNull
	// ReplyBulk holds a byte string.
	ReplyBulk
	// ReplyArray holds a list of replies.
	ReplyArray
	// ReplyMap holds key/value pairs.
	ReplyMap
	// ReplyPush carries an unsolicited WATCH event.
	ReplyPush
	// ReplyBigNumber holds an exact integer of arbitrary size.
	ReplyBigNumber
)

// Reply is one decoded server reply. Only the fields belonging to Kind are
// set.
type Reply struct {
	Kind ReplyKind
	// Text is the text of a [ReplySimple].
	Text string
	// Code and Message are the parts of a [ReplyError].
	Code    string
	Message string
	// Keys contains percent-decoded structured error metadata.
	Keys map[string]string
	// BigNumber holds the value of a ReplyBigNumber.
	BigNumber *big.Int
	// Double is the value of a [ReplyDouble].
	Double float64
	// Bool is the value of a [ReplyBoolean].
	Bool bool
	// Bulk is the payload of a [ReplyBulk].
	Bulk []byte
	// Array holds the elements of a [ReplyArray].
	Array []Reply
	// Map holds the pairs of a [ReplyMap] in the order the server sent them.
	Map []MapEntry

	// A ReplyInteger is its sign and magnitude, so that both the int64 and
	// the uint64 range fit.
	negative  bool
	magnitude uint64
}

// MapEntry is one key/value pair of a [ReplyMap].
type MapEntry struct {
	Key   Reply
	Value Reply
}

// AppendPush encodes a push produced by the reply reader for replay.
func AppendPush(out []byte, values []Reply) []byte {
	return appendReadReply(out, Reply{Kind: ReplyPush, Array: values})
}

func appendReadReply(out []byte, r Reply) []byte {
	line := func(out []byte) []byte { return append(out, '\r', '\n') }
	count := func(prefix byte, n int) []byte {
		return line(strconv.AppendInt(append(out, prefix), int64(n), 10))
	}
	switch r.Kind {
	case ReplySimple:
		return line(append(append(out, '+'), r.Text...))
	case ReplyInteger:
		prefix := byte(':')
		if !r.negative && r.magnitude > math.MaxInt64 {
			prefix = '('
		}
		out = append(out, prefix)
		if r.negative {
			out = append(out, '-')
		}
		return line(strconv.AppendUint(out, r.magnitude, 10))
	case ReplyBigNumber:
		return line(r.BigNumber.Append(append(out, '('), 10))
	case ReplyDouble:
		switch {
		case math.IsNaN(r.Double):
			return append(out, ",nan\r\n"...)
		case math.IsInf(r.Double, 1):
			return append(out, ",inf\r\n"...)
		case math.IsInf(r.Double, -1):
			return append(out, ",-inf\r\n"...)
		}
		return line(strconv.AppendFloat(append(out, ','), r.Double, 'g', -1, 64))
	case ReplyBoolean:
		if r.Bool {
			return append(out, "#t\r\n"...)
		}
		return append(out, "#f\r\n"...)
	case ReplyNull:
		return append(out, "_\r\n"...)
	case ReplyBulk:
		return line(append(count('$', len(r.Bulk)), r.Bulk...))
	case ReplyArray, ReplyPush:
		prefix := byte('*')
		if r.Kind == ReplyPush {
			prefix = '>'
		}
		out = count(prefix, len(r.Array))
		for _, value := range r.Array {
			out = appendReadReply(out, value)
		}
	case ReplyMap:
		out = count('%', len(r.Map))
		for _, entry := range r.Map {
			out = appendReadReply(out, entry.Key)
			out = appendReadReply(out, entry.Value)
		}
	}
	return out
}

// Int64 returns the value of a [ReplyInteger] and whether it fits an int64.
func (r Reply) Int64() (int64, bool) {
	if r.Kind == ReplyBigNumber {
		if r.BigNumber == nil || !r.BigNumber.IsInt64() {
			return 0, false
		}
		return r.BigNumber.Int64(), true
	}
	if r.Kind != ReplyInteger {
		return 0, false
	}
	if r.negative {
		if r.magnitude > 1<<63 {
			return 0, false
		}
		// Two's complement: a magnitude of 2^63 is math.MinInt64.
		return int64(-r.magnitude), true
	}
	if r.magnitude > math.MaxInt64 {
		return 0, false
	}
	return int64(r.magnitude), true
}

// Uint64 returns the value of a [ReplyInteger] and whether it fits a uint64.
// Values of uN columns above the int64 range are read this way.
func (r Reply) Uint64() (uint64, bool) {
	if r.Kind == ReplyBigNumber {
		if r.BigNumber == nil || !r.BigNumber.IsUint64() {
			return 0, false
		}
		return r.BigNumber.Uint64(), true
	}
	if r.Kind != ReplyInteger || (r.negative && r.magnitude != 0) {
		return 0, false
	}
	return r.magnitude, true
}

// BigInt returns a copy of either integer representation, without narrowing.
func (r Reply) BigInt() (*big.Int, bool) {
	if r.Kind == ReplyBigNumber && r.BigNumber != nil {
		return new(big.Int).Set(r.BigNumber), true
	}
	if r.Kind != ReplyInteger {
		return nil, false
	}
	n := new(big.Int).SetUint64(r.magnitude)
	if r.negative {
		n.Neg(n)
	}
	return n, true
}

// Lookup returns the value of a [ReplyMap] whose key is the bulk or simple
// string key.
func (r Reply) Lookup(key string) (Reply, bool) {
	for _, entry := range r.Map {
		if replyKeyIs(entry.Key, key) {
			return entry.Value, true
		}
	}
	return Reply{}, false
}

func replyKeyIs(reply Reply, key string) bool {
	return (reply.Kind == ReplyBulk && string(reply.Bulk) == key) ||
		(reply.Kind == ReplySimple && reply.Text == key)
}

// NewInteger builds a [ReplyInteger].
func NewInteger(negative bool, magnitude uint64) Reply {
	return Reply{Kind: ReplyInteger, negative: negative && magnitude != 0, magnitude: magnitude}
}

// EncodeRequest frames one statement and its parameters: the statement line,
// then per parameter "$<length>\r\n<bytes>\r\n", or "$-1\r\n" for a nil
// (NULL) parameter. A statement containing CR or LF is rejected.
func EncodeRequest(command, statement string, params [][]byte) ([]byte, error) {
	if strings.ContainsAny(statement, "\r\n") {
		return nil, requestErrorf(command, "a statement is one line: it must not contain CR or LF")
	}
	if count := ParameterOccurrences(statement); count != len(params) {
		return nil, requestErrorf(command, "statement has %d parameter occurrences, got %d frames", count, len(params))
	}
	size := len(statement) + 2
	for _, param := range params {
		size += len(param) + 16
	}
	out := make([]byte, 0, size)
	out = append(out, statement...)
	out = append(out, '\r', '\n')
	for _, param := range params {
		if param == nil {
			out = append(out, "$-1\r\n"...)
			continue
		}
		out = append(out, '$')
		out = strconv.AppendInt(out, int64(len(param)), 10)
		out = append(out, '\r', '\n')
		out = append(out, param...)
		out = append(out, '\r', '\n')
	}
	return out, nil
}

// ReadReply decodes the next reply from r.
func ReadReply(r *bufio.Reader) (Reply, error) {
	return readReplyAt(r, 0)
}

func readReplyAt(r *bufio.Reader, depth int) (Reply, error) {
	return readReplyAtLimited(r, depth, nil, replyShapeNone)
}

func readReplyAtLimited(r *bufio.Reader, depth int, budget *replyBudget, shape replyShape) (Reply, error) {
	if depth > maxReplyDepth {
		return Reply{}, protocolErrorf("", "reply nests deeper than %d levels", maxReplyDepth)
	}
	if budget != nil {
		if err := budget.consume(1); err != nil {
			return Reply{}, err
		}
	}
	prefix, err := r.ReadByte()
	if err != nil {
		return Reply{}, err
	}
	var line string
	if budget == nil {
		line, err = readReplyLine(r)
	} else {
		line, err = budget.line(r)
	}
	if err != nil {
		return Reply{}, err
	}

	switch prefix {
	case '+':
		return Reply{Kind: ReplySimple, Text: line}, nil

	case '-':
		// An error answers a whole statement; inside an array or map it is
		// not data.
		if depth != 0 {
			return Reply{}, protocolErrorf("", "error inside an aggregate reply: %q", line)
		}
		code, message := SplitErrorLine(line)
		keys, message := ParseErrorKeys(message)
		return Reply{Kind: ReplyError, Code: code, Message: message, Keys: keys}, nil

	case ':':
		return parseInteger(line)
	case '(':
		digits := strings.TrimPrefix(line, "-")
		if digits == "" {
			return Reply{}, protocolErrorf("", "invalid big number: %q", line)
		}
		for _, c := range digits {
			if c < '0' || c > '9' {
				return Reply{}, protocolErrorf("", "invalid big number: %q", line)
			}
		}
		number, ok := new(big.Int).SetString(line, 10)
		if !ok {
			return Reply{}, protocolErrorf("", "invalid big number: %q", line)
		}
		return Reply{Kind: ReplyBigNumber, BigNumber: number}, nil

	case ',':
		value, err := parseDouble(line)
		if err != nil {
			return Reply{}, err
		}
		return Reply{Kind: ReplyDouble, Double: value}, nil

	case '#':
		switch line {
		case "t":
			return Reply{Kind: ReplyBoolean, Bool: true}, nil
		case "f":
			return Reply{Kind: ReplyBoolean, Bool: false}, nil
		}
		return Reply{}, protocolErrorf("", "invalid boolean reply: %q", line)

	case '_':
		if line != "" {
			return Reply{}, protocolErrorf("", "invalid null reply: %q", line)
		}
		return Reply{Kind: ReplyNull}, nil

	case '$':
		if line == "-1" {
			return Reply{Kind: ReplyNull}, nil
		}
		length, err := strconv.Atoi(line)
		if err != nil || length < 0 {
			return Reply{}, protocolErrorf("", "invalid bulk length: %q", line)
		}
		if length > MaxBulkBytes {
			return Reply{}, protocolErrorf("", "bulk reply of %d bytes exceeds the %d-byte limit", length, MaxBulkBytes)
		}
		if budget != nil {
			if err := budget.consume(uint64(length) + 2); err != nil {
				return Reply{}, err
			}
		}
		payload := make([]byte, length+2)
		if _, err := io.ReadFull(r, payload); err != nil {
			return Reply{}, err
		}
		if payload[length] != '\r' || payload[length+1] != '\n' {
			return Reply{}, protocolErrorf("", "bulk reply is not terminated by CRLF")
		}
		return Reply{Kind: ReplyBulk, Bulk: payload[:length:length]}, nil

	case '*', '>':
		if prefix == '>' && depth != 0 {
			return Reply{}, protocolErrorf("", "push must be a top-level reply")
		}
		count, err := parseCount(line, "array")
		if err != nil {
			return Reply{}, err
		}
		if budget != nil {
			if err := budget.aggregate(uint64(count), false, shape); err != nil {
				return Reply{}, err
			}
		}
		// The capacity hint is clamped so a bogus count cannot preallocate an
		// arbitrarily large slice before any element has arrived.
		items := make([]Reply, 0, min(count, 1024))
		for i := range count {
			child := replyShapeNone
			if shape == replyShapeSchema && i == 1 && budget != nil {
				child = replyShapeRows
				if budget.limits.Page {
					child = replyShapePage
				}
			}
			item, err := readReplyAtLimited(r, depth+1, budget, child)
			if err != nil {
				return Reply{}, err
			}
			items = append(items, item)
		}
		kind := ReplyArray
		if prefix == '>' {
			kind = ReplyPush
		}
		return Reply{Kind: kind, Array: items}, nil

	case '%':
		count, err := parseCount(line, "map")
		if err != nil {
			return Reply{}, err
		}
		if budget != nil {
			if err := budget.aggregate(uint64(count), true, shape); err != nil {
				return Reply{}, err
			}
		}
		entries := make([]MapEntry, 0, min(count, 1024))
		for range count {
			key, err := readReplyAtLimited(r, depth+1, budget, replyShapeNone)
			if err != nil {
				return Reply{}, err
			}
			child := replyShapeNone
			if shape == replyShapePage && replyKeyIs(key, "chunks") {
				child = replyShapeRows
			} else if shape == replyShapeLookup && replyKeyIs(key, "rows") {
				child = replyShapeLookupRows
			}
			value, err := readReplyAtLimited(r, depth+1, budget, child)
			if err != nil {
				return Reply{}, err
			}
			entries = append(entries, MapEntry{Key: key, Value: value})
		}
		return Reply{Kind: ReplyMap, Map: entries}, nil
	}
	return Reply{}, protocolErrorf("", "unexpected reply prefix %q", string(prefix))
}

func parseInteger(line string) (Reply, error) {
	digits, negative := strings.CutPrefix(line, "-")
	if digits == "" || digits[0] == '+' {
		return Reply{}, protocolErrorf("", "invalid integer reply: %q", line)
	}
	magnitude, err := strconv.ParseUint(digits, 10, 64)
	if err != nil || (negative && magnitude > 1<<63) {
		return Reply{}, protocolErrorf("", "integer reply out of range: %q", line)
	}
	return NewInteger(negative, magnitude), nil
}

func parseDouble(line string) (float64, error) {
	switch strings.ToLower(line) {
	case "inf", "+inf":
		return math.Inf(1), nil
	case "-inf":
		return math.Inf(-1), nil
	case "nan":
		return math.NaN(), nil
	}
	value, err := strconv.ParseFloat(line, 64)
	if err != nil {
		return 0, protocolErrorf("", "invalid double reply: %q", line)
	}
	return value, nil
}

func parseCount(line, what string) (int, error) {
	count, err := strconv.Atoi(line)
	if err != nil || count < 0 {
		return 0, protocolErrorf("", "invalid %s length: %q", what, line)
	}
	return count, nil
}

// readReplyLine reads one CRLF- or LF-terminated line without its terminator.
func readReplyLine(r *bufio.Reader) (string, error) {
	var buf []byte
	for {
		fragment, err := r.ReadSlice('\n')
		if len(buf)+len(fragment) > maxReplyLineBytes {
			return "", protocolErrorf("", "reply line exceeds %d bytes", maxReplyLineBytes)
		}
		buf = append(buf, fragment...)
		if err == nil {
			break
		}
		if err != bufio.ErrBufferFull {
			return "", err
		}
	}
	line := strings.TrimSuffix(string(buf), "\n")
	return strings.TrimSuffix(line, "\r"), nil
}

var areaReadPrefix = regexp.MustCompile(`(?i)^[ \t]*GET[ \t]+(?:AREA|BLOCKS)\b`)

func IsAreaReadStatement(statement string) bool { return areaReadPrefix.MatchString(statement) }

// AreaReplyOptions describes the expected framing of an area or block batch.
type AreaReplyOptions struct {
	KnownShape bool
	Page       bool
	WithSchema bool
	Limit      uint64
	LookupRows uint64
	PointRows  uint64
}

// AreaReplyLimits bounds bytes and rows before they are allocated.
type AreaReplyLimits struct {
	MaxBytes  uint64
	MaxChunks uint64
	AreaReplyOptions
}

type replyShape uint8

const (
	replyShapeNone replyShape = iota
	replyShapeRows
	replyShapePage
	replyShapeSchema
	replyShapeLookup
	replyShapeLookupRows
)

type replyBudget struct {
	limits    AreaReplyLimits
	remaining uint64
	slots     uint64
	// attribute marks the budget of an attribute before a reply.
	attribute bool
}

func (b *replyBudget) exceed(reason string) error {
	if b.attribute {
		return protocolErrorf("", "the attribute before a reply exceeds %d bytes", maxAttributeBytes)
	}
	return protocolErrorf("GET AREA", "reply exceeds its negotiated %d-byte or %d-cell bound: %s", b.limits.MaxBytes, b.limits.MaxChunks, reason)
}

func (b *replyBudget) consume(count uint64) error {
	if count > b.remaining {
		return b.exceed("encoded response bytes")
	}
	b.remaining -= count
	return nil
}

func (b *replyBudget) aggregate(count uint64, pairs bool, shape replyShape) error {
	if shape == replyShapeLookupRows && !pairs && count > b.limits.LookupRows {
		return protocolErrorf("GET BLOCKS", "lookup row count exceeds the %d-row limit", b.limits.LookupRows)
	}
	if shape == replyShapeRows && count > b.limits.MaxChunks {
		return b.exceed("chunk array cardinality")
	}
	multiplier := uint64(1)
	if pairs {
		multiplier = 2
	}
	if count > b.remaining/(3*multiplier) {
		return b.exceed("aggregate cannot fit its remaining encoded bytes")
	}
	if count > b.slots/multiplier {
		return b.exceed("decoded reply aggregate storage")
	}
	b.slots -= count * multiplier
	return nil
}

func (b *replyBudget) line(reader *bufio.Reader) (string, error) {
	var line []byte
	for {
		if b.remaining == 0 {
			return "", b.exceed("unterminated reply line")
		}
		value, err := reader.ReadByte()
		if err != nil {
			return "", err
		}
		if err := b.consume(1); err != nil {
			return "", err
		}
		if len(line) == maxReplyLineBytes {
			return "", protocolErrorf("GET AREA", "reply line exceeds %d bytes", maxReplyLineBytes)
		}
		line = append(line, value)
		if value == '\n' {
			text, valid := strings.CutSuffix(string(line), "\r\n")
			if !valid {
				return "", protocolErrorf("GET AREA", "reply line is not terminated by CRLF")
			}
			return text, nil
		}
	}
}

// maxAttributeBytes bounds the encoded attribute before a reply.
const maxAttributeBytes = 64 << 10

// ReadMessage reads the next reply and the attribute that describes it, if the
// server sent one. The limits are those of the reply alone.
func ReadMessage(reader *bufio.Reader, limits *AreaReplyLimits) (attribute []MapEntry, reply Reply, err error) {
	if attribute, err = readAttribute(reader); err != nil {
		return nil, Reply{}, err
	}
	reply, err = ReadReplyLimited(reader, limits)
	return attribute, reply, err
}

func readAttribute(reader *bufio.Reader) ([]MapEntry, error) {
	prefix, err := reader.Peek(1)
	if err != nil || prefix[0] != '|' {
		return nil, err
	}
	if _, err := reader.Discard(1); err != nil {
		return nil, err
	}
	budget := &replyBudget{remaining: maxAttributeBytes, slots: maxAttributeBytes, attribute: true}
	line, err := budget.line(reader)
	if err != nil {
		return nil, err
	}
	count, err := parseCount(line, "attribute")
	if err != nil {
		return nil, err
	}
	if err := budget.aggregate(uint64(count), true, replyShapeNone); err != nil {
		return nil, err
	}
	var entries []MapEntry
	for range count {
		key, err := readReplyAtLimited(reader, 1, budget, replyShapeNone)
		if err != nil {
			return nil, err
		}
		value, err := readReplyAtLimited(reader, 1, budget, replyShapeNone)
		if err != nil {
			return nil, err
		}
		entries = append(entries, MapEntry{Key: key, Value: value})
	}
	return entries, nil
}

func ReadReplyLimited(reader *bufio.Reader, limits *AreaReplyLimits) (Reply, error) {
	if limits == nil {
		return ReadReply(reader)
	}
	prefix, err := reader.Peek(1)
	if err != nil {
		return Reply{}, err
	}
	if prefix[0] == '-' || prefix[0] == '>' {
		return ReadReply(reader)
	}
	budget := &replyBudget{limits: *limits, remaining: limits.MaxBytes, slots: (64 * 1024 * 1024) / uint64(unsafe.Sizeof(Reply{}))}
	shape := replyShapeNone
	if limits.LookupRows != 0 {
		shape = replyShapeLookup
	} else if limits.KnownShape {
		shape = replyShapeRows
		if limits.Page {
			shape = replyShapePage
		}
		if limits.WithSchema {
			shape = replyShapeSchema
		}
	}
	return readReplyAtLimited(reader, 0, budget, shape)
}

// Identify only the reply envelope of a framed raw statement, preserving quoted
// identifiers and comma-delimited column names that happen to name clauses.
func RawAreaReplyOptions(statement string) AreaReplyOptions {
	var words []string
	wordStart := func(value byte) bool {
		return value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value == '_'
	}
	digit := func(value byte) bool { return value >= '0' && value <= '9' }
	for i := 0; i < len(statement); {
		if strings.ContainsRune(" \t\r\n", rune(statement[i])) {
			i++
			continue
		}
		if statement[i] == ',' {
			words = append(words, ",")
			i++
			continue
		}
		if quote := statement[i]; quote == '\'' || quote == '"' {
			i++
			closed := false
			for i < len(statement) {
				if statement[i] != quote {
					i++
					continue
				}
				i++
				if i < len(statement) && statement[i] == quote {
					i++
					continue
				}
				closed = true
				break
			}
			if !closed {
				return AreaReplyOptions{}
			}
			words = append(words, "?")
			continue
		}
		start := i
		if wordStart(statement[i]) {
			i++
			for i < len(statement) && (wordStart(statement[i]) || digit(statement[i])) {
				i++
			}
		} else if digit(statement[i]) || statement[i] == '-' && i+1 < len(statement) && digit(statement[i+1]) {
			i++
			for i < len(statement) && digit(statement[i]) {
				i++
			}
		} else {
			i++
		}
		words = append(words, strings.ToUpper(statement[start:i]))
	}
	from := -1
	for i := 2; i < len(words); i++ {
		if words[i] == "FROM" {
			from = i
			break
		}
	}
	if from < 0 || from+1 >= len(words) {
		return AreaReplyOptions{}
	}
	at := from + 2
	if at < len(words) && words[at] == "COLUMNS" {
		at += 2
		if at > len(words) {
			return AreaReplyOptions{}
		}
		for at < len(words) && words[at] == "," {
			at += 2
			if at > len(words) {
				return AreaReplyOptions{}
			}
		}
	}
	options := AreaReplyOptions{KnownShape: true}
	if words[1] == "BLOCKS" && words[2] == "(" {
		options.PointRows = MaxBlockBatchPoints
	}
	for at < len(words) {
		switch words[at] {
		case "LIMIT":
			if at+1 >= len(words) {
				return AreaReplyOptions{}
			}
			limit, err := strconv.ParseUint(words[at+1], 10, 64)
			if err != nil {
				return AreaReplyOptions{}
			}
			options.Page = true
			options.Limit = limit
			at += 2
		case "AFTER":
			options.Page = true
			at++
			axes := 0
			for at < len(words) {
				if _, err := strconv.ParseInt(words[at], 10, 64); err != nil {
					break
				}
				at++
				axes++
			}
			if axes != 2 && axes != 3 {
				return AreaReplyOptions{}
			}
		case "WITH":
			if at+1 >= len(words) {
				return AreaReplyOptions{}
			}
			switch {
			case words[at+1] == "SCHEMA":
				options.WithSchema = true
			case words[at+1] == "VERSION" && options.PointRows != 0:
			default:
				return AreaReplyOptions{}
			}
			at += 2
		default:
			return AreaReplyOptions{}
		}
	}
	return options
}

// FramingError is a request validation or reply decoding failure. Transport
// errors from the underlying reader are returned directly.
type FramingError struct {
	Command string
	Message string
	Request bool
}

func (e *FramingError) Error() string { return e.Message }

func requestErrorf(command, format string, args ...any) *FramingError {
	return &FramingError{Command: command, Message: fmt.Sprintf(format, args...), Request: true}
}

func protocolErrorf(command, format string, args ...any) *FramingError {
	return &FramingError{Command: command, Message: fmt.Sprintf(format, args...)}
}
