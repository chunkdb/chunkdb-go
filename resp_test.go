package chunkdb

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"math/big"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

func readOne(t *testing.T, input string) Reply {
	t.Helper()
	reply, err := readReply(bufio.NewReader(strings.NewReader(input)))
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
		r.Code != CodeSyntax || r.Message != "column 1: unknown statement 'FOO'" {
		t.Fatalf("got %+v", r)
	}
	if r := readOne(t, "-ERR BUSY\r\n"); r.Code != CodeBusy || r.Message != "" {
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
		if _, err := readReply(bufio.NewReader(strings.NewReader(input))); !errors.Is(err, ErrProtocol) {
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
	if _, err := readReply(bufio.NewReader(strings.NewReader(",x\r\n"))); !errors.Is(err, ErrProtocol) {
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
		r, err := readReply(reader)
		if err != nil || r.Kind != want {
			t.Fatalf("got %+v, %v; want kind %d", r, err, want)
		}
	}
	if _, err := readReply(reader); !errors.Is(err, io.EOF) {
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
			if _, err := readReply(bufio.NewReader(strings.NewReader(input))); !errors.Is(err, ErrProtocol) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
		})
	}
	if _, err := readReply(bufio.NewReader(strings.NewReader("$5\r\nab"))); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v, want an I/O error for a cut-off bulk", err)
	}
}

func TestEncodeRequest(t *testing.T) {
	wire, err := encodeRequest("SET BLOCK", "SET BLOCK 0 0 IN t a = $1, b = $2, c = $3", [][]byte{[]byte("a\r\nb"), nil, {}})
	if err != nil {
		t.Fatalf("encodeRequest: %v", err)
	}
	want := "SET BLOCK 0 0 IN t a = $1, b = $2, c = $3\r\n$4\r\na\r\nb\r\n$-1\r\n$0\r\n\r\n"
	if !bytes.Equal(wire, []byte(want)) {
		t.Fatalf("got %q, want %q", wire, want)
	}
	for _, statement := range []string{"PING\r\n", "PING\nPING", "a\rb"} {
		if _, err := encodeRequest("PING", statement, nil); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%q: got %v, want ErrProtocol", statement, err)
		}
	}
}

func TestEveryServerCodeDecodes(t *testing.T) {
	for code, class := range map[string]RetryClass{
		CodeProtocol: RetryFatal, CodeBadRequest: RetryFatal, CodeAuthRequired: RetryFatal, CodeAuthFailed: RetryFatal,
		CodePermissionDenied: RetryFatal, CodeSyntax: RetryFatal, CodeInvalidArgument: RetryFatal, CodeOutOfRange: RetryFatal,
		CodeNoTable: RetryFatal, CodeTableExists: RetryFatal, CodeUnknownCommand: RetryFatal, CodeCheckFailed: RetryFatal,
		CodeMigrationMismatch: RetryFatal, CodeSlotBusy: RetryFatal, CodeSlotLost: RetryFatal, CodeResyncRequired: RetryFatal,
		CodeCancelled: RetryFatal, CodeTimeout: RetryFatal, CodeKilled: RetryFatal, CodeInternal: RetryFatal,
		CodeVersionMismatch: RetryReread, CodeConditionFailed: RetryReread, CodeSchemaMismatch: RetryReread,
		CodeConflict: RetryRerun,
		CodeBusy:     RetryBackoff, CodeDiskFull: RetryBackoff, CodeRateLimited: RetryBackoff,
		CodeOutcomeUnknown: RetryUnknownOutcome,
	} {
		t.Run(code, func(t *testing.T) {
			err := replyError(PhaseResponse, "SHOW TABLES", Reply{Kind: ReplyError, Code: code, Message: "reason=why current=3 detail"})
			var typed *Error
			if !errors.As(err, &typed) || typed.ServerCode != code || typed.RetryClass != class || typed.Metadata.Reason != "why" {
				t.Fatalf("%v, %+v", err, typed)
			}
			if !IsCode(err, code) || IsCode(err, "OTHER") || !errors.Is(err, ErrServer) {
				t.Fatal("code predicates", err)
			}
			if wantAuth := code == CodeAuthRequired || code == CodeAuthFailed; errors.Is(err, ErrAuth) != wantAuth {
				t.Fatal("ErrAuth", code)
			}
		})
	}
	if IsCode(nil, CodeBusy) || IsCode(errors.New(CodeBusy), CodeBusy) {
		t.Fatal("IsCode matched a non-server error")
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
		options areaReplyOptions
		cap     uint64
	}{
		{"*1\r\n*3\r\n:0\r\n:0\r\n$33554432\r\n", areaReplyOptions{knownShape: true}, 80},
		{"*123", areaReplyOptions{knownShape: true}, 4},
		{"*3\r\n", areaReplyOptions{knownShape: true}, 100},
		{"%3\r\n+chunks\r\n*3\r\n", areaReplyOptions{knownShape: true, page: true}, 100},
		{"*2\r\n:1\r\n%3\r\n+chunks\r\n*3\r\n", areaReplyOptions{knownShape: true, page: true, withSchema: true}, 100},
		{"%4\r\n+extra\r\n*10000000\r\n", areaReplyOptions{knownShape: true, page: true}, 64 << 20},
	} {
		t.Run(test.wire, func(t *testing.T) {
			input := &areaHeaderOnly{text: test.wire}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := readReplyLimited(bufio.NewReader(input), &areaReplyLimits{maxBytes: test.cap, maxChunks: 2, areaReplyOptions: test.options})
			runtime.ReadMemStats(&after)
			if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "negotiated") || input.bodyRead || after.TotalAlloc-before.TotalAlloc > 4*1024*1024 {
				t.Fatalf("budget did not refuse before allocation/body: %v body_read=%v allocated=%d", err, input.bodyRead, after.TotalAlloc-before.TotalAlloc)
			}
		})
	}
}

func TestAreaReadBudgetPreservesPipelineFraming(t *testing.T) {
	page := testfixture.RespMap("chunks", testfixture.RespArray(), "more", testfixture.RespBool(false), "after", testfixture.RespNull)
	for _, test := range []struct {
		wire    string
		options areaReplyOptions
	}{
		{page, areaReplyOptions{knownShape: true, page: true}},
		{testfixture.RespArray(testfixture.RespInt(1), page), areaReplyOptions{knownShape: true, page: true, withSchema: true}},
		{testfixture.RespArray(), areaReplyOptions{knownShape: true}},
	} {
		limits := &areaReplyLimits{maxBytes: uint64(len(test.wire)), maxChunks: 2, areaReplyOptions: test.options}
		reader := bufio.NewReader(strings.NewReader(">1\r\n+future\r\n" + test.wire + "+PONG\r\n"))
		if pushReply, err := readReplyLimited(reader, limits); err != nil || pushReply.Kind != ReplyPush {
			t.Fatal(pushReply, err)
		}
		if _, err := readReplyLimited(reader, limits); err != nil {
			t.Fatal("exact-fitting area", err)
		}
		if pong, err := readReply(reader); err != nil || pong.Kind != ReplySimple || pong.Text != "PONG" {
			t.Fatal("pipeline tail lost", pong, err)
		}
		limits.maxBytes--
		if _, err := readReplyLimited(bufio.NewReader(strings.NewReader(test.wire)), limits); !errors.Is(err, ErrProtocol) {
			t.Fatal("short budget accepted", err)
		}
	}
	reader := bufio.NewReader(strings.NewReader("-ERR OUT_OF_RANGE detail\r\n+PONG\r\n"))
	if reply, err := readReplyLimited(reader, &areaReplyLimits{maxBytes: 1, maxChunks: 1}); err != nil || reply.Kind != ReplyError {
		t.Fatal(reply, err)
	}
	if pong, err := readReply(reader); err != nil || pong.Text != "PONG" {
		t.Fatal(pong, err)
	}
}

// stalledServer answers HELLO and PING, then stops reading a connection at
// any other statement, like a peer that no longer drains its socket. A large
// request to it blocks in the client's write once the socket buffers fill.
type stalledServer struct {
	listener net.Listener
	// stalled is closed once the first other statement arrived, so the
	// client is inside its write.
	stalled chan struct{}
	once    sync.Once

	mu       sync.Mutex
	conns    []net.Conn
	accepted int
}

func newStalledServer(t *testing.T) *stalledServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := &stalledServer{listener: listener, stalled: make(chan struct{})}
	go server.acceptLoop()
	t.Cleanup(func() {
		_ = listener.Close()
		server.mu.Lock()
		defer server.mu.Unlock()
		for _, conn := range server.conns {
			_ = conn.Close()
		}
	})
	return server
}

func (s *stalledServer) acceptLoop() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.accepted++
		s.conns = append(s.conns, conn)
		s.mu.Unlock()
		go s.serve(conn)
	}
}

func (s *stalledServer) serve(conn net.Conn) {
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		switch verbOf(strings.TrimRight(line, "\r\n")) {
		case "HELLO":
			writeRaw(conn, helloReply)
		case "PING":
			writeSimple(conn, "PONG")
		default:
			s.once.Do(func() { close(s.stalled) })
			return // The connection stays open and is never read again.
		}
	}
}

func (s *stalledServer) acceptedConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accepted
}

func (s *stalledServer) client(t *testing.T, configure func(*Options)) *Client {
	t.Helper()
	opts := Options{URI: "chunk://" + s.listener.Addr().String() + "/", ConnectTimeout: 2 * time.Second}
	configure(&opts)
	client, err := Connect(t.Context(), opts)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// stalledWritePayload is far larger than the socket buffers on both ends.
const stalledWritePayload = 64 << 20

func sendStalledChunk(ctx context.Context, client *Client) <-chan error {
	result := make(chan error, 1)
	go func() {
		_, err := client.Do(ctx, "SET CHUNK 0 0 IN world $1", make([]byte, stalledWritePayload))
		result <- err
	}()
	return result
}

// awaitResult fails the test when a call is still blocked long after its
// deadline or cancellation.
func awaitResult(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the call is still blocked in its write")
		return nil
	}
}

func TestClientCommandTimeoutInterruptsBlockedWrite(t *testing.T) {
	server := newStalledServer(t)
	client := server.client(t, func(o *Options) { o.CommandTimeout = 100 * time.Millisecond })

	err := awaitResult(t, sendStalledChunk(t.Context(), client))
	if !errors.Is(err, ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want a command timeout", err)
	}
	if !strings.Contains(err.Error(), "command timeout") {
		t.Fatalf("got %v, want the command timeout named", err)
	}

	// The request was cut off mid-frame, so the connection is dropped and
	// the next call dials a fresh one.
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after the interrupted write: %v", err)
	}
	if got := server.acceptedConns(); got != 2 {
		t.Fatalf("got %d connections, want 2", got)
	}
}

func TestClientCancellationInterruptsBlockedWrite(t *testing.T) {
	server := newStalledServer(t)
	client := server.client(t, func(o *Options) { o.CommandTimeout = -1 })

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := sendStalledChunk(ctx, client)
	<-server.stalled
	cancel()

	err := awaitResult(t, result)
	if !errors.Is(err, ErrTimeout) || !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want it to wrap context.Canceled", err)
	}
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after the interrupted write: %v", err)
	}
	if got := server.acceptedConns(); got != 2 {
		t.Fatalf("got %d connections, want 2", got)
	}
}

func TestClientCallWaitingBehindBlockedWriteHonorsItsContext(t *testing.T) {
	server := newStalledServer(t)
	client := server.client(t, func(o *Options) {
		o.CommandTimeout = -1
		o.PipelineDepth = 2
	})

	// The first request has no deadline and stays blocked in its write.
	blocked := sendStalledChunk(t.Context(), client)
	<-server.stalled

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	waiting := make(chan error, 1)
	go func() { waiting <- client.Ping(ctx) }()
	err := awaitResult(t, waiting)
	if !errors.Is(err, ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want the waiting call's own deadline", err)
	}

	// Close ends the blocked write.
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := awaitResult(t, blocked); err == nil {
		t.Fatal("the blocked request succeeded after Close")
	}
}

// lateCancelConn ends a context right after a write went through, before the
// client's write call returns, and remembers the last write deadline set.
type lateCancelConn struct {
	net.Conn

	mu            sync.Mutex
	cancel        context.CancelFunc
	writeDeadline time.Time
}

func (c *lateCancelConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.mu.Lock()
	cancel := c.cancel
	c.cancel = nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return n, err
}

func (c *lateCancelConn) SetWriteDeadline(at time.Time) error {
	c.mu.Lock()
	c.writeDeadline = at
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(at)
}

func (c *lateCancelConn) lastWriteDeadline() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writeDeadline
}

func TestClientClearsAWriteDeadlineSetAfterTheWrite(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, func(o *Options) { o.CommandTimeout = -1 })
	netConn, err := net.Dial("tcp", server.addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	hooked := &lateCancelConn{Conn: netConn, cancel: cancel}
	established := &conn{client: client, netConn: hooked, reader: bufio.NewReader(hooked),
		writer: bufio.NewWriter(hooked), writeTurn: make(chan struct{}, 1)}
	defer func() { _ = established.shutdown(ErrClosed) }()

	// The context ends once the request is written, so its end expires the
	// write deadline too late to interrupt anything. When the reply then wins
	// over the cancellation, the connection stays in use, so the deadline
	// must be cleared before the call returns.
	_, _ = client.execOn(ctx, established, "PING", "PING", nil)
	if at := hooked.lastWriteDeadline(); !at.IsZero() {
		t.Fatalf("the connection keeps the write deadline %v", at)
	}
}

func TestClientRequestWithEndedContextOnAnIdleConnection(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, func(o *Options) { o.CommandTimeout = -1 })
	ended, cancel := context.WithCancel(t.Context())
	cancel()

	// A request whose context already ended takes a free write turn, so it
	// fails only as an interrupted request, which drops the connection;
	// transactions rely on it for ROLLBACK. Its reply may still win, which
	// leaves the connection in step. Waiting for the turn and the ended
	// context would race, so the check repeats.
	const requests = 16
	for range requests {
		established, err := client.connection(t.Context())
		if err != nil {
			t.Fatalf("connection: %v", err)
		}
		_, err = client.execOn(ended, established, "PING", "PING", nil)
		if err == nil {
			continue
		}
		if !errors.Is(err, ErrTimeout) || !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want it to wrap context.Canceled", err)
		}
		if established.terminalError() == nil {
			t.Fatal("the connection was kept after a request with an ended context failed")
		}
	}
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

type gatedSocketClose struct {
	net.Conn
	entered chan struct{}
	release chan struct{}
}

func (c *gatedSocketClose) Close() error {
	err := c.Conn.Close()
	close(c.entered)
	<-c.release
	return err
}

func TestTerminalRefusalSurvivesBlockedFrameWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	socket, peer := net.Pipe()
	defer socket.Close()
	defer peer.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = peer.SetDeadline(deadline)
	}

	blocked := &gatedSocketClose{Conn: socket, entered: make(chan struct{}), release: make(chan struct{})}
	defer close(blocked.release)
	client, err := NewClient(Options{CommandTimeout: -1})
	if err != nil {
		t.Fatal(err)
	}
	schema, err := parseSchema(readOne(t, describeReply("world", 1,
		[]string{testfixture.FakeColumn(1, "data", "text(32768)", false, false, testfixture.RespNull)})))
	if err != nil {
		t.Fatal(err)
	}
	client.schemas["world"] = schema
	cn := &conn{client: client, netConn: blocked, reader: bufio.NewReader(blocked),
		writer: bufio.NewWriter(blocked), writeTurn: make(chan struct{}, 1), readerStarted: true}
	client.active = cn
	go cn.readLoop()

	refused := make(chan error, 1)
	go func() {
		_, err := client.SetBlock(ctx, "world", 0, 0, Record{"data": strings.Repeat("x", 32768)})
		refused <- err
	}()
	reader := bufio.NewReader(peer)
	if line, err := reader.ReadString('\n'); err != nil || line != "SET BLOCK 0 0 IN world data = $1\r\n" {
		t.Fatalf("request line: %q, %v", line, err)
	}
	if header, err := reader.ReadString('\n'); err != nil || header != "$32768\r\n" {
		t.Fatalf("parameter header: %q, %v", header, err)
	}

	// The body remains blocked while the peer refuses the frame. Hold
	// Close after it interrupts Write so the caller must use a committed reply.
	if _, err := peer.Write([]byte("-ERR PROTOCOL reason=parameter_frame_limit frame too large\r\n")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocked.entered:
	case <-ctx.Done():
		t.Fatal("socket was not closed", ctx.Err())
	}
	select {
	case err := <-refused:
		if !IsCode(err, CodeProtocol) || client.cachedSchema("world") != nil {
			t.Fatalf("write lost the refusal or kept the stale schema: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("writer did not receive the committed refusal", ctx.Err())
	}
}

type triggeredDeadline struct {
	context.Context
	expired <-chan struct{}
}

func (d triggeredDeadline) Done() <-chan struct{} { return d.expired }

func (d triggeredDeadline) Err() error {
	select {
	case <-d.expired:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

type deadlineOnWriteReturn struct {
	net.Conn
	expired <-chan struct{}
}

func (c *deadlineOnWriteReturn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if err == nil && strings.HasPrefix(string(p), "SET BLOCK") {
		<-c.expired
		return n, context.DeadlineExceeded
	}
	return n, err
}

func TestQueuedDeadlineRespectsCommittedRetirement(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	socket, peer := net.Pipe()
	defer socket.Close()
	defer peer.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = peer.SetDeadline(deadline)
	}

	expired := make(chan struct{})
	expire := sync.OnceFunc(func() { close(expired) })
	defer expire()
	wire := &deadlineOnWriteReturn{Conn: socket, expired: expired}
	client := &Client{}
	cn := &conn{client: client, netConn: wire, reader: bufio.NewReader(wire),
		writer: bufio.NewWriter(wire), writeTurn: make(chan struct{}, 1), readerStarted: true, info: &ServerInfo{ConnectionID: 1}}
	client.active = cn
	// Use the existing teardown signal to observe retirement while
	// detachment is blocked. The self-KILL map follows the reply queue.
	retired := make(chan struct{})
	cn.watch = &watchSubscription{Watch: &Watch{}, done: retired}
	go cn.readLoop()
	first := make(chan result, 1)
	go func() {
		reply, err := cn.roundTrip(callDeadline{parent: ctx, ctx: ctx, command: "KILL"}, []byte("kill connection 01 ;\r\n"))
		first <- result{reply: reply, err: err}
	}()
	reader := bufio.NewReader(peer)
	if line, err := reader.ReadString('\n'); err != nil || line != "kill connection 01 ;\r\n" {
		t.Fatalf("head request: %q, %v", line, err)
	}
	deadline := triggeredDeadline{Context: ctx, expired: expired}
	follower := make(chan error, 1)
	go func() {
		_, err := cn.roundTrip(callDeadline{parent: deadline, ctx: deadline, command: "SET BLOCK"},
			[]byte("SET BLOCK 0 0 IN world id = 1\r\n"))
		follower <- err
	}()
	if line, err := reader.ReadString('\n'); err != nil || line != "SET BLOCK 0 0 IN world id = 1\r\n" {
		t.Fatalf("queued request: %q, %v", line, err)
	}

	func() {
		client.mu.Lock()
		defer client.mu.Unlock()
		if _, err := peer.Write([]byte(testfixture.RespMap("killed", testfixture.RespBool(true)))); err != nil {
			t.Fatal(err)
		}
		select {
		case <-retired:
		case <-ctx.Done():
			t.Fatal("connection was not retired", ctx.Err())
		}
		expire()
		select {
		case err := <-follower:
			var typed *Error
			if !errors.Is(err, errNotExecuted) || !errors.As(err, &typed) || typed.RetryClass != "" {
				t.Fatalf("queued request lost its committed outcome: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("queued result depended on socket detachment", ctx.Err())
		}
	}()
	select {
	case got := <-first:
		killed, _ := got.reply.Lookup("killed")
		if got.err != nil || killed.Kind != ReplyBoolean || !killed.Bool {
			t.Fatalf("self-KILL reply: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestHelloRetainsRefusalBeforePeerReadsRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	socket, peer := net.Pipe()
	defer socket.Close()
	defer peer.Close()

	client, err := NewClient(Options{})
	if err != nil {
		t.Fatal(err)
	}
	cn := &conn{client: client, netConn: socket, reader: bufio.NewReader(socket),
		writer: bufio.NewWriter(socket), writeTurn: make(chan struct{}, 1)}
	written := make(chan error, 1)
	go func() {
		// There is no reader on the peer; HELLO cannot be written.
		_, err := peer.Write([]byte("-ERR BUSY reason=handshake_limit handshake slots exhausted\r\n"))
		written <- err
	}()
	err = client.helloOn(ctx, cn)
	var serverErr *Error
	if !errors.As(err, &serverErr) || !IsCode(err, CodeBusy) || serverErr.Metadata.Reason != "handshake_limit" ||
		serverErr.RetryClass != RetryBackoff {
		t.Fatalf("early HELLO refusal: %+v", err)
	}
	if err := <-written; err != nil {
		t.Fatal(err)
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
		_, err := readReply(bufio.NewReader(strings.NewReader("(" + text + "\r\n")))
		if !errors.Is(err, ErrProtocol) {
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
		if got := wire.ParameterOccurrences(statement); got != want {
			t.Fatal(statement, got, want)
		}
		frames := make([][]byte, want)
		if _, err := encodeRequest("BAD", statement, frames); err != nil {
			t.Fatal(statement, err)
		}
		if _, err := encodeRequest("BAD", statement, append(frames, []byte("extra"))); !errors.Is(err, ErrProtocol) {
			t.Fatal(statement, err)
		}
	}
	wire, err := encodeRequest("BAD", "bad $2 $1", [][]byte{[]byte("one"), []byte("two")})
	if err != nil || string(wire) != "bad $2 $1\r\n$3\r\none\r\n$3\r\ntwo\r\n" {
		t.Fatal(string(wire), err)
	}
}

func TestFoundationErrorKeysAndClasses(t *testing.T) {
	r := readOne(t, "-ERR VERSION_MISMATCH current=18446744073709551615 extra=a%20b%3Dc percent=%Q0 reread first\r\n")
	e := replyError(PhaseResponse, "SET BLOCK", r)
	var base *Error
	var mismatch *VersionMismatchError
	if !errors.As(e, &base) || !errors.As(e, &mismatch) || mismatch.Current != math.MaxUint64 || base.RetryClass != RetryReread || base.ServerKeys["extra"] != "a b=c" || base.ServerKeys["percent"] != "%Q0" || base.ServerMessage != "reread first" {
		t.Fatal(e, base)
	}
	for code, want := range map[string]RetryClass{CodeConditionFailed: RetryReread, CodeSchemaMismatch: RetryReread, CodeConflict: RetryRerun, CodeBusy: RetryBackoff, CodeDiskFull: RetryBackoff, CodeRateLimited: RetryBackoff, CodeOutcomeUnknown: RetryUnknownOutcome, CodeMigrationMismatch: RetryFatal, CodeSlotBusy: RetryFatal, CodeCancelled: RetryFatal, CodeTimeout: RetryFatal, CodeKilled: RetryFatal, "FUTURE_CODE": RetryFatal} {
		base := serverError(PhaseResponse, "DO", code, "CONFLICT backoff unknown_outcome")
		if base.RetryClass != want {
			t.Fatal(code, base.RetryClass, want)
		}
	}
	r = readOne(t, "-ERR FUTURE_CODE revision=18446744073709551616 connection_id=18446744073709551615 reason=future hello\r\n")
	e = replyError(PhaseResponse, "DO", r)
	if !errors.As(e, &base) || base.Metadata.Revision != nil || base.Metadata.ConnectionID == nil || *base.Metadata.ConnectionID != math.MaxUint64 || base.RetryClass != RetryFatal {
		t.Fatal(e, base)
	}
}

func TestClosingReasonsPreserveUnderlyingDiagnosis(t *testing.T) {
	for _, tc := range []struct {
		command, frame, reason, loginReason, slotReason string
	}{
		{"AUTH", "-ERR AUTH_FAILED reason=auth_failure_limit login_reason=channel_binding future_key=extra%20detail changed wording\r\n",
			"auth_failure_limit", "channel_binding", ""},
		{"WATCH", "-ERR SLOT_LOST reason=slot_watch_failed slot_reason=schema_filter future_key=extra%20detail changed wording\r\n",
			"slot_watch_failed", "", "schema_filter"},
	} {
		r := readOne(t, tc.frame)
		if !terminalReply(tc.command, r) {
			t.Fatal(tc.frame)
		}
		err := replyError(PhaseResponse, tc.command, r)
		var typed *Error
		if !errors.As(err, &typed) || typed.Metadata.Reason != tc.reason || typed.Metadata.LoginReason != tc.loginReason ||
			typed.Metadata.SlotReason != tc.slotReason || typed.ServerKeys["future_key"] != "extra detail" {
			t.Fatal(err, typed)
		}
	}

	// Leading diagnostic words do not stand in for structured reasons.
	r := readOne(t, "-ERR CONFLICT table_changed diagnostic only\r\n")
	var conflict *ConflictError
	if err := replyError(PhaseResponse, "COMMIT", r); !errors.As(err, &conflict) || conflict.Reason != "" {
		t.Fatal(err, conflict)
	}
}

func bulkReply(s string) Reply { return Reply{Kind: ReplyBulk, Bulk: []byte(s)} }

func intReply(n int64) Reply {
	if n < 0 {
		return Reply{Kind: ReplyInteger, negative: true, magnitude: uint64(-n)}
	}
	return Reply{Kind: ReplyInteger, magnitude: uint64(n)}
}

func mapReply(pairs ...any) Reply {
	r := Reply{Kind: ReplyMap}
	for i := 0; i < len(pairs); i += 2 {
		r.Map = append(r.Map, MapEntry{Key: bulkReply(pairs[i].(string)), Value: pairs[i+1].(Reply)})
	}
	return r
}

func TestIntegrationFoundationFramingPipeline(t *testing.T) {
	server := integration.StartServer(t, ".", integration.ServerConfig{AuthNone: true})
	socket, err := net.DialTimeout("tcp", net.JoinHostPort(server.Host, strconv.Itoa(server.Port)), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	if err := socket.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(socket)
	writeRaw(socket, "HELLO 3\r\n")
	hello, err := readReply(reader)
	if err != nil {
		t.Fatal(err)
	}
	info, err := parseServerInfo(hello)
	if err != nil || !info.Supports("protocol_foundation") {
		t.Fatal(info, err)
	}
	writeRaw(socket, "PING\r\nbad $1 $1\r\n$3\r\none\r\n$3\r\ntwo\r\nPING\r\n")
	for i := range 3 {
		r, err := readReply(reader)
		if err != nil {
			t.Fatalf("ordered reply %d: %v", i, err)
		}
		if i == 1 {
			if r.Kind != ReplyError || r.Code != CodeUnknownCommand || r.Keys["reason"] != "unknown_command" {
				t.Fatal(r)
			}
			var typed *Error
			if !errors.As(replyError(PhaseResponse, "BAD", r), &typed) || typed.RetryClass != RetryFatal {
				t.Fatal(r)
			}
		} else if r.Kind != ReplySimple || r.Text != "PONG" {
			t.Fatal(i, r)
		}
	}
}
