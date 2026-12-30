package chunkdb

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

func connectIntegration(t *testing.T, server *integration.Server, configure func(*Options)) *Client {
	t.Helper()

	opts := Options{URI: server.URI, ConnectTimeout: 5 * time.Second, CommandTimeout: 5 * time.Second}
	if configure != nil {
		configure(&opts)
	}

	client, err := Connect(t.Context(), opts)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func newTestClient(t *testing.T, server *fakeserver.Server, configure func(*Options)) *Client {
	t.Helper()

	opts := Options{
		URI:            server.URI(""),
		ConnectTimeout: 2 * time.Second,
		CommandTimeout: 2 * time.Second,
	}
	if configure != nil {
		configure(&opts)
	}

	client, err := Connect(t.Context(), opts)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

type pendingCloseConn struct {
	net.Conn
	entered chan struct{}
	release chan struct{}
}

func (c *pendingCloseConn) Close() error {
	close(c.entered)
	<-c.release
	return c.Conn.Close()
}

func TestClientReconnectsWhileSocketCloseIsPending(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	client := newTestClient(t, server, nil)
	active := client.active
	blocked := &pendingCloseConn{Conn: active.netConn, entered: make(chan struct{}), release: make(chan struct{})}
	active.netConn = blocked
	finished := make(chan struct{})
	go func() {
		_ = active.shutdown(connectionErrorf("", nil, "server closed the connection"))
		close(finished)
	}()
	<-blocked.entered
	defer func() { close(blocked.release); <-finished }()
	// Teardown has retired the connection while Close waits. The next request
	// must dial without writing into that socket.
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping during teardown: %v", err)
	}
	if got := server.AcceptedConns(); got != 2 {
		t.Fatalf("got %d connections, want 2", got)
	}
}

// A request that took the connection before its end finds it ended at the write.
func TestSingleConnectionEndsBeforeTheWrite(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	client := newTestClient(t, server, func(o *Options) { o.SingleConnection = true })
	cn, err := client.connection(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_ = cn.shutdown(timeoutErrorf("DROP USER", context.DeadlineExceeded, "too late"))
	_, err = client.execOn(t.Context(), cn, "PING", "PING", nil)
	var typed *Error
	if !errors.Is(err, ErrNotSent) || errors.Is(err, ErrTimeout) || !errors.As(err, &typed) || typed.Command != "PING" || typed.RetryClass != "" {
		t.Fatal(err)
	}
	if sent := server.Commands(); len(sent) != 1 {
		t.Fatal(sent)
	}
}

func TestResolveTimeout(t *testing.T) {
	if got := resolveTimeout(0); got != DefaultTimeout {
		t.Fatalf("got %v, want %v", got, DefaultTimeout)
	}
	if got := resolveTimeout(-1); got != 0 {
		t.Fatalf("got %v, want a disabled deadline", got)
	}
	if got := resolveTimeout(time.Second); got != time.Second {
		t.Fatalf("got %v, want 1s", got)
	}
}

func TestClientRequestsBehindAClosingReplyWereNotExecuted(t *testing.T) {
	for _, reply := range []string{
		"ERR AUTH_REQUIRED reason=user_dropped the user was dropped",
		"ERR BUSY reason=input_budget input byte budget is full",
		"ERR BUSY reason=request_line_budget incoming requests exceeded the budget",
		"ERR CANCELLED applied=false reason=connection_killed diagnostic",
		"ERR INVALID_ARGUMENT reason=statement_parameter_limit diagnostic",
		"ERR PROTOCOL reason=parameter_frame_limit diagnostic",
		"ERR PROTOCOL reason=protocol incomplete parameter frame",
	} {
		t.Run(reply, func(t *testing.T) {
			var mu sync.Mutex
			var pending net.Conn
			received := make(chan struct{})
			server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, statement string) {
				switch routing.Command(statement) {
				case "HELLO":
					fakeserver.WriteRaw(conn, testfixture.FoundationHelloReply())
				case "SET BLOCK":
					// The reply waits until the PING behind it arrived.
					mu.Lock()
					pending = conn
					mu.Unlock()
					close(received)
				case "PING":
					mu.Lock()
					if pending == conn {
						fakeserver.WriteServerError(conn, reply)
						_ = conn.Close()
						pending = nil
						mu.Unlock()
						return
					}
					mu.Unlock()
					fakeserver.WriteSimple(conn, "PONG")
				}
			})
			client := newTestClient(t, server, func(o *Options) { o.PipelineDepth = 2 })
			set := make(chan error, 1)
			go func() {
				_, err := client.Do(t.Context(), "SET BLOCK 0 0 IN world id = 1")
				set <- err
			}()
			<-received
			err := client.Ping(t.Context())
			var typed *Error
			if !errors.As(err, &typed) || !errors.Is(err, ErrConnection) || !errors.Is(err, errNotExecuted) || typed.RetryClass != "" ||
				!strings.Contains(err.Error(), "this request was not executed") {
				t.Fatalf("PING behind the closing reply: %v", err)
			}
			if err := <-set; !errors.Is(err, ErrServer) {
				t.Fatalf("SET BLOCK: %v", err)
			}
			// The next call uses a new connection.
			if err := client.Ping(t.Context()); err != nil {
				t.Fatalf("Ping: %v", err)
			}
			if got := server.AcceptedConns(); got != 2 {
				t.Fatalf("got %d connections, want 2", got)
			}
		})
	}
}

func TestReadLoopRetiresConnectionBeforeReplyIsConsumed(t *testing.T) {
	for _, tc := range []struct{ command, wire string }{
		{"SET BLOCK", "-ERR CANCELLED applied=false reason=connection_killed diagnostic\r\n"},
		{"SET CHUNK", "-ERR INVALID_ARGUMENT reason=statement_parameter_limit diagnostic changed\r\n"},
		{"AUTH", "-ERR AUTH_FAILED reason=auth_failure_limit login_reason=channel_binding diagnostic changed\r\n"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			socket, peer := net.Pipe()
			defer socket.Close()
			head := &pending{command: tc.command, ch: make(chan result, 1)}
			follower := &pending{command: "SET BLOCK", ch: make(chan result, 1)}
			c := &Client{}
			cn := &conn{client: c, netConn: socket, reader: bufio.NewReader(socket), queue: []*pending{head, follower}}
			c.active = cn
			written := make(chan error, 1)
			go func() {
				defer peer.Close()
				_, err := peer.Write([]byte(tc.wire))
				written <- err
			}()
			cn.readLoop()
			if err := <-written; err != nil {
				t.Fatal(err)
			}
			// No caller consumed the head reply while the reader retired the connection.
			if got := <-head.ch; got.err != nil || !terminalReply(tc.command, got.reply) {
				t.Fatalf("head reply: %+v", got)
			}
			if got := <-follower.ch; !errors.Is(got.err, errNotExecuted) || c.active != nil {
				t.Fatalf("follower = %v, active connection = %p", got.err, c.active)
			}
		})
	}
}

func TestClosingProtocolRefusalInvalidatesTheSchema(t *testing.T) {
	for _, tc := range []struct {
		command string
		write   func(*Client, context.Context, string) (uint64, error)
	}{
		{"SET BLOCK", func(c *Client, ctx context.Context, value string) (uint64, error) {
			return c.SetBlock(ctx, "world", 0, 0, Record{"n": value})
		}},
		{"SET CHUNK", func(c *Client, ctx context.Context, value string) (uint64, error) {
			return c.SetChunkMetadata(ctx, "world", 0, 0, Record{"n": value})
		}},
	} {
		t.Run(tc.command, func(t *testing.T) {
			server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, statement string) {
				switch routing.Command(statement) {
				case "DESCRIBE":
					width, version := "text(16)", int64(1)
					if s.AcceptedConns() == 2 {
						width, version = "text(1)", 2
					}
					columns := []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespNull)}
					column := testfixture.FakeColumn(2, "n", width, false, false, testfixture.RespNull)
					if tc.command == "SET BLOCK" {
						columns = append(columns, column)
					}
					desc := fakeserver.DescribeReply("world", version, columns)
					if tc.command == "SET CHUNK" {
						desc = strings.Replace(desc, "%6\r\n", "%7\r\n", 1) + testfixture.RespBulk("chunk_columns") + testfixture.RespArray(column)
					}
					fakeserver.WriteRaw(conn, desc)
				case tc.command:
					if string(s.ParamsOf(conn)[0]) == "too long" {
						// The older server repeats the code as its reason.
						if tc.command == "SET CHUNK" {
							fakeserver.WriteServerError(conn, "ERR PROTOCOL reason=protocol frame overflow")
						} else {
							fakeserver.WriteServerError(conn, "ERR PROTOCOL reason=parameter_frame_limit frame overflow")
						}
						_ = conn.Close()
						return
					}
					fakeserver.WriteRaw(conn, testfixture.RespInt(7))
				}
			}))
			c := newTestClient(t, server, nil)
			if _, err := tc.write(c, t.Context(), "too long"); !IsCode(err, CodeProtocol) {
				t.Fatalf("first write: %v", err)
			}
			if got := server.Commands(); len(got) != 3 || c.cachedSchema("world") != nil {
				t.Fatalf("refused write retried or retained the schema: %v", got)
			}
			if version, err := tc.write(c, t.Context(), "x"); err != nil || version != 7 {
				t.Fatalf("write with a fresh schema: %d, %v", version, err)
			}
			if got := server.Commands(); len(got) != 6 || got[4] != "DESCRIBE world" || server.AcceptedConns() != 2 {
				t.Fatalf("next write did not reconnect and describe: %v", got)
			}
		})
	}
}

func TestConnectionControlReplyValidation(t *testing.T) {
	valid := testfixture.ConnectionRow(testfixture.RespInt(1))
	for _, wire := range []string{testfixture.RespMap(), testfixture.RespArray(testfixture.RespNull), testfixture.RespArray(testfixture.ConnectionRow(testfixture.RespInt(0))), testfixture.RespArray(testfixture.ConnectionRow("(18446744073709551616\r\n")), testfixture.RespArray(valid, valid), testfixture.RespArray(testfixture.RespMap("id", testfixture.RespInt(1), "user", testfixture.RespNull, "peer", testfixture.RespBulk("peer"), "state", testfixture.RespInt(1), "statement", testfixture.RespNull))} {
		reply := fakeserver.ReadOne(t, wire)
		if _, err := parseConnections(reply); !errors.Is(err, ErrProtocol) {
			t.Fatal(wire, err)
		}
	}
	for _, field := range []string{"cancelled", "killed"} {
		server := fakeserver.New(t, fakeserver.RespondWith(testfixture.RespMap(field, testfixture.RespInt(1))))
		c := newTestClient(t, server, nil)
		var err error
		if field == "cancelled" {
			_, err = c.Cancel(t.Context(), 1)
		} else {
			_, err = c.KillConnection(t.Context(), 1)
		}
		if !errors.Is(err, ErrProtocol) {
			t.Fatal(field, err)
		}
	}
}

func TestStatementTimeoutBounds(t *testing.T) {
	for _, value := range []any{uint64(0), uint64(86400000)} {
		server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, statement string) {
			expected := "HELLO 3 WITH statement_timeout_ms = 0"
			if value == uint64(86400000) {
				expected = "HELLO 3 WITH statement_timeout_ms = 86400000"
			}
			if statement != expected {
				t.Errorf("%s", statement)
			}
			fakeserver.WriteRaw(conn, fakeserver.HelloReply)
		})
		c := newTestClient(t, server, func(o *Options) { o.SessionOptions = map[string]any{"statement_timeout_ms": value} })
		_ = c.Close()
	}
	for _, value := range []any{uint64(86400001), uint64(math.MaxUint64), -1, 1.5, "0", nil} {
		if _, err := NewClient(Options{SessionOptions: map[string]any{"statement_timeout_ms": value}}); !errors.Is(err, ErrProtocol) {
			t.Fatal(value, err)
		}
	}
	for _, value := range []string{testfixture.RespInt(86400001), testfixture.RespBulk("0"), testfixture.RespBool(false)} {
		reply := fakeserver.ReadOne(t, testfixture.RespMap("options", testfixture.RespMap("statement_timeout_ms", value)))
		if err := parseHelloExtensions(reply, &ServerInfo{}); !errors.Is(err, ErrProtocol) {
			t.Fatal(value, err)
		}
	}
}

func TestConnectionProgressForRestoreAndBackupStream(t *testing.T) {
	for _, statement := range []string{"RESTORE TABLE", "BACKUP STREAM"} {
		t.Run(statement, func(t *testing.T) {
			progress := testfixture.RespMap("files_done", testfixture.RespInt(1), "files_total", testfixture.RespInt(2), "bytes_done", testfixture.RespInt(3), "bytes_total", testfixture.RespInt(4))
			frame := testfixture.RespMap("id", testfixture.RespInt(1), "user", testfixture.RespNull, "peer", testfixture.RespBulk("127.0.0.1:42"),
				"state", testfixture.RespBulk("writing"), "statement", testfixture.RespBulk(statement), "progress", progress)
			rows, err := parseConnections(fakeserver.ReadOne(t, testfixture.RespArray(frame, testfixture.ConnectionRow(testfixture.RespInt(2)))))
			if err != nil || len(rows) != 2 || rows[0].Statement == nil || *rows[0].Statement != statement ||
				rows[0].Progress == nil || *rows[0].Progress != (RestoreProgress{FilesDone: 1, FilesTotal: 2, BytesDone: 3, BytesTotal: 4}) ||
				rows[1].Progress != nil {
				t.Fatalf("SHOW CONNECTIONS: %+v, %v", rows, err)
			}
		})
	}
}

func TestConnectionGuidancePreservesCauses(t *testing.T) {
	c, err := NewClient(Options{ConnectTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	cause := &net.OpError{Op: "dial", Net: "tcp", Err: fmt.Errorf("connect: %w", syscall.ECONNREFUSED)}
	refused := c.wrapDialError(t.Context(), t.Context(), "localhost:4242", cause)
	var network *net.OpError
	if !errors.Is(refused, ErrConnection) || !errors.Is(refused, syscall.ECONNREFUSED) || !errors.As(refused, &network) || network != cause || !strings.Contains(refused.Message, "start the server") || !strings.Contains(refused.Message, "localhost:4242") {
		t.Fatal(refused)
	}
	deadline, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	timedOut := c.wrapDialError(t.Context(), deadline, "localhost:4242", context.DeadlineExceeded)
	if !errors.Is(timedOut, ErrTimeout) || !errors.Is(timedOut, context.DeadlineExceeded) || !strings.Contains(timedOut.Message, "ConnectTimeout") || !strings.Contains(timedOut.Message, "localhost:4242") {
		t.Fatal(timedOut)
	}
	commandTimeout := (callDeadline{parent: t.Context(), ctx: deadline, command: "SET BLOCK", timeout: time.Second}).err()
	if !errors.Is(commandTimeout, ErrTimeout) || !errors.Is(commandTimeout, context.DeadlineExceeded) || commandTimeout.Command != "SET BLOCK" || !strings.Contains(commandTimeout.Message, "CommandTimeout") || !strings.Contains(commandTimeout.Message, "unknown outcome") {
		t.Fatal(commandTimeout)
	}
}

func newTestPool(t *testing.T, server *fakeserver.Server, configure func(*PoolOptions)) *Pool {
	t.Helper()

	opts := PoolOptions{
		Options: Options{
			URI:            server.URI(""),
			ConnectTimeout: 2 * time.Second,
			CommandTimeout: 2 * time.Second,
		},
		MaxConnections: 2,
		AcquireTimeout: 2 * time.Second,
	}
	if configure != nil {
		configure(&opts)
	}

	pool, err := ConnectPool(t.Context(), opts)
	if err != nil {
		t.Fatalf("ConnectPool: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

func TestFoundationHelloOptions(t *testing.T) {
	tag := []byte{0, 255}
	opts := Options{SessionOptions: map[string]any{"CLIENT_NAME": "worker", "statement_timeout_ms": uint64(86400000), "default_tag": tag, "future": true}}
	server := fakeserver.New(t, func(s *fakeserver.Server, conn net.Conn, statement string) {
		if statement != "HELLO 3 WITH client_name = $1, default_tag = $2, future = TRUE, statement_timeout_ms = 86400000" {
			t.Errorf("unexpected HELLO: %s", statement)
		}
		params := s.ParamsOf(conn)
		if len(params) != 2 || string(params[0]) != "worker" || string(params[1]) != string([]byte{0, 255}) {
			t.Errorf("params: %v", params)
		}
		fakeserver.WriteRaw(conn, testfixture.FoundationHelloReply())
	})
	opts.URI = server.URI("")
	c, err := NewClient(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	tag[0] = 9
	opts.SessionOptions["CLIENT_NAME"] = "changed"
	if err := c.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	info := c.ServerInfo()
	if info.ConnectionID != math.MaxUint64 || !info.Supports("read_metadata") || !info.Supports("future_capability") ||
		!info.Supports("write_tags") || info.Supports("returning") || info.ReplicationRole != "mixed" || info.ReadOnly ||
		info.NotApplied["default_tag"] != "feature_disabled" || info.NotApplied["future"] != "unknown_option" ||
		info.Limits.MaxExpressionNodes != 256 || info.Limits.MaxMessageBytes != 16384 {
		t.Fatal(info)
	}
	if timeout, ok := info.Options["statement_timeout_ms"].Uint64(); !ok || timeout != 86400000 {
		t.Fatal(info.Options)
	}
	info.Features[0] = "changed"
	info.Options["future_applied"].Array[0].Bulk[0] = 'x'
	info.NotApplied["default_tag"] = "changed"
	again := c.ServerInfo()
	if !again.Supports("future_capability") || string(again.Options["future_applied"].Array[0].Bulk) != "opaque" || again.NotApplied["default_tag"] != "feature_disabled" {
		t.Fatal("ServerInfo aliases internal state")
	}
	normalized, err := sessionOptions(map[string]any{"default_tag": []byte(nil)})
	if err != nil {
		t.Fatal(err)
	}
	_, params := helloOptions("HELLO 3 USER bot $1", [][]byte{[]byte("auth")}, normalized)
	if len(params) != 2 || params[1] == nil || len(params[1]) != 0 {
		t.Fatal("empty tag became NULL", params)
	}
	for _, invalid := range []map[string]any{{"CLIENT_NAME": "a", "client_name": "b"}, {"client_name": []byte("a")}, {"statement_timeout_ms": -1}, {"default_tag": make([]byte, 257)}, {"future": 1.5}} {
		if _, err := NewClient(Options{SessionOptions: invalid}); !errors.Is(err, ErrProtocol) {
			t.Fatal(invalid, err)
		}
	}
}

func TestFoundationHelloKnownFieldValidation(t *testing.T) {
	for _, key := range []string{"connection_id", "features", "options", "not_applied", "idle_timeout_ms", "limits", "replication"} {
		r := fakeserver.ReadOne(t, testfixture.FoundationHelloReply())
		for i := range r.Map {
			if string(r.Map[i].Key.Bulk) == key {
				r.Map[i].Value = Reply{Kind: ReplyNull}
			}
		}
		if _, err := parseServerInfo(r); !errors.Is(err, ErrProtocol) {
			t.Fatal(key, err)
		}
	}
	r := fakeserver.ReadOne(t, testfixture.FoundationHelloReply())
	for i := range r.Map {
		if string(r.Map[i].Key.Bulk) == "connection_id" {
			r.Map[i].Value = Reply{Kind: ReplyInteger}
		}
	}
	if _, err := parseServerInfo(r); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestConnectionRestoreProgress(t *testing.T) {
	progress := testfixture.RespMap("files_done", testfixture.RespInt(2), "files_total", testfixture.RespInt(5), "bytes_done", testfixture.RespInt(4096), "bytes_total", "(18446744073709551615\r\n")
	restoring := testfixture.WithMapEntry(t, testfixture.ConnectionRow(testfixture.RespInt(1)), "progress", progress)
	idle := testfixture.WithMapEntry(t, testfixture.ConnectionRow(testfixture.RespInt(2)), "progress", testfixture.RespNull)
	rows, err := parseConnections(fakeserver.ReadOne(t, testfixture.RespArray(restoring, idle, testfixture.ConnectionRow(testfixture.RespInt(3)))))
	if err != nil || len(rows) != 3 {
		t.Fatal(rows, err)
	}
	if got := rows[0].Progress; got == nil || *got != (RestoreProgress{FilesDone: 2, FilesTotal: 5, BytesDone: 4096, BytesTotal: 1<<64 - 1}) {
		t.Fatalf("%+v", got)
	}
	if rows[1].Progress != nil || rows[2].Progress != nil {
		t.Fatal("progress without a running restore")
	}
	for _, bad := range []string{
		testfixture.RespInt(1),
		testfixture.RespMap("files_done", testfixture.RespInt(2), "files_total", testfixture.RespInt(5), "bytes_done", testfixture.RespInt(4096)),
		testfixture.RespMap("files_done", testfixture.RespInt(-1), "files_total", testfixture.RespInt(5), "bytes_done", testfixture.RespInt(0), "bytes_total", testfixture.RespInt(0)),
	} {
		if _, err := parseConnections(fakeserver.ReadOne(t, testfixture.RespArray(testfixture.WithMapEntry(t, testfixture.ConnectionRow(testfixture.RespInt(1)), "progress", bad)))); !errors.Is(err, ErrProtocol) {
			t.Fatalf("accepted progress %q: %v", bad, err)
		}
	}
}

// loginCapped logs in with opts over a TLS connection capped at maxVersion,
// as dial does after its handshake, and runs PING. It returns the plaintext
// the client sent, which holds the SCRAM client-first message. The server
// offers TLS 1.3 otherwise, and Options has no TLS version cap.
func loginCapped(t *testing.T, opts Options, maxVersion uint16) (string, error) {
	t.Helper()
	opts.ConnectTimeout, opts.CommandTimeout = 5*time.Second, 5*time.Second
	client, err := NewClient(opts)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	config, err := client.tlsConfig()
	if err != nil {
		t.Fatalf("tlsConfig: %v", err)
	}
	config.MaxVersion = maxVersion
	netConn, err := tls.Dial("tcp", client.opts.uri.Address(), config)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if got := netConn.ConnectionState().Version; got != maxVersion {
		t.Fatalf("got TLS version %#x, want %#x", got, maxVersion)
	}
	var sent bytes.Buffer
	established := &conn{client: client, netConn: netConn, reader: bufio.NewReader(netConn),
		writer: bufio.NewWriter(io.MultiWriter(netConn, &sent)), writeTurn: make(chan struct{}, 1)}
	defer func() { _ = established.shutdown(ErrClosed) }()
	if err := client.helloOn(t.Context(), established); err != nil {
		return sent.String(), err
	}
	if _, err := client.execOn(t.Context(), established, "PING", "PING", nil); err != nil {
		t.Fatalf("PING: %v", err)
	}
	return sent.String(), nil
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	client := newTestClient(t, server, func(o *Options) { o.CommandTimeout = -1 })
	netConn, err := net.Dial("tcp", server.Addr())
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
	schema, err := parseSchema(fakeserver.ReadOne(t, fakeserver.DescribeReply("world", 1,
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

func bulkReply(s string) Reply { return Reply{Kind: ReplyBulk, Bulk: []byte(s)} }

func intReply(n int64) Reply {
	if n < 0 {
		return wire.NewInteger(true, uint64(-n))
	}
	return wire.NewInteger(false, uint64(n))
}

func mapReply(pairs ...any) Reply {
	r := Reply{Kind: ReplyMap}
	for i := 0; i < len(pairs); i += 2 {
		r.Map = append(r.Map, MapEntry{Key: bulkReply(pairs[i].(string)), Value: pairs[i+1].(Reply)})
	}
	return r
}
