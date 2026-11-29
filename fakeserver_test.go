package chunkdb

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// fakeServer is an in-process endpoint speaking the chunkdb wire protocol. It
// lets the client tests drive framing, error, and connection-lifecycle paths
// that a real server cannot be asked for on demand.
//
// Statements are dispatched to handle one at a time per connection, in
// arrival order, after their parameter frames were read. A handler that wants
// to keep a request in flight records the connection and writes its reply
// later.
type fakeServer struct {
	listener net.Listener
	handle   func(*fakeServer, net.Conn, string)
	// closeOnAccept makes the server hang up immediately, without reading a
	// single statement.
	closeOnAccept bool

	mu       sync.Mutex
	received []string
	// params holds the parameter frames of each received statement; nil is
	// NULL.
	params [][][]byte
	// connParams holds the parameter frames of each connection's most recent
	// statement.
	connParams map[net.Conn][][]byte
	conns      []net.Conn
	accepted   int
	// finished counts connections the client closed or the server dropped.
	finished int
	stopped  bool
}

// newTLSFakeServer is a fake server behind a TLS listener with config.
func newTLSFakeServer(t *testing.T, config *tls.Config, handle func(*fakeServer, net.Conn, string)) *fakeServer {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	server := &fakeServer{listener: tls.NewListener(listener, config), handle: handle}
	go server.acceptLoop()
	t.Cleanup(server.stop)
	return server
}

func newFakeServer(t *testing.T, handle func(*fakeServer, net.Conn, string)) *fakeServer {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	server := &fakeServer{listener: listener, handle: handle}
	go server.acceptLoop()
	t.Cleanup(server.stop)
	return server
}

// newClosingFakeServer accepts connections and hangs up immediately.
func newClosingFakeServer(t *testing.T) *fakeServer {
	t.Helper()

	server := newFakeServer(t, func(*fakeServer, net.Conn, string) {})
	server.mu.Lock()
	server.closeOnAccept = true
	server.mu.Unlock()
	return server
}

func (s *fakeServer) acceptLoop() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}

		s.mu.Lock()
		if s.stopped {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.accepted++
		if s.closeOnAccept {
			s.mu.Unlock()
			_ = conn.Close()
			continue
		}
		s.conns = append(s.conns, conn)
		s.mu.Unlock()

		go s.serve(conn)
	}
}

// parameterCount follows the framing contract even for rejected statements.
func parameterCount(statement string) int { return wire.ParameterOccurrences(statement) }

func (s *fakeServer) serve(conn net.Conn) {
	defer func() {
		s.mu.Lock()
		s.finished++
		s.mu.Unlock()
	}()

	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		statement := strings.TrimRight(line, "\r\n")
		params := make([][]byte, 0)
		for range parameterCount(statement) {
			header, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			header = strings.TrimRight(header, "\r\n")
			if header == "$-1" {
				params = append(params, nil)
				continue
			}
			n, err := strconv.Atoi(strings.TrimPrefix(header, "$"))
			if err != nil || n < 0 {
				return
			}
			body := make([]byte, n+2)
			if _, err := io.ReadFull(reader, body); err != nil {
				return
			}
			params = append(params, body[:n:n])
		}

		s.mu.Lock()
		s.received = append(s.received, statement)
		s.params = append(s.params, params)
		if s.connParams == nil {
			s.connParams = make(map[net.Conn][][]byte)
		}
		s.connParams[conn] = params
		s.mu.Unlock()

		s.handle(s, conn, statement)
	}
}

func (s *fakeServer) stop() {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	conns := s.conns
	s.conns = nil
	s.mu.Unlock()

	_ = s.listener.Close()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

// dropConnections closes every accepted connection, simulating a server that
// drops its clients.
func (s *fakeServer) dropConnections() {
	s.mu.Lock()
	conns := s.conns
	s.conns = nil
	s.mu.Unlock()

	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (s *fakeServer) addr() string { return s.listener.Addr().String() }

// uri is the server's chunk:// URI with userinfo ("user:password"), or
// without a login when userinfo is empty.
func (s *fakeServer) uri(userinfo string) string {
	if userinfo == "" {
		return "chunk://" + s.addr() + "/"
	}
	return "chunk://" + userinfo + "@" + s.addr() + "/"
}

// paramsOf returns the parameter frames of the most recent statement on conn.
func (s *fakeServer) paramsOf(conn net.Conn) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connParams[conn]
}

func (s *fakeServer) commands() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.received...)
}

// lastCommand returns the most recently received statement.
func (s *fakeServer) lastCommand(t *testing.T) string {
	t.Helper()
	commands := s.commands()
	if len(commands) == 0 {
		t.Fatal("server received no statements")
	}
	return commands[len(commands)-1]
}

// lastParams returns the parameter frames of the most recent statement.
func (s *fakeServer) lastParams(t *testing.T) [][]byte {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.params) == 0 {
		t.Fatal("server received no statements")
	}
	return s.params[len(s.params)-1]
}

func (s *fakeServer) acceptedConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accepted
}

func (s *fakeServer) finishedConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finished
}

// helloReply is the fake server's HELLO 3 reply without a user.
var helloReply = helloReplyWith(testfixture.RespNull)

// helloReplyWith is a HELLO 3 reply with server_signature set to signature
// (a RESP3 value).
func helloReplyWith(signature string, features ...string) string {
	return helloReplyWithLimits(signature, 256, 64<<20, features...)
}

func helloReplyWithLimits(signature string, maxAreaChunks, maxResponseBytes int64, features ...string) string {
	items := []string{testfixture.RespBulk("protocol_foundation")}
	for _, feature := range features {
		items = append(items, testfixture.RespBulk(feature))
	}
	return testfixture.RespMap(
		"protocol", testfixture.RespInt(3),
		"server_version", testfixture.RespBulk("test"),
		"max_line_bytes", testfixture.RespInt(65536),
		"max_parameters", testfixture.RespInt(65535),
		"max_area_chunks", testfixture.RespInt(maxAreaChunks),
		"max_response_bytes", testfixture.RespInt(maxResponseBytes),
		"max_scan_limit", testfixture.RespInt(1024),
		"server_signature", signature,
		"features", testfixture.RespArray(items...),
		"connection_id", testfixture.RespInt(1),
		"idle_timeout_ms", testfixture.RespInt(60000),
		"options", testfixture.RespMap(),
		"not_applied", testfixture.RespMap(),
		"limits", testfixture.RespMap(
			"max_area_chunks", testfixture.RespInt(maxAreaChunks),
			"max_area_response_bytes", testfixture.RespInt(maxResponseBytes),
			"txn_max_written_chunks", testfixture.RespInt(64),
			"txn_max_read_chunks", testfixture.RespInt(1024),
			"max_watches", testfixture.RespInt(64),
			"max_returning_rows", testfixture.RespInt(65536),
			"max_expression_nodes", testfixture.RespInt(256),
		),
	)
}

// worldColumns are the columns of the fake server's tables: a row of every
// type. Chunks are 2x2 blocks.
var worldColumns = []string{
	testfixture.FakeColumn(1, "id", "u10", false, true, testfixture.RespNull),
	testfixture.FakeColumn(2, "temp", "i8", true, false, testfixture.RespNull),
	testfixture.FakeColumn(3, "solid", "bool", false, false, testfixture.RespNull),
	testfixture.FakeColumn(4, "h", "f32", false, false, ",1.5\r\n"),
	testfixture.FakeColumn(5, "d", "f64", false, false, testfixture.RespNull),
	testfixture.FakeColumn(6, "mask", "bits(3)", true, false, testfixture.RespNull),
	testfixture.FakeColumn(7, "name", "text(16)", true, false, testfixture.RespNull),
	testfixture.FakeColumn(8, "blob", "bytes(4)", false, false, testfixture.RespNull),
}

// describeReply answers DESCRIBE of a table with columns.
func describeReply(table string, version int64, columns []string) string {
	return testfixture.RespMap(
		"table", testfixture.RespBulk(table),
		"version", testfixture.RespInt(version),
		"columns", testfixture.RespArray(columns...),
		"chunk", testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2)),
		"large", testfixture.RespArray(testfixture.RespInt(8), testfixture.RespInt(8)),
		"options", testfixture.RespMap(
			"durability_mode", testfixture.RespBulk("relaxed"),
			"checkpoint_updates", testfixture.RespInt(256),
			"checkpoint_wal_bytes", testfixture.RespInt(1<<20),
			"wal_group_commit_updates", testfixture.RespInt(8),
			"checkpoint_compression", testfixture.RespBulk("none"),
			"var_max_chunk_bytes", testfixture.RespInt(1<<20),
			"feed_buffer_bytes", testfixture.RespInt(64<<20),
			"slot_max_bytes", testfixture.RespInt(1<<30),
		),
	)
}

// emptyWorldForm is a checked versioned empty form of the fake world schema.
func emptyWorldForm(columns ...string) string {
	schema := worldSchema()
	schema.Version = 1
	for i := range schema.Columns {
		schema.Columns[i].ID = uint32(i + 1)
	}
	chunk := NewChunk(schema)
	chunk.Version = 7
	form, err := encodeSectionedChunk(schema, chunk, columns...)
	if err != nil {
		panic(err)
	}
	return string(form)
}

// answerHello answers a HELLO line like a protocol 3 server started with
// --auth none.
func answerHello(conn net.Conn, _ string) {
	writeRaw(conn, helloReply)
}

// withHello answers HELLO and forwards everything else to handle.
func withHello(handle func(*fakeServer, net.Conn, string)) func(*fakeServer, net.Conn, string) {
	return func(s *fakeServer, conn net.Conn, command string) {
		if verbOf(command) == "HELLO" {
			answerHello(conn, command)
			return
		}
		handle(s, conn, command)
	}
}

// respondWith answers HELLO and every other statement with the same canned
// reply bytes.
func respondWith(response string) func(*fakeServer, net.Conn, string) {
	return withHello(func(_ *fakeServer, conn net.Conn, _ string) {
		writeRaw(conn, response)
	})
}

// respondWithSchema answers DESCRIBE with the fake world table and every
// other statement with the same canned reply bytes.
func respondWithSchema(response string) func(*fakeServer, net.Conn, string) {
	return withHello(func(_ *fakeServer, conn net.Conn, command string) {
		if verbOf(command) == "DESCRIBE" {
			writeRaw(conn, describeReply(strings.Fields(command)[1], 1, worldColumns))
			return
		}
		writeRaw(conn, response)
	})
}

func verbOf(command string) string {
	verb, _, _ := strings.Cut(command, " ")
	return strings.ToUpper(verb)
}

func writeRaw(conn net.Conn, text string) {
	_, _ = conn.Write([]byte(text))
}

func writeSimple(conn net.Conn, text string) {
	writeRaw(conn, "+"+text+"\r\n")
}

func writeServerError(conn net.Conn, text string) {
	writeRaw(conn, "-"+text+"\r\n")
}

// fakeLogin is the server side of SCRAM-SHA-256 logins of one user, as a
// protocol 3 server runs them.
type fakeLogin struct {
	user     string
	password string
	// tamper makes the server answer a wrong server signature.
	tamper bool
	// certificate is the DER certificate a TLS server presents, which
	// tls-server-end-point binds; it is signed with ECDSA and SHA-256.
	certificate []byte
	// hello optionally builds the successful HELLO reply from a RESP signature.
	hello func(signature string) string

	mu sync.Mutex
	// pending holds, per connection, the client-first-bare and server-first
	// messages of a login waiting for AUTH, and the c= attribute it must send.
	pending map[net.Conn][3]string
}

const fakeServerNonce = "3rfcNHYJY1ZVvWVs7j"

// handler answers HELLO 3 USER and AUTH, and forwards everything else to
// handle.
func (l *fakeLogin) handler(handle func(*fakeServer, net.Conn, string)) func(*fakeServer, net.Conn, string) {
	return func(s *fakeServer, conn net.Conn, command string) {
		switch {
		case strings.HasPrefix(command, "HELLO 3 USER "):
			params := s.paramsOf(conn)
			bare, attribute, err := l.channelBinding(conn, string(params[0]))
			if err != nil {
				writeServerError(conn, "ERR INVALID_ARGUMENT "+err.Error())
				return
			}
			_, nonce, found := strings.Cut(bare, ",r=")
			if !found {
				writeServerError(conn, "ERR INVALID_ARGUMENT bad client-first message")
				return
			}
			salt := base64.StdEncoding.EncodeToString([]byte("fake-salt-16byte"))
			serverFirst := "r=" + nonce + fakeServerNonce + ",s=" + salt + ",i=4096"
			l.mu.Lock()
			if l.pending == nil {
				l.pending = make(map[net.Conn][3]string)
			}
			l.pending[conn] = [3]string{bare, serverFirst, attribute}
			l.mu.Unlock()
			writeSimple(conn, "SCRAM "+serverFirst)
		case command == "AUTH $1":
			l.mu.Lock()
			messages, ok := l.pending[conn]
			delete(l.pending, conn)
			l.mu.Unlock()
			if !ok {
				writeServerError(conn, "ERR PROTOCOL AUTH follows HELLO 3 USER <name> $1")
				return
			}
			signature, valid := l.check(messages[0], messages[1], messages[2], string(s.paramsOf(conn)[0]))
			if !valid {
				writeServerError(conn, "ERR AUTH_FAILED invalid user or password")
				return
			}
			if l.tamper {
				signature = "v=" + base64.StdEncoding.EncodeToString(make([]byte, 32))
			}
			frame := testfixture.RespBulk(signature)
			if l.hello != nil {
				writeRaw(conn, l.hello(frame))
			} else {
				writeRaw(conn, helloReplyWith(frame))
			}
		default:
			handle(s, conn, command)
		}
	}
}

// channelBinding splits the GS2 header off a client-first message and returns
// the c= attribute the client-final message must carry on conn: the header
// and the binding data this side of the TLS connection sees.
func (l *fakeLogin) channelBinding(conn net.Conn, clientFirst string) (bare, attribute string, err error) {
	header := "n,,"
	if strings.HasPrefix(clientFirst, "p=") {
		end := strings.Index(clientFirst, ",,")
		if end < 0 {
			return "", "", fmt.Errorf("bad GS2 header")
		}
		header = clientFirst[:end+2]
	} else if !strings.HasPrefix(clientFirst, header) {
		return "", "", fmt.Errorf("the client-first message starts with n,, or p=<type>,,")
	}
	var data []byte
	if header != "n,," {
		tlsConn, ok := conn.(*tls.Conn)
		if !ok {
			return "", "", fmt.Errorf("channel binding needs TLS")
		}
		state := tlsConn.ConnectionState()
		switch header {
		case "p=tls-exporter,,":
			if state.Version != tls.VersionTLS13 {
				return "", "", fmt.Errorf("tls-exporter needs TLS 1.3")
			}
			if data, err = state.ExportKeyingMaterial("EXPORTER-Channel-Binding", nil, 32); err != nil {
				return "", "", err
			}
		case "p=tls-server-end-point,,":
			sum := sha256.Sum256(l.certificate)
			data = sum[:]
		default:
			return "", "", fmt.Errorf("unknown channel binding type")
		}
	}
	return clientFirst[len(header):], "c=" + base64.StdEncoding.EncodeToString(append([]byte(header), data...)), nil
}

// check verifies a client-final message like the server does, from the
// StoredKey alone, and returns the server signature. attribute is the c=
// attribute the message must start with.
func (l *fakeLogin) check(firstBare, serverFirst, attribute, clientFinal string) (string, bool) {
	withoutProof, proofText, ok := strings.Cut(clientFinal, ",p=")
	proof, err := base64.StdEncoding.DecodeString(proofText)
	nonce, _, _ := strings.Cut(serverFirst, ",")
	if !ok || err != nil || len(proof) != 32 || withoutProof != attribute+","+nonce || !strings.HasPrefix(firstBare, "n="+l.user+",") {
		return "", false
	}
	keys, err := deriveScramKeys(l.password, []byte("fake-salt-16byte"), 4096)
	if err != nil {
		return "", false
	}
	authMessage := firstBare + "," + serverFirst + "," + withoutProof
	clientKey := hmacSHA256(keys.storedKey, authMessage)
	for i := range clientKey {
		clientKey[i] ^= proof[i]
	}
	stored := sha256.Sum256(clientKey)
	if !bytes.Equal(stored[:], keys.storedKey) {
		return "", false
	}
	return "v=" + base64.StdEncoding.EncodeToString(hmacSHA256(keys.serverKey, authMessage)), true
}
