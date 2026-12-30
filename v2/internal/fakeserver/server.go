package fakeserver

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/chunkform"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/scram"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// Server is an in-process endpoint speaking the chunkdb wire protocol. It
// lets the client tests drive framing, error, and connection-lifecycle paths
// that a real server cannot be asked for on demand.
//
// Statements are dispatched to handle one at a time per connection, in
// arrival order, after their parameter frames were read. A handler that wants
// to keep a request in flight records the connection and writes its reply
// later.
type Server struct {
	listener net.Listener
	handle   func(*Server, net.Conn, string)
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

// NewTLS is a fake server behind a TLS listener with config.
func NewTLS(t *testing.T, config *tls.Config, handle func(*Server, net.Conn, string)) *Server {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	server := &Server{listener: tls.NewListener(listener, config), handle: handle}
	go server.acceptLoop()
	t.Cleanup(server.stop)
	return server
}

func New(t *testing.T, handle func(*Server, net.Conn, string)) *Server {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	server := &Server{listener: listener, handle: handle}
	go server.acceptLoop()
	t.Cleanup(server.stop)
	return server
}

// NewClosing accepts connections and hangs up immediately.
func NewClosing(t *testing.T) *Server {
	t.Helper()

	server := New(t, func(*Server, net.Conn, string) {})
	server.mu.Lock()
	server.closeOnAccept = true
	server.mu.Unlock()
	return server
}

func (s *Server) acceptLoop() {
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

func (s *Server) serve(conn net.Conn) {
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

func (s *Server) stop() {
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
func (s *Server) DropConnections() {
	s.mu.Lock()
	conns := s.conns
	s.conns = nil
	s.mu.Unlock()

	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (s *Server) Addr() string { return s.listener.Addr().String() }

// uri is the server's chunk:// URI with userinfo ("user:password"), or
// without a login when userinfo is empty.
func (s *Server) URI(userinfo string) string {
	if userinfo == "" {
		return "chunk://" + s.Addr() + "/"
	}
	return "chunk://" + userinfo + "@" + s.Addr() + "/"
}

// paramsOf returns the parameter frames of the most recent statement on conn.
func (s *Server) ParamsOf(conn net.Conn) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connParams[conn]
}

func (s *Server) Commands() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.received...)
}

// lastCommand returns the most recently received statement.
func (s *Server) LastCommand(t *testing.T) string {
	t.Helper()
	commands := s.Commands()
	if len(commands) == 0 {
		t.Fatal("server received no statements")
	}
	return commands[len(commands)-1]
}

// lastParams returns the parameter frames of the most recent statement.
func (s *Server) LastParams(t *testing.T) [][]byte {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.params) == 0 {
		t.Fatal("server received no statements")
	}
	return s.params[len(s.params)-1]
}

func (s *Server) AcceptedConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accepted
}

func (s *Server) FinishedConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finished
}

// HelloReply is the fake server's HELLO 3 reply without a user.
var HelloReply = HelloReplyWith(testfixture.RespNull)

// HelloReplyWith is a HELLO 3 reply with server_signature set to signature
// (a RESP3 value).
func HelloReplyWith(signature string, features ...string) string {
	return HelloReplyWithLimits(signature, 256, 64<<20, features...)
}

func HelloReplyWithLimits(signature string, maxAreaChunks, maxResponseBytes int64, features ...string) string {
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

// WorldColumns are the columns of the fake server's tables: a row of every
// type. Chunks are 2x2 blocks.
var WorldColumns = []string{
	testfixture.FakeColumn(1, "id", "u10", false, true, testfixture.RespNull),
	testfixture.FakeColumn(2, "temp", "i8", true, false, testfixture.RespNull),
	testfixture.FakeColumn(3, "solid", "bool", false, false, testfixture.RespNull),
	testfixture.FakeColumn(4, "h", "f32", false, false, ",1.5\r\n"),
	testfixture.FakeColumn(5, "d", "f64", false, false, testfixture.RespNull),
	testfixture.FakeColumn(6, "mask", "bits(3)", true, false, testfixture.RespNull),
	testfixture.FakeColumn(7, "name", "text(16)", true, false, testfixture.RespNull),
	testfixture.FakeColumn(8, "blob", "bytes(4)", false, false, testfixture.RespNull),
}

// DescribeReply answers DESCRIBE of a table with columns.
func DescribeReply(table string, version int64, columns []string) string {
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

// AnswerHello answers a HELLO line like a protocol 3 server started with
// --auth none.
func AnswerHello(conn net.Conn, _ string) {
	WriteRaw(conn, HelloReply)
}

// WithHello answers HELLO and forwards everything else to handle.
func WithHello(handle func(*Server, net.Conn, string)) func(*Server, net.Conn, string) {
	return func(s *Server, conn net.Conn, command string) {
		if VerbOf(command) == "HELLO" {
			AnswerHello(conn, command)
			return
		}
		handle(s, conn, command)
	}
}

// RespondWith answers HELLO and every other statement with the same canned
// reply bytes.
func RespondWith(response string) func(*Server, net.Conn, string) {
	return WithHello(func(_ *Server, conn net.Conn, _ string) {
		WriteRaw(conn, response)
	})
}

// RespondWithSchema answers DESCRIBE with the fake world table and every
// other statement with the same canned reply bytes.
func RespondWithSchema(response string) func(*Server, net.Conn, string) {
	return WithHello(func(_ *Server, conn net.Conn, command string) {
		if VerbOf(command) == "DESCRIBE" {
			WriteRaw(conn, DescribeReply(strings.Fields(command)[1], 1, WorldColumns))
			return
		}
		WriteRaw(conn, response)
	})
}

func VerbOf(command string) string {
	verb, _, _ := strings.Cut(command, " ")
	return strings.ToUpper(verb)
}

func WriteRaw(conn net.Conn, text string) {
	_, _ = conn.Write([]byte(text))
}

func WriteSimple(conn net.Conn, text string) {
	WriteRaw(conn, "+"+text+"\r\n")
}

func WriteServerError(conn net.Conn, text string) {
	WriteRaw(conn, "-"+text+"\r\n")
}

// Login is the server side of SCRAM-SHA-256 logins of one user, as a
// protocol 3 server runs them.
type Login struct {
	User     string
	Password string
	// Tamper makes the server answer a wrong server signature.
	Tamper bool
	// Certificate is the DER certificate a TLS server presents, which
	// tls-server-end-point binds; it is signed with ECDSA and SHA-256.
	Certificate []byte
	// Hello optionally builds the successful HELLO reply from a RESP signature.
	Hello func(signature string) string

	mu sync.Mutex
	// pending holds, per connection, the client-first-bare and server-first
	// messages of a login waiting for AUTH, and the c= attribute it must send.
	pending map[net.Conn][3]string
}

// SetPassword changes the password of the user for later logins.
func (l *Login) SetPassword(password string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Password = password
}

const Nonce = "3rfcNHYJY1ZVvWVs7j"

// handler answers HELLO 3 USER and AUTH, and forwards everything else to
// handle.
func (l *Login) Handler(handle func(*Server, net.Conn, string)) func(*Server, net.Conn, string) {
	return func(s *Server, conn net.Conn, command string) {
		switch {
		case strings.HasPrefix(command, "HELLO 3 USER "):
			params := s.ParamsOf(conn)
			bare, attribute, err := l.channelBinding(conn, string(params[0]))
			if err != nil {
				WriteServerError(conn, "ERR INVALID_ARGUMENT "+err.Error())
				return
			}
			_, nonce, found := strings.Cut(bare, ",r=")
			if !found {
				WriteServerError(conn, "ERR INVALID_ARGUMENT bad client-first message")
				return
			}
			salt := base64.StdEncoding.EncodeToString([]byte("fake-salt-16byte"))
			serverFirst := "r=" + nonce + Nonce + ",s=" + salt + ",i=4096"
			l.mu.Lock()
			if l.pending == nil {
				l.pending = make(map[net.Conn][3]string)
			}
			l.pending[conn] = [3]string{bare, serverFirst, attribute}
			l.mu.Unlock()
			WriteSimple(conn, "SCRAM "+serverFirst)
		case command == "AUTH $1":
			l.mu.Lock()
			messages, ok := l.pending[conn]
			delete(l.pending, conn)
			l.mu.Unlock()
			if !ok {
				WriteServerError(conn, "ERR PROTOCOL AUTH follows HELLO 3 USER <name> $1")
				return
			}
			signature, valid := l.Check(messages[0], messages[1], messages[2], string(s.ParamsOf(conn)[0]))
			if !valid {
				WriteServerError(conn, "ERR AUTH_FAILED invalid user or password")
				return
			}
			if l.Tamper {
				signature = "v=" + base64.StdEncoding.EncodeToString(make([]byte, 32))
			}
			frame := testfixture.RespBulk(signature)
			if l.Hello != nil {
				WriteRaw(conn, l.Hello(frame))
			} else {
				WriteRaw(conn, HelloReplyWith(frame))
			}
		default:
			handle(s, conn, command)
		}
	}
}

// channelBinding splits the GS2 header off a client-first message and returns
// the c= attribute the client-final message must carry on conn: the header
// and the binding data this side of the TLS connection sees.
func (l *Login) channelBinding(conn net.Conn, clientFirst string) (bare, attribute string, err error) {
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
			sum := sha256.Sum256(l.Certificate)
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
func (l *Login) Check(firstBare, serverFirst, attribute, clientFinal string) (string, bool) {
	withoutProof, proofText, ok := strings.Cut(clientFinal, ",p=")
	proof, err := base64.StdEncoding.DecodeString(proofText)
	nonce, _, _ := strings.Cut(serverFirst, ",")
	if !ok || err != nil || len(proof) != 32 || withoutProof != attribute+","+nonce || !strings.HasPrefix(firstBare, "n="+l.User+",") {
		return "", false
	}
	l.mu.Lock()
	password := l.Password
	l.mu.Unlock()
	keys, err := scram.DeriveKeys(password, []byte("fake-salt-16byte"), 4096)
	if err != nil {
		return "", false
	}
	authMessage := firstBare + "," + serverFirst + "," + withoutProof
	clientKey := scram.HMACSHA256(keys.StoredKey, authMessage)
	for i := range clientKey {
		clientKey[i] ^= proof[i]
	}
	stored := sha256.Sum256(clientKey)
	if !bytes.Equal(stored[:], keys.StoredKey) {
		return "", false
	}
	return "v=" + base64.StdEncoding.EncodeToString(scram.HMACSHA256(keys.ServerKey, authMessage)), true
}

// ParamsAt returns the parameter frames of the indexed statement.
func (s *Server) ParamsAt(index int) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.params[index]
}

// EmptyWorldForm returns the wire form of an empty 2x2 world chunk.
func EmptyWorldForm(columns ...string) string {
	type fixedColumn struct {
		id       uint32
		width    uint32
		nullable bool
	}
	fixed := map[string]fixedColumn{
		"id": {1, 10, false}, "temp": {2, 8, true}, "solid": {3, 1, false},
		"h": {4, 32, false}, "d": {5, 64, false}, "mask": {6, 3, true},
	}
	header := chunkform.Header{Version: 7, Schema: 1}
	if len(columns) == 0 {
		columns = []string{"id", "temp", "solid", "h", "d", "mask", "name", "blob"}
	} else {
		header.Flags = chunkform.Projected
	}

	var values, validity []byte
	spans := make([]byte, 4)
	for _, name := range columns {
		column, ok := fixed[name]
		if !ok {
			if name == "name" || name == "blob" {
				continue
			}
			panic("unknown world column " + name)
		}
		valueBytes := (4*column.width + 7) / 8
		var validityOffset, validityBytes uint32
		if column.nullable {
			validityOffset, validityBytes = uint32(len(validity)), 1
			validity = append(validity, 0)
		}
		for _, field := range []uint32{column.id, column.width, uint32(len(values)), valueBytes, validityOffset, validityBytes} {
			spans = binary.LittleEndian.AppendUint32(spans, field)
		}
		values = append(values, make([]byte, valueBytes)...)
	}
	binary.LittleEndian.PutUint32(spans, uint32((len(spans)-4)/24))

	sections := []chunkform.Section{{Kind: chunkform.Presence, Body: []byte{0}}}
	if len(values) != 0 {
		sections = append(sections, chunkform.Section{Kind: chunkform.Fixed, Body: values})
	}
	if len(validity) != 0 {
		sections = append(sections, chunkform.Section{Kind: chunkform.Validity, Body: validity})
	}
	sections = append(sections, chunkform.Section{Kind: chunkform.BlockSpans, Body: spans})
	data, err := chunkform.Serialize(chunkform.Form{Header: header, Sections: sections}, math.MaxUint32)
	if err != nil {
		panic(err)
	}
	return string(data)
}

// GenericHandler answers every statement with a well-formed, minimal reply so
// tests can focus on what the client sends. Every table has the fake world
// columns.
func GenericHandler(_ *Server, conn net.Conn, command string) {
	fields := strings.Fields(command)
	switch routing.Command(command) {
	case "PING":
		WriteSimple(conn, "PONG")
	case "DESCRIBE":
		WriteRaw(conn, DescribeReply(fields[1], 1, WorldColumns))
	case "GET BLOCK":
		WriteRaw(conn, testfixture.RespNull)
	case "SET BLOCK", "DELETE BLOCK", "SET CHUNK":
		WriteRaw(conn, testfixture.RespInt(7))
	case "GET CHUNK":
		// An empty form of the named columns, or of every column.
		var columns []string
		if _, names, ok := strings.Cut(command, " COLUMNS "); ok {
			columns = strings.Split(names, ", ")
		}
		WriteRaw(conn, testfixture.RespBulk(EmptyWorldForm(columns...)))
	case "GET AREA":
		WriteRaw(conn, testfixture.RespArray())
	case "SCAN CHUNKS":
		WriteRaw(conn, testfixture.ScanReply(testfixture.RespArray(), false, testfixture.RespInt(1), 0))
	case "FLUSH WAL", "CREATE TABLE", "ALTER TABLE", "DROP TABLE":
		WriteSimple(conn, "OK")
	case "SHOW TABLES":
		WriteRaw(conn, testfixture.RespArray(testfixture.RespBulk("default"), testfixture.RespBulk("world")))
	case "SHOW METRICS":
		WriteRaw(conn, testfixture.RespBulk("# HELP chunkdb_up\n"))
	default:
		WriteServerError(conn, "ERR SYNTAX column 1: unknown statement")
	}
}

func ReadOne(t *testing.T, input string) wire.Reply {
	t.Helper()
	reply, err := wire.ReadReply(bufio.NewReader(strings.NewReader(input)))
	if err != nil {
		t.Fatalf("readReply(%q): %v", input, err)
	}
	return reply
}
