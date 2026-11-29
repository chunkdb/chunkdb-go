package chunkdb

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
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

func newTestClient(t *testing.T, server *fakeServer, configure func(*Options)) *Client {
	t.Helper()

	opts := Options{
		URI:            server.uri(""),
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

// waitForFinishedConns waits until the server has seen want connections end.
func waitForFinishedConns(t *testing.T, server *fakeServer, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for server.finishedConns() < want {
		if time.Now().After(deadline) {
			t.Fatalf("got %d closed connections, want %d", server.finishedConns(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// genericHandler answers every statement with a well-formed, minimal reply so
// tests can focus on what the client sends. Every table has the fake world
// columns.
func genericHandler(_ *fakeServer, conn net.Conn, command string) {
	fields := strings.Fields(command)
	switch commandOf(command) {
	case "PING":
		writeSimple(conn, "PONG")
	case "DESCRIBE":
		writeRaw(conn, describeReply(fields[1], 1, worldColumns))
	case "GET BLOCK":
		writeRaw(conn, testfixture.RespNull)
	case "SET BLOCK", "DELETE BLOCK", "SET CHUNK":
		writeRaw(conn, testfixture.RespInt(7))
	case "GET CHUNK":
		// An empty form of the named columns, or of every column.
		var columns []string
		if _, names, ok := strings.Cut(command, " COLUMNS "); ok {
			columns = strings.Split(names, ", ")
		}
		writeRaw(conn, testfixture.RespBulk(emptyWorldForm(columns...)))
	case "GET AREA":
		writeRaw(conn, testfixture.RespArray())
	case "SCAN CHUNKS":
		writeRaw(conn, scanReply(testfixture.RespArray(), false, testfixture.RespInt(1), 0))
	case "FLUSH WAL", "CREATE TABLE", "ALTER TABLE", "DROP TABLE":
		writeSimple(conn, "OK")
	case "SHOW TABLES":
		writeRaw(conn, testfixture.RespArray(testfixture.RespBulk("default"), testfixture.RespBulk("world")))
	case "SHOW METRICS":
		writeRaw(conn, testfixture.RespBulk("# HELP chunkdb_up\n"))
	default:
		writeServerError(conn, "ERR SYNTAX column 1: unknown statement")
	}
}

func TestClientHelloAndPing(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)

	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	commands := server.commands()
	want := []string{"HELLO 3", "PING"}
	if strings.Join(commands, "|") != strings.Join(want, "|") {
		t.Fatalf("got statements %q, want %q", commands, want)
	}
}

func TestClientLogin(t *testing.T) {
	login := &fakeLogin{user: "bot", password: "p@ss:word/1"}
	server := newFakeServer(t, login.handler(genericHandler))
	// %XX escapes in the URI.
	client := newTestClient(t, server, func(o *Options) { o.URI = server.uri("bot:p%40ss%3Aword%2F1") })

	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	commands := server.commands()
	if want := []string{"HELLO 3 USER bot $1", "AUTH $1", "PING"}; !slices.Equal(commands, want) {
		t.Fatalf("got statements %q, want %q", commands, want)
	}
	server.mu.Lock()
	first, final := string(server.params[0][0]), string(server.params[1][0])
	server.mu.Unlock()
	nonce, ok := strings.CutPrefix(first, "n,,n=bot,r=")
	if raw, err := base64.StdEncoding.DecodeString(nonce); !ok || err != nil || len(raw) < 18 {
		t.Fatalf("got client-first %q, want n,,n=bot,r=<base64 of at least 18 bytes>", first)
	}
	if !strings.HasPrefix(final, "c=biws,r="+nonce+fakeServerNonce+",p=") {
		t.Fatalf("got client-final %q", final)
	}
	if info := client.ServerInfo(); info == nil || !strings.HasPrefix(info.ServerSignature, "v=") {
		t.Fatalf("got ServerInfo %+v, want the server signature", info)
	}

	// The options win over the URI, and every connection logs in afresh.
	other := newTestClient(t, server, func(o *Options) {
		o.URI = server.uri("someone:else")
		o.User, o.Password = "bot", "p@ss:word/1"
	})
	if err := other.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestClientLoginRefusesWrongServerSignature(t *testing.T) {
	login := &fakeLogin{user: "bot", password: "secret", tamper: true}
	server := newFakeServer(t, login.handler(genericHandler))

	_, err := Connect(t.Context(), Options{URI: server.uri("bot:secret")})
	if !errors.Is(err, ErrConnection) || errors.Is(err, ErrAuth) || errors.Is(err, ErrServer) {
		t.Fatalf("got %v, want ErrConnection only", err)
	}
	if !strings.Contains(err.Error(), "could not prove it knows the password") {
		t.Fatalf("got %q", err)
	}
	var typed *Error
	if !errors.As(err, &typed) || typed.Phase != PhaseAuth || typed.Command != "HELLO" {
		t.Fatalf("got %+v, want phase auth of HELLO", typed)
	}
	waitForFinishedConns(t, server, 1)
}

func TestClientLoginRejectsBadServerFirst(t *testing.T) {
	// Each case builds the reply to HELLO 3 USER from the client nonce.
	cases := map[string]func(nonce string) string{
		"not SCRAM":         func(string) string { return "+OK\r\n" },
		"a map":             func(string) string { return helloReply },
		"foreign nonce":     func(string) string { return "+SCRAM r=other,s=c2FsdA==,i=4096\r\n" },
		"the client nonce":  func(nonce string) string { return "+SCRAM r=" + nonce + ",s=c2FsdA==,i=4096\r\n" },
		"bad salt":          func(nonce string) string { return "+SCRAM r=" + nonce + "x,s=!!,i=4096\r\n" },
		"too few rounds":    func(nonce string) string { return "+SCRAM r=" + nonce + "x,s=c2FsdA==,i=1000\r\n" },
		"no iteration part": func(nonce string) string { return "+SCRAM r=" + nonce + "x,s=c2FsdA==\r\n" },
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			server := newFakeServer(t, func(s *fakeServer, conn net.Conn, _ string) {
				writeRaw(conn, reply(strings.TrimPrefix(string(s.paramsOf(conn)[0]), "n,,n=bot,r=")))
			})
			_, err := Connect(t.Context(), Options{URI: server.uri("bot:secret")})
			if !errors.Is(err, ErrProtocol) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
			if got := server.commands(); len(got) != 1 {
				t.Fatalf("got %q, want HELLO alone and no AUTH", got)
			}
			waitForFinishedConns(t, server, 1)
		})
	}
}

func TestClientServerInfo(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))

	client, err := NewClient(Options{URI: server.uri("")})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if client.ServerInfo() != nil {
		t.Fatal("got ServerInfo before connecting")
	}
	if err := client.Connect(t.Context()); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	want := ServerInfo{
		Address:       server.addr(),
		ConnectionID:  1,
		Features:      []string{"protocol_foundation"},
		Options:       map[string]Reply{},
		NotApplied:    map[string]string{},
		IdleTimeoutMS: 60000,
		Limits: ServerLimits{
			MaxAreaChunks: 256, MaxAreaResponseBytes: 64 << 20,
			TxnMaxWrittenChunks: 64, TxnMaxReadChunks: 1024,
			MaxWatches: 64, MaxReturningRows: 65536, MaxExpressionNodes: 256,
		},
		Protocol: 3, ServerVersion: "test", MaxLineBytes: 65536, MaxParameters: 65535,
		MaxAreaChunks: 256, MaxResponseBytes: 64 << 20, MaxScanLimit: 1024,
	}
	info := client.ServerInfo()
	if info == nil || !reflect.DeepEqual(*info, want) {
		t.Fatalf("got %+v, want %+v", info, want)
	}
	// The result is a copy.
	info.MaxLineBytes = 1
	if client.ServerInfo().MaxLineBytes != 65536 {
		t.Fatal("changing the result changed the client")
	}
}

func TestClientHelloAuthFailureIsTyped(t *testing.T) {
	cases := []struct {
		userinfo string
		command  string
		code     string
		message  string
	}{
		{"bot:wrong", "AUTH", CodeAuthFailed, "invalid user or password"},
		{"nobody:secret", "AUTH", CodeAuthFailed, "invalid user or password"},
		{"", "HELLO", CodeAuthRequired, "use HELLO 3 USER <name> $1 with a SCRAM-SHA-256 client-first message"},
	}

	for _, testCase := range cases {
		t.Run(testCase.userinfo, func(t *testing.T) {
			login := &fakeLogin{user: "bot", password: "secret"}
			server := newFakeServer(t, login.handler(func(_ *fakeServer, conn net.Conn, _ string) {
				// HELLO 3 without a user.
				writeServerError(conn, "ERR AUTH_REQUIRED use HELLO 3 USER <name> $1 with a SCRAM-SHA-256 client-first message")
			}))

			_, err := Connect(t.Context(), Options{URI: server.uri(testCase.userinfo)})
			if !errors.Is(err, ErrAuth) || !errors.Is(err, ErrServer) || errors.Is(err, ErrPermissionDenied) {
				t.Fatalf("got %v, want ErrAuth and ErrServer", err)
			}
			var typed *Error
			if !errors.As(err, &typed) {
				t.Fatalf("got %T, want *chunkdb.Error", err)
			}
			if typed.ServerCode != testCase.code || typed.ServerMessage != testCase.message {
				t.Fatalf("got code %q message %q", typed.ServerCode, typed.ServerMessage)
			}
			if typed.Phase != PhaseAuth || typed.Command != testCase.command {
				t.Fatalf("got phase %q command %q, want %q %s", typed.Phase, typed.Command, PhaseAuth, testCase.command)
			}
			// A failed handshake closes the socket.
			waitForFinishedConns(t, server, 1)
		})
	}
}

func TestClientHelloRefusesOlderServers(t *testing.T) {
	cases := map[string]struct {
		userinfo string
		reply    string
	}{
		"protocol 2":            {"", "ERR PROTOCOL expected HELLO 2"},
		"protocol 2 with user":  {"bot:secret", "ERR PROTOCOL expected HELLO 2"},
		"1.x":                   {"", "ERR UNKNOWN_COMMAND HELLO"},
		"1.x requiring a token": {"bot:secret", "ERR AUTH_REQUIRED use AUTH <token>"},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, _ string) {
				writeServerError(conn, testCase.reply)
			})
			_, err := Connect(t.Context(), Options{URI: server.uri(testCase.userinfo)})
			if !errors.Is(err, ErrProtocol) || errors.Is(err, ErrServer) {
				t.Fatalf("got %v, want ErrProtocol and not ErrServer", err)
			}
			if !strings.Contains(err.Error(), "older chunkdb protocol") {
				t.Fatalf("got %q, want it to say the server speaks an older protocol", err)
			}
			waitForFinishedConns(t, server, 1)
		})
	}
}

func TestClientHelloRejectsBadReplies(t *testing.T) {
	limits := []string{
		"server_version", testfixture.RespBulk("test"),
		"max_line_bytes", testfixture.RespInt(65536),
		"max_parameters", testfixture.RespInt(65535),
		"max_area_chunks", testfixture.RespInt(256),
		"max_response_bytes", testfixture.RespInt(64 << 20),
		"max_scan_limit", testfixture.RespInt(1024),
	}
	without := func(key string) string {
		pairs := []string{"protocol", testfixture.RespInt(3)}
		for i := 0; i < len(limits); i += 2 {
			if limits[i] != key {
				pairs = append(pairs, limits[i], limits[i+1])
			}
		}
		return testfixture.RespMap(pairs...)
	}

	cases := map[string]string{
		"protocol 2":                   testfixture.RespMap(append([]string{"protocol", testfixture.RespInt(2)}, limits...)...),
		"protocol missing":             testfixture.RespMap(limits...),
		"max_line_bytes missing":       without("max_line_bytes"),
		"max_parameters missing":       without("max_parameters"),
		"server_version missing":       without("server_version"),
		"max_scan_limit zero":          strings.Replace(testfixture.RespMap(append([]string{"protocol", testfixture.RespInt(3)}, limits...)...), ":1024", ":0", 1),
		"max_response_bytes over 2^40": strings.Replace(testfixture.RespMap(append([]string{"protocol", testfixture.RespInt(3)}, limits...)...), ":67108864", ":1099511627777", 1),
		"not a map":                    "+OK\r\n",
		"a bulk string":                testfixture.RespBulk("protocol=3\n"),
	}

	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, _ string) {
				writeRaw(conn, reply)
			})
			_, err := Connect(t.Context(), Options{URI: server.uri("")})
			if !errors.Is(err, ErrProtocol) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
			waitForFinishedConns(t, server, 1)
		})
	}
}

func TestClientHelloTimeout(t *testing.T) {
	// The server never answers HELLO.
	server := newFakeServer(t, func(*fakeServer, net.Conn, string) {})

	_, err := Connect(t.Context(), Options{URI: server.uri(""), CommandTimeout: 100 * time.Millisecond})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v, want ErrTimeout", err)
	}
	var typed *Error
	if !errors.As(err, &typed) || typed.Command != "HELLO" {
		t.Fatalf("got %v, want a HELLO timeout", err)
	}
	waitForFinishedConns(t, server, 1)
}

func TestClientServerErrorIsTyped(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, _ string) {
		writeServerError(conn, "ERR NO_TABLE table 'nowhere' does not exist")
	}))
	client := newTestClient(t, server, nil)

	_, err := client.DeleteBlock(t.Context(), "nowhere", 0, 0)
	if !errors.Is(err, ErrServer) || errors.Is(err, ErrAuth) || errors.Is(err, ErrVersionMismatch) {
		t.Fatalf("got %v, want ErrServer only", err)
	}
	var typed *Error
	if !errors.As(err, &typed) {
		t.Fatalf("got %T, want *chunkdb.Error", err)
	}
	if typed.ServerCode != CodeNoTable || typed.ServerMessage != "table 'nowhere' does not exist" {
		t.Fatalf("got code %q message %q", typed.ServerCode, typed.ServerMessage)
	}
	if typed.Command != "DELETE BLOCK" || typed.Phase != PhaseResponse {
		t.Fatalf("got command %q phase %q, want DELETE BLOCK %q", typed.Command, typed.Phase, PhaseResponse)
	}
}

func TestClientStatementEncoding(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, func(o *Options) { o.Table = "world" })
	ctx := t.Context()
	mask, _ := ParseBits("101")

	cases := []struct {
		name   string
		call   func() error
		want   string
		params [][]byte
	}{
		{"ping", func() error { return client.Ping(ctx) }, "PING", nil},
		{"get block", func() error { _, err := client.GetBlock(ctx, "", -1, 2, "name", "id"); return err },
			"GET BLOCK -1 2 FROM world COLUMNS name, id", nil},
		{"get block of every column", func() error { _, err := client.GetBlock(ctx, "land", 1, 2); return err },
			"GET BLOCK 1 2 FROM land COLUMNS id, temp, solid, h, d, mask, name, blob", nil},
		{
			"set block",
			func() error {
				_, err := client.SetBlock(ctx, "", 3, -4, Record{
					"id": 7, "temp": int8(-2), "solid": true, "h": float32(1.5), "d": 2.5,
					"mask": mask, "name": "it's\r\n", "blob": []byte{0, '\r', '\n'},
				})
				return err
			},
			"SET BLOCK 3 -4 IN world blob = $1, d = $2, h = $3, id = $4, mask = $5, name = $6, solid = $7, temp = $8",
			[][]byte{
				{0, '\r', '\n'},
				{0, 0, 0, 0, 0, 0, 4, 0x40},
				{0, 0, 0xc0, 0x3f},
				{7, 0, 0, 0, 0, 0, 0, 0},
				{5},
				[]byte("it's\r\n"),
				{1},
				{0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
			},
		},
		{
			"set block with NULL and IF VERSION",
			func() error {
				_, err := client.SetBlock(ctx, "", 0, 0, Record{"name": nil, "blob": []byte{}}, IfVersion(18446744073709551615))
				return err
			},
			"SET BLOCK 0 0 IN world blob = $1, name = $2 IF VERSION 18446744073709551615",
			[][]byte{{}, nil},
		},
		{"delete block", func() error { _, err := client.DeleteBlock(ctx, "", 5, 6, IfVersion(9)); return err },
			"DELETE BLOCK 5 6 FROM world IF VERSION 9", nil},
		{"get chunk", func() error { _, err := client.GetChunk(ctx, "", 1, -2, "h"); return err },
			"GET CHUNK 1 -2 FROM world COLUMNS h", nil},
		{"get chunk raw", func() error { _, err := client.GetChunkRaw(ctx, "", 1, 2); return err },
			"GET CHUNK 1 2 FROM world", nil},
		{"set chunk raw", func() error {
			_, err := client.SetChunkRaw(ctx, "", 1, 2, []byte(emptyWorldForm()), IfVersion(3))
			return err
		},
			"SET CHUNK 1 2 IN world $1 IF VERSION 3", [][]byte{[]byte(emptyWorldForm())}},
		{"get area", func() error { _, err := client.GetArea(ctx, "", -1, -2, 3, 4, "id"); return err },
			"GET AREA -1 -2 TO 3 4 FROM world COLUMNS id", nil},
		{"get area around", func() error { _, err := client.GetAreaAround(ctx, "", 1, 2, 3); return err },
			"GET AREA AROUND 1 2 RADIUS 3 FROM world COLUMNS id, temp, solid, h, d, mask, name, blob", nil},
		{"scan", func() error { _, err := client.ScanChunks(ctx, "", nil, 0); return err }, "SCAN CHUNKS FROM world", nil},
		{"scan after", func() error { _, err := client.ScanChunks(ctx, "", &ChunkCoord{CX: -1, CY: 2}, 10); return err },
			"SCAN CHUNKS FROM world AFTER -1 2 LIMIT 10", nil},
		{"flush", func() error { return client.FlushWAL(ctx) }, "FLUSH WAL", nil},
		{"metrics", func() error { _, err := client.Metrics(ctx); return err }, "SHOW METRICS", nil},
		{"tables", func() error { _, err := client.Tables(ctx); return err }, "SHOW TABLES", nil},
		{"describe", func() error { _, err := client.Describe(ctx, "land"); return err }, "DESCRIBE land", nil},
		{
			"create table",
			func() error {
				return client.CreateTable(ctx, "land", TableSpec{
					Columns: []ColumnDef{
						{Name: "id", Type: TypeUint(10), Required: true},
						{Name: "light", Type: TypeUint(4), Default: 15},
						{Name: "sign", Type: TypeText(8), Null: true, Default: "it's"},
						{Name: "h", Type: TypeF32(), Default: float32(1.5)},
						{Name: "mask", Type: TypeBits(3), Default: mask},
						{Name: "blob", Type: TypeBytes(4), Default: []byte{0x0a, 0xff}},
						{Name: "far", Type: TypeF64(), Default: math.Inf(-1)},
						{Name: "flag", Type: TypeBool(), Default: true},
						{Name: "t", Type: TypeInt(8), Default: -3},
					},
					ChunkWidth: 16, ChunkHeight: 8, LargeWidth: 4, LargeHeight: 2,
					Options: TableOptions{DurabilityMode: "fsync-wal", VarMaxChunkBytes: 4096, FeedBufferBytes: 2 << 20, SlotMaxBytes: 4 << 20},
				})
			},
			"CREATE TABLE land (id u10 REQUIRED, light u4 DEFAULT 15, sign text(8) NULL DEFAULT 'it''s', " +
				"h f32 DEFAULT 1.5, mask bits(3) DEFAULT b'101', blob bytes(4) DEFAULT x'0aff', far f64 DEFAULT -inf, " +
				"flag bool DEFAULT TRUE, t i8 DEFAULT -3) CHUNK 16 x 8 LARGE 4 x 2 " +
				"WITH durability_mode = 'fsync-wal', var_max_chunk_bytes = 4096, feed_buffer_bytes = 2097152, slot_max_bytes = 4194304",
			nil,
		},
		{"add column", func() error { return client.AddColumn(ctx, "", ColumnDef{Name: "d2", Type: TypeInt(8), Null: true}) },
			"ALTER TABLE world ADD COLUMN d2 i8 NULL", nil},
		{"drop column", func() error { return client.DropColumn(ctx, "", "d2") }, "ALTER TABLE world DROP COLUMN d2", nil},
		{"rename column", func() error { return client.RenameColumn(ctx, "", "name", "label") },
			"ALTER TABLE world RENAME COLUMN name TO label", nil},
		{"alter type", func() error { return client.AlterColumnType(ctx, "", "id", TypeUint(8), ConvertNone) },
			"ALTER TABLE world ALTER COLUMN id TYPE u8", nil},
		{"alter type using", func() error { return client.AlterColumnType(ctx, "", "name", TypeText(4), ConvertTruncate) },
			"ALTER TABLE world ALTER COLUMN name TYPE text(4) USING TRUNCATE", nil},
		{"set option text", func() error { return client.SetTableOption(ctx, "", "durability_mode", "relaxed") },
			"ALTER TABLE world SET durability_mode = 'relaxed'", nil},
		{"set option number", func() error { return client.SetTableOption(ctx, "", "checkpoint_updates", 64) },
			"ALTER TABLE world SET checkpoint_updates = 64", nil},
		{"set feed limit", func() error { return client.SetTableOption(ctx, "land", "feed_buffer_bytes", 3<<20) },
			"ALTER TABLE land SET feed_buffer_bytes = 3145728", nil},
		{"set slot limit", func() error { return client.SetTableOption(ctx, "land", "slot_max_bytes", 5<<20) },
			"ALTER TABLE land SET slot_max_bytes = 5242880", nil},
		{"drop table", func() error { return client.DropTable(ctx, "land") }, "DROP TABLE land", nil},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if err := testCase.call(); err != nil {
				t.Fatalf("call: %v", err)
			}
			if got := server.lastCommand(t); got != testCase.want {
				t.Fatalf("got  %q\nwant %q", got, testCase.want)
			}
			params := server.lastParams(t)
			if len(params) != len(testCase.params) {
				t.Fatalf("got %d parameters, want %d", len(params), len(testCase.params))
			}
			for i, param := range params {
				if (param == nil) != (testCase.params[i] == nil) || !bytes.Equal(param, testCase.params[i]) {
					t.Fatalf("parameter %d: got %v, want %v", i+1, param, testCase.params[i])
				}
			}
		})
	}
}

func TestClientDefaultTable(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	cases := map[string]struct {
		configure func(*Options)
		want      string
	}{
		"unselected":   {nil, ""},
		"uri path":     {func(o *Options) { o.URI = strings.TrimSuffix(o.URI, "/") + "/terrain" }, "terrain"},
		"option wins":  {func(o *Options) { o.URI += "terrain"; o.Table = "world" }, "world"},
		"option alone": {func(o *Options) { o.Table = "world" }, "world"},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			client := newTestClient(t, server, testCase.configure)
			if got := client.DefaultTable(); got != testCase.want {
				t.Fatalf("got %q, want %q", got, testCase.want)
			}
			if testCase.want == "" {
				if _, err := client.DeleteBlock(t.Context(), "", 0, 0); !errors.Is(err, ErrProtocol) {
					t.Fatal(err)
				}
				return
			}
			if _, err := client.DeleteBlock(t.Context(), "", 0, 0); err != nil {
				t.Fatalf("DeleteBlock: %v", err)
			}
			if got := server.lastCommand(t); got != "DELETE BLOCK 0 0 FROM "+testCase.want {
				t.Fatalf("got %q", got)
			}
			// HELLO does not name the table.
			if got := server.commands()[0]; got != "HELLO 3" {
				t.Fatalf("got %q", got)
			}
		})
	}
}

func TestClientValidatesBeforeSending(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)
	ctx := t.Context()
	// Fetch the schema first, so every case below sends nothing.
	if _, err := client.Schema(ctx, "world"); err != nil {
		t.Fatalf("Schema: %v", err)
	}
	sent := len(server.commands())

	cases := map[string]func() error{
		"multi-line statement": func() error { _, err := client.Do(ctx, "PING\r\nPING"); return err },
		"bare LF":              func() error { _, err := client.Do(ctx, "PING\n"); return err },
		"long statement":       func() error { _, err := client.Do(ctx, "PING "+strings.Repeat("x", 65536)); return err },
		"bad table name":       func() error { _, err := client.DeleteBlock(ctx, "World", 0, 0); return err },
		"injected table name":  func() error { _, err := client.GetBlock(ctx, "world COLUMNS id", 0, 0); return err },
		"bad column name":      func() error { _, err := client.GetBlock(ctx, "world", 0, 0, "id, temp"); return err },
		"empty set":            func() error { _, err := client.SetBlock(ctx, "world", 0, 0, Record{}); return err },
		"u10 too large":        func() error { _, err := client.SetBlock(ctx, "world", 0, 0, Record{"id": 1024}); return err },
		"u10 negative":         func() error { _, err := client.SetBlock(ctx, "world", 0, 0, Record{"id": -1}); return err },
		"i8 too small":         func() error { _, err := client.SetBlock(ctx, "world", 0, 0, Record{"temp": -129}); return err },
		"bool as int":          func() error { _, err := client.SetBlock(ctx, "world", 0, 0, Record{"solid": 1}); return err },
		"f32 out of range":     func() error { _, err := client.SetBlock(ctx, "world", 0, 0, Record{"h": 1e39}); return err },
		"bits wrong width":     func() error { _, err := client.SetBlock(ctx, "world", 0, 0, Record{"mask": NewBits(4)}); return err },
		"text too long": func() error {
			_, err := client.SetBlock(ctx, "world", 0, 0, Record{"name": strings.Repeat("x", 17)})
			return err
		},
		"text not UTF-8":  func() error { _, err := client.SetBlock(ctx, "world", 0, 0, Record{"name": "\xff"}); return err },
		"bytes as string": func() error { _, err := client.SetBlock(ctx, "world", 0, 0, Record{"blob": "ab"}); return err },
		"NULL in a non-NULL column": func() error {
			_, err := client.SetBlock(ctx, "world", 0, 0, Record{"id": nil})
			return err
		},
		"nil raw chunk":   func() error { _, err := client.SetChunkRaw(ctx, "world", 0, 0, nil); return err },
		"negative radius": func() error { _, err := client.GetAreaAround(ctx, "world", 0, 0, -1); return err },
		"negative limit":  func() error { _, err := client.ScanChunks(ctx, "world", nil, -1); return err },
		"no columns":      func() error { return client.CreateTable(ctx, "t", TableSpec{ChunkWidth: 1, ChunkHeight: 1}) },
		"bad default": func() error {
			return client.AddColumn(ctx, "world", ColumnDef{Name: "c", Type: TypeUint(4), Default: 16})
		},
		"bad type":         func() error { return client.AddColumn(ctx, "world", ColumnDef{Name: "c", Type: TypeUint(65)}) },
		"bad option value": func() error { return client.SetTableOption(ctx, "world", "checkpoint_updates", -1) },
	}
	for name, call := range cases {
		t.Run(name, func(t *testing.T) {
			err := call()
			if !errors.Is(err, ErrProtocol) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
			var typed *Error
			if !errors.As(err, &typed) || typed.Phase != PhaseRequest || typed.Command == "" {
				t.Fatalf("got %#v, want a request error naming its command", err)
			}
		})
	}
	if got := server.commands(); len(got) != sent {
		t.Fatalf("the client sent %q", got[sent:])
	}
}

func TestClientRefreshesTheSchemaForAnUnknownColumn(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)
	ctx := t.Context()
	if _, err := client.Schema(ctx, "world"); err != nil {
		t.Fatalf("Schema: %v", err)
	}

	// The column may have been added since the schema was cached: the client
	// asks once more before it gives up.
	_, err := client.SetBlock(ctx, "world", 0, 0, Record{"nope": 1})
	var typed *Error
	if !errors.As(err, &typed) || typed.Phase != PhaseRequest || !strings.Contains(typed.Message, "no column nope") {
		t.Fatalf("got %v, want a request error", err)
	}
	if got := server.commands(); len(got) != 3 || got[2] != "DESCRIBE world" {
		t.Fatalf("got %q, want HELLO and two DESCRIBE", got)
	}
}

func TestClientRejectsBadLoginAndTable(t *testing.T) {
	for _, opts := range []Options{
		{User: "two words"},
		{User: "line\r\nbreak"},
		{User: "Upper"},
		{Password: "no user"},
		{URI: "chunk://:secret@h:1/"},
		{User: "bot", VerifierIterations: 1000},
		{URI: "chunk://h:1/Upper"},
		{Table: "a b"},
	} {
		if _, err := NewClient(opts); !errors.Is(err, ErrConnection) {
			t.Fatalf("NewClient(%+v): got %v, want ErrConnection", opts, err)
		}
	}
}

func TestClientDo(t *testing.T) {
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, command string) {
		switch command {
		case "SET BLOCK 1 1 IN world name = $1, blob = $2":
			writeRaw(conn, testfixture.RespInt(41))
		case "SET BLOCK 1 1 IN world id = 1":
			writeServerError(conn, "ERR VERSION_MISMATCH current=18446744073709551615")
		default:
			genericHandler(s, conn, command)
		}
	}))
	client := newTestClient(t, server, nil)

	reply, err := client.Do(t.Context(), "SET BLOCK 1 1 IN world name = $1, blob = $2", []byte("x"), nil)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if version, ok := reply.Uint64(); !ok || version != 41 {
		t.Fatalf("got %+v", reply)
	}
	if params := server.lastParams(t); len(params) != 2 || string(params[0]) != "x" || params[1] != nil {
		t.Fatalf("got parameters %q", params)
	}

	_, err = client.Do(t.Context(), "SET BLOCK 1 1 IN world id = 1")
	var mismatch *VersionMismatchError
	if !errors.As(err, &mismatch) || mismatch.Current != math.MaxUint64 {
		t.Fatalf("got %v, want a VersionMismatchError", err)
	}
}

func TestClientVersionMismatchIsTyped(t *testing.T) {
	server := newFakeServer(t, respondWithSchema("-ERR VERSION_MISMATCH current=1043\r\n"))
	client := newTestClient(t, server, nil)

	_, err := client.SetBlock(t.Context(), "world", 10, 4, Record{"id": 8}, IfVersion(1042))
	if !errors.Is(err, ErrVersionMismatch) || !errors.Is(err, ErrServer) {
		t.Fatalf("got %v, want ErrVersionMismatch and ErrServer", err)
	}
	var mismatch *VersionMismatchError
	if !errors.As(err, &mismatch) || mismatch.Current != 1043 {
		t.Fatalf("got %v, want the current version 1043", err)
	}
	var typed *Error
	if !errors.As(err, &typed) || typed.ServerCode != CodeVersionMismatch || typed.Command != "SET BLOCK" {
		t.Fatalf("got %#v, want the server error underneath", typed)
	}
	if got := server.lastCommand(t); got != "SET BLOCK 10 4 IN world id = $1 IF VERSION 1042" {
		t.Fatalf("got %q", got)
	}
}

func TestClientMalformedVersionMismatchIsProtocolError(t *testing.T) {
	server := newFakeServer(t, respondWith("-ERR VERSION_MISMATCH current=soon\r\n"))
	client := newTestClient(t, server, nil)

	_, err := client.DeleteBlock(t.Context(), "world", 0, 0, IfVersion(1))
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v, want ErrProtocol", err)
	}
}

func TestClientGetBlockDecodesEveryType(t *testing.T) {
	values := testfixture.RespArray(
		testfixture.RespInt(1023), testfixture.RespInt(-128), testfixture.RespBool(true), ",1.5\r\n", ",-inf\r\n",
		testfixture.RespBulk("\x05"), testfixture.RespBulk("it's"), testfixture.RespBulk("\x00\r\n"),
	)
	server := newFakeServer(t, respondWithSchema(values))
	client := newTestClient(t, server, nil)

	record, err := client.GetBlock(t.Context(), "world", 0, 0)
	if err != nil {
		t.Fatalf("GetBlock: %v", err)
	}
	mask, _ := ParseBits("101")
	want := Record{
		"id": uint64(1023), "temp": int64(-128), "solid": true, "h": float32(1.5), "d": math.Inf(-1),
		"mask": mask, "name": "it's", "blob": []byte{0, '\r', '\n'},
	}
	if fmt.Sprint(record) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", record, want)
	}
	if record["mask"].(Bits).String() != "101" {
		t.Fatalf("got mask %v", record["mask"])
	}
}

func TestClientGetBlockAbsentAndNull(t *testing.T) {
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, command string) {
		if strings.Contains(command, "BLOCK 1 1") {
			writeRaw(conn, testfixture.RespArray(testfixture.RespNull, testfixture.RespNull))
			return
		}
		genericHandler(s, conn, command)
	}))
	client := newTestClient(t, server, nil)

	record, err := client.GetBlock(t.Context(), "world", 0, 0)
	if err != nil || record != nil {
		t.Fatalf("got %v, %v; want an absent block", record, err)
	}
	record, err = client.GetBlock(t.Context(), "world", 1, 1, "temp", "name")
	if err != nil || len(record) != 2 || record["temp"] != nil || record["name"] != nil {
		t.Fatalf("got %v, %v; want two NULL values", record, err)
	}
}

func TestClientRejectsRepliesThatDoNotFitTheSchema(t *testing.T) {
	cases := map[string]string{
		"u10 out of range": testfixture.RespArray(testfixture.RespInt(1024)),
		"text as integer":  testfixture.RespArray(testfixture.RespInt(1)),
		"too few values":   testfixture.RespArray(),
		"not an array":     testfixture.RespInt(1),
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, command string) {
				if commandOf(command) == "GET BLOCK" {
					writeRaw(conn, reply)
					return
				}
				genericHandler(s, conn, command)
			}))
			client := newTestClient(t, server, nil)
			column := "id"
			if name == "text as integer" {
				column = "name"
			}
			if _, err := client.GetBlock(t.Context(), "world", 0, 0, column); !errors.Is(err, ErrProtocol) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
			// One retry with a fresh schema, then the error.
			describes := 0
			for _, command := range server.commands() {
				if commandOf(command) == "DESCRIBE" {
					describes++
				}
			}
			if describes != 2 {
				t.Fatalf("got %d DESCRIBE, want 2", describes)
			}
		})
	}
}

// schemaServer answers DESCRIBE with the current columns of a table whose
// column h a test can change.
type schemaServer struct {
	mu       sync.Mutex
	hType    string
	version  int64
	describe int
	sets     int
}

func (s *schemaServer) handle(_ *fakeServer, conn net.Conn, command string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch commandOf(command) {
	case "HELLO":
		answerHello(conn, command)
	case "DESCRIBE":
		s.describe++
		writeRaw(conn, describeReply("world", s.version, []string{
			testfixture.FakeColumn(1, "id", "u10", false, false, testfixture.RespNull),
			testfixture.FakeColumn(2, "h", s.hType, false, false, testfixture.RespNull),
		}))
	case "SET BLOCK":
		s.sets++
		if s.hType == "f64" && strings.Contains(command, "h = $") && s.describe == 1 {
			writeServerError(conn, "ERR INVALID_ARGUMENT $1 for column h (f64) must be 8 bytes, got 4")
			return
		}
		writeRaw(conn, testfixture.RespInt(9))
	case "ALTER TABLE":
		writeSimple(conn, "OK")
	default:
		writeServerError(conn, "ERR SYNTAX unexpected")
	}
}

func TestClientSetBlockRetriesOnceAfterAWrongSize(t *testing.T) {
	fake := &schemaServer{hType: "f32", version: 1}
	server := newFakeServer(t, fake.handle)
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	if _, err := client.SetBlock(ctx, "world", 0, 0, Record{"h": 1.5}); err != nil {
		t.Fatalf("SetBlock: %v", err)
	}
	// Another client widens h to f64; this client's schema is now stale.
	fake.mu.Lock()
	fake.hType, fake.version = "f64", 2
	fake.mu.Unlock()

	version, err := client.SetBlock(ctx, "world", 0, 0, Record{"h": 2.5})
	if err != nil || version != 9 {
		t.Fatalf("got %d, %v; want the retried write's version", version, err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.describe != 2 || fake.sets != 3 {
		t.Fatalf("got %d DESCRIBE and %d SET BLOCK, want 2 and 3", fake.describe, fake.sets)
	}
	if params := server.lastParams(t); len(params) != 1 || len(params[0]) != 8 {
		t.Fatalf("got parameters %v, want one f64", params)
	}
}

func TestClientSetChunkReencodesAfterASchemaMismatch(t *testing.T) {
	var mu sync.Mutex
	schemaVersion := int64(1)
	describes, sets := 0, 0
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, command string) {
		mu.Lock()
		defer mu.Unlock()
		switch commandOf(command) {
		case "DESCRIBE":
			describes++
			writeRaw(conn, describeReply("world", schemaVersion, worldColumns))
		case "SET CHUNK":
			sets++
			params := s.params[len(s.params)-1]
			if got := int64(binary.LittleEndian.Uint64(params[0][16:])); got != schemaVersion {
				writeServerError(conn, fmt.Sprintf("ERR SCHEMA_MISMATCH current=%d the chunk was encoded for schema version %d", schemaVersion, got))
				return
			}
			writeRaw(conn, testfixture.RespInt(5))
		}
	}))
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	schema, err := client.Schema(ctx, "world")
	if err != nil {
		t.Fatalf("Schema: %v", err)
	}
	chunk := NewChunk(schema)
	chunk.SetBlock(0, 0, Record{"id": 1, "name": "n"})
	form, _ := EncodeChunk(schema, chunk)

	// Another client changes the table: the cached schema is version 1, the
	// table's version 2.
	mu.Lock()
	schemaVersion = 2
	mu.Unlock()
	version, err := client.SetChunk(ctx, "world", 0, 0, chunk)
	if err != nil || version != 5 {
		t.Fatalf("got %d, %v; want the re-encoded write's version", version, err)
	}
	mu.Lock()
	if describes != 2 || sets != 2 {
		t.Fatalf("got %d DESCRIBE and %d SET CHUNK, want 2 and 2", describes, sets)
	}
	mu.Unlock()

	// A raw form is sent as it is.
	_, err = client.SetChunkRaw(ctx, "world", 0, 0, form)
	var mismatch *SchemaMismatchError
	if !errors.As(err, &mismatch) || mismatch.Current != 2 || !errors.Is(err, ErrSchemaMismatch) || !errors.Is(err, ErrServer) {
		t.Fatalf("got %v, want a SchemaMismatchError at version 2", err)
	}
	if errors.Is(err, ErrVersionMismatch) {
		t.Fatalf("got %v, want it not to match ErrVersionMismatch", err)
	}
}

func TestClientDropsTheConnectionWhenTheServerCloses(t *testing.T) {
	cases := []struct {
		name   string
		reply  string
		params bool
		closes bool
	}{
		{"unkeyed framing error", "ERR PROTOCOL line too long", false, true},
		{"no table with parameters", "ERR NO_TABLE table 'x' does not exist", true, false},
		{"syntax with parameters", "ERR SYNTAX column 5: a parameter is $ followed by its number", true, false},
		{"invalid argument with parameters", "ERR INVALID_ARGUMENT the table has no column x", true, false},
		{"no table without parameters", "ERR NO_TABLE table 'x' does not exist", false, false},
		{"wrong size", "ERR INVALID_ARGUMENT $1 for column a (u8) must be 8 bytes, got 1", true, false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, command string) {
				if command == "PING" {
					writeSimple(conn, "PONG")
					return
				}
				// The server answers without closing; the client must not
				// rely on it.
				writeServerError(conn, testCase.reply)
			}))
			client := newTestClient(t, server, nil)
			var params [][]byte
			statement := "DELETE BLOCK 0 0 FROM x"
			if testCase.params {
				statement, params = "SET BLOCK 0 0 IN x a = $1", [][]byte{{1}}
			}
			if _, err := client.Do(t.Context(), statement, params...); !errors.Is(err, ErrServer) {
				t.Fatalf("got %v, want the server error", err)
			}
			if err := client.Ping(t.Context()); err != nil {
				t.Fatalf("Ping: %v", err)
			}
			want := 1
			if testCase.closes {
				want = 2
			}
			if got := server.acceptedConns(); got != want {
				t.Fatalf("got %d connections, want %d", got, want)
			}
		})
	}
}

func TestClientForgetsSchemaAfterTableStatements(t *testing.T) {
	fake := &schemaServer{hType: "f32", version: 1}
	server := newFakeServer(t, fake.handle)
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	describes := func() int {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return fake.describe
	}
	if _, err := client.Schema(ctx, "world"); err != nil {
		t.Fatalf("Schema: %v", err)
	}
	if _, err := client.Schema(ctx, "world"); err != nil || describes() != 1 {
		t.Fatalf("got %v and %d DESCRIBE, want the cached schema", err, describes())
	}
	if err := client.AlterColumnType(ctx, "world", "h", TypeF64(), ConvertNone); err != nil {
		t.Fatalf("AlterColumnType: %v", err)
	}
	if _, err := client.Schema(ctx, "world"); err != nil || describes() != 2 {
		t.Fatalf("got %v and %d DESCRIBE, want a fresh schema after ALTER", err, describes())
	}
	if _, err := client.Do(ctx, "alter table world set checkpoint_updates = 1"); err != nil {
		t.Fatalf("Do: %v", err)
	}
	if _, err := client.Schema(ctx, "world"); err != nil || describes() != 3 {
		t.Fatalf("got %v and %d DESCRIBE, want a fresh schema after ALTER through Do", err, describes())
	}
	if _, err := client.Describe(ctx, "world"); err != nil || describes() != 4 {
		t.Fatalf("got %v and %d DESCRIBE, want Describe to ask the server", err, describes())
	}
}

func TestClientSchemaIsParsedAndCopied(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)

	schema, err := client.Schema(t.Context(), "land")
	if err != nil {
		t.Fatalf("Schema: %v", err)
	}
	if schema.Table != "land" || schema.Version != 1 || len(schema.Columns) != 8 || schema.ChunkWidth != 2 ||
		schema.ChunkHeight != 2 || schema.LargeWidth != 8 || schema.LargeHeight != 8 {
		t.Fatalf("got %+v", schema)
	}
	want := TableOptions{
		DurabilityMode: "relaxed", CheckpointUpdates: 256, CheckpointWalBytes: 1 << 20,
		WalGroupCommitUpdates: 8, CheckpointCompression: "none", VarMaxChunkBytes: 1 << 20,
		FeedBufferBytes: 64 << 20, SlotMaxBytes: 1 << 30,
	}
	if schema.Options != want {
		t.Fatalf("got options %+v", schema.Options)
	}
	id, _ := schema.Column("id")
	h, _ := schema.Column("h")
	mask, _ := schema.Column("mask")
	if id.ID != 1 || mask.ID != 6 || id.Type != TypeUint(10) || !id.Required || id.Null || id.Default != nil ||
		h.Default != float32(1.5) || mask.Type != TypeBits(3) || !mask.Null {
		t.Fatalf("got columns %+v", schema.Columns)
	}
	schema.Columns[0].Name = "changed"
	again, _ := client.Schema(t.Context(), "land")
	if again.Columns[0].Name != "id" {
		t.Fatal("changing a returned schema changed the cache")
	}
}

func TestClientPipelinedRepliesKeepOrder(t *testing.T) {
	// Each GET BLOCK x is answered with x, in arrival order, while up to 8
	// requests are in flight.
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, command string) {
		if commandOf(command) == "DESCRIBE" {
			writeRaw(conn, describeReply("world", 1, []string{testfixture.FakeColumn(1, "v", "i64", false, false, testfixture.RespNull)}))
			return
		}
		writeRaw(conn, testfixture.RespArray(":"+strings.Fields(command)[2]+"\r\n"))
	}))
	client := newTestClient(t, server, func(o *Options) { o.PipelineDepth = 8 })

	var group sync.WaitGroup
	for i := range 64 {
		group.Add(1)
		go func() {
			defer group.Done()
			record, err := client.GetBlock(t.Context(), "world", int64(i), 0)
			if err != nil || record["v"] != int64(i) {
				t.Errorf("block %d: got %v, %v", i, record, err)
			}
		}()
	}
	group.Wait()
	if got := server.acceptedConns(); got != 1 {
		t.Fatalf("got %d connections, want 1", got)
	}
}

func TestClientCommandTimeoutDropsConnection(t *testing.T) {
	var answer bool
	var mu sync.Mutex
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, _ string) {
		mu.Lock()
		respond := answer
		mu.Unlock()
		if respond {
			writeSimple(conn, "PONG")
		}
	}))
	client := newTestClient(t, server, func(o *Options) { o.CommandTimeout = 100 * time.Millisecond })

	err := client.Ping(t.Context())
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v, want ErrTimeout", err)
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want a client-side timeout rather than caller cancellation", err)
	}

	// The stream cannot be resynchronized after an abandoned request, so the
	// client drops the socket and the next call reconnects.
	mu.Lock()
	answer = true
	mu.Unlock()

	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after timeout: %v", err)
	}
	if got := server.acceptedConns(); got != 2 {
		t.Fatalf("got %d connections, want 2", got)
	}
}

func TestClientContextCancellation(t *testing.T) {
	server := newFakeServer(t, withHello(func(*fakeServer, net.Conn, string) {}))
	client := newTestClient(t, server, nil)

	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	err := client.Ping(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want it to wrap context.Canceled", err)
	}
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v, want it to also match ErrTimeout", err)
	}
}

func TestClientReconnectsAfterServerClosesConnection(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)

	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	server.dropConnections()

	// The first call after the drop may fail on the dead socket; the one after
	// it must succeed on a fresh connection.
	_ = client.Ping(t.Context())
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after reconnect: %v", err)
	}
	if got := server.acceptedConns(); got < 2 {
		t.Fatalf("got %d connections, want the client to have reconnected", got)
	}
}

func TestClientInFlightRequestsFailWhenConnectionDrops(t *testing.T) {
	server := newFakeServer(t, withHello(func(s *fakeServer, _ net.Conn, _ string) {
		go s.dropConnections()
	}))
	client := newTestClient(t, server, nil)

	if err := client.Ping(t.Context()); !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v, want ErrConnection", err)
	}
}

// The framing refusal retires the connection before the reader sees EOF.
func TestClientReconnectsAfterAClosingErrorReply(t *testing.T) {
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, statement string) {
		if commandOf(statement) == "SET BLOCK" {
			writeServerError(conn, "ERR PROTOCOL reason=parameter_frame_limit frame exceeds its bound")
			_ = conn.Close()
			return
		}
		genericHandler(s, conn, statement)
	}))
	client := newTestClient(t, server, nil)
	if _, err := client.Do(t.Context(), "SET BLOCK 0 0 IN world nope = $1", []byte{1}); !IsCode(err, CodeProtocol) {
		t.Fatalf("got %v, want PROTOCOL", err)
	}
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after closing error: %v", err)
	}
	if got := server.acceptedConns(); got != 2 {
		t.Fatalf("got %d connections, want 2", got)
	}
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
	server := newFakeServer(t, withHello(genericHandler))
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
	if got := server.acceptedConns(); got != 2 {
		t.Fatalf("got %d connections, want 2", got)
	}
}

func TestClientReconnectsWhenTheConnectionDiesBeforeUse(t *testing.T) {
	// The server answers HELLO and hangs up immediately, so the connection is
	// already dead by the time the client finishes connecting and would publish
	// it. Each attempt must still dial a fresh socket instead of getting stuck
	// on the dead one.
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, command string) {
		if verbOf(command) == "HELLO" {
			answerHello(conn, command)
			_ = conn.Close()
		}
	})

	client, err := NewClient(Options{URI: server.uri(""), CommandTimeout: time.Second})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	const attempts = 3
	for range attempts {
		if err := client.Ping(t.Context()); !errors.Is(err, ErrConnection) {
			t.Fatalf("got %v, want ErrConnection", err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	if got := server.acceptedConns(); got < attempts {
		t.Fatalf("got %d connections for %d attempts, want one per attempt", got, attempts)
	}
}

func TestClientReconnectsAfterAnIdleConnectionIsDropped(t *testing.T) {
	// The server hangs up without reading anything, which is what a client sees
	// when a connection is reaped while idle.
	server := newClosingFakeServer(t)

	client, err := NewClient(Options{URI: server.uri(""), CommandTimeout: time.Second})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	const attempts = 3
	for range attempts {
		if err := client.Ping(t.Context()); !errors.Is(err, ErrConnection) {
			t.Fatalf("got %v, want ErrConnection", err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	if got := server.acceptedConns(); got < attempts {
		t.Fatalf("got %d connections for %d attempts, want one per attempt", got, attempts)
	}
}

func TestClientCloseIsIdempotentAndFinal(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)

	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := client.Ping(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestClientPipelinesUpToDepth(t *testing.T) {
	const depth = 4
	requests := make(chan net.Conn, depth*2)
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, _ string) {
		requests <- conn
	}))
	client := newTestClient(t, server, func(o *Options) { o.PipelineDepth = depth })

	results := make(chan error, depth)
	for range depth {
		go func() { results <- client.Ping(t.Context()) }()
	}

	conns := make([]net.Conn, 0, depth)
	for range depth {
		select {
		case conn := <-requests:
			conns = append(conns, conn)
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d requests reached the server", len(conns), depth)
		}
	}

	for _, conn := range conns {
		writeSimple(conn, "PONG")
	}
	for range depth {
		if err := <-results; err != nil {
			t.Fatalf("Ping: %v", err)
		}
	}

	// One socket carried all of them.
	if got := server.acceptedConns(); got != 1 {
		t.Fatalf("got %d connections, want 1", got)
	}
}

func TestClientDefaultsToOneRequestInFlight(t *testing.T) {
	requests := make(chan net.Conn, 4)
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, _ string) {
		requests <- conn
	}))
	client := newTestClient(t, server, nil)

	for range 3 {
		go func() { _ = client.Ping(t.Context()) }()
	}

	conn := <-requests
	select {
	case <-requests:
		t.Fatal("a second request reached the server while one was still in flight")
	case <-time.After(200 * time.Millisecond):
	}

	writeSimple(conn, "PONG")
}

func TestClientConcurrentUseIsSerialized(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)

	var group sync.WaitGroup
	for i := range 16 {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := client.SetBlock(t.Context(), "world", int64(i), 0, Record{"id": i}); err != nil {
				t.Errorf("SetBlock: %v", err)
			}
			if _, err := client.GetBlock(t.Context(), "world", int64(i), 0); err != nil {
				t.Errorf("GetBlock: %v", err)
			}
		}()
	}
	group.Wait()

	if got := server.acceptedConns(); got != 1 {
		t.Fatalf("got %d connections, want 1", got)
	}
}

func TestConnectReportsDialFailure(t *testing.T) {
	// Bind and immediately release a port so nothing is listening on it.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	address := listener.Addr().String()
	_ = listener.Close()

	_, err = Connect(t.Context(), Options{URI: "chunk://tok:secret@" + address + "/"})
	if !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v, want ErrConnection", err)
	}
}

func TestNewClientRejectsBadOptions(t *testing.T) {
	if _, err := NewClient(Options{URI: "http://host/"}); !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v, want ErrConnection", err)
	}
	if _, err := NewClient(Options{Port: 70000}); !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v, want ErrConnection", err)
	}
}

func TestClientOptionResolution(t *testing.T) {
	cases := []struct {
		name string
		opts Options
		want URI
	}{
		{
			name: "defaults",
			opts: Options{},
			want: URI{Scheme: "chunk", Host: defaultHost, Port: DefaultPort, Path: "/"},
		},
		{
			name: "uri",
			opts: Options{URI: "chunks://bot:pw@example.test:9000/terrain"},
			want: URI{Scheme: "chunks", Secure: true, Host: "example.test", Port: 9000, User: "bot", Password: "pw", Path: "/terrain"},
		},
		{
			name: "explicit fields win over uri",
			opts: Options{URI: "chunk://bot:pw@example.test:9000/", Host: "other.test", Port: 1, User: "admin", Password: "override", Table: "world"},
			want: URI{Scheme: "chunk", Host: "other.test", Port: 1, User: "admin", Password: "override", Path: "/world"},
		},
		{
			name: "tls option upgrades a chunk uri",
			opts: Options{URI: "chunk://example.test:9000/", TLS: true},
			want: URI{Scheme: "chunks", Secure: true, Host: "example.test", Port: 9000, Path: "/"},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			client, err := NewClient(testCase.opts)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			if got := client.URI(); got != testCase.want {
				t.Fatalf("got %+v, want %+v", got, testCase.want)
			}
		})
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

func TestClientLostReplyIsAnUnknownOutcome(t *testing.T) {
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, command string) {
		switch commandOf(command) {
		case "SET BLOCK":
			_ = conn.Close()
		case "PING":
			// No reply: the command timeout ends the call.
		default:
			genericHandler(s, conn, command)
		}
	}))
	client := newTestClient(t, server, func(o *Options) { o.CommandTimeout = 200 * time.Millisecond })
	var typed *Error
	_, err := client.Do(t.Context(), "SET BLOCK 0 0 IN world id = 1")
	if !errors.As(err, &typed) || typed.RetryClass != RetryUnknownOutcome || !errors.Is(err, ErrConnection) ||
		typed.Command != "SET BLOCK" || !strings.Contains(err.Error(), "the outcome is unknown") {
		t.Fatalf("lost connection: %v", err)
	}
	err = client.Ping(t.Context())
	if !errors.As(err, &typed) || typed.RetryClass != RetryUnknownOutcome || !errors.Is(err, ErrTimeout) {
		t.Fatalf("command timeout: %v", err)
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
			server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, statement string) {
				switch commandOf(statement) {
				case "HELLO":
					writeRaw(conn, foundationHelloReply())
				case "SET BLOCK":
					// The reply waits until the PING behind it arrived.
					mu.Lock()
					pending = conn
					mu.Unlock()
					close(received)
				case "PING":
					mu.Lock()
					if pending == conn {
						writeServerError(conn, reply)
						_ = conn.Close()
						pending = nil
						mu.Unlock()
						return
					}
					mu.Unlock()
					writeSimple(conn, "PONG")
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
			if got := server.acceptedConns(); got != 2 {
				t.Fatalf("got %d connections, want 2", got)
			}
		})
	}
}

func TestTerminalReplyCodesAndReasons(t *testing.T) {
	for _, tc := range []struct {
		command, code, reason string
		closes                bool
	}{
		{"HELLO", CodeProtocol, "hello_required", true},
		{"AUTH", CodeProtocol, "auth_without_hello", true},
		{"HELLO", CodeProtocol, "hello_parameter_limit", true},
		{"HELLO", CodeProtocol, "hello_timeout", true},
		{"HELLO", CodeBusy, "handshake_limit", true},
		{"AUTH", CodeAuthFailed, "auth_failure_limit", true},
		{"HELLO", CodeRateLimited, "auth_ban", true},
		{"PING", CodeAuthRequired, "user_dropped", true},
		{"PING", CodeProtocol, "request_line_limit", true},
		{"SET BLOCK", CodeBusy, "request_line_budget", true},
		{"SET BLOCK", CodeBusy, "input_budget", true},
		{"SET BLOCK", CodeProtocol, "aggregate_input_limit", true},
		{"SET BLOCK", CodeInvalidArgument, "statement_parameter_limit", true},
		{"SET BLOCK", CodeProtocol, "statement_parameter_limit", true},
		{"SET BLOCK", CodeProtocol, "parameter_frame_limit", true},
		{"SET BLOCK", CodeProtocol, "parameter_framing", true},
		{"SET BLOCK", CodeProtocol, "parameter_timeout", true},
		{"KILL", CodeBusy, "closing_reply_budget", true},
		{"SET BLOCK", CodeCancelled, "connection_killed", true},
		{"BACKUP STREAM", CodeInvalidArgument, "backup_stream_pipeline", true},
		{"WATCH", CodeProtocol, "watch_protocol", true},
		{"WATCH", CodeNoTable, "watch_access_lost", true},
		{"WATCH", CodePermissionDenied, "watch_access_lost", true},
		{"WATCH", CodeNoTable, "watch_table_dropped", true},
		{"WATCH", CodeInternal, "watch_feed_failed", true},
		{"WATCH", CodeInternal, "slot_watch_failed", true},
		{"WATCH", CodeNoTable, "slot_watch_failed", true},
		{"WATCH", CodeOutOfRange, "slot_watch_failed", true},
		{"WATCH", CodeOutcomeUnknown, "slot_watch_failed", true},
		{"WATCH", CodeSlotLost, "slot_watch_failed", true},
		{"WATCH", CodeTimeout, "ack_timeout", true},
		{"WATCH", CodeKilled, "slot_takeover", true},
		{"HELLO", CodeProtocol, "", false},
		{"HELLO", CodeProtocol, "protocol", false},
		{"SET BLOCK", CodeProtocol, "", true},
		{"SET BLOCK", CodeProtocol, "protocol", true},
		{"SET BLOCK", CodeProtocol, "future_reason", false},
		{"WATCH", CodeKilled, "", true},
		{"WATCH", CodeKilled, "killed", true},
		{"SHOW CONNECTIONS", CodeBusy, "reply_budget", false},
		{"SET BLOCK", CodeInvalidArgument, "invalid_argument", false},
		{"SET BLOCK", CodeInvalidArgument, "", false},
		{"SET BLOCK", CodeSyntax, "", false},
		{"SET BLOCK", CodeCancelled, "cancelled", false},
		{"SET BLOCK", CodeCancelled, "", false},
		{"SET BLOCK", CodeBusy, "connection_killed", false},
		{"SET BLOCK", CodeBusy, "", false},
	} {
		t.Run(tc.command+"/"+tc.code+"/"+tc.reason, func(t *testing.T) {
			line := "-ERR " + tc.code
			if tc.reason != "" {
				line += " reason=" + tc.reason
			}
			reply := readOne(t, line+" changed diagnostic text\r\n")
			if got := terminalReply(tc.command, reply); got != tc.closes {
				t.Fatalf("closes = %t, want %t", got, tc.closes)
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

func TestTerminalReplyIgnoresAggregateLimitDiagnostic(t *testing.T) {
	for _, prefix := range []string{"", "reason=invalid_argument "} {
		r := readOne(t, "-ERR INVALID_ARGUMENT "+prefix+"the parameters of one statement take at most 67117056 bytes together\r\n")
		if terminalReply("SET CHUNK", r) {
			t.Fatal("diagnostic changed connection classification")
		}
	}
}

func TestSelfKillUsesStructuredReplyReason(t *testing.T) {
	for _, tc := range []struct {
		command, reason string
		killed, closes  bool
	}{
		{"KILL", "self_kill", true, true},
		{"KILL", "self_kill", false, false},
		{"KILL", "", true, false},
		{selfKillCommand, "", true, true},
		{selfKillCommand, "future", true, false},
		{"PING", "self_kill", true, false},
	} {
		fields := []string{"killed", testfixture.RespBool(tc.killed), "future", testfixture.RespNull}
		if tc.reason != "" {
			fields = append(fields, "reason", testfixture.RespBulk(tc.reason))
		}
		if got := terminalReply(tc.command, readOne(t, testfixture.RespMap(fields...))); got != tc.closes {
			t.Fatalf("%+v: closes = %t", tc, got)
		}
	}
}

func TestKillConnectionKeepsSocketForOtherTargets(t *testing.T) {
	killed := testfixture.RespMap("killed", testfixture.RespBool(true))
	refused := testfixture.RespMap("killed", testfixture.RespBool(false))
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		switch line {
		case "KILL CONNECTION 2":
			writeRaw(conn, killed)
		case "KILL CONNECTION 1":
			writeRaw(conn, refused)
		case "PING":
			writeSimple(conn, "PONG")
		default:
			t.Errorf("unexpected request: %s", line)
		}
	}))
	client := newTestClient(t, server, nil)
	for _, id := range []uint64{2, 1} {
		if ok, err := client.KillConnection(t.Context(), id); err != nil || ok != (id == 2) {
			t.Fatalf("kill %d: %t, %v", id, ok, err)
		}
		if err := client.Ping(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if got := server.acceptedConns(); got != 1 {
		t.Fatalf("non-closing KILL replies used %d sockets", got)
	}
}

func TestUnknownOutcomeMarksOnlyLostRequestsThatMayApply(t *testing.T) {
	lost := connectionErrorf("", nil, "connection closed: EOF")
	marked, ok := unknownOutcome(lost, "SET BLOCK").(*Error)
	if !ok || marked.RetryClass != RetryUnknownOutcome || marked.Command != "SET BLOCK" || lost.RetryClass != "" {
		t.Fatalf("got %+v; the original is %+v", marked, lost)
	}
	for _, err := range []*Error{
		connectionErrorf("SET BLOCK", errNotExecuted, "the server closed the connection"),
		protocolErrorf("PING", "malformed reply"),
		newError(KindServer, PhaseResponse, "PING", "busy", nil),
	} {
		if got := unknownOutcome(err, "PING"); got != error(err) {
			t.Errorf("%v was marked: %v", err, got)
		}
	}
	for command, want := range map[string]bool{"HELLO": false, "AUTH": false, "BEGIN": false, "ROLLBACK": false, "COMMIT": true, "SET BLOCK": true, "PING": true} {
		if got := mayApply(command, false); got != want {
			t.Errorf("%s outside a transaction: got %v", command, got)
		}
	}
	if mayApply("SET BLOCK", true) || !mayApply("COMMIT", true) {
		t.Error("inside a transaction only COMMIT may apply")
	}
}

func TestClientDoesNotRerunWithAnUnchangedSchema(t *testing.T) {
	var mu sync.Mutex
	describes, sets := 0, 0
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, command string) {
		mu.Lock()
		defer mu.Unlock()
		switch commandOf(command) {
		case "DESCRIBE":
			describes++
			writeRaw(conn, describeReply("world", 1, []string{
				testfixture.FakeColumn(1, "id", "u10", false, false, testfixture.RespNull),
				testfixture.FakeColumn(2, "h", "f32", false, false, testfixture.RespNull),
			}))
		case "SET BLOCK":
			sets++
			writeServerError(conn, "ERR INVALID_ARGUMENT reason=invalid_argument h is out of range")
		}
	}))
	client := newTestClient(t, server, nil)
	if _, err := client.SetBlock(t.Context(), "world", 0, 0, Record{"h": 1.5}); !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("got %v, want INVALID_ARGUMENT", err)
	}
	mu.Lock()
	defer mu.Unlock()
	// The schema is fetched again, and the same version runs nothing again.
	if describes != 2 || sets != 1 {
		t.Fatalf("got %d DESCRIBE and %d SET BLOCK, want 2 and 1", describes, sets)
	}
}

func TestClientHelloKeepsAKeyedProtocolError(t *testing.T) {
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, _ string) {
		writeServerError(conn, "ERR PROTOCOL reason=hello_required expected HELLO 3")
	})
	_, err := Connect(t.Context(), Options{URI: server.uri("")})
	if !IsCode(err, CodeProtocol) || strings.Contains(err.Error(), "older chunkdb protocol") {
		t.Fatalf("got %v, want the server's PROTOCOL error", err)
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
			server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, statement string) {
				switch commandOf(statement) {
				case "DESCRIBE":
					width, version := "text(16)", int64(1)
					if s.acceptedConns() == 2 {
						width, version = "text(1)", 2
					}
					columns := []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespNull)}
					column := testfixture.FakeColumn(2, "n", width, false, false, testfixture.RespNull)
					if tc.command == "SET BLOCK" {
						columns = append(columns, column)
					}
					desc := describeReply("world", version, columns)
					if tc.command == "SET CHUNK" {
						desc = strings.Replace(desc, "%6\r\n", "%7\r\n", 1) + testfixture.RespBulk("chunk_columns") + testfixture.RespArray(column)
					}
					writeRaw(conn, desc)
				case tc.command:
					if string(s.paramsOf(conn)[0]) == "too long" {
						// The older server repeats the code as its reason.
						if tc.command == "SET CHUNK" {
							writeServerError(conn, "ERR PROTOCOL reason=protocol frame overflow")
						} else {
							writeServerError(conn, "ERR PROTOCOL reason=parameter_frame_limit frame overflow")
						}
						_ = conn.Close()
						return
					}
					writeRaw(conn, testfixture.RespInt(7))
				}
			}))
			c := newTestClient(t, server, nil)
			if _, err := tc.write(c, t.Context(), "too long"); !IsCode(err, CodeProtocol) {
				t.Fatalf("first write: %v", err)
			}
			if got := server.commands(); len(got) != 3 || c.cachedSchema("world") != nil {
				t.Fatalf("refused write retried or retained the schema: %v", got)
			}
			if version, err := tc.write(c, t.Context(), "x"); err != nil || version != 7 {
				t.Fatalf("write with a fresh schema: %d, %v", version, err)
			}
			if got := server.commands(); len(got) != 6 || got[4] != "DESCRIBE world" || server.acceptedConns() != 2 {
				t.Fatalf("next write did not reconnect and describe: %v", got)
			}
		})
	}
}

func TestPipelinedReplySurvivesARejectedPublishWrite(t *testing.T) {
	// With a raised unparsed-parameter budget, the server can drain an
	// unknown column's frames and return a nonterminal INVALID_ARGUMENT
	// even above the old client cutoff, including the PUBLISH allowance.
	const oldPublishCutoff = 67117056 + maxFeedMessageBytes
	message := []byte("event")
	body := make([]byte, oldPublishCutoff+1-len(message))
	published := make(chan struct{})
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, line string) {
		switch commandOf(line) {
		case "PING":
			writeSimple(conn, "PONG")
		case "SET BLOCK":
			if strings.Contains(line, "PUBLISH") {
				frames := s.paramsOf(conn)
				if len(frames) != 2 || len(frames[0])+len(frames[1]) <= oldPublishCutoff {
					t.Error("publish request did not cross the old cutoff")
				}
				close(published)
				return
			}
			writeRaw(conn, "-ERR INVALID_ARGUMENT reason=invalid_argument the table has no column missing; use DESCRIBE world to check column names\r\n"+testfixture.RespInt(7))
		}
	}))
	c := newTestClient(t, server, func(opts *Options) {
		opts.PipelineDepth = 2
		opts.CommandTimeout = -1
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	first := make(chan error, 1)
	go func() {
		_, err := c.Do(ctx, "SET BLOCK 0 0 IN world missing = $1 PUBLISH 'world.updated' $2", body, message)
		first <- err
	}()
	select {
	case <-published:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	reply, err := c.Do(ctx, "SET BLOCK 1 0 IN world id = 2")
	if version, ok := reply.Uint64(); err != nil || !ok || version != 7 {
		t.Fatalf("later write got %+v, %v", reply, err)
	}
	if err := <-first; !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("published write: %v", err)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if server.acceptedConns() != 1 {
		t.Fatal("normal write rejection retired the connection")
	}
}

func connectionRow(id string) string {
	return testfixture.RespMap("id", id, "user", testfixture.RespNull, "peer", testfixture.RespBulk("127.0.0.1:42"), "state", testfixture.RespBulk("idle"), "statement", testfixture.RespNull, "future", testfixture.RespArray())
}

func TestConnectionControlsWire(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, command string) {
		switch command {
		case "SHOW CONNECTIONS":
			writeRaw(conn, testfixture.RespArray(connectionRow("(18446744073709551615\r\n")))
		case "CANCEL 18446744073709551615":
			writeRaw(conn, testfixture.RespMap("cancelled", testfixture.RespBool(false)))
		case "KILL CONNECTION 18446744073709551615":
			writeRaw(conn, testfixture.RespMap("killed", testfixture.RespBool(true)))
		case "CANCEL 1":
			writeRaw(conn, testfixture.RespMap("cancelled", testfixture.RespBool(true)))
		case "KILL CONNECTION 1":
			writeRaw(conn, testfixture.RespMap("killed", testfixture.RespBool(false)))
		default:
			t.Errorf("unexpected request %q", command)
			writeSimple(conn, "unexpected")
		}
	}))
	c := newTestClient(t, server, nil)
	rows, err := c.ShowConnections(t.Context())
	if err != nil || len(rows) != 1 || rows[0].ID != math.MaxUint64 || rows[0].User != nil || rows[0].Statement != nil || rows[0].State != "idle" {
		t.Fatal(rows, err)
	}
	if yes, err := c.Cancel(t.Context(), math.MaxUint64); err != nil || yes {
		t.Fatal(yes, err)
	}
	if yes, err := c.KillConnection(t.Context(), math.MaxUint64); err != nil || !yes {
		t.Fatal(yes, err)
	}
	if yes, err := c.Cancel(t.Context(), 1); err != nil || !yes {
		t.Fatal(yes, err)
	}
	if yes, err := c.KillConnection(t.Context(), 1); err != nil || yes {
		t.Fatal(yes, err)
	}
	if _, err := c.Cancel(t.Context(), 0); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	pool, err := ConnectPool(t.Context(), PoolOptions{Options: Options{URI: server.uri("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if rows, err := pool.ShowConnections(t.Context()); err != nil || len(rows) != 1 || rows[0].ID != math.MaxUint64 {
		t.Fatal(rows, err)
	}
	if yes, err := pool.Cancel(t.Context(), math.MaxUint64); err != nil || yes {
		t.Fatal(yes, err)
	}
	if yes, err := pool.KillConnection(t.Context(), math.MaxUint64); err != nil || !yes {
		t.Fatal(yes, err)
	}
}

func TestConnectionControlReplyValidation(t *testing.T) {
	valid := connectionRow(testfixture.RespInt(1))
	for _, wire := range []string{testfixture.RespMap(), testfixture.RespArray(testfixture.RespNull), testfixture.RespArray(connectionRow(testfixture.RespInt(0))), testfixture.RespArray(connectionRow("(18446744073709551616\r\n")), testfixture.RespArray(valid, valid), testfixture.RespArray(testfixture.RespMap("id", testfixture.RespInt(1), "user", testfixture.RespNull, "peer", testfixture.RespBulk("peer"), "state", testfixture.RespInt(1), "statement", testfixture.RespNull))} {
		reply := readOne(t, wire)
		if _, err := parseConnections(reply); !errors.Is(err, ErrProtocol) {
			t.Fatal(wire, err)
		}
	}
	for _, field := range []string{"cancelled", "killed"} {
		server := newFakeServer(t, respondWith(testfixture.RespMap(field, testfixture.RespInt(1))))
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
		server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, statement string) {
			expected := "HELLO 3 WITH statement_timeout_ms = 0"
			if value == uint64(86400000) {
				expected = "HELLO 3 WITH statement_timeout_ms = 86400000"
			}
			if statement != expected {
				t.Errorf("%s", statement)
			}
			writeRaw(conn, helloReply)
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
		reply := readOne(t, testfixture.RespMap("options", testfixture.RespMap("statement_timeout_ms", value)))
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
			rows, err := parseConnections(readOne(t, testfixture.RespArray(frame, connectionRow(testfixture.RespInt(2)))))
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

func TestConnectionGuidanceTLSMismatch(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(2 * time.Second))
		// Read the client's TLS record before closing, so unread input cannot
		// turn the intended plaintext response into a TCP reset.
		var header [5]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return
		}
		if _, err := io.ReadFull(conn, make([]byte, binary.BigEndian.Uint16(header[3:]))); err != nil {
			return
		}
		conn.Write([]byte("plain listener\r\n"))
	}()
	_, err = Connect(t.Context(), Options{URI: "chunks://" + listener.Addr().String() + "/", ConnectTimeout: 2 * time.Second})
	<-done
	var record tls.RecordHeaderError
	if !errors.Is(err, ErrTLS) || !errors.As(err, &record) || !strings.Contains(err.Error(), "TLS listener") || !strings.Contains(err.Error(), "trusted CA") {
		t.Fatal(err)
	}
}

func TestConnectionGuidancePlainHelloClosed(t *testing.T) {
	s := newFakeServer(t, func(_ *fakeServer, conn net.Conn, _ string) { conn.Close() })
	_, err := Connect(t.Context(), Options{URI: s.uri("")})
	if !errors.Is(err, ErrConnection) || !errors.Is(err, io.EOF) || !strings.Contains(err.Error(), "chunk:// needs a plain listener") || !strings.Contains(err.Error(), "chunks:// needs TLS") {
		t.Fatal(err)
	}
}

func TestTypedServerErrorsPreserveGuidance(t *testing.T) {
	for _, tc := range []struct {
		keys, right, table string
	}{
		{"right=WRITE table=world", "WRITE", "world"},
		{"right=MANAGES%20USERS table=", "MANAGES USERS", ""},
	} {
		const message = "denied; ask an administrator to grant this right"
		err := replyError(PhaseResponse, "SET BLOCK", readOne(t, "-ERR PERMISSION_DENIED reason=permission_denied "+tc.keys+" "+message+"\r\n"))
		var permission *PermissionDeniedError
		var underlying *Error
		if !errors.As(err, &permission) || !errors.As(err, &underlying) || !errors.Is(err, ErrPermissionDenied) || permission.Right != tc.right || permission.Table != tc.table || underlying.ServerMessage != message || !strings.Contains(err.Error(), "ask an administrator") {
			t.Fatal(err)
		}
	}
	err := replyError(PhaseResponse, "SET CHUNK", Reply{Kind: ReplyError, Code: CodeSchemaMismatch, Message: "current=7 schema changed; DESCRIBE the table and re-encode the chunk"})
	var schema *SchemaMismatchError
	if !errors.As(err, &schema) || schema.Current != 7 || !errors.Is(err, ErrSchemaMismatch) || !strings.Contains(err.Error(), "re-encode the chunk") {
		t.Fatal(err)
	}
}

func TestConnectionGuidanceUserWithoutPassword(t *testing.T) {
	for _, opts := range []Options{{URI: "chunk://admin@127.0.0.1:4242/"}, {User: "admin"}} {
		_, err := NewClient(opts)
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "user admin has no password") || !strings.Contains(err.Error(), "chunk://admin:PASSWORD@host:4242/") {
			t.Errorf("NewClient(%+v) = %v", opts, err)
		}
	}
}

func TestUnknownColumnGuidance(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)
	_, err := client.SetBlock(t.Context(), "world", 0, 0, Record{"colour": 1})
	if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "table world has no column colour; Describe lists its columns") {
		t.Fatal(err)
	}
	schema := worldSchema()
	form, err := EncodeChunk(schema, NewChunk(schema))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeChunk(schema, form, "colour"); err == nil || !strings.Contains(err.Error(), "has no column colour; Describe lists its columns") {
		t.Fatal(err)
	}
}

func TestConnectionGuidanceUserWithoutPasswordKeepsTLS(t *testing.T) {
	for _, opts := range []Options{{URI: "chunks://admin@127.0.0.1:4242/"}, {User: "admin", TLS: true}} {
		_, err := NewClient(opts)
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "chunks://admin:PASSWORD@host:4242/") {
			t.Errorf("NewClient(%+v) = %v", opts, err)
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

func TestPermissionDeniedUsesStructuredScope(t *testing.T) {
	for _, tc := range []struct {
		wire, right, table string
		rights             []string
	}{
		{
			"-ERR PERMISSION_DENIED reason=watch_access_lost right=MANAGES%20USERS table= MONITOR or ADMIN on *, and MANAGES USERS for a watch that shows users\r\n",
			"MANAGES USERS", "", []string{"MANAGES USERS"},
		},
		{
			"-ERR PERMISSION_DENIED right=MANAGES%20USERS%20or%20%28BACKUP%20and%20ADMIN%29 table=* authorization syntax can change\r\n",
			"MANAGES USERS or (BACKUP and ADMIN)", "*", []string{"MANAGES USERS", "(BACKUP and ADMIN)"},
		},
		{
			"-ERR PERMISSION_DENIED right=MANAGES%20USERS%20or%20ADMIN%20on%20*%20or%20%28BACKUP%20and%20ADMIN%20on%20table%29 table=land authorization syntax can change\r\n",
			"MANAGES USERS or ADMIN on * or (BACKUP and ADMIN on table)", "land", []string{"MANAGES USERS", "ADMIN on *", "(BACKUP and ADMIN on table)"},
		},
		{
			"-ERR PERMISSION_DENIED MONITOR or ADMIN on *, and MANAGES USERS for a watch that shows users; ask an administrator\r\n",
			"", "", nil,
		},
		{
			"-ERR PERMISSION_DENIED MONITOR or ADMIN on *; ask an administrator\r\n",
			"", "", nil,
		},
	} {
		err := replyError(PhaseResponse, "WATCH", readOne(t, tc.wire))
		var denied *PermissionDeniedError
		if !errors.Is(err, ErrPermissionDenied) || !errors.As(err, &denied) ||
			denied.Right != tc.right || denied.Table != tc.table || !slices.Equal(denied.Rights, tc.rights) {
			t.Fatalf("%s: got %+v", tc.wire, denied)
		}
		if tc.right == "" && !strings.Contains(err.Error(), "ask an administrator") {
			t.Fatalf("lost server guidance: %v", err)
		}
	}
}

func TestMalformedPermissionScopeRetainsServerError(t *testing.T) {
	const message = "permission refused; ask an administrator"
	for _, keys := range []string{
		"right=READ%20or%20or%20WRITE table=world",
		"right=READ%20or%20%28WRITE table=world",
		"right=READ%29 table=world",
		"right=READ%20and%20%28%29 table=world",
		"right=READ%20or%20 table=world",
		"right=READ table=not%20a%20table",
	} {
		err := replyError(PhaseResponse, "GET BLOCK", readOne(t, "-ERR PERMISSION_DENIED "+keys+" "+message+"\r\n"))
		var denied *PermissionDeniedError
		var underlying *Error
		if !errors.As(err, &denied) || !errors.As(err, &underlying) || !errors.Is(err, ErrPermissionDenied) ||
			denied.Right != "" || denied.Table != "" || denied.Rights != nil ||
			underlying.ServerMessage != message || len(underlying.ServerKeys) != 2 || err.Error() != underlying.Error() {
			t.Fatalf("%s: got %+v", keys, err)
		}
	}
}

func newTestPool(t *testing.T, server *fakeServer, configure func(*PoolOptions)) *Pool {
	t.Helper()

	opts := PoolOptions{
		Options: Options{
			URI:            server.uri(""),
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

func TestPoolReusesOneConnectionWhenSequential(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	pool := newTestPool(t, server, nil)

	for range 5 {
		if err := pool.Ping(t.Context()); err != nil {
			t.Fatalf("Ping: %v", err)
		}
	}
	if got := server.acceptedConns(); got != 1 {
		t.Fatalf("got %d connections, want 1", got)
	}
}

func TestPoolWarmsMinConnections(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	newTestPool(t, server, func(o *PoolOptions) {
		o.MaxConnections = 4
		o.MinConnections = 3
	})

	if got := server.acceptedConns(); got != 3 {
		t.Fatalf("got %d connections, want 3 warm connections", got)
	}
}

func TestPoolWarmFailureIsReported(t *testing.T) {
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, _ string) {
		writeServerError(conn, "ERR AUTH_FAILED invalid user or password")
	})

	_, err := ConnectPool(t.Context(), PoolOptions{
		Options:        Options{URI: server.uri("bot:wrong")},
		MaxConnections: 2,
		MinConnections: 1,
	})
	if !errors.Is(err, ErrAuth) {
		t.Fatalf("got %v, want ErrAuth", err)
	}
}

func TestPoolRunsUpToMaxConnectionsConcurrently(t *testing.T) {
	const maxConnections = 3

	requests := make(chan net.Conn, maxConnections*2)
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, _ string) {
		requests <- conn
	}))
	pool := newTestPool(t, server, func(o *PoolOptions) { o.MaxConnections = maxConnections })

	results := make(chan error, maxConnections)
	for range maxConnections {
		go func() { results <- pool.Ping(t.Context()) }()
	}

	conns := make([]net.Conn, 0, maxConnections)
	for range maxConnections {
		select {
		case conn := <-requests:
			conns = append(conns, conn)
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d requests reached the server", len(conns), maxConnections)
		}
	}
	if got := server.acceptedConns(); got != maxConnections {
		t.Fatalf("got %d connections, want %d", got, maxConnections)
	}

	for _, conn := range conns {
		writeSimple(conn, "PONG")
	}
	for range maxConnections {
		if err := <-results; err != nil {
			t.Fatalf("Ping: %v", err)
		}
	}
}

func TestPoolAcquireTimesOutWhenSaturated(t *testing.T) {
	release := make(chan struct{})
	leased := make(chan struct{})
	server := newFakeServer(t, withHello(genericHandler))
	pool := newTestPool(t, server, func(o *PoolOptions) {
		o.MaxConnections = 1
		o.AcquireTimeout = 100 * time.Millisecond
	})

	go func() {
		_ = pool.WithClient(t.Context(), func(context.Context, *Client) error {
			close(leased)
			<-release
			return nil
		})
	}()
	<-leased

	err := pool.Ping(t.Context())
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v, want ErrTimeout", err)
	}
	if !strings.Contains(err.Error(), "pool acquire timeout") {
		t.Fatalf("got %q, want a pool acquire timeout message", err)
	}

	close(release)
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after the lease was returned: %v", err)
	}
}

func TestPoolRecoversCapacityAfterTransportFailure(t *testing.T) {
	// The server drops the connection instead of answering PING, then behaves
	// normally, so the pool must discard the broken client and still be able to
	// open a replacement within its one-connection ceiling.
	var dropped bool
	var mu sync.Mutex
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, _ string) {
		mu.Lock()
		first := !dropped
		dropped = true
		mu.Unlock()

		if first {
			_ = conn.Close()
			return
		}
		writeSimple(conn, "PONG")
	}))
	pool := newTestPool(t, server, func(o *PoolOptions) {
		o.MaxConnections = 1
		o.AcquireTimeout = 500 * time.Millisecond
	})

	if err := pool.Ping(t.Context()); !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v, want ErrConnection", err)
	}
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after the failure: %v", err)
	}
}

func TestPoolWithClientPropagatesCallbackError(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	pool := newTestPool(t, server, nil)

	sentinel := errors.New("callback failed")
	if err := pool.WithClient(t.Context(), func(context.Context, *Client) error {
		return sentinel
	}); !errors.Is(err, sentinel) {
		t.Fatalf("got %v, want the callback error", err)
	}

	// A non-transport failure must not cost the pool its connection.
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if got := server.acceptedConns(); got != 1 {
		t.Fatalf("got %d connections, want the client to have been reused", got)
	}
}

func TestPoolReturnsLeaseWhenTheCallbackPanics(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	pool := newTestPool(t, server, func(o *PoolOptions) {
		o.MaxConnections = 1
		o.AcquireTimeout = 500 * time.Millisecond
	})

	func() {
		defer func() { _ = recover() }()
		_ = pool.WithClient(t.Context(), func(context.Context, *Client) error {
			panic("callback panicked")
		})
	}()

	// The lease must have been returned, or this acquire would time out.
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after a panicking callback: %v", err)
	}
	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestPoolCloseWaitsForLeases(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	pool := newTestPool(t, server, nil)

	leased := make(chan struct{})
	release := make(chan struct{})
	leaseDone := make(chan struct{})
	go func() {
		defer close(leaseDone)
		_ = pool.WithClient(context.Background(), func(context.Context, *Client) error {
			close(leased)
			<-release
			return nil
		})
	}()
	<-leased

	closed := make(chan error, 1)
	go func() { closed <- pool.Close() }()

	select {
	case <-closed:
		t.Fatal("Close returned while a client was still leased")
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	<-leaseDone

	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after the lease was released")
	}
}

func TestPoolClosedRejectsOperations(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	pool := newTestPool(t, server, nil)

	if err := pool.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := pool.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := pool.Ping(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
}

func TestPoolConcurrentMixedOperations(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	pool := newTestPool(t, server, func(o *PoolOptions) { o.MaxConnections = 4 })

	var group sync.WaitGroup
	for i := range 32 {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := pool.SetBlock(t.Context(), "world", int64(i), 0, Record{"id": i}); err != nil {
				t.Errorf("SetBlock: %v", err)
				return
			}
			if _, err := pool.GetBlock(t.Context(), "world", int64(i), 0); err != nil {
				t.Errorf("GetBlock: %v", err)
			}
		}()
	}
	group.Wait()

	if got := server.acceptedConns(); got > 4 {
		t.Fatalf("got %d connections, want at most 4", got)
	}
}

func TestNewPoolRejectsBadOptions(t *testing.T) {
	cases := map[string]PoolOptions{
		"zero max":         {MaxConnections: 0},
		"negative max":     {MaxConnections: -1},
		"negative min":     {MaxConnections: 2, MinConnections: -1},
		"min above max":    {MaxConnections: 2, MinConnections: 3},
		"invalid endpoint": {Options: Options{URI: "http://host/"}, MaxConnections: 1},
	}

	for name, opts := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := NewPool(opts); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestPoolMirrorsClientCommands(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	pool := newTestPool(t, server, func(o *PoolOptions) { o.Table = "world" })
	ctx := t.Context()
	chunk := NewChunk(&Schema{Table: "world", ChunkWidth: 1, ChunkHeight: 1, Columns: []Column{{Name: "id", Type: TypeUint(8)}}})

	cases := []struct {
		name string
		call func() error
		want string
	}{
		{"do", func() error { _, err := pool.Do(ctx, "PING"); return err }, "PING"},
		{"ping", func() error { return pool.Ping(ctx) }, "PING"},
		{"get block", func() error { _, err := pool.GetBlock(ctx, "", 1, 2, "id"); return err }, "GET BLOCK 1 2 FROM world COLUMNS id"},
		{"set block", func() error { _, err := pool.SetBlock(ctx, "", 1, 2, Record{"id": 3}); return err }, "SET BLOCK 1 2 IN world id = $1"},
		{"delete block", func() error { _, err := pool.DeleteBlock(ctx, "", 1, 2, IfVersion(4)); return err },
			"DELETE BLOCK 1 2 FROM world IF VERSION 4"},
		{"get chunk", func() error { _, err := pool.GetChunk(ctx, "", 1, 2); return err },
			"GET CHUNK 1 2 FROM world COLUMNS id, temp, solid, h, d, mask, name, blob"},
		{"get chunk raw", func() error { _, err := pool.GetChunkRaw(ctx, "", 1, 2, "id"); return err }, "GET CHUNK 1 2 FROM world COLUMNS id"},
		{"set chunk raw", func() error { _, err := pool.SetChunkRaw(ctx, "", 1, 2, []byte(emptyWorldForm())); return err }, "SET CHUNK 1 2 IN world $1"},
		{"get area", func() error { _, err := pool.GetArea(ctx, "", 1, 2, 3, 4, "id"); return err }, "GET AREA 1 2 TO 3 4 FROM world COLUMNS id"},
		{"get area around", func() error { _, err := pool.GetAreaAround(ctx, "", 1, 2, 3, "id"); return err },
			"GET AREA AROUND 1 2 RADIUS 3 FROM world COLUMNS id"},
		{"scan", func() error { _, err := pool.ScanChunks(ctx, "", nil, 10); return err }, "SCAN CHUNKS FROM world LIMIT 10"},
		{"describe", func() error { _, err := pool.Describe(ctx, ""); return err }, "DESCRIBE world"},
		{"tables", func() error { _, err := pool.Tables(ctx); return err }, "SHOW TABLES"},
		{"flush", func() error { return pool.FlushWAL(ctx) }, "FLUSH WAL"},
		{"metrics", func() error { _, err := pool.Metrics(ctx); return err }, "SHOW METRICS"},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if err := testCase.call(); err != nil {
				t.Fatalf("call: %v", err)
			}
			if got := server.lastCommand(t); got != testCase.want {
				t.Fatalf("got %q, want %q", got, testCase.want)
			}
		})
	}

	// SetChunk encodes with the pool client's schema of the table, which has
	// other columns than the chunk.
	if _, err := pool.SetChunk(ctx, "", 1, 2, chunk); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v, want a request error", err)
	}
}

// boundServerFinal plays the server side of a login bound with binding: it
// checks the client-final message and returns the server signature.
func boundServerFinal(t *testing.T, login scramLogin, binding scramBinding, final string) string {
	t.Helper()
	fake := &fakeLogin{user: rfcUser, password: rfcPassword}
	serverFirst := "r=" + rfcClientNonce + fakeServerNonce + ",s=" + base64.StdEncoding.EncodeToString([]byte("fake-salt-16byte")) + ",i=4096"
	attribute := "c=" + base64.StdEncoding.EncodeToString(append([]byte(binding.header()), binding.data...))
	signature, ok := fake.check(login.firstBare, serverFirst, attribute, final)
	if !ok {
		t.Fatalf("the server refused client-final %q with %s", final, attribute)
	}
	return signature
}

func TestScramChannelBinding(t *testing.T) {
	serverFirst := "r=" + rfcClientNonce + fakeServerNonce + ",s=" + base64.StdEncoding.EncodeToString([]byte("fake-salt-16byte")) + ",i=4096"
	data := bytes.Repeat([]byte{0xa5}, 32)
	cases := []struct {
		binding scramBinding
		first   string
		c       string
	}{
		{scramBinding{}, "n,,", "c=biws"},
		{scramBinding{kind: "tls-exporter", data: data}, "p=tls-exporter,,",
			"c=" + base64.StdEncoding.EncodeToString(append([]byte("p=tls-exporter,,"), data...))},
		{scramBinding{kind: "tls-server-end-point", data: data}, "p=tls-server-end-point,,",
			"c=" + base64.StdEncoding.EncodeToString(append([]byte("p=tls-server-end-point,,"), data...))},
	}
	finals := make(map[string]bool)
	signatures := make(map[string]bool)
	for _, testCase := range cases {
		login := newScramLogin(rfcUser, rfcClientNonce, testCase.binding)
		if got, want := login.clientFirst(), testCase.first+"n=user,r="+rfcClientNonce; got != want {
			t.Fatalf("got client-first %q, want %q", got, want)
		}
		answer, err := login.clientFinal(rfcPassword, serverFirst)
		final, signature := answer.message, answer.serverSignature
		if err != nil {
			t.Fatalf("clientFinal: %v", err)
		}
		if !strings.HasPrefix(final, testCase.c+",r="+rfcClientNonce+fakeServerNonce+",p=") {
			t.Fatalf("got client-final %q, want it to start with %s", final, testCase.c)
		}
		// The proof and the server signature cover the c= attribute.
		if want := boundServerFinal(t, login, testCase.binding, final); signature != want {
			t.Fatalf("got server signature %q, want %q", signature, want)
		}
		finals[final], signatures[signature] = true, true
	}
	if len(finals) != len(cases) || len(signatures) != len(cases) {
		t.Fatalf("got %d proofs and %d signatures for %d bindings", len(finals), len(signatures), len(cases))
	}

	// Other binding data gives another proof.
	login := newScramLogin(rfcUser, rfcClientNonce, scramBinding{kind: "tls-exporter", data: data})
	answer, _ := login.clientFinal(rfcPassword, serverFirst)
	final := answer.message
	other := scramBinding{kind: "tls-exporter", data: bytes.Repeat([]byte{0x5a}, 32)}
	attribute := "c=" + base64.StdEncoding.EncodeToString(append([]byte(other.header()), other.data...))
	if _, ok := (&fakeLogin{user: rfcUser, password: rfcPassword}).check(login.firstBare, serverFirst, attribute, final); ok {
		t.Fatal("a login bound to other data was accepted")
	}
}

func TestChannelBindingOptions(t *testing.T) {
	cases := []struct {
		opts Options
		want ChannelBinding
		err  string
	}{
		{Options{URI: "chunks://bot:pw@127.0.0.1/"}, ChannelBindingAuto, ""},
		{Options{URI: "chunk://127.0.0.1/", ChannelBinding: ChannelBindingAuto}, ChannelBindingAuto, ""},
		{Options{URI: "chunks://bot:pw@127.0.0.1/", ChannelBinding: ChannelBindingOff}, ChannelBindingOff, ""},
		{Options{URI: "chunks://bot:pw@127.0.0.1/", ChannelBinding: ChannelBindingRequire}, ChannelBindingRequire, ""},
		{Options{URI: "chunk://bot:pw@127.0.0.1/", TLS: true, ChannelBinding: ChannelBindingRequire}, ChannelBindingRequire, ""},
		{Options{URI: "chunk://bot:pw@127.0.0.1/", ChannelBinding: ChannelBindingRequire}, "", "needs TLS"},
		{Options{URI: "chunks://127.0.0.1/", ChannelBinding: ChannelBindingRequire}, "", "needs a user"},
		{Options{URI: "chunks://bot:pw@127.0.0.1/", ChannelBinding: "AUTO"}, "", `invalid ChannelBinding "AUTO"`},
		{Options{URI: "chunks://bot:pw@127.0.0.1/", ChannelBinding: "y"}, "", `invalid ChannelBinding "y"`},
	}
	for _, testCase := range cases {
		resolved, err := resolveOptions(testCase.opts)
		if testCase.err != "" {
			if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), testCase.err) {
				t.Fatalf("%+v: got %v, want an ErrConnection saying %q", testCase.opts, err, testCase.err)
			}
			continue
		}
		if err != nil || resolved.channelBinding != testCase.want {
			t.Fatalf("%+v: got %q, %v, want %q", testCase.opts, resolved.channelBinding, err, testCase.want)
		}
	}

	// require over plain TCP fails before the client connects.
	server := newFakeServer(t, withHello(genericHandler))
	_, err := Connect(t.Context(), Options{URI: server.uri("bot:secret"), ChannelBinding: ChannelBindingRequire})
	if !errors.Is(err, ErrConnection) || server.acceptedConns() != 0 {
		t.Fatalf("got %v and %d connections, want an option error before connecting", err, server.acceptedConns())
	}
}

func TestServerEndPointHash(t *testing.T) {
	for algorithm, want := range map[x509.SignatureAlgorithm]int{
		x509.MD5WithRSA: sha256.Size, x509.SHA1WithRSA: sha256.Size, x509.ECDSAWithSHA1: sha256.Size, x509.DSAWithSHA1: sha256.Size,
		x509.SHA256WithRSA: sha256.Size, x509.SHA256WithRSAPSS: sha256.Size, x509.ECDSAWithSHA256: sha256.Size,
		x509.SHA384WithRSA: sha512.Size384, x509.SHA384WithRSAPSS: sha512.Size384, x509.ECDSAWithSHA384: sha512.Size384,
		x509.SHA512WithRSA: sha512.Size, x509.SHA512WithRSAPSS: sha512.Size, x509.ECDSAWithSHA512: sha512.Size,
		x509.PureEd25519: 0, x509.MD2WithRSA: 0, x509.UnknownSignatureAlgorithm: 0,
	} {
		newHash := serverEndPointHash(algorithm)
		if got := 0; newHash != nil {
			got = newHash().Size()
			if got != want {
				t.Fatalf("%s: got a %d-byte hash, want %d", algorithm, got, want)
			}
		} else if want != 0 {
			t.Fatalf("%s: got no hash, want %d bytes", algorithm, want)
		}
	}
}

// tlsPair runs a TLS handshake between a client trusting caPEM and a server
// with certificate, capped at maxVersion, and returns both ends.
func tlsPair(t *testing.T, certificate tls.Certificate, caPEM []byte, maxVersion uint16) (client, server *tls.Conn) {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{certificate}, MaxVersion: maxVersion})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	accepted := make(chan *tls.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			accepted <- nil
			return
		}
		serverConn := conn.(*tls.Conn)
		_ = serverConn.Handshake()
		accepted <- serverConn
	}()
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(caPEM)
	client, err = tls.Dial("tcp", listener.Addr().String(), &tls.Config{RootCAs: roots})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	server = <-accepted
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	return client, server
}

func TestChannelBindingOf(t *testing.T) {
	certificate, caPEM := testfixture.EcdsaCertificate(t)

	t.Run("TLS 1.3 uses tls-exporter", func(t *testing.T) {
		client, server := tlsPair(t, certificate, caPEM, tls.VersionTLS13)
		binding, err := channelBindingOf(ChannelBindingAuto, client)
		if err != nil {
			t.Fatalf("channelBindingOf: %v", err)
		}
		state := server.ConnectionState()
		want, _ := state.ExportKeyingMaterial("EXPORTER-Channel-Binding", nil, 32)
		if binding.kind != "tls-exporter" || binding.header() != "p=tls-exporter,," || !bytes.Equal(binding.data, want) {
			t.Fatalf("got %s %x, want tls-exporter %x", binding.kind, binding.data, want)
		}
		if required, err := channelBindingOf(ChannelBindingRequire, client); err != nil || !bytes.Equal(required.data, want) {
			t.Fatalf("require: got %x, %v", required.data, err)
		}
	})

	t.Run("TLS 1.2 uses tls-server-end-point", func(t *testing.T) {
		client, _ := tlsPair(t, certificate, caPEM, tls.VersionTLS12)
		binding, err := channelBindingOf(ChannelBindingAuto, client)
		if err != nil {
			t.Fatalf("channelBindingOf: %v", err)
		}
		want := sha256.Sum256(certificate.Certificate[0])
		if binding.kind != "tls-server-end-point" || binding.header() != "p=tls-server-end-point,," || !bytes.Equal(binding.data, want[:]) {
			t.Fatalf("got %s %x, want tls-server-end-point %x", binding.kind, binding.data, want)
		}
	})

	t.Run("off and plain TCP are not bound", func(t *testing.T) {
		client, _ := tlsPair(t, certificate, caPEM, tls.VersionTLS13)
		plain, other := net.Pipe()
		t.Cleanup(func() { _ = plain.Close(); _ = other.Close() })
		for _, check := range []struct {
			mode ChannelBinding
			conn net.Conn
		}{{ChannelBindingOff, client}, {ChannelBindingAuto, plain}, {ChannelBindingOff, plain}} {
			if binding, err := channelBindingOf(check.mode, check.conn); err != nil || binding.kind != "" || binding.header() != "n,," {
				t.Fatalf("%s: got %+v, %v, want n,,", check.mode, binding, err)
			}
		}
		if _, err := channelBindingOf(ChannelBindingRequire, plain); !errors.Is(err, ErrTLS) {
			t.Fatalf("require over plain TCP: got %v, want ErrTLS", err)
		}
	})

	t.Run("Ed25519 on TLS 1.2 has no tls-server-end-point", func(t *testing.T) {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("generate key: %v", err)
		}
		edCertificate, edPEM := testfixture.TestCertificate(t, key)
		client, _ := tlsPair(t, edCertificate, edPEM, tls.VersionTLS12)
		_, err = channelBindingOf(ChannelBindingAuto, client)
		if !errors.Is(err, ErrTLS) || !strings.Contains(err.Error(), "TLS 1.3") || !strings.Contains(err.Error(), "ChannelBinding to off") {
			t.Fatalf("got %v, want an ErrTLS naming TLS 1.3 and turning channel binding off", err)
		}
		if binding, err := channelBindingOf(ChannelBindingOff, client); err != nil || binding.kind != "" {
			t.Fatalf("off: got %+v, %v", binding, err)
		}
	})
}

func TestClientBoundLogin(t *testing.T) {
	certificate, caPEM := testfixture.EcdsaCertificate(t)
	cases := []struct {
		name       string
		maxVersion uint16
		mode       ChannelBinding
		header     string
	}{
		{"TLS 1.3", tls.VersionTLS13, "", "p=tls-exporter,,"},
		{"TLS 1.2", tls.VersionTLS12, ChannelBindingRequire, "p=tls-server-end-point,,"},
		{"off", tls.VersionTLS13, ChannelBindingOff, "n,,"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			login := &fakeLogin{user: "bot", password: "secret", certificate: certificate.Certificate[0]}
			server := newTLSFakeServer(t, &tls.Config{Certificates: []tls.Certificate{certificate}, MaxVersion: testCase.maxVersion},
				login.handler(genericHandler))
			client := newTestClient(t, server, func(o *Options) {
				o.URI, o.TLS, o.CA, o.ChannelBinding = server.uri("bot:secret"), true, caPEM, testCase.mode
			})
			if err := client.Ping(t.Context()); err != nil {
				t.Fatalf("Ping: %v", err)
			}
			server.mu.Lock()
			first, final := string(server.params[0][0]), string(server.params[1][0])
			server.mu.Unlock()
			if !strings.HasPrefix(first, testCase.header+"n=bot,r=") {
				t.Fatalf("got client-first %q, want %s", first, testCase.header)
			}
			if testCase.header == "n,," && !strings.HasPrefix(final, "c=biws,") {
				t.Fatalf("got client-final %q, want c=biws", final)
			}
		})
	}

	// No tls-server-end-point for an Ed25519 certificate on TLS 1.2: the
	// client sends nothing and does not fall back to an unbound login.
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	edCertificate, edPEM := testfixture.TestCertificate(t, key)
	server := newTLSFakeServer(t, &tls.Config{Certificates: []tls.Certificate{edCertificate}, MaxVersion: tls.VersionTLS12},
		(&fakeLogin{user: "bot", password: "secret"}).handler(genericHandler))
	_, err = Connect(t.Context(), Options{URI: server.uri("bot:secret"), TLS: true, CA: edPEM, ConnectTimeout: 2 * time.Second})
	if !errors.Is(err, ErrTLS) || !strings.Contains(err.Error(), "TLS 1.3") {
		t.Fatalf("got %v, want ErrTLS naming TLS 1.3", err)
	}
	if got := server.commands(); len(got) != 0 {
		t.Fatalf("got statements %q, want none", got)
	}
	waitForFinishedConns(t, server, 1)
}

func TestClientHelloKeepsChannelBindingAuthRequired(t *testing.T) {
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, _ string) {
		writeServerError(conn, "ERR AUTH_REQUIRED reason=channel_binding this server takes only logins bound to their TLS connection")
	})
	_, err := Connect(t.Context(), Options{URI: server.uri("bot:secret")})
	var typed *Error
	if !errors.Is(err, ErrAuth) || errors.Is(err, ErrProtocol) || !errors.As(err, &typed) ||
		typed.ServerCode != CodeAuthRequired || typed.Metadata.Reason != "channel_binding" {
		t.Fatalf("got %v, want the server's AUTH_REQUIRED reason=channel_binding", err)
	}
}

// The SCRAM-SHA-256 example of RFC 7677, section 3.
const (
	rfcUser        = "user"
	rfcPassword    = "pencil"
	rfcClientNonce = "rOprNGfwEbeRWgbNEkqO"
	rfcServerFirst = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
	rfcClientFinal = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
	rfcSignature   = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
)

func TestScramRFC7677(t *testing.T) {
	login := newScramLogin(rfcUser, rfcClientNonce, scramBinding{})
	if got := login.clientFirst(); got != "n,,n=user,r=rOprNGfwEbeRWgbNEkqO" {
		t.Fatalf("got client-first %q", got)
	}
	answer, err := login.clientFinal(rfcPassword, rfcServerFirst)
	final, signature := answer.message, answer.serverSignature
	if err != nil {
		t.Fatalf("clientFinal: %v", err)
	}
	if final != rfcClientFinal {
		t.Fatalf("got client-final %q, want %q", final, rfcClientFinal)
	}
	if signature != rfcSignature {
		t.Fatalf("got server signature %q, want %q", signature, rfcSignature)
	}
	// The verifier parameters a rotation reuses are those of the server-first.
	if salt, _ := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ=="); !bytes.Equal(answer.salt, salt) || answer.iterations != 4096 {
		t.Fatalf("got salt %x and %d iterations", answer.salt, answer.iterations)
	}

	// Another password gives another proof.
	if other, err := login.clientFinal("pencil2", rfcServerFirst); err != nil || other.message == rfcClientFinal {
		t.Fatalf("got %q, %v", other.message, err)
	}
}

func TestScramRejectsBadServerFirst(t *testing.T) {
	login := newScramLogin(rfcUser, rfcClientNonce, scramBinding{})
	for name, serverFirst := range map[string]string{
		"empty":            "",
		"missing parts":    "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==",
		"reordered":        "s=W22ZaJ0SNY7soEsUEjb6gQ==,r=rOprNGfwEbeRWgbNEkqOabc,i=4096",
		"foreign nonce":    "r=abc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
		"unchanged nonce":  "r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
		"bad salt":         "r=rOprNGfwEbeRWgbNEkqOabc,s=***,i=4096",
		"empty salt":       "r=rOprNGfwEbeRWgbNEkqOabc,s=,i=4096",
		"bad iterations":   "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=x",
		"too few rounds":   "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4095",
		"too many rounds":  "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=1000001",
		"huge rounds":      "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4294967296",
		"negative rounds":  "r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=-4096",
		"mandatory extras": "m=ext,r=rOprNGfwEbeRWgbNEkqOabc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := login.clientFinal(rfcPassword, serverFirst); !errors.Is(err, ErrProtocol) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
		})
	}
}

func TestScramNonce(t *testing.T) {
	first, err := newScramNonce()
	if err != nil {
		t.Fatalf("newScramNonce: %v", err)
	}
	second, _ := newScramNonce()
	raw, err := base64.StdEncoding.DecodeString(first)
	if err != nil || len(raw) < 18 || first == second || strings.Contains(first, ",") {
		t.Fatalf("got nonces %q and %q", first, second)
	}
}

var verifierPattern = regexp.MustCompile(`^SCRAM-SHA-256\$(\d+):([A-Za-z0-9+/=]+)\$([A-Za-z0-9+/=]+):([A-Za-z0-9+/=]+)$`)

// parseVerifier splits a verifier into its iterations, salt, StoredKey and
// ServerKey.
func parseVerifier(t *testing.T, verifier string) (int, []byte, []byte, []byte) {
	t.Helper()
	parts := verifierPattern.FindStringSubmatch(verifier)
	if parts == nil {
		t.Fatalf("verifier %q is not SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>", verifier)
	}
	iterations, _ := strconv.Atoi(parts[1])
	decoded := make([][]byte, 3)
	for i, part := range parts[2:] {
		var err error
		if decoded[i], err = base64.StdEncoding.DecodeString(part); err != nil {
			t.Fatalf("verifier part %q: %v", part, err)
		}
	}
	return iterations, decoded[0], decoded[1], decoded[2]
}

func TestComputeVerifier(t *testing.T) {
	verifier, err := ComputeVerifier("pencil", 0)
	if err != nil {
		t.Fatalf("ComputeVerifier: %v", err)
	}
	iterations, salt, storedKey, serverKey := parseVerifier(t, verifier)
	if iterations != DefaultVerifierIterations || len(salt) != 16 || len(storedKey) != 32 || len(serverKey) != 32 {
		t.Fatalf("got %d iterations, a %d-byte salt and keys of %d and %d bytes", iterations, len(salt), len(storedKey), len(serverKey))
	}
	again, _ := ComputeVerifier("pencil", 0)
	if again == verifier {
		t.Fatal("two verifiers share a salt")
	}

	if verifier, err := ComputeVerifier("pencil", 10000); err != nil || !strings.HasPrefix(verifier, "SCRAM-SHA-256$10000:") {
		t.Fatalf("got %q, %v", verifier, err)
	}
	if _, err := ComputeVerifier("pencil", 4095); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v, want a refusal of fewer than 4096 iterations", err)
	}
}

// A verifier holds what the server needs to check the RFC 7677 login: the
// StoredKey recovers the proof's ClientKey and the ServerKey signs.
func TestVerifierChecksRFC7677Login(t *testing.T) {
	salt, _ := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ==")
	verifier, err := formatVerifier(rfcPassword, salt, 4096)
	if err != nil {
		t.Fatalf("formatVerifier: %v", err)
	}
	iterations, gotSalt, storedKey, serverKey := parseVerifier(t, verifier)
	if iterations != 4096 || !bytes.Equal(gotSalt, salt) {
		t.Fatalf("got %d iterations and salt %x", iterations, gotSalt)
	}

	withoutProof, proofText, _ := strings.Cut(rfcClientFinal, ",p=")
	proof, _ := base64.StdEncoding.DecodeString(proofText)
	authMessage := "n=user,r=" + rfcClientNonce + "," + rfcServerFirst + "," + withoutProof
	clientKey := hmacSHA256(storedKey, authMessage)
	for i := range clientKey {
		clientKey[i] ^= proof[i]
	}
	if got := sha256.Sum256(clientKey); !bytes.Equal(got[:], storedKey) {
		t.Fatal("the StoredKey does not check the RFC 7677 proof")
	}
	if got := "v=" + base64.StdEncoding.EncodeToString(hmacSHA256(serverKey, authMessage)); got != rfcSignature {
		t.Fatalf("the ServerKey signs %q, want %q", got, rfcSignature)
	}
}

func TestParseURI(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want URI
	}{
		{
			name: "full",
			raw:  "chunk://bot:secret@127.0.0.1:4242/world",
			want: URI{Scheme: "chunk", Host: "127.0.0.1", Port: 4242, User: "bot", Password: "secret", Path: "/world"},
		},
		{
			name: "secure",
			raw:  "chunks://bot:secret@chunkdb.local:5000/",
			want: URI{Scheme: "chunks", Secure: true, Host: "chunkdb.local", Port: 5000, User: "bot", Password: "secret", Path: "/"},
		},
		{
			name: "default port and path",
			raw:  "chunk://host",
			want: URI{Scheme: "chunk", Host: "host", Port: DefaultPort, Path: "/"},
		},
		{
			name: "percent-encoded password",
			raw:  "chunk://bot:p%40ss%3Aw%2Fd%25@host:1/",
			want: URI{Scheme: "chunk", Host: "host", Port: 1, User: "bot", Password: "p@ss:w/d%", Path: "/"},
		},
		{
			name: "user without password",
			raw:  "chunk://bot@host:1/",
			want: URI{Scheme: "chunk", Host: "host", Port: 1, User: "bot", Path: "/"},
		},
		{
			name: "ipv6 host",
			raw:  "chunk://bot:secret@[::1]:4242/",
			want: URI{Scheme: "chunk", Host: "::1", Port: 4242, User: "bot", Password: "secret", Path: "/"},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := ParseURI(testCase.raw)
			if err != nil {
				t.Fatalf("ParseURI(%q): %v", testCase.raw, err)
			}
			if got != testCase.want {
				t.Fatalf("got %+v, want %+v", got, testCase.want)
			}
		})
	}
}

func TestParseURIRejectsBadInput(t *testing.T) {
	cases := map[string]string{
		"unsupported scheme": "http://host:4242/",
		"missing host":       "chunk:///",
		"port out of range":  "chunk://host:70000/",
		"non-numeric port":   "chunk://host:abc/",
		"password, no user":  "chunk://:secret@host:1/",
		"bad escape":         "chunk://bot:%zz@host:1/",
	}

	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseURI(raw); !errors.Is(err, ErrConnection) {
				t.Fatalf("got %v, want ErrConnection", err)
			}
		})
	}
}

func TestURIString(t *testing.T) {
	cases := []struct {
		name string
		uri  URI
		want string
	}{
		{
			name: "with user and password",
			uri:  URI{Scheme: "chunk", Host: "127.0.0.1", Port: 4242, User: "bot", Password: "p@ss:w/d", Path: "/"},
			want: "chunk://bot:p%40ss%3Aw%2Fd@127.0.0.1:4242/",
		},
		{
			name: "with user only",
			uri:  URI{Scheme: "chunk", Host: "127.0.0.1", Port: 4242, User: "bot", Path: "/"},
			want: "chunk://bot@127.0.0.1:4242/",
		},
		{
			name: "without user",
			uri:  URI{Scheme: "chunk", Host: "127.0.0.1", Port: 4242, Path: "/"},
			want: "chunk://127.0.0.1:4242/",
		},
		{
			name: "secure flag wins over scheme",
			uri:  URI{Scheme: "chunk", Secure: true, Host: "host", Port: 1, Path: "/"},
			want: "chunks://host:1/",
		},
		{
			name: "ipv6 host is bracketed",
			uri:  URI{Scheme: "chunk", Host: "::1", Port: 4242, Path: "/"},
			want: "chunk://[::1]:4242/",
		},
		{
			name: "empty path defaults",
			uri:  URI{Scheme: "chunk", Host: "host", Port: 4242},
			want: "chunk://host:4242/",
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := testCase.uri.String(); got != testCase.want {
				t.Fatalf("got %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestURIRoundTrip(t *testing.T) {
	const raw = "chunks://bot:p%40ss@example.test:9000/world"
	parsed, err := ParseURI(raw)
	if err != nil {
		t.Fatalf("ParseURI: %v", err)
	}
	if got := parsed.String(); got != raw {
		t.Fatalf("got %q, want %q", got, raw)
	}
}

func TestURIAddress(t *testing.T) {
	uri := URI{Host: "::1", Port: 4242}
	if got := uri.Address(); got != "[::1]:4242" {
		t.Fatalf("got %q, want %q", got, "[::1]:4242")
	}
}

func TestParseURIErrorsGiveNextStep(t *testing.T) {
	cases := map[string]string{
		"127.0.0.1:4242":          "add chunk://",
		"admin@127.0.0.1:4242":    "add chunk://",
		"http://host:4242/":       "use chunk:// for a plain listener or chunks:// for TLS",
		"chunk:///":               "for example chunk://user:password@host:4242/",
		"chunk://host:70000/":     "use a port from 1 to 65535",
		"chunk://:secret@host:1/": "use chunk://user:password@host:4242/",
		"chunk://bot:%zz@host:1/": "percent-encode reserved characters",
	}
	for raw, hint := range cases {
		_, err := ParseURI(raw)
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), hint) {
			t.Errorf("ParseURI(%q) = %v, want ErrConnection with %q", raw, err, hint)
		}
	}
}

func TestParseURIErrorsHidePassword(t *testing.T) {
	cases := map[string]string{
		"admin:secret@127.0.0.1:4242":           "admin:xxxxx@127.0.0.1:4242",
		"chunk://admin:se%cret@127.0.0.1:4242/": "chunk://admin:xxxxx@127.0.0.1:4242/",
		"chunk://admin:p/secret@host:4242/":     "",
		"chunk://admin:se cret@host:4242/":      "chunk://admin:xxxxx@host:4242/",
	}
	for raw, shown := range cases {
		_, err := ParseURI(raw)
		if err == nil {
			t.Errorf("ParseURI(%q) succeeded", raw)
			continue
		}
		for e := error(err); e != nil; e = errors.Unwrap(e) {
			if strings.Contains(e.Error(), "secret") || strings.Contains(e.Error(), "cret") {
				t.Errorf("ParseURI(%q) error shows the password: %v", raw, e)
			}
		}
		if shown != "" && !strings.Contains(err.Error(), shown) {
			t.Errorf("ParseURI(%q) = %v, want it to show %q", raw, err, shown)
		}
	}
}

func TestFoundationUnknownPushDoesNotConsumeReplies(t *testing.T) {
	firstSeen := make(chan struct{})
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, statement string) {
		switch statement {
		case "FIRST":
			close(firstSeen)
		case "SECOND":
			writeRaw(conn, "+FIRST\r\n"+testfixture.Push(testfixture.RespBulk("future"), testfixture.RespMap("nested", testfixture.RespArray(testfixture.RespBulk("bytes"), "(18446744073709551616\r\n")))+"+SECOND\r\n")
		}
	}))
	c := newTestClient(t, server, func(o *Options) { o.PipelineDepth = 2 })
	first := make(chan result, 1)
	go func() { r, e := c.Do(t.Context(), "FIRST"); first <- result{r, e} }()
	select {
	case <-firstSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("FIRST request never arrived")
	}
	second, e := c.Do(t.Context(), "SECOND")
	if e != nil || second.Text != "SECOND" {
		t.Fatal(second, e)
	}
	select {
	case got := <-first:
		if got.err != nil || got.reply.Text != "FIRST" {
			t.Fatal(got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("FIRST response never returned")
	}
}

func foundationHelloReply() string {
	return testfixture.RespMap("protocol", testfixture.RespInt(3), "server_version", testfixture.RespBulk("test"),
		"max_line_bytes", testfixture.RespInt(65536), "max_parameters", testfixture.RespInt(65535),
		"max_area_chunks", testfixture.RespInt(256), "max_response_bytes", testfixture.RespInt(64<<20), "max_scan_limit", testfixture.RespInt(1024), "server_signature", testfixture.RespNull,
		"connection_id", "(18446744073709551615\r\n", "features", testfixture.RespArray(
			testfixture.RespBulk("future_capability"), testfixture.RespBulk("protocol_foundation"), testfixture.RespBulk("read_metadata"),
			testfixture.RespBulk("statement_timeout"), testfixture.RespBulk("write_tags"), testfixture.RespBulk("slot_members"),
			testfixture.RespBulk("secondary_indexes"), testfixture.RespBulk("watch_channel"), testfixture.RespBulk("replication_watch")),
		"options", testfixture.RespMap("client_name", testfixture.RespBulk("worker"),
			"statement_timeout_ms", testfixture.RespInt(86400000), "future_applied", testfixture.RespArray(testfixture.RespBulk("opaque"))),
		"not_applied", testfixture.RespMap("default_tag", testfixture.RespMap("reason", testfixture.RespBulk("feature_disabled"), "extra", testfixture.RespInt(1)),
			"future", testfixture.RespMap("reason", testfixture.RespBulk("unknown_option"))),
		"replication", testfixture.RespMap("role", testfixture.RespBulk("mixed"), "read_only", testfixture.RespBool(false), "future", testfixture.RespNull),
		"future_field", testfixture.RespArray(testfixture.RespBool(true)),
		"idle_timeout_ms", testfixture.RespInt(60000), "limits", testfixture.RespMap("max_area_chunks", testfixture.RespInt(256), "max_area_response_bytes", testfixture.RespInt(67108864), "txn_max_written_chunks", testfixture.RespInt(64), "txn_max_read_chunks", testfixture.RespInt(1024), "max_watches", testfixture.RespInt(64), "max_returning_rows", testfixture.RespInt(65536), "max_expression_nodes", testfixture.RespInt(256), "max_message_bytes", testfixture.RespInt(16384), "future", testfixture.RespNull))
}

func TestFoundationHelloOptions(t *testing.T) {
	tag := []byte{0, 255}
	opts := Options{SessionOptions: map[string]any{"CLIENT_NAME": "worker", "statement_timeout_ms": uint64(86400000), "default_tag": tag, "future": true}}
	server := newFakeServer(t, func(s *fakeServer, conn net.Conn, statement string) {
		if statement != "HELLO 3 WITH client_name = $1, default_tag = $2, future = TRUE, statement_timeout_ms = 86400000" {
			t.Errorf("unexpected HELLO: %s", statement)
		}
		params := s.paramsOf(conn)
		if len(params) != 2 || string(params[0]) != "worker" || string(params[1]) != string([]byte{0, 255}) {
			t.Errorf("params: %v", params)
		}
		writeRaw(conn, foundationHelloReply())
	})
	opts.URI = server.uri("")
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
		r := readOne(t, foundationHelloReply())
		for i := range r.Map {
			if string(r.Map[i].Key.Bulk) == key {
				r.Map[i].Value = Reply{Kind: ReplyNull}
			}
		}
		if _, err := parseServerInfo(r); !errors.Is(err, ErrProtocol) {
			t.Fatal(key, err)
		}
	}
	r := readOne(t, foundationHelloReply())
	for i := range r.Map {
		if string(r.Map[i].Key.Bulk) == "connection_id" {
			r.Map[i].Value = Reply{Kind: ReplyInteger}
		}
	}
	if _, err := parseServerInfo(r); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestFoundationAuthenticatedOptionFrames(t *testing.T) {
	login := fakeLogin{user: "bot", password: "secret"}
	handler := login.handler(genericHandler)
	server := newFakeServer(t, func(s *fakeServer, conn net.Conn, statement string) {
		if strings.HasPrefix(statement, "HELLO") {
			if statement != "HELLO 3 USER bot $1 WITH client_name = $2, default_tag = $3" {
				t.Errorf("HELLO: %s", statement)
			}
			params := s.paramsOf(conn)
			if len(params) != 3 || !strings.HasPrefix(string(params[0]), "n,,") || string(params[1]) != "worker" || string(params[2]) != "tag" {
				t.Errorf("HELLO frames: %v", params)
			}
		}
		handler(s, conn, statement)
	})
	c, err := Connect(t.Context(), Options{URI: server.uri("bot:secret"), SessionOptions: map[string]any{"client_name": "worker", "default_tag": []byte("tag")}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestFoundationExplicitFeatureActivation(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, statement string) {
		switch statement {
		case "ENABLE FEATURE feature_activation":
			writeSimple(conn, "OK")
		case "ENABLE FEATURE future_feature":
			writeRaw(conn, "-ERR INVALID_ARGUMENT reason=unknown_feature feature=future_feature\r\n")
		default:
			t.Errorf("unexpected command: %s", statement)
		}
	}))
	c := newTestClient(t, server, nil)
	if err := c.EnableFeature(t.Context(), "feature_activation"); err != nil {
		t.Fatal(err)
	}
	var typed *Error
	if err := c.EnableFeature(t.Context(), "future_feature"); !errors.As(err, &typed) || typed.ServerKeys["feature"] != "future_feature" || typed.Metadata.Reason != "unknown_feature" {
		t.Fatal(err)
	}
	if err := c.EnableFeature(t.Context(), "unsafe name"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestConnectionRestoreProgress(t *testing.T) {
	progress := testfixture.RespMap("files_done", testfixture.RespInt(2), "files_total", testfixture.RespInt(5), "bytes_done", testfixture.RespInt(4096), "bytes_total", "(18446744073709551615\r\n")
	restoring := withMapEntry(t, connectionRow(testfixture.RespInt(1)), "progress", progress)
	idle := withMapEntry(t, connectionRow(testfixture.RespInt(2)), "progress", testfixture.RespNull)
	rows, err := parseConnections(readOne(t, testfixture.RespArray(restoring, idle, connectionRow(testfixture.RespInt(3)))))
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
		if _, err := parseConnections(readOne(t, testfixture.RespArray(withMapEntry(t, connectionRow(testfixture.RespInt(1)), "progress", bad)))); !errors.Is(err, ErrProtocol) {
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

func TestIntegrationChannelBinding(t *testing.T) {
	server := integration.StartServer(t, ".", integration.ServerConfig{TLS: true, Workers: 4})
	ctx := t.Context()
	admin := connectIntegration(t, server, func(o *Options) { o.CA = server.CAPEM })
	if info := admin.ServerInfo(); !info.Supports("channel_binding") {
		t.Fatalf("got features %q, want channel_binding", info.Features)
	}
	as := func(user, password string, mode ChannelBinding) Options {
		return Options{URI: server.URIAs(user, password), CA: server.CAPEM, ChannelBinding: mode}
	}

	t.Run("TLS 1.3 binds with tls-exporter", func(t *testing.T) {
		for _, mode := range []ChannelBinding{"", ChannelBindingAuto, ChannelBindingRequire} {
			sent, err := loginCapped(t, as(integration.Admin, integration.AdminPassword, mode), tls.VersionTLS13)
			if err != nil || !strings.Contains(sent, "\r\np=tls-exporter,,n=admin,r=") {
				t.Fatalf("%q: got %v, sent %q, want a login bound with tls-exporter", mode, err, sent)
			}
		}
	})

	t.Run("TLS 1.2 binds with tls-server-end-point", func(t *testing.T) {
		sent, err := loginCapped(t, as(integration.Admin, integration.AdminPassword, ""), tls.VersionTLS12)
		if err != nil || !strings.Contains(sent, "\r\np=tls-server-end-point,,n=admin,r=") {
			t.Fatalf("got %v, sent %q, want a login bound with tls-server-end-point", err, sent)
		}
	})

	t.Run("off logs in unbound", func(t *testing.T) {
		sent, err := loginCapped(t, as(integration.Admin, integration.AdminPassword, ChannelBindingOff), tls.VersionTLS13)
		if err != nil || !strings.Contains(sent, "\r\nn,,n=admin,r=") || !strings.Contains(sent, "\r\nc=biws,r=") {
			t.Fatalf("got %v, sent %q, want an unbound login", err, sent)
		}
	})

	t.Run("a user who requires channel binding", func(t *testing.T) {
		if err := admin.CreateUser(ctx, "bound", "bound-password", CreateUserOptions{RequiresChannelBinding: true}); err != nil {
			t.Fatalf("CreateUser: %v", err)
		}
		_ = connectIntegration(t, server, func(o *Options) { *o = as("bound", "bound-password", "") }).Close()
		if _, err := loginCapped(t, as("bound", "bound-password", ""), tls.VersionTLS12); err != nil {
			t.Fatalf("bound login on TLS 1.2: %v", err)
		}
		_, err := Connect(ctx, as("bound", "bound-password", ChannelBindingOff))
		if !errors.Is(err, ErrAuth) || !IsCode(err, CodeAuthFailed) {
			t.Fatalf("got %v, want AUTH_FAILED for an unbound login", err)
		}

		users, err := admin.Users(ctx)
		if err != nil {
			t.Fatalf("Users: %v", err)
		}
		requires := make(map[string]bool)
		for _, user := range users {
			requires[user.Name] = user.RequiresChannelBinding
		}
		if !requires["bound"] || requires[integration.Admin] {
			t.Fatalf("got %v, want only bound to require channel binding", requires)
		}

		if err := admin.SetRequiresChannelBinding(ctx, "bound", false); err != nil {
			t.Fatalf("SetRequiresChannelBinding: %v", err)
		}
		_ = connectIntegration(t, server, func(o *Options) { *o = as("bound", "bound-password", ChannelBindingOff) }).Close()
	})

	t.Run("require over plain TCP fails before connecting", func(t *testing.T) {
		plain := integration.StartServer(t, ".", integration.ServerConfig{})
		_, err := Connect(ctx, Options{URI: plain.URI, ChannelBinding: ChannelBindingRequire, ConnectTimeout: 5 * time.Second})
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "needs TLS") {
			t.Fatalf("got %v, want an option error", err)
		}
	})
}

func TestIntegrationChannelBindingRequiredByServer(t *testing.T) {
	server := integration.StartServer(t, ".", integration.ServerConfig{TLS: true, Args: []string{"--auth-channel-binding", "require"}})

	_, err := Connect(t.Context(), Options{URI: server.URI, CA: server.CAPEM, ChannelBinding: ChannelBindingOff, ConnectTimeout: 5 * time.Second})
	var typed *Error
	if !errors.Is(err, ErrAuth) || errors.Is(err, ErrProtocol) || !errors.As(err, &typed) ||
		typed.ServerCode != CodeAuthRequired || typed.Metadata.Reason != "channel_binding" {
		t.Fatalf("got %v, want the server's AUTH_REQUIRED reason=channel_binding", err)
	}

	client := connectIntegration(t, server, func(o *Options) { o.CA = server.CAPEM })
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if _, err := loginCapped(t, Options{URI: server.URI, CA: server.CAPEM}, tls.VersionTLS12); err != nil {
		t.Fatalf("bound login on TLS 1.2: %v", err)
	}
}
