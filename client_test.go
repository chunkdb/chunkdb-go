package chunkdb

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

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
		writeRaw(conn, respNull)
	case "SET BLOCK", "DELETE BLOCK", "SET CHUNK":
		writeRaw(conn, respInt(7))
	case "GET CHUNK":
		// An empty form of the named columns, or of every column.
		var columns []string
		if _, names, ok := strings.Cut(command, " COLUMNS "); ok {
			columns = strings.Split(names, ", ")
		}
		writeRaw(conn, respBulk(emptyWorldForm(columns...)))
	case "GET AREA":
		writeRaw(conn, respArray())
	case "SCAN CHUNKS":
		writeRaw(conn, scanReply(respArray(), false, respInt(1), 0))
	case "FLUSH WAL", "CREATE TABLE", "ALTER TABLE", "DROP TABLE":
		writeSimple(conn, "OK")
	case "SHOW TABLES":
		writeRaw(conn, respArray(respBulk("default"), respBulk("world")))
	case "SHOW METRICS":
		writeRaw(conn, respBulk("# HELP chunkdb_up\n"))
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
		ConnectionID: 1, Features: []string{"protocol_foundation"}, IdleTimeoutMS: 60000,
		Options: map[string]Reply{}, NotApplied: map[string]string{},
		Limits: ServerLimits{
			MaxAreaChunks: 256, MaxAreaResponseBytes: 64 << 20,
			TxnMaxWrittenChunks: 64, TxnMaxReadChunks: 1024, MaxWatches: 64,
			MaxReturningRows: 65536, MaxExpressionNodes: 256,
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
		"server_version", respBulk("test"),
		"max_line_bytes", respInt(65536),
		"max_parameters", respInt(65535),
		"max_area_chunks", respInt(256),
		"max_response_bytes", respInt(64 << 20),
		"max_scan_limit", respInt(1024),
	}
	without := func(key string) string {
		pairs := []string{"protocol", respInt(3)}
		for i := 0; i < len(limits); i += 2 {
			if limits[i] != key {
				pairs = append(pairs, limits[i], limits[i+1])
			}
		}
		return respMap(pairs...)
	}

	cases := map[string]string{
		"protocol 2":                   respMap(append([]string{"protocol", respInt(2)}, limits...)...),
		"protocol missing":             respMap(limits...),
		"max_line_bytes missing":       without("max_line_bytes"),
		"max_parameters missing":       without("max_parameters"),
		"server_version missing":       without("server_version"),
		"max_scan_limit zero":          strings.Replace(respMap(append([]string{"protocol", respInt(3)}, limits...)...), ":1024", ":0", 1),
		"max_response_bytes over 2^40": strings.Replace(respMap(append([]string{"protocol", respInt(3)}, limits...)...), ":67108864", ":1099511627777", 1),
		"not a map":                    "+OK\r\n",
		"a bulk string":                respBulk("protocol=3\n"),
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
			writeRaw(conn, respInt(41))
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
	values := respArray(
		respInt(1023), respInt(-128), respBool(true), ",1.5\r\n", ",-inf\r\n",
		respBulk("\x05"), respBulk("it's"), respBulk("\x00\r\n"),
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
			writeRaw(conn, respArray(respNull, respNull))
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
		"u10 out of range": respArray(respInt(1024)),
		"text as integer":  respArray(respInt(1)),
		"too few values":   respArray(),
		"not an array":     respInt(1),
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
			fakeColumn(1, "id", "u10", false, false, respNull),
			fakeColumn(2, "h", s.hType, false, false, respNull),
		}))
	case "SET BLOCK":
		s.sets++
		if s.hType == "f64" && strings.Contains(command, "h = $") && s.describe == 1 {
			writeServerError(conn, "ERR INVALID_ARGUMENT $1 for column h (f64) must be 8 bytes, got 4")
			return
		}
		writeRaw(conn, respInt(9))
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
			writeRaw(conn, respInt(5))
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
			writeRaw(conn, describeReply("world", 1, []string{fakeColumn(1, "v", "i64", false, false, respNull)}))
			return
		}
		writeRaw(conn, respArray(":"+strings.Fields(command)[2]+"\r\n"))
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
		{"KILL", respMap("killed", respBool(true), "reason", respBulk("self_kill"))},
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
				fakeColumn(1, "id", "u10", false, false, respNull),
				fakeColumn(2, "h", "f32", false, false, respNull),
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
					columns := []string{fakeColumn(1, "id", "u8", false, false, respNull)}
					column := fakeColumn(2, "n", width, false, false, respNull)
					if tc.command == "SET BLOCK" {
						columns = append(columns, column)
					}
					desc := describeReply("world", version, columns)
					if tc.command == "SET CHUNK" {
						desc = strings.Replace(desc, "%6\r\n", "%7\r\n", 1) + respBulk("chunk_columns") + respArray(column)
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
					writeRaw(conn, respInt(7))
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
			writeRaw(conn, "-ERR INVALID_ARGUMENT reason=invalid_argument the table has no column missing; use DESCRIBE world to check column names\r\n"+respInt(7))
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
