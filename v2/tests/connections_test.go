package chunkdb_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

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

// waitForFinishedConns waits until the server has seen want connections end.
func waitForFinishedConns(t *testing.T, server *fakeserver.Server, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for server.FinishedConns() < want {
		if time.Now().After(deadline) {
			t.Fatalf("got %d closed connections, want %d", server.FinishedConns(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestClientHelloAndPing(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	client := newTestClient(t, server, nil)

	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	commands := server.Commands()
	want := []string{"HELLO 3", "PING"}
	if strings.Join(commands, "|") != strings.Join(want, "|") {
		t.Fatalf("got statements %q, want %q", commands, want)
	}
}

func TestClientServerInfo(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))

	client, err := NewClient(Options{URI: server.URI("")})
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
		Address:       server.Addr(),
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
			login := &fakeserver.Login{User: "bot", Password: "secret"}
			server := fakeserver.New(t, login.Handler(func(_ *fakeserver.Server, conn net.Conn, _ string) {
				// HELLO 3 without a user.
				fakeserver.WriteServerError(conn, "ERR AUTH_REQUIRED use HELLO 3 USER <name> $1 with a SCRAM-SHA-256 client-first message")
			}))

			_, err := Connect(t.Context(), Options{URI: server.URI(testCase.userinfo)})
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
			server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, _ string) {
				fakeserver.WriteServerError(conn, testCase.reply)
			})
			_, err := Connect(t.Context(), Options{URI: server.URI(testCase.userinfo)})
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
			server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, _ string) {
				fakeserver.WriteRaw(conn, reply)
			})
			_, err := Connect(t.Context(), Options{URI: server.URI("")})
			if !errors.Is(err, ErrProtocol) {
				t.Fatalf("got %v, want ErrProtocol", err)
			}
			waitForFinishedConns(t, server, 1)
		})
	}
}

func TestClientHelloTimeout(t *testing.T) {
	// The server never answers HELLO.
	server := fakeserver.New(t, func(*fakeserver.Server, net.Conn, string) {})

	_, err := Connect(t.Context(), Options{URI: server.URI(""), CommandTimeout: 100 * time.Millisecond})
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
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, _ string) {
		fakeserver.WriteServerError(conn, "ERR NO_TABLE table 'nowhere' does not exist")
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
			_, err := client.SetChunkRaw(ctx, "", 1, 2, []byte(fakeserver.EmptyWorldForm()), IfVersion(3))
			return err
		},
			"SET CHUNK 1 2 IN world $1 IF VERSION 3", [][]byte{[]byte(fakeserver.EmptyWorldForm())}},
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
			if got := server.LastCommand(t); got != testCase.want {
				t.Fatalf("got  %q\nwant %q", got, testCase.want)
			}
			params := server.LastParams(t)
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
			if got := server.LastCommand(t); got != "DELETE BLOCK 0 0 FROM "+testCase.want {
				t.Fatalf("got %q", got)
			}
			// HELLO does not name the table.
			if got := server.Commands()[0]; got != "HELLO 3" {
				t.Fatalf("got %q", got)
			}
		})
	}
}

func TestClientValidatesBeforeSending(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	client := newTestClient(t, server, nil)
	ctx := t.Context()
	// Fetch the schema first, so every case below sends nothing.
	if _, err := client.Schema(ctx, "world"); err != nil {
		t.Fatalf("Schema: %v", err)
	}
	sent := len(server.Commands())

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
	if got := server.Commands(); len(got) != sent {
		t.Fatalf("the client sent %q", got[sent:])
	}
}

func TestClientRefreshesTheSchemaForAnUnknownColumn(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
	if got := server.Commands(); len(got) != 3 || got[2] != "DESCRIBE world" {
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
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, command string) {
		switch command {
		case "SET BLOCK 1 1 IN world name = $1, blob = $2":
			fakeserver.WriteRaw(conn, testfixture.RespInt(41))
		case "SET BLOCK 1 1 IN world id = 1":
			fakeserver.WriteServerError(conn, "ERR VERSION_MISMATCH current=18446744073709551615")
		default:
			fakeserver.GenericHandler(s, conn, command)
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
	if params := server.LastParams(t); len(params) != 2 || string(params[0]) != "x" || params[1] != nil {
		t.Fatalf("got parameters %q", params)
	}

	_, err = client.Do(t.Context(), "SET BLOCK 1 1 IN world id = 1")
	var mismatch *VersionMismatchError
	if !errors.As(err, &mismatch) || mismatch.Current != math.MaxUint64 {
		t.Fatalf("got %v, want a VersionMismatchError", err)
	}
}

func TestClientVersionMismatchIsTyped(t *testing.T) {
	server := fakeserver.New(t, fakeserver.RespondWithSchema("-ERR VERSION_MISMATCH current=1043\r\n"))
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
	if got := server.LastCommand(t); got != "SET BLOCK 10 4 IN world id = $1 IF VERSION 1042" {
		t.Fatalf("got %q", got)
	}
}

func TestClientMalformedVersionMismatchIsProtocolError(t *testing.T) {
	server := fakeserver.New(t, fakeserver.RespondWith("-ERR VERSION_MISMATCH current=soon\r\n"))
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
	server := fakeserver.New(t, fakeserver.RespondWithSchema(values))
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
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, command string) {
		if strings.Contains(command, "BLOCK 1 1") {
			fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespNull, testfixture.RespNull))
			return
		}
		fakeserver.GenericHandler(s, conn, command)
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
			server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, command string) {
				if routing.Command(command) == "GET BLOCK" {
					fakeserver.WriteRaw(conn, reply)
					return
				}
				fakeserver.GenericHandler(s, conn, command)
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
			for _, command := range server.Commands() {
				if routing.Command(command) == "DESCRIBE" {
					describes++
				}
			}
			if describes != 2 {
				t.Fatalf("got %d DESCRIBE, want 2", describes)
			}
		})
	}
}

func TestClientSetChunkReencodesAfterASchemaMismatch(t *testing.T) {
	var mu sync.Mutex
	schemaVersion := int64(1)
	describes, sets := 0, 0
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, command string) {
		mu.Lock()
		defer mu.Unlock()
		switch routing.Command(command) {
		case "DESCRIBE":
			describes++
			fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", schemaVersion, fakeserver.WorldColumns))
		case "SET CHUNK":
			sets++
			params := s.ParamsOf(conn)
			if got := int64(binary.LittleEndian.Uint64(params[0][16:])); got != schemaVersion {
				fakeserver.WriteServerError(conn, fmt.Sprintf("ERR SCHEMA_MISMATCH current=%d the chunk was encoded for schema version %d", schemaVersion, got))
				return
			}
			fakeserver.WriteRaw(conn, testfixture.RespInt(5))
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
			server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, command string) {
				if command == "PING" {
					fakeserver.WriteSimple(conn, "PONG")
					return
				}
				// The server answers without closing; the client must not
				// rely on it.
				fakeserver.WriteServerError(conn, testCase.reply)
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
			if got := server.AcceptedConns(); got != want {
				t.Fatalf("got %d connections, want %d", got, want)
			}
		})
	}
}

func TestClientSchemaIsParsedAndCopied(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, command string) {
		if routing.Command(command) == "DESCRIBE" {
			fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", 1, []string{testfixture.FakeColumn(1, "v", "i64", false, false, testfixture.RespNull)}))
			return
		}
		fakeserver.WriteRaw(conn, testfixture.RespArray(":"+strings.Fields(command)[2]+"\r\n"))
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
	if got := server.AcceptedConns(); got != 1 {
		t.Fatalf("got %d connections, want 1", got)
	}
}

func TestClientCommandTimeoutDropsConnection(t *testing.T) {
	var answer bool
	var mu sync.Mutex
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, _ string) {
		mu.Lock()
		respond := answer
		mu.Unlock()
		if respond {
			fakeserver.WriteSimple(conn, "PONG")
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
	if got := server.AcceptedConns(); got != 2 {
		t.Fatalf("got %d connections, want 2", got)
	}
}

func TestClientContextCancellation(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(*fakeserver.Server, net.Conn, string) {}))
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	client := newTestClient(t, server, nil)

	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	server.DropConnections()

	// The first call after the drop may fail on the dead socket; the one after
	// it must succeed on a fresh connection.
	_ = client.Ping(t.Context())
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after reconnect: %v", err)
	}
	if got := server.AcceptedConns(); got < 2 {
		t.Fatalf("got %d connections, want the client to have reconnected", got)
	}
}

func TestClientInFlightRequestsFailWhenConnectionDrops(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, _ net.Conn, _ string) {
		go s.DropConnections()
	}))
	client := newTestClient(t, server, nil)

	if err := client.Ping(t.Context()); !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v, want ErrConnection", err)
	}
}

// The framing refusal retires the connection before the reader sees EOF.
func TestClientReconnectsAfterAClosingErrorReply(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, statement string) {
		if routing.Command(statement) == "SET BLOCK" {
			fakeserver.WriteServerError(conn, "ERR PROTOCOL reason=parameter_frame_limit frame exceeds its bound")
			_ = conn.Close()
			return
		}
		fakeserver.GenericHandler(s, conn, statement)
	}))
	client := newTestClient(t, server, nil)
	if _, err := client.Do(t.Context(), "SET BLOCK 0 0 IN world nope = $1", []byte{1}); !IsCode(err, CodeProtocol) {
		t.Fatalf("got %v, want PROTOCOL", err)
	}
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after closing error: %v", err)
	}
	if got := server.AcceptedConns(); got != 2 {
		t.Fatalf("got %d connections, want 2", got)
	}
}

func TestClientReconnectsWhenTheConnectionDiesBeforeUse(t *testing.T) {
	// The server answers HELLO and hangs up immediately, so the connection is
	// already dead by the time the client finishes connecting and would publish
	// it. Each attempt must still dial a fresh socket instead of getting stuck
	// on the dead one.
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, command string) {
		if fakeserver.VerbOf(command) == "HELLO" {
			fakeserver.AnswerHello(conn, command)
			_ = conn.Close()
		}
	})

	client, err := NewClient(Options{URI: server.URI(""), CommandTimeout: time.Second})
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

	if got := server.AcceptedConns(); got < attempts {
		t.Fatalf("got %d connections for %d attempts, want one per attempt", got, attempts)
	}
}

func TestClientReconnectsAfterAnIdleConnectionIsDropped(t *testing.T) {
	// The server hangs up without reading anything, which is what a client sees
	// when a connection is reaped while idle.
	server := fakeserver.NewClosing(t)

	client, err := NewClient(Options{URI: server.URI(""), CommandTimeout: time.Second})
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

	if got := server.AcceptedConns(); got < attempts {
		t.Fatalf("got %d connections for %d attempts, want one per attempt", got, attempts)
	}
}

func TestClientCloseIsIdempotentAndFinal(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, _ string) {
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
		fakeserver.WriteSimple(conn, "PONG")
	}
	for range depth {
		if err := <-results; err != nil {
			t.Fatalf("Ping: %v", err)
		}
	}

	// One socket carried all of them.
	if got := server.AcceptedConns(); got != 1 {
		t.Fatalf("got %d connections, want 1", got)
	}
}

func TestClientDefaultsToOneRequestInFlight(t *testing.T) {
	requests := make(chan net.Conn, 4)
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, _ string) {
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

	fakeserver.WriteSimple(conn, "PONG")
}

func TestClientConcurrentUseIsSerialized(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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

	if got := server.AcceptedConns(); got != 1 {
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

func TestClientLostReplyIsAnUnknownOutcome(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, command string) {
		switch routing.Command(command) {
		case "SET BLOCK":
			_ = conn.Close()
		case "PING":
			// No reply: the command timeout ends the call.
		default:
			fakeserver.GenericHandler(s, conn, command)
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

func TestKillConnectionKeepsSocketForOtherTargets(t *testing.T) {
	killed := testfixture.RespMap("killed", testfixture.RespBool(true))
	refused := testfixture.RespMap("killed", testfixture.RespBool(false))
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "KILL CONNECTION 2":
			fakeserver.WriteRaw(conn, killed)
		case "KILL CONNECTION 1":
			fakeserver.WriteRaw(conn, refused)
		case "PING":
			fakeserver.WriteSimple(conn, "PONG")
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
	if got := server.AcceptedConns(); got != 1 {
		t.Fatalf("non-closing KILL replies used %d sockets", got)
	}
}

func TestClientDoesNotRerunWithAnUnchangedSchema(t *testing.T) {
	var mu sync.Mutex
	describes, sets := 0, 0
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, command string) {
		mu.Lock()
		defer mu.Unlock()
		switch routing.Command(command) {
		case "DESCRIBE":
			describes++
			fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", 1, []string{
				testfixture.FakeColumn(1, "id", "u10", false, false, testfixture.RespNull),
				testfixture.FakeColumn(2, "h", "f32", false, false, testfixture.RespNull),
			}))
		case "SET BLOCK":
			sets++
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=invalid_argument h is out of range")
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
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, _ string) {
		fakeserver.WriteServerError(conn, "ERR PROTOCOL reason=hello_required expected HELLO 3")
	})
	_, err := Connect(t.Context(), Options{URI: server.URI("")})
	if !IsCode(err, CodeProtocol) || strings.Contains(err.Error(), "older chunkdb protocol") {
		t.Fatalf("got %v, want the server's PROTOCOL error", err)
	}
}

func TestConnectionControlsWire(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, command string) {
		switch command {
		case "SHOW CONNECTIONS":
			fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.ConnectionRow("(18446744073709551615\r\n")))
		case "CANCEL 18446744073709551615":
			fakeserver.WriteRaw(conn, testfixture.RespMap("cancelled", testfixture.RespBool(false)))
		case "KILL CONNECTION 18446744073709551615":
			fakeserver.WriteRaw(conn, testfixture.RespMap("killed", testfixture.RespBool(true)))
		case "CANCEL 1":
			fakeserver.WriteRaw(conn, testfixture.RespMap("cancelled", testfixture.RespBool(true)))
		case "KILL CONNECTION 1":
			fakeserver.WriteRaw(conn, testfixture.RespMap("killed", testfixture.RespBool(false)))
		default:
			t.Errorf("unexpected request %q", command)
			fakeserver.WriteSimple(conn, "unexpected")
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
	pool, err := ConnectPool(t.Context(), PoolOptions{Options: Options{URI: server.URI("")}, MaxConnections: 1})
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
	s := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, _ string) { conn.Close() })
	_, err := Connect(t.Context(), Options{URI: s.URI("")})
	if !errors.Is(err, ErrConnection) || !errors.Is(err, io.EOF) || !strings.Contains(err.Error(), "chunk:// needs a plain listener") || !strings.Contains(err.Error(), "chunks:// needs TLS") {
		t.Fatal(err)
	}
}

func TestConnectionGuidanceUserWithoutPassword(t *testing.T) {
	for _, opts := range []Options{{URI: "chunk://admin@127.0.0.1:4242/"}, {User: "admin"}} {
		_, err := NewClient(opts)
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "the user has no password") || !strings.Contains(err.Error(), "chunk://USER:PASSWORD@host:4242/") {
			t.Errorf("NewClient(%+v) = %v", opts, err)
		}
	}
}

func TestUnknownColumnGuidance(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "chunks://USER:PASSWORD@host:4242/") {
			t.Errorf("NewClient(%+v) = %v", opts, err)
		}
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

func TestPoolReusesOneConnectionWhenSequential(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	pool := newTestPool(t, server, nil)

	for range 5 {
		if err := pool.Ping(t.Context()); err != nil {
			t.Fatalf("Ping: %v", err)
		}
	}
	if got := server.AcceptedConns(); got != 1 {
		t.Fatalf("got %d connections, want 1", got)
	}
}

func TestPoolWarmsMinConnections(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	newTestPool(t, server, func(o *PoolOptions) {
		o.MaxConnections = 4
		o.MinConnections = 3
	})

	if got := server.AcceptedConns(); got != 3 {
		t.Fatalf("got %d connections, want 3 warm connections", got)
	}
}

func TestPoolWarmFailureIsReported(t *testing.T) {
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, _ string) {
		fakeserver.WriteServerError(conn, "ERR AUTH_FAILED invalid user or password")
	})

	_, err := ConnectPool(t.Context(), PoolOptions{
		Options:        Options{URI: server.URI("bot:wrong")},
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
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, _ string) {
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
	if got := server.AcceptedConns(); got != maxConnections {
		t.Fatalf("got %d connections, want %d", got, maxConnections)
	}

	for _, conn := range conns {
		fakeserver.WriteSimple(conn, "PONG")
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, _ string) {
		mu.Lock()
		first := !dropped
		dropped = true
		mu.Unlock()

		if first {
			_ = conn.Close()
			return
		}
		fakeserver.WriteSimple(conn, "PONG")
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
	if got := server.AcceptedConns(); got != 1 {
		t.Fatalf("got %d connections, want the client to have been reused", got)
	}
}

func TestPoolReturnsLeaseWhenTheCallbackPanics(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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

	if got := server.AcceptedConns(); got > 4 {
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
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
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
		{"set chunk raw", func() error {
			_, err := pool.SetChunkRaw(ctx, "", 1, 2, []byte(fakeserver.EmptyWorldForm()))
			return err
		}, "SET CHUNK 1 2 IN world $1"},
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
			if got := server.LastCommand(t); got != testCase.want {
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

func TestClientHelloKeepsChannelBindingAuthRequired(t *testing.T) {
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, _ string) {
		fakeserver.WriteServerError(conn, "ERR AUTH_REQUIRED reason=channel_binding this server takes only logins bound to their TLS connection")
	})
	_, err := Connect(t.Context(), Options{URI: server.URI("bot:secret")})
	var typed *Error
	if !errors.Is(err, ErrAuth) || errors.Is(err, ErrProtocol) || !errors.As(err, &typed) ||
		typed.ServerCode != CodeAuthRequired || typed.Metadata.Reason != "channel_binding" {
		t.Fatalf("got %v, want the server's AUTH_REQUIRED reason=channel_binding", err)
	}
}

func TestFoundationAuthenticatedOptionFrames(t *testing.T) {
	login := fakeserver.Login{User: "bot", Password: "secret"}
	handler := login.Handler(fakeserver.GenericHandler)
	server := fakeserver.New(t, func(s *fakeserver.Server, conn net.Conn, statement string) {
		if strings.HasPrefix(statement, "HELLO") {
			if statement != "HELLO 3 USER bot $1 WITH client_name = $2, default_tag = $3" {
				t.Errorf("HELLO: %s", statement)
			}
			params := s.ParamsOf(conn)
			if len(params) != 3 || !strings.HasPrefix(string(params[0]), "n,,") || string(params[1]) != "worker" || string(params[2]) != "tag" {
				t.Errorf("HELLO frames: %v", params)
			}
		}
		handler(s, conn, statement)
	})
	c, err := Connect(t.Context(), Options{URI: server.URI("bot:secret"), SessionOptions: map[string]any{"client_name": "worker", "default_tag": []byte("tag")}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestFoundationExplicitFeatureActivation(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, statement string) {
		switch statement {
		case "ENABLE FEATURE feature_activation":
			fakeserver.WriteSimple(conn, "OK")
		case "ENABLE FEATURE future_feature":
			fakeserver.WriteRaw(conn, "-ERR INVALID_ARGUMENT reason=unknown_feature feature=future_feature\r\n")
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
		switch fakeserver.VerbOf(strings.TrimRight(line, "\r\n")) {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.HelloReply)
		case "PING":
			fakeserver.WriteSimple(conn, "PONG")
		default:
			s.once.Do(func() { close(s.stalled) })
			return // The connection stays open and is never read again.
		}
	}
}

func (s *stalledServer) AcceptedConns() int {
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
	if got := server.AcceptedConns(); got != 2 {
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
	if got := server.AcceptedConns(); got != 2 {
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

type statementResult struct {
	reply Reply
	err   error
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
			want: URI{Scheme: "chunk", Host: "127.0.0.1", Port: DefaultPort, Path: "/"},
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

func TestPipelinedReplySurvivesARejectedPublishWrite(t *testing.T) {
	// With a raised unparsed-parameter budget, the server can drain an
	// unknown column's frames and return a nonterminal INVALID_ARGUMENT
	// even above the old client cutoff, including the PUBLISH allowance.
	const oldPublishCutoff = 67117056 + 16384
	message := []byte("event")
	body := make([]byte, oldPublishCutoff+1-len(message))
	published := make(chan struct{})
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, line string) {
		switch routing.Command(line) {
		case "PING":
			fakeserver.WriteSimple(conn, "PONG")
		case "SET BLOCK":
			if strings.Contains(line, "PUBLISH") {
				frames := s.ParamsOf(conn)
				if len(frames) != 2 || len(frames[0])+len(frames[1]) <= oldPublishCutoff {
					t.Error("publish request did not cross the old cutoff")
				}
				close(published)
				return
			}
			fakeserver.WriteRaw(conn, "-ERR INVALID_ARGUMENT reason=invalid_argument the table has no column missing; use DESCRIBE world to check column names\r\n"+testfixture.RespInt(7))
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
	if server.AcceptedConns() != 1 {
		t.Fatal("normal write rejection retired the connection")
	}
}

func TestFoundationUnknownPushDoesNotConsumeReplies(t *testing.T) {
	firstSeen := make(chan struct{})
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, statement string) {
		switch statement {
		case "FIRST":
			close(firstSeen)
		case "SECOND":
			fakeserver.WriteRaw(conn, "+FIRST\r\n"+testfixture.Push(testfixture.RespBulk("future"), testfixture.RespMap("nested", testfixture.RespArray(testfixture.RespBulk("bytes"), "(18446744073709551616\r\n")))+"+SECOND\r\n")
		}
	}))
	c := newTestClient(t, server, func(o *Options) { o.PipelineDepth = 2 })
	first := make(chan statementResult, 1)
	go func() { r, e := c.Do(t.Context(), "FIRST"); first <- statementResult{r, e} }()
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

func TestGatheredPipelinedBlockReplies(t *testing.T) {
	const first = "GET BLOCK 0 0 FROM world COLUMNS id"
	const second = "GET BLOCK 1 0 FROM world COLUMNS id"
	queued := make(chan struct{})
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case first:
			close(queued)
		case second:
			fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(42))+testfixture.RespNull)
		case "PING":
			fakeserver.WriteSimple(conn, "PONG")
		}
	}))
	c := newTestClient(t, server, func(o *Options) { o.PipelineDepth = 2 })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	firstResult := make(chan statementResult, 1)
	go func() {
		reply, err := c.Do(ctx, first)
		firstResult <- statementResult{reply: reply, err: err}
	}()
	select {
	case <-queued:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if reply, err := c.Do(ctx, second); err != nil || reply.Kind != ReplyNull {
		t.Fatal(reply, err)
	}
	got := <-firstResult
	if got.err != nil || got.reply.Kind != ReplyArray || len(got.reply.Array) != 1 {
		t.Fatal(got)
	}
	if n, ok := got.reply.Array[0].Uint64(); !ok || n != 42 {
		t.Fatal(got)
	}
	if err := c.Ping(ctx); err != nil || server.AcceptedConns() != 1 {
		t.Fatal(err, server.AcceptedConns())
	}
}

func TestSingleConnection(t *testing.T) {
	one := func(o *Options) { o.SingleConnection = true }
	// The server answers the first PING and drops the connection at the statement
	// that drop names.
	start := func(drop string) (*fakeserver.Server, *Client) {
		server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, command string) {
			if command == drop {
				_ = conn.Close()
				return
			}
			fakeserver.GenericHandler(s, conn, command)
		}))
		return server, newTestClient(t, server, one)
	}
	calls := map[string]func(*Client) error{
		"PING":                   func(c *Client) error { return c.Ping(t.Context()) },
		"Connect":                func(c *Client) error { return c.Connect(t.Context()) },
		"DROP USER":              func(c *Client) error { return c.DropUser(t.Context(), "alice") },
		"SHOW REPLICATION GROUP": func(c *Client) error { _, err := c.ShowReplicationGroup(t.Context()); return err },
		"BEGIN": func(c *Client) error {
			_, err := c.Transaction(t.Context(), func(*Tx) error { t.Error("the transaction began"); return nil })
			return err
		},
	}
	notSent := func(t *testing.T, server *fakeserver.Server, client *Client) {
		t.Helper()
		sent := len(server.Commands())
		for name, call := range calls {
			err := call(client)
			var typed *Error
			if !errors.Is(err, ErrNotSent) || !errors.Is(err, ErrConnection) || !errors.As(err, &typed) || typed.RetryClass != "" {
				t.Errorf("%s: %v", name, err)
			}
		}
		if got := len(server.Commands()); got != sent || server.AcceptedConns() != 1 {
			t.Errorf("%d statements arrived on %d connections", got-sent, server.AcceptedConns())
		}
	}

	t.Run("lost reply", func(t *testing.T) {
		server, client := start("DROP USER bob")
		if err := client.Ping(t.Context()); err != nil {
			t.Fatal(err)
		}
		var typed *Error
		if err := client.DropUser(t.Context(), "bob"); !errors.As(err, &typed) || typed.RetryClass != RetryUnknownOutcome || errors.Is(err, ErrNotSent) {
			t.Fatal(err)
		}
		notSent(t, server, client)
	})
	t.Run("ended while idle", func(t *testing.T) {
		server, client := start("")
		server.DropConnections()
		// The client may send one request before it sees the end.
		if err := client.Ping(t.Context()); !errors.Is(err, ErrConnection) {
			t.Fatal(err)
		}
		notSent(t, server, client)
	})
	t.Run("closed by the caller", func(t *testing.T) {
		_, client := start("")
		if err := client.Close(); err != nil {
			t.Fatal(err)
		}
		if err := client.Ping(t.Context()); !errors.Is(err, ErrClosed) || errors.Is(err, ErrNotSent) {
			t.Fatal(err)
		}
	})
	t.Run("refused options", func(t *testing.T) {
		for name, opts := range map[string]Options{
			"group":     {URI: "chunk://127.0.0.1/", Group: &GroupOptions{}},
			"addresses": {URI: "chunk://127.0.0.1,127.0.0.2/world"},
		} {
			opts.SingleConnection = true
			if _, err := NewClient(opts); err == nil || !strings.Contains(err.Error(), "SingleConnection") {
				t.Errorf("%s: %v", name, err)
			}
		}
		if _, err := NewPool(PoolOptions{Options: Options{URI: "chunk://127.0.0.1/", SingleConnection: true}, MaxConnections: 1}); err == nil {
			t.Error("a pool took the option")
		}
		_, client := start("")
		if _, err := client.TransactionWithResult(t.Context(), func(*Tx) error { return nil }, TxID([]byte("id")), TxIDRetries(1)); err == nil || !strings.Contains(err.Error(), "SingleConnection") {
			t.Error(err)
		}
	})
}
