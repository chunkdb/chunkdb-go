package chunkdb_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"maps"
	"math"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestCheckTableAndSkipDamagedWire(t *testing.T) {
	const file, code, detail = "C_1_0.chk", "chunk_image_invalid", "chunk file header checksum mismatch"
	damage := []string{"chunk", testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0)),
		"file", testfixture.RespBulk(file), "code", testfixture.RespBulk(code), "detail", testfixture.RespBulk(detail)}
	check := testfixture.RespMap("chunks", testfixture.RespInt(2), "damaged", testfixture.RespArray(testfixture.RespMap(damage...)))
	backupFields := []string{"tables", testfixture.RespInt(1), "files", testfixture.RespInt(3), "bytes", testfixture.RespInt(42),
		"cuts", testfixture.RespArray(testfixture.RespMap(
			"table", testfixture.RespBulk("world"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(9)))}
	backup := testfixture.RespMap(append(backupFields, "skipped", testfixture.RespArray(
		testfixture.RespMap(append([]string{"table", testfixture.RespBulk("world")}, damage...)...)))...)
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "CHECK TABLE world AREA 0 0 TO 1 0":
			fakeserver.WriteRaw(conn, check)
		case "CHECK TABLE space CHUNK -1 2 3":
			fakeserver.WriteRaw(conn, testfixture.RespMap("chunks", testfixture.RespInt(0), "damaged", testfixture.RespArray()))
		case "BACKUP TO 'partial''copy' SKIP DAMAGED":
			fakeserver.WriteRaw(conn, backup)
		case "BACKUP TO 'plain'", "BACKUP TO 'missing' SKIP DAMAGED":
			fakeserver.WriteRaw(conn, testfixture.RespMap(backupFields...))
		default:
			fakeserver.WriteServerError(conn, "ERR SYNTAX unexpected statement")
		}
	}))
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	found, err := c.CheckTable(ctx, "world", ChunkSelector{Area: &Area{CX1: 1}})
	want := ChunkDamage{Chunk: []int64{1, 0}, File: file, Code: code, Detail: detail}
	if err != nil || found.Chunks != 2 || !reflect.DeepEqual(found.Damaged, []ChunkDamage{want}) {
		t.Fatal(found, err)
	}
	found, err = c.CheckTable(ctx, "space", ChunkSelector{Chunk3D: &ChunkCoord3D{CX: -1, CY: 2, CZ: 3}})
	if err != nil || found.Chunks != 0 || len(found.Damaged) != 0 {
		t.Fatal(found, err)
	}
	if _, err := c.CheckTable(ctx, "world", ChunkSelector{Blocks: &BlockRange{}}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	out, err := c.BackupWithOptions(ctx, "partial'copy", BackupOptions{SkipDamaged: true})
	if err != nil || out.Files != 3 || len(out.Cuts) != 1 || out.Cuts[0].Position.Revision != 9 ||
		!reflect.DeepEqual(out.Skipped, []SkippedChunk{{Table: "world", ChunkDamage: want}}) {
		t.Fatal(out, err)
	}
	if out, err := c.Backup(ctx, "plain"); err != nil || out.Skipped != nil {
		t.Fatal(out, err)
	}
	if _, err := c.BackupWithOptions(ctx, "missing", BackupOptions{SkipDamaged: true}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

const promotedEpoch = "fedcba9876543210fedcba9876543210"

func TestParseAddressList(t *testing.T) {
	raw := "chunks://bot:p%40ss,word@a,[::1]:5151/world"
	uri, err := ParseURI(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a:4242", "[::1]:5151"}
	if !uri.Secure || uri.User != "bot" || uri.Password != "p@ss,word" || uri.Path != "/world" ||
		uri.Address() != want[0] || !slices.Equal(uri.Addresses(), want) {
		t.Fatal(uri.Addresses(), uri.Address(), uri.Path)
	}
	if roundTrip, err := ParseURI(uri.String()); err != nil || roundTrip != uri {
		t.Fatal("address list did not round-trip", err)
	}
	uri.Addresses()[0] = "changed"
	if !slices.Equal(uri.Addresses(), want) {
		t.Fatal("caller modified the parsed endpoints")
	}

	options := []string{"b", "[2001:db8::1]:5000"}
	client, err := NewClient(Options{URI: raw, Addresses: options, Table: "maps"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	options[0] = "changed"
	resolved := client.URI()
	if !slices.Equal(resolved.Addresses(), []string{"b:4242", "[2001:db8::1]:5000"}) ||
		resolved.Password != uri.Password || !resolved.Secure || client.DefaultTable() != "maps" {
		t.Fatal(resolved.Addresses(), client.DefaultTable())
	}
	for _, raw := range []string{
		"chunk://a,/world", "chunk://,a/world", "chunk://a,,b/world", "chunk://a,a:4242/world",
		"chunk://a,b:65536/world", "chunk://a,::1/world", "chunk://a,[bad]/world",
		"chunk://bot:secret@a,b:wrong/world",
	} {
		if _, err := ParseURI(raw); !errors.Is(err, ErrConnection) || strings.Contains(err.Error(), "secret") {
			t.Errorf("invalid list returned %v", err)
		}
	}
	for _, opts := range []Options{
		{URI: "chunk://a,b/"},
		{URI: raw, Host: "override"},
		{Addresses: []string{"a", "b"}, Table: "world", Port: 4242},
		{Addresses: []string{}},
		{Addresses: []string{"bot:secret@a", "b"}, Table: "world"},
	} {
		if _, err := NewClient(opts); !errors.Is(err, ErrConnection) || strings.Contains(err.Error(), "secret") {
			t.Errorf("invalid options returned %v", err)
		}
	}
}

func failoverStatus(name, state, role string) string {
	flags := []string{"enabled", testfixture.RespArray(), "compat", testfixture.RespInt(0),
		"ro_compat", testfixture.RespInt(0), "incompat", testfixture.RespInt(0)}
	reason := testfixture.RespNull
	if state != "ok" {
		reason = testfixture.RespBulk("recovery required")
	}
	entries := []string{"name", testfixture.RespBulk(name), "state", testfixture.RespBulk(state),
		"reason", reason, "role", testfixture.RespBulk(role), "epoch", testfixture.RespBulk(promotedEpoch)}
	return testfixture.RespMap("read_only", testfixture.RespBool(false), "activation_pending", testfixture.RespBool(false),
		"directory", testfixture.RespMap(flags...), "tables", testfixture.RespArray(testfixture.RespMap(append(entries, flags...)...)))
}

func connectFailover(t *testing.T, first, second *fakeserver.Server, depth int) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := Connect(ctx, Options{Addresses: []string{first.Addr(), second.Addr()}, Table: "world", PipelineDepth: depth})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestDiscoverPrimaryChecksTableAndServingState(t *testing.T) {
	for _, tc := range []struct {
		name, hello, describe, status string
		wantProbe                     []string
	}{
		{name: "legacy", hello: fakeserver.HelloReply},
		{name: "read-only", hello: fakeserver.FailoverHello("primary", true)},
		{name: "follower", hello: fakeserver.FailoverHello("follower", false)},
		{name: "mixed follower", hello: fakeserver.FailoverHello("mixed", false),
			describe: fakeserver.FailoverSchema(testfixture.WatchEpoch, "u8", true, false), wantProbe: []string{"DESCRIBE world"}},
		{name: "fenced table", hello: fakeserver.FailoverHello("unknown", false),
			describe: fakeserver.FailoverSchema(testfixture.WatchEpoch, "u8", false, true), wantProbe: []string{"DESCRIBE world"}},
		{name: "frozen status", hello: fakeserver.FailoverHello("unknown", false), describe: "-ERR NO_TABLE hidden\r\n",
			status: failoverStatus("world", "frozen", "primary"), wantProbe: []string{"DESCRIBE world", "SHOW STATUS"}},
		{name: "different table", hello: fakeserver.FailoverHello("primary", false), describe: "-ERR NO_TABLE missing\r\n",
			status: failoverStatus("other", "ok", "primary"), wantProbe: []string{"DESCRIBE world", "SHOW STATUS"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, command string) {
				switch command {
				case "HELLO 3":
					fakeserver.WriteRaw(conn, tc.hello)
				case "DESCRIBE world":
					fakeserver.WriteRaw(conn, tc.describe)
				case "SHOW STATUS":
					fakeserver.WriteRaw(conn, tc.status)
				default:
					fakeserver.WriteServerError(conn, "ERR INTERNAL unexpected command")
				}
			})
			second := fakeserver.New(t, func(server *fakeserver.Server, conn net.Conn, command string) {
				switch command {
				case "HELLO 3":
					fakeserver.WriteRaw(conn, fakeserver.FailoverHello("mixed", false))
				case "DESCRIBE world":
					fakeserver.WriteServerError(conn, "ERR NO_TABLE hidden")
				case "SHOW STATUS":
					fakeserver.WriteRaw(conn, failoverStatus("world", "ok", "primary"))
				default:
					fakeserver.GenericHandler(server, conn, command)
				}
			})
			c := connectFailover(t, first, second, 1)
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := append([]string{"HELLO 3"}, tc.wantProbe...)
			if got := first.Commands(); !slices.Equal(got, want) {
				t.Fatalf("first endpoint got %q, want %q", got, want)
			}
			info := c.ServerInfo()
			if info.Address != second.Addr() || info.ReplicationRole != "mixed" ||
				!slices.Equal(second.Commands(), []string{"HELLO 3", "DESCRIBE world", "SHOW STATUS", "PING"}) {
				t.Fatal(info, second.Commands())
			}
		})
	}
}

func TestPrimaryDiscoveryRetriesOnePassAndRejectsAmbiguity(t *testing.T) {
	t.Run("second pass", func(t *testing.T) {
		var attempts atomic.Int32
		first := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, command string) {
			switch command {
			case "HELLO 3":
				role := "follower"
				if attempts.Add(1) == 2 {
					role = "primary"
				}
				fakeserver.WriteRaw(conn, fakeserver.FailoverHello(role, false))
			case "DESCRIBE world":
				fakeserver.WriteRaw(conn, fakeserver.FailoverSchema(promotedEpoch, "u8", false, false))
			}
		})
		second := fakeserver.FailoverPeer(t, &atomic.Bool{}, testfixture.WatchEpoch, "u8", fakeserver.GenericHandler)
		c := connectFailover(t, first, second, 1)
		if c.ServerInfo().Address != first.Addr() || second.AcceptedConns() != 2 || attempts.Load() != 2 {
			t.Fatal(first.Commands(), second.Commands())
		}
	})
	t.Run("exhausted", func(t *testing.T) {
		var primary atomic.Bool
		first := fakeserver.FailoverPeer(t, &primary, testfixture.WatchEpoch, "u8", fakeserver.GenericHandler)
		second := fakeserver.FailoverPeer(t, &primary, testfixture.WatchEpoch, "u8", fakeserver.GenericHandler)
		_, err := ConnectURI(t.Context(), "chunk://"+first.Addr()+","+second.Addr()+"/world")
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "no writable primary") ||
			first.AcceptedConns() != 2 || second.AcceptedConns() != 2 {
			t.Fatal(err, first.Commands(), second.Commands())
		}
	})
	t.Run("two primaries", func(t *testing.T) {
		var primary atomic.Bool
		primary.Store(true)
		first := fakeserver.FailoverPeer(t, &primary, testfixture.WatchEpoch, "u8", fakeserver.GenericHandler)
		second := fakeserver.FailoverPeer(t, &primary, promotedEpoch, "u8", fakeserver.GenericHandler)
		_, err := Connect(t.Context(), Options{Table: "world", Addresses: []string{first.Addr(), second.Addr()}})
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "writable at both") ||
			first.AcceptedConns() != 1 || second.AcceptedConns() != 1 {
			t.Fatal(err, first.Commands(), second.Commands())
		}
	})
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := fakeserver.New(t, func(_ *fakeserver.Server, _ net.Conn, _ string) { cancel() })
		var primary atomic.Bool
		primary.Store(true)
		second := fakeserver.FailoverPeer(t, &primary, promotedEpoch, "u8", fakeserver.GenericHandler)
		_, err := Connect(ctx, Options{Table: "world", Addresses: []string{first.Addr(), second.Addr()}})
		if !errors.Is(err, context.Canceled) || second.AcceptedConns() != 0 {
			t.Fatal(err, second.Commands())
		}
	})
	t.Run("closed during HELLO", func(t *testing.T) {
		first := fakeserver.NewClosing(t)
		var primary atomic.Bool
		primary.Store(true)
		second := fakeserver.FailoverPeer(t, &primary, promotedEpoch, "u8", fakeserver.GenericHandler)
		c := connectFailover(t, first, second, 1)
		if c.ServerInfo().Address != second.Addr() || first.AcceptedConns() != 1 {
			t.Fatal(first.Commands(), second.Commands())
		}
	})
}

func TestPrimaryDiscoveryVerifiesEveryAuthenticatedTLSCandidate(t *testing.T) {
	certificate, ca := testfixture.EcdsaCertificate(t)
	config := &tls.Config{Certificates: []tls.Certificate{certificate}}
	makePeer := func(tamper bool) *fakeserver.Server {
		login := &fakeserver.Login{
			User: "bot", Password: "password", Tamper: tamper, Certificate: certificate.Certificate[0],
			Hello: func(signature string) string {
				return fakeserver.FailoverHelloWithSignature(signature, "primary", false)
			},
		}
		return fakeserver.NewTLS(t, config, login.Handler(func(server *fakeserver.Server, conn net.Conn, command string) {
			if command == "DESCRIBE world" {
				fakeserver.WriteRaw(conn, fakeserver.FailoverSchema(promotedEpoch, "u8", false, false))
			} else {
				fakeserver.GenericHandler(server, conn, command)
			}
		}))
	}
	first, second := makePeer(true), makePeer(false)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := Connect(ctx, Options{
		URI: "chunks://bot:password@" + first.Addr() + "," + second.Addr() + "/world",
		CA:  ca, ChannelBinding: ChannelBindingRequire,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	wantLogin := []string{"HELLO 3 USER bot $1", "AUTH $1"}
	if client.ServerInfo().Address != second.Addr() || !slices.Equal(first.Commands(), wantLogin) ||
		!slices.Equal(second.Commands(), append(wantLogin, "DESCRIBE world", "PING")) {
		t.Fatal(first.Commands(), second.Commands())
	}
}

const failoverWrite = "SET BLOCK 0 0 IN world id = 1"

func TestFollowerRefusalKeepsPipelinedOutcomes(t *testing.T) {
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	queuedWrite := "SET BLOCK 1 0 IN world id = 2"
	firstSent := make(chan struct{})
	first := fakeserver.FailoverPeer(t, &oldPrimary, testfixture.WatchEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
		switch command {
		case failoverWrite:
			close(firstSent)
		case queuedWrite:
			oldPrimary.Store(false)
			newPrimary.Store(true)
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=follower table=world follower refuses writes")
		}
	})
	second := fakeserver.FailoverPeer(t, &newPrimary, promotedEpoch, "u8", fakeserver.GenericHandler)
	c := connectFailover(t, first, second, 2)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	firstErr := make(chan error, 1)
	go func() {
		_, err := c.Do(ctx, failoverWrite)
		firstErr <- err
	}()
	select {
	case <-firstSent:
	case <-ctx.Done():
		t.Fatal("first write never reached the old primary")
	}
	_, err := c.Do(ctx, queuedWrite)
	assertUnknownWrite(t, err, "SET BLOCK")
	var refused *Error
	if err := <-firstErr; !IsCode(err, CodeInvalidArgument) || !errors.As(err, &refused) ||
		refused.Metadata.Reason != "follower" || refused.RetryClass == RetryUnknownOutcome {
		t.Fatal(err)
	}
	if second.AcceptedConns() != 1 || !slices.Equal(second.Commands(), []string{"HELLO 3"}) {
		t.Fatal("a failed write was replayed", second.Commands())
	}
	if _, err := c.Do(ctx, failoverWrite); err != nil {
		t.Fatal(err)
	}
	if c.ServerInfo().Address != second.Addr() || second.LastCommand(t) != failoverWrite {
		t.Fatal(second.Commands())
	}
}

func assertUnknownWrite(t *testing.T, err error, command string) {
	t.Helper()
	var outcome *Error
	if !errors.Is(err, ErrConnection) || !errors.As(err, &outcome) ||
		outcome.Command != command || outcome.RetryClass != RetryUnknownOutcome {
		t.Fatalf("%s returned %v, want unknown outcome", command, err)
	}
}

func TestLostWriteRediscoveryRefreshesSchemaAtSameVersion(t *testing.T) {
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	first := fakeserver.FailoverPeer(t, &oldPrimary, testfixture.WatchEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
		if routing.Command(command) == "SET BLOCK" {
			oldPrimary.Store(false)
			newPrimary.Store(true)
			_ = conn.Close()
		}
	})
	second := fakeserver.FailoverPeer(t, &newPrimary, promotedEpoch, "u16", fakeserver.GenericHandler)
	c := connectFailover(t, first, second, 1)
	_, err := c.SetBlock(t.Context(), "", 0, 0, Record{"id": 1})
	assertUnknownWrite(t, err, "SET BLOCK")
	if params := first.LastParams(t); len(params) != 1 || len(params[0]) != 8 || binary.LittleEndian.Uint64(params[0]) != 1 {
		t.Fatalf("old write got %v", params)
	}
	if !slices.Equal(second.Commands(), []string{"HELLO 3"}) {
		t.Fatal("lost write was replayed", second.Commands())
	}
	if _, err := c.SetBlock(t.Context(), "", 0, 0, Record{"id": 256}); err != nil {
		t.Fatal(err)
	}
	if params := second.LastParams(t); len(params) != 1 || len(params[0]) != 8 || binary.LittleEndian.Uint64(params[0]) != 256 {
		t.Fatalf("new write got %v", params)
	}
	if info := c.ServerInfo(); info.Address != second.Addr() {
		t.Fatal(info.Address)
	}
}

func TestFailoverDoesNotRepeatTransactionAfterLostCommit(t *testing.T) {
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	first := fakeserver.FailoverPeer(t, &oldPrimary, testfixture.WatchEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
		switch routing.Command(command) {
		case "BEGIN":
			fakeserver.WriteSimple(conn, "OK")
		case "SET BLOCK":
			fakeserver.WriteRaw(conn, testfixture.RespNull)
		case "COMMIT":
			oldPrimary.Store(false)
			newPrimary.Store(true)
			_ = conn.Close()
		}
	})
	second := fakeserver.FailoverPeer(t, &newPrimary, promotedEpoch, "u8", fakeserver.GenericHandler)
	c := connectFailover(t, first, second, 1)
	var runs int
	_, err := c.Transaction(t.Context(), func(tx *Tx) error {
		runs++
		return tx.SetBlock(t.Context(), "", 0, 0, Record{"id": 1})
	})
	assertUnknownWrite(t, err, "COMMIT")
	if runs != 1 || !slices.Equal(second.Commands(), []string{"HELLO 3"}) {
		t.Fatal(runs, second.Commands())
	}
	if err := c.Ping(t.Context()); err != nil || c.ServerInfo().Address != second.Addr() {
		t.Fatal(err, second.Commands())
	}
}

func TestFailoverPoolResolvesAgainOnNextLease(t *testing.T) {
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	first := fakeserver.FailoverPeer(t, &oldPrimary, testfixture.WatchEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
		if command == failoverWrite {
			oldPrimary.Store(false)
			newPrimary.Store(true)
			_ = conn.Close()
		}
	})
	second := fakeserver.FailoverPeer(t, &newPrimary, promotedEpoch, "u8", fakeserver.GenericHandler)
	options := []string{first.Addr(), second.Addr()}
	pool, err := ConnectPool(t.Context(), PoolOptions{
		Options: Options{Table: "world", Addresses: options}, MinConnections: 1, MaxConnections: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	options[1] = "unused:4242"
	_, err = pool.Do(t.Context(), failoverWrite)
	assertUnknownWrite(t, err, "SET BLOCK")
	if err := pool.Ping(t.Context()); err != nil || second.LastCommand(t) != "PING" {
		t.Fatal(err, second.Commands())
	}
	if slices.Contains(second.Commands(), failoverWrite) {
		t.Fatal("the pool replayed a write", second.Commands())
	}
}

func TestFailoverRequiresDirectAddressForSourceLocalNumbers(t *testing.T) {
	var primary atomic.Bool
	primary.Store(true)
	first := fakeserver.FailoverPeer(t, &primary, testfixture.WatchEpoch, "u8", fakeserver.GenericHandler)
	second := fakeserver.FailoverPeer(t, &atomic.Bool{}, promotedEpoch, "u8", fakeserver.GenericHandler)
	client := connectFailover(t, first, second, 1)
	ctx := t.Context()
	if _, err := client.SetBlock(ctx, "", 0, 0, Record{"id": 1}, IfVersion(7)); !errors.Is(err, ErrProtocol) ||
		!strings.Contains(err.Error(), "IF VERSION requires a direct") {
		t.Fatal("typed version guard:", err)
	}
	if _, err := client.DeleteBlock(ctx, "", 0, 0, IfVersion(7)); !errors.Is(err, ErrProtocol) {
		t.Fatal("typed delete guard:", err)
	}
	schema, err := client.Schema(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.SetChunk(ctx, "", 0, 0, NewChunk(schema), IfVersion(7)); !errors.Is(err, ErrProtocol) ||
		!strings.Contains(err.Error(), "IF VERSION requires a direct") {
		t.Fatal("typed chunk guard:", err)
	}
	for _, control := range []func(context.Context, uint64) (bool, error){client.Cancel, client.KillConnection} {
		if ok, err := control(ctx, 7); ok || !errors.Is(err, ErrProtocol) ||
			!strings.Contains(err.Error(), "direct, single-address client") {
			t.Fatal("typed connection control:", ok, err)
		}
	}
	for _, tc := range []struct {
		statement string
		params    [][]byte
	}{
		{statement: "SET BLOCK -1 0 IN world id=1if\tversion 7"},
		{statement: "DELETE BLOCK 0 0 FROM world IF VERSION\t$1", params: [][]byte{make([]byte, 8)}},
		{statement: "SET CHUNK 0 0 IN world $1 IF VERSION 7", params: [][]byte{{1}}},
		{statement: "cancel 7"},
		{statement: " kIlL\tconnection 7;"},
	} {
		if _, err := client.Do(ctx, tc.statement, tc.params...); !errors.Is(err, ErrProtocol) ||
			!strings.Contains(err.Error(), "direct, single-address client") {
			t.Fatalf("%q: %v", tc.statement, err)
		}
	}
	for _, command := range first.Commands() {
		if verb := fakeserver.VerbOf(command); verb != "HELLO" && verb != "DESCRIBE" {
			t.Fatalf("source-local number reached the server in %q", command)
		}
	}
	for _, stmt := range []string{
		"SET BLOCK 0 0 IN world label = 'it''s IF VERSION 7'",
		"DELETE BLOCK 0 0 FROM world IF version = 7",
	} {
		if _, err := client.Do(ctx, stmt); err != nil || first.LastCommand(t) != stmt {
			t.Fatal(stmt, err, first.Commands())
		}
	}
}

func TestTypedWritePreservesFollowerRefusal(t *testing.T) {
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	first := fakeserver.FailoverPeer(t, &oldPrimary, testfixture.WatchEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
		if routing.Command(command) == "SET BLOCK" {
			oldPrimary.Store(false)
			newPrimary.Store(true)
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=follower table=world follower refuses writes")
		}
	})
	second := fakeserver.FailoverPeer(t, &newPrimary, promotedEpoch, "u8", fakeserver.GenericHandler)
	client := connectFailover(t, first, second, 1)
	_, err := client.SetBlock(t.Context(), "", 0, 0, Record{"id": 1})
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.ServerCode != CodeInvalidArgument ||
		refusal.Metadata.Reason != "follower" || refusal.Metadata.Table != "world" || refusal.RetryClass == RetryUnknownOutcome {
		t.Fatal(err)
	}
	if !slices.Equal(second.Commands(), []string{"HELLO 3"}) {
		t.Fatal("typed write was replayed", second.Commands())
	}
	if _, err := client.SetBlock(t.Context(), "", 0, 0, Record{"id": 2}); err != nil ||
		client.ServerInfo().Address != second.Addr() {
		t.Fatal(err, second.Commands())
	}
}

func TestDiscoveryReprobesWhenFirstPrimaryRetires(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	retire := make(chan struct{})
	retired := make(chan error, 1)
	var promoted atomic.Bool
	first := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, command string) {
		switch command {
		case "HELLO 3":
			role := "primary"
			if promoted.Load() {
				role = "follower"
			}
			fakeserver.WriteRaw(conn, fakeserver.FailoverHello(role, false))
		case "DESCRIBE world":
			fakeserver.WriteRaw(conn, fakeserver.FailoverSchema(testfixture.WatchEpoch, "u8", false, false))
			select {
			case <-retire:
			case <-ctx.Done():
				return
			}
			tcp := conn.(*net.TCPConn)
			if err := tcp.CloseWrite(); err != nil {
				retired <- err
				return
			}
			// B releases its reply after A's client read loop reacts to the
			// half-close and closes its own side of the socket.
			deadline, _ := ctx.Deadline()
			_ = tcp.SetReadDeadline(deadline)
			var b [1]byte
			_, err := tcp.Read(b[:])
			retired <- err
		}
	})
	var probes atomic.Int32
	second := fakeserver.New(t, func(server *fakeserver.Server, conn net.Conn, command string) {
		switch command {
		case "HELLO 3":
			fakeserver.WriteRaw(conn, fakeserver.FailoverHello("mixed", false))
		case "DESCRIBE world":
			if probes.Add(1) == 1 {
				promoted.Store(true)
				close(retire)
				select {
				case err := <-retired:
					if !errors.Is(err, io.EOF) {
						t.Errorf("former primary did not retire: %v", err)
					}
				case <-ctx.Done():
					return
				}
			}
			fakeserver.WriteRaw(conn, fakeserver.FailoverSchema(promotedEpoch, "u8", false, false))
		default:
			fakeserver.GenericHandler(server, conn, command)
		}
	})
	client, err := Connect(ctx, Options{Addresses: []string{first.Addr(), second.Addr()}, Table: "world"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if client.ServerInfo().Address != second.Addr() || probes.Load() != 2 || first.AcceptedConns() != 2 {
		t.Fatal(first.Commands(), second.Commands())
	}
}

func TestRawBackupStreamRequiresTypedAPI(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	client := newTestClient(t, server, nil)
	for _, statement := range []string{"BACKUP STREAM", " backup\tstream;", "BACKUP STREAM TABLES world"} {
		if _, err := client.Do(t.Context(), statement); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%q: %v", statement, err)
		}
	}
	if err := client.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := server.Commands(); len(got) != 2 || got[1] != "PING" || server.AcceptedConns() != 1 {
		t.Fatalf("raw backup reached the server or retired the connection: %v", got)
	}
}

func TestShowStatusWire(t *testing.T) {
	wire := testfixture.RespMap("version", testfixture.RespBulk("2.0.0"), "uptime_ms", "(18446744073709551615\r\n", "read_only", testfixture.RespBool(true),
		"directory", testfixture.RespMap("enabled", testfixture.RespArray(testfixture.RespBulk("commit_groups")), "compat", testfixture.RespInt(0), "ro_compat", testfixture.RespInt(0), "incompat", testfixture.RespInt(64)),
		"tables", testfixture.RespArray(
			testfixture.RespMap("name", testfixture.RespBulk("world"), "state", testfixture.RespBulk("ok"), "reason", testfixture.RespNull,
				"enabled", testfixture.RespArray(), "compat", testfixture.RespInt(0), "ro_compat", testfixture.RespInt(0), "incompat", testfixture.RespInt(0)),
			testfixture.RespMap("name", testfixture.RespBulk("space"), "state", testfixture.RespBulk("fenced"), "reason", testfixture.RespBulk("recovery_failed"),
				"enabled", testfixture.RespArray(), "compat", testfixture.RespInt(0), "ro_compat", testfixture.RespInt(0), "incompat", testfixture.RespInt(0))),
		"fenced", testfixture.RespArray(testfixture.RespMap("name", testfixture.RespBulk("map"), "reason", testfixture.RespBulk("recovery_failed"))),
		"activation_pending", testfixture.RespBool(true),
		"applied_catalog", testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", ":17\r\n"))
	c := newTestClient(t, fakeserver.New(t, fakeserver.RespondWith(wire)), nil)
	status, err := c.Status(t.Context())
	if err != nil || status.Version != "2.0.0" || status.UptimeMS != math.MaxUint64 || !status.ReadOnly ||
		!status.ActivationPending || status.Directory.Incompat != 64 || !reflect.DeepEqual(status.Directory.Enabled, []string{"commit_groups"}) ||
		!reflect.DeepEqual(status.Fenced, []FencedTable{{Name: "map", Reason: "recovery_failed"}}) || len(status.Tables) != 2 || status.Archive != nil {
		t.Fatal(status, err)
	}
	if status.Tables[0].State != "ok" || status.Tables[0].Reason != nil || status.Tables[1].State != "fenced" ||
		status.Tables[1].Reason == nil || *status.Tables[1].Reason != "recovery_failed" {
		t.Fatal(status.Tables)
	}
	if status.AppliedCatalog == nil || *status.AppliedCatalog != (Position{Epoch: testfixture.WatchEpoch, Revision: 17}) {
		t.Fatal(status.AppliedCatalog)
	}
}

func TestShowStatusArchiveWire(t *testing.T) {
	for _, tc := range []struct {
		mode, passError, errorWire string
	}{
		{mode: "dir", errorWire: testfixture.RespNull},
		{mode: "command", passError: "archive command stopped or timed out", errorWire: testfixture.RespBulk("archive command stopped or timed out")},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			archive := testfixture.RespMap("mode", testfixture.RespBulk(tc.mode),
				"last_seal_ms", testfixture.RespInt(123), "last_txn", "(18446744073709551614\r\n", "error", tc.errorWire,
				"staged_bytes", "(18446744073709551615\r\n",
				"tables", testfixture.RespArray(testfixture.RespMap("name", testfixture.RespBulk("world"), "revision", testfixture.RespInt(9), "time_bound_ms", ":120\r\n")))
			status := testfixture.RespMap("version", testfixture.RespBulk("2.0.0"), "uptime_ms", testfixture.RespInt(200),
				"read_only", testfixture.RespBool(false),
				"directory", testfixture.RespMap("enabled", testfixture.RespArray(testfixture.RespBulk("wal_archive")),
					"compat", testfixture.RespInt(0), "ro_compat", testfixture.RespInt(0), "incompat", testfixture.RespInt(0x800)),
				"tables", testfixture.RespArray(), "fenced", testfixture.RespArray(), "activation_pending", testfixture.RespBool(false),
				"archive", archive)
			c := newTestClient(t, fakeserver.New(t, fakeserver.RespondWith(status)), nil)
			got, err := c.Status(t.Context())
			var passError *string
			if tc.passError != "" {
				passError = &tc.passError
			}
			want := &ArchiveStatus{Mode: tc.mode, LastSealMS: 123, LastTxn: math.MaxUint64 - 1, Error: passError, StagedBytes: math.MaxUint64,
				Tables: []ArchiveTableStatus{{Name: "world", Revision: 9, TimeBoundMS: 120}}}
			if err != nil || !reflect.DeepEqual(got.Archive, want) {
				t.Fatal(got.Archive, err)
			}
		})
	}
}

func TestFlushWALStructuredFailure(t *testing.T) {
	server := fakeserver.New(t, fakeserver.RespondWith("-ERR OUTCOME_UNKNOWN stage=barrier_sync table=world durability sync failed\r\n"))
	c := newTestClient(t, server, nil)
	err := c.FlushWAL(t.Context())
	var detail *Error
	if !IsCode(err, CodeOutcomeUnknown) || !errors.As(err, &detail) || detail.RetryClass != RetryUnknownOutcome ||
		detail.Metadata.Stage != "barrier_sync" || detail.Metadata.Table != "world" || server.LastCommand(t) != "FLUSH WAL" {
		t.Fatal(err)
	}
}

func TestPromoteTableRejectsRoutedClient(t *testing.T) {
	opts := Options{URI: "chunk://127.0.0.1:1234,127.0.0.1:1235/world"}
	c, err := NewClient(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.PromoteTable(t.Context(), ""); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := c.Do(t.Context(), "PROMOTE TABLE world"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	p, err := NewPool(PoolOptions{Options: opts, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.PromoteTable(t.Context(), ""); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestWatchReplicationAndApplyWire(t *testing.T) {
	epoch := testfixture.RespBulk(testfixture.WatchEpoch)
	col := testfixture.FakeColumn(1, "n", "u64", false, false, testfixture.RespNull)
	memo := testfixture.FakeColumn(2, "memo", "text(16)", true, false, testfixture.RespNull)
	meta := testfixture.FakeColumn(3, "owner", "text(16)", true, false, testfixture.RespNull)
	check := testfixture.RespMap("name", testfixture.RespBulk("positive"), "expression", testfixture.RespBulk("n > 0"))
	defaultBytes := "\x01\x00\x00\x00\x00\x00\x00\x00"
	schema := testfixture.Push(testfixture.RespBulk("schema"), testfixture.RespMap(
		"epoch", epoch, "revision", testfixture.RespInt(11), "schema_version", testfixture.RespInt(2),
		"dims", testfixture.RespInt(3), "columns", testfixture.RespArray(col, memo), "chunk_columns", testfixture.RespArray(meta),
		"checks", testfixture.RespArray(check), "step", testfixture.RespArray(testfixture.RespMap(
			"kind", testfixture.RespBulk("retype"), "column_id", testfixture.RespInt(1),
			"default", testfixture.RespBulk(defaultBytes), "conversion", testfixture.RespBulk("exact"),
		)),
	))
	commit := func(rev int64, user string, chunks ...string) string {
		return testfixture.Push(testfixture.RespBulk("replication"), epoch, testfixture.RespInt(rev), testfixture.RespInt(123),
			user, testfixture.RespInt(2), testfixture.RespArray(chunks...),
			testfixture.RespNull, testfixture.RespNull, testfixture.RespNull)
	}
	rowCommit := commit(12, testfixture.RespBulk("writer"),
		testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(0), testfixture.RespInt(1),
			testfixture.RespInt(12), testfixture.RespBulk("rows"), testfixture.RespArray(
				testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(0), testfixture.RespInt(2),
					testfixture.RespArray(testfixture.RespBulk(defaultBytes), testfixture.RespNull))),
				testfixture.RespArray(testfixture.RespBulk("")),
			)))

	formSchema := &Schema{Version: 2, Dims: 3, ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 2,
		Columns:      []Column{{ID: 1, Name: "n", Type: TypeUint(64)}, {ID: 2, Name: "memo", Type: TypeText(16), Null: true}},
		ChunkColumns: []Column{{ID: 3, Name: "owner", Type: TypeText(16), Null: true}}}
	chunk := NewChunk(formSchema)
	chunk.SetBlock3D(0, 0, 0, Record{"n": uint64(2), "memo": "hi"})
	chunk.Version, chunk.CommitTimeMS = 13, 123
	form, err := EncodeChunk(formSchema, chunk)
	if err != nil {
		t.Fatal(err)
	}
	formCommit := commit(13, testfixture.RespNull,
		testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(1),
			testfixture.RespInt(13), testfixture.RespBulk("form"), testfixture.RespBulk(string(form))),
		testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0), testfixture.RespInt(1),
			testfixture.RespInt(13), testfixture.RespBulk("form"), testfixture.RespNull))
	collect := testfixture.Push(testfixture.RespBulk("collect"), epoch, testfixture.RespInt(14),
		testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0), testfixture.RespInt(1),
			testfixture.RespInt(13), testfixture.RespInt(123))))
	compact := testfixture.Push(testfixture.RespBulk("compact"), epoch, testfixture.RespInt(15), testfixture.RespInt(14))
	progress := testfixture.Push(testfixture.RespBulk("progress"), epoch, testfixture.RespInt(16))
	resync := testfixture.Push(testfixture.RespBulk("resync"), epoch, testfixture.RespInt(17), testfixture.RespNull, testfixture.RespNull)
	frames := schema + rowCommit + formCommit + collect + compact + progress + resync

	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch fakeserver.VerbOf(line) {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "replication_watch", "replication_apply"))
		case "WATCH":
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+frames)
		case "APPLY":
			fakeserver.WriteSimple(conn, "applied")
		case "UNWATCH":
			fakeserver.WriteSimple(conn, "OK")
		default:
			fakeserver.WriteServerError(conn, "ERR PERMISSION_DENIED right=READ table=world access denied")
		}
	})
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	after := Position{Epoch: testfixture.WatchEpoch, Revision: 10}
	w, err := c.WatchReplication(ctx, "world", &after)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.Start() != after || !slices.Equal(server.Commands(), []string{"HELLO 3", "HELLO 3", "WATCH world REPLICATION AFTER " + after.Epoch + " 10"}) {
		t.Fatal(w.Start(), server.Commands())
	}
	if err := w.Ack(ctx, 10); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := w.ReplaceAreas(ctx, Area{}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}

	se := nextWatch(t, w).(*ReplicationSchemaEvent)
	if se.Dims != 3 || se.Version != 2 || len(se.Columns) != 2 || len(se.ChunkColumns) != 1 ||
		!reflect.DeepEqual(se.Checks, []Check{{Name: "positive", Expression: "n > 0"}}) ||
		!reflect.DeepEqual(se.Steps, []ReplicationSchemaStep{{Kind: "retype", ColumnID: 1, Default: []byte(defaultBytes), Conversion: "exact"}}) {
		t.Fatalf("schema: %+v", se)
	}
	re := nextWatch(t, w).(*ReplicationEvent)
	if re.Position.Revision != 12 || re.CommitTimeMs != 123 || re.User == nil || *re.User != "writer" || re.SchemaVersion != 2 || len(re.Chunks) != 1 {
		t.Fatalf("row commit: %+v", re)
	}
	change := re.Chunks[0]
	if change.Kind != "rows" || change.CX != -1 || change.CY != 0 || change.CZ == nil || *change.CZ != 1 || change.Version != 12 ||
		len(change.Blocks) != 1 || !reflect.DeepEqual(change.ChunkRow, [][]byte{{}}) {
		t.Fatalf("row chunk: %+v", change)
	}
	block := change.Blocks[0]
	if block.X != -1 || block.Y != 0 || block.Z == nil || *block.Z != 2 || !reflect.DeepEqual(block.After, [][]byte{[]byte(defaultBytes), nil}) {
		t.Fatalf("block: %+v", block)
	}
	if outcome, err := c.Apply(ctx, re.ApplyBytes()); err != nil || outcome != ApplyApplied {
		t.Fatal(outcome, err)
	}
	if params := server.LastParams(t); len(params) != 1 || string(params[0]) != rowCommit {
		t.Fatal("APPLY changed the commit frame")
	}

	re = nextWatch(t, w).(*ReplicationEvent)
	if len(re.Chunks) != 2 || re.Chunks[0].Kind != "form" || !slices.Equal(re.Chunks[0].Form, form) ||
		re.Chunks[1].Kind != "form" || re.Chunks[1].Form != nil || string(re.ApplyBytes()) != formCommit {
		t.Fatalf("form commit: %+v", re)
	}
	ce := nextWatch(t, w).(*ReplicationCollectEvent)
	if ce.Position.Revision != 14 || len(ce.Chunks) != 1 || ce.Chunks[0].CX != 1 || ce.Chunks[0].CZ == nil ||
		*ce.Chunks[0].CZ != 1 || ce.Chunks[0].Version != 13 || ce.Chunks[0].CommitTimeMs != 123 {
		t.Fatalf("collect: %+v", ce)
	}
	if e := nextWatch(t, w).(*ReplicationCompactEvent); e.Position.Revision != 15 || e.Before != 14 {
		t.Fatal(e)
	}
	if e := nextWatch(t, w).(*ProgressEvent); e.Position.Revision != 16 {
		t.Fatal(e)
	}
	if e := nextWatch(t, w).(*ResyncEvent); e.Position.Revision != 17 {
		t.Fatal(e)
	}
	if err := w.Close(); err != nil || server.LastCommand(t) != "UNWATCH" {
		t.Fatal(err, server.Commands())
	}
}

func TestWatchReplicationRequiresCapability(t *testing.T) {
	server := fakeCatalogServer(t, fakeserver.HelloReply, "")
	p, err := NewPool(PoolOptions{Options: Options{URI: server.URI("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.WatchReplication(t.Context(), "world", nil); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if !slices.Equal(server.Commands(), []string{"HELLO 3"}) {
		t.Fatal(server.Commands())
	}
}

func usersHandler(s *fakeserver.Server, conn net.Conn, command string) {
	switch routing.Command(command) {
	case "CREATE USER", "ALTER USER", "DROP USER", "GRANT", "REVOKE":
		fakeserver.WriteSimple(conn, "OK")
	case "SHOW USERS":
		fakeserver.WriteRaw(conn, testfixture.RespArray(
			testfixture.RespMap("name", testfixture.RespBulk("admin"), "manages_users", testfixture.RespBool(true),
				"grants", testfixture.RespMap("*", testfixture.RespBulk("ADMIN"))),
			// The admin entry has no requires_channel_binding, as an older
			// server lists users.
			testfixture.RespMap("name", testfixture.RespBulk("bot"), "manages_users", testfixture.RespBool(false), "requires_channel_binding", testfixture.RespBool(true),
				"grants", testfixture.RespMap("world", testfixture.RespBulk("WRITE"), "terrain", testfixture.RespBulk("READ"))),
		))
	default:
		fakeserver.GenericHandler(s, conn, command)
	}
}

func TestClientUserStatements(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(usersHandler))
	client := newTestClient(t, server, func(o *Options) { o.Table = "world"; o.VerifierIterations = 5000 })
	ctx := t.Context()

	verifierParam := func(t *testing.T) {
		t.Helper()
		params := server.LastParams(t)
		if len(params) != 1 {
			t.Fatalf("got %d parameters, want the verifier", len(params))
		}
		if iterations, salt, _, _ := testfixture.ParseVerifier(t, string(params[0])); iterations != 5000 || len(salt) != 16 {
			t.Fatalf("got %d iterations and a %d-byte salt", iterations, len(salt))
		}
		if strings.Contains(string(params[0]), "hunter2") {
			t.Fatal("the password was sent")
		}
	}

	steps := []struct {
		run  func() error
		want string
	}{
		{func() error { return client.CreateUser(ctx, "bot", "hunter2", CreateUserOptions{}) }, "CREATE USER bot VERIFIER $1"},
		{func() error { return client.CreateUser(ctx, "ops", "hunter2", CreateUserOptions{ManagesUsers: true}) },
			"CREATE USER ops VERIFIER $1 MANAGES USERS"},
		{func() error {
			return client.CreateUser(ctx, "svc", "hunter2", CreateUserOptions{ManagesUsers: true, RequiresChannelBinding: true})
		}, "CREATE USER svc VERIFIER $1 MANAGES USERS REQUIRE CHANNEL BINDING"},
		{func() error {
			return client.CreateUser(ctx, "svc", "hunter2", CreateUserOptions{RequiresChannelBinding: true})
		},
			"CREATE USER svc VERIFIER $1 REQUIRE CHANNEL BINDING"},
		{func() error { return client.SetPassword(ctx, "bot", "hunter2") }, "ALTER USER bot VERIFIER $1"},
		{func() error { return client.SetManagesUsers(ctx, "bot", true) }, "ALTER USER bot MANAGES USERS"},
		{func() error { return client.SetManagesUsers(ctx, "bot", false) }, "ALTER USER bot NO MANAGES USERS"},
		{func() error { return client.SetRequiresChannelBinding(ctx, "bot", true) }, "ALTER USER bot REQUIRE CHANNEL BINDING"},
		{func() error { return client.SetRequiresChannelBinding(ctx, "bot", false) }, "ALTER USER bot NO REQUIRE CHANNEL BINDING"},
		{func() error { return client.Grant(ctx, RightRead, AllTables, "bot") }, "GRANT READ ON * TO bot"},
		{func() error { return client.Grant(ctx, RightWrite, "", "bot") }, "GRANT WRITE ON world TO bot"},
		{func() error { return client.Revoke(ctx, RightAdmin, "terrain", "bot") }, "REVOKE ADMIN ON terrain FROM bot"},
		{func() error { return client.DropUser(ctx, "bot") }, "DROP USER bot"},
	}
	for _, step := range steps {
		if err := step.run(); err != nil {
			t.Fatalf("%s: %v", step.want, err)
		}
		if got := server.LastCommand(t); got != step.want {
			t.Fatalf("got %q, want %q", got, step.want)
		}
		if strings.Contains(step.want, "VERIFIER") {
			verifierParam(t)
		} else if len(server.LastParams(t)) != 0 {
			t.Fatalf("%s: got parameters", step.want)
		}
	}

	users, err := client.Users(ctx)
	if err != nil {
		t.Fatalf("Users: %v", err)
	}
	want := []User{
		{Name: "admin", ManagesUsers: true, Grants: map[string]Right{"*": RightAdmin}},
		{Name: "bot", RequiresChannelBinding: true, Grants: map[string]Right{"world": RightWrite, "terrain": RightRead}},
	}
	if !slices.EqualFunc(users, want, func(a, b User) bool {
		return a.Name == b.Name && a.ManagesUsers == b.ManagesUsers && a.RequiresChannelBinding == b.RequiresChannelBinding && maps.Equal(a.Grants, b.Grants)
	}) {
		t.Fatalf("got %+v, want %+v", users, want)
	}
}

func TestUserVerifierAndRightsWire(t *testing.T) {
	grantMap := testfixture.RespMap("*", testfixture.RespBulk("READ"), "tenant_*", testfixture.RespBulk("WRITE"), "world", testfixture.RespBulk("ADMIN"))
	user := testfixture.RespMap("name", testfixture.RespBulk("bot"), "manages_users", testfixture.RespBool(false), "requires_channel_binding", testfixture.RespBool(true),
		"verifiers", testfixture.RespInt(2), "grants", grantMap, "server_rights", testfixture.RespArray(testfixture.RespBulk("MONITOR"), testfixture.RespBulk("BACKUP"), testfixture.RespBulk("REPLICATION")))
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, command string) {
		if command == "SHOW USERS" {
			fakeserver.WriteRaw(conn, testfixture.RespArray(user))
			return
		}
		usersHandler(s, conn, command)
	}))
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	verifier, err := ComputeVerifierWithSalt("fixture", []byte("0123456789abcdef"), DefaultVerifierIterations)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		call   func() error
		line   string
		params int
	}{
		{func() error {
			return c.CreateUserWithVerifier(ctx, "bot", verifier, CreateUserOptions{RequiresChannelBinding: true}, IfNotExists)
		}, "CREATE USER IF NOT EXISTS bot VERIFIER $1 REQUIRE CHANNEL BINDING", 1},
		{func() error { return c.SetVerifier(ctx, "bot", verifier) }, "ALTER USER bot VERIFIER $1", 1},
		{func() error { return c.GrantRights(ctx, AllTables, "bot", RightRead, RightBackup) }, "GRANT READ, BACKUP ON * TO bot", 0},
		{func() error { return c.RevokeRights(ctx, AllTables, "bot", RightAdmin, RightMonitor) }, "REVOKE ADMIN, MONITOR ON * FROM bot", 0},
	} {
		if err := tc.call(); err != nil {
			t.Fatal(tc.line, err)
		}
		if got := server.LastCommand(t); got != tc.line {
			t.Fatalf("got %q, want %q", got, tc.line)
		}
		if params := server.LastParams(t); len(params) != tc.params || (tc.params == 1 && string(params[0]) != verifier) {
			t.Fatalf("wrong parameters for %s", tc.line)
		}
	}
	users, err := c.Users(ctx)
	if err != nil || len(users) != 1 || users[0].Name != "bot" || users[0].Verifiers != 2 || !users[0].RequiresChannelBinding ||
		!maps.Equal(users[0].Grants, map[string]Right{"*": RightRead, "tenant_*": RightWrite, "world": RightAdmin}) ||
		!slices.Equal(users[0].ServerRights, []Right{RightMonitor, RightBackup, RightReplication}) {
		t.Fatal(users, err)
	}
	sent := len(server.Commands())
	for _, err := range []error{
		c.GrantRights(ctx, AllTables, "bot"),
		c.GrantRights(ctx, "tenant_*", "bot", RightRead, RightReplication),
		c.RevokeRights(ctx, AllTables, "bot", RightRead, Right("ALL")),
		c.SetVerifier(ctx, "bot", "fixture"),
	} {
		if !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
	if len(server.Commands()) != sent {
		t.Fatal("an invalid request reached the server")
	}
}

func TestClientUserStatementsValidateBeforeSending(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(usersHandler))
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	for name, run := range map[string]func() error{
		"user name":       func() error { return client.CreateUser(ctx, "Bot", "pw", CreateUserOptions{}) },
		"password user":   func() error { return client.SetPassword(ctx, "a b", "pw") },
		"manages user":    func() error { return client.SetManagesUsers(ctx, "", true) },
		"binding user":    func() error { return client.SetRequiresChannelBinding(ctx, "x-y", true) },
		"drop user":       func() error { return client.DropUser(ctx, "bot;") },
		"right":           func() error { return client.Grant(ctx, Right("ALL"), "world", "bot") },
		"table":           func() error { return client.Grant(ctx, RightRead, "World", "bot") },
		"grantee":         func() error { return client.Revoke(ctx, RightRead, "world", "TO") },
		"lowercase right": func() error { return client.Revoke(ctx, Right("read"), "world", "bot") },
	} {
		if err := run(); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%s: got %v, want a request error", name, err)
		}
	}
	if got := server.Commands(); len(got) != 1 {
		t.Fatalf("got %q, want HELLO alone", got)
	}
}

func TestClientPermissionDeniedIsTyped(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, command string) {
		switch routing.Command(command) {
		case "SHOW USERS":
			fakeserver.WriteServerError(conn, "ERR PERMISSION_DENIED reason=permission_denied right=MANAGES%20USERS table= MANAGES USERS")
		case "CREATE TABLE":
			fakeserver.WriteServerError(conn, "ERR PERMISSION_DENIED reason=permission_denied right=ADMIN table=* ADMIN on *")
		default:
			fakeserver.WriteServerError(conn, "ERR PERMISSION_DENIED reason=permission_denied right=WRITE table=world WRITE on world")
		}
	}))
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	cases := []struct {
		err     error
		right   string
		table   string
		command string
	}{
		{func() error { _, err := client.Do(ctx, "DELETE BLOCK 0 0 FROM world"); return err }(), "WRITE", "world", "DELETE BLOCK"},
		{func() error { _, err := client.Users(ctx); return err }(), "MANAGES USERS", "", "SHOW USERS"},
		{client.CreateTable(ctx, "t", TableSpec{Columns: []ColumnDef{{Name: "id", Type: TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2}),
			"ADMIN", "*", "CREATE TABLE"},
	}
	for _, testCase := range cases {
		err := testCase.err
		if !errors.Is(err, ErrPermissionDenied) || !errors.Is(err, ErrServer) || errors.Is(err, ErrAuth) {
			t.Fatalf("got %v, want ErrPermissionDenied and ErrServer", err)
		}
		var denied *PermissionDeniedError
		if !errors.As(err, &denied) || denied.Right != testCase.right || denied.Table != testCase.table {
			t.Fatalf("got %+v, want %s on %q", denied, testCase.right, testCase.table)
		}
		var typed *Error
		if !errors.As(err, &typed) || typed.ServerCode != CodePermissionDenied || typed.Command != testCase.command {
			t.Fatalf("got %+v", typed)
		}
		if !strings.Contains(err.Error(), "permission denied") {
			t.Fatalf("got %q", err)
		}
	}

	// Other server errors are not permission errors.
	if err := (&Error{Kind: KindServer, ServerCode: CodeNoTable}); errors.Is(err, ErrPermissionDenied) {
		t.Fatal("NO_TABLE matches ErrPermissionDenied")
	}
}

func TestClientUserStatementsRefuseEmptyPassword(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(usersHandler))
	client := newTestClient(t, server, nil)
	ctx := t.Context()
	before := len(server.Commands())
	for name, run := range map[string]func() error{
		"CreateUser":  func() error { return client.CreateUser(ctx, "bot", "", CreateUserOptions{}) },
		"SetPassword": func() error { return client.SetPassword(ctx, "bot", "") },
	} {
		if err := run(); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "empty password") {
			t.Errorf("%s with an empty password = %v", name, err)
		}
	}
	if got := len(server.Commands()); got != before {
		t.Fatalf("sent %d statements, want none", got-before)
	}
}

func TestClientSetUserLimits(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(usersHandler))
	client := newTestClient(t, server, nil)
	ctx := t.Context()
	connections, statements, off := uint64(4), uint64(200), uint64(0)
	for _, step := range []struct {
		limits UserLimits
		want   string
	}{
		{UserLimits{MaxConnections: &connections, StatementsPerSec: &statements}, "ALTER USER bot LIMIT max_connections = 4, statements_per_sec = 200"},
		{UserLimits{StatementsPerSec: &off}, "ALTER USER bot LIMIT statements_per_sec = 0"},
		{UserLimits{MaxConnections: &off}, "ALTER USER bot LIMIT max_connections = 0"},
	} {
		if err := client.SetUserLimits(ctx, "bot", step.limits); err != nil {
			t.Fatal(err)
		}
		if got := server.LastCommand(t); got != step.want {
			t.Fatalf("got %q, want %q", got, step.want)
		}
	}
	sent := len(server.Commands())
	if err := client.SetUserLimits(ctx, "bot", UserLimits{}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v for no limits", err)
	}
	if err := client.SetUserLimits(ctx, "Bad", UserLimits{MaxConnections: &connections}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v for a bad name", err)
	}
	if len(server.Commands()) != sent {
		t.Fatal("a refused call sent a statement")
	}
}

func TestClientRotatePasswordUsesTheLoginSalt(t *testing.T) {
	login := &fakeserver.Login{User: "bot", Password: "old-password"}
	server := fakeserver.New(t, login.Handler(usersHandler))
	client := newTestClient(t, server, func(o *Options) { o.URI = server.URI("bot:old-password") })
	if err := client.RotatePassword(t.Context(), "new-password"); err != nil {
		t.Fatal(err)
	}
	if got := server.LastCommand(t); got != "ALTER USER bot ADD VERIFIER $1" {
		t.Fatalf("got %q", got)
	}
	// The fake login sends this salt and 4096 iterations in its server-first.
	want, err := ComputeVerifierWithSalt("new-password", []byte("fake-salt-16byte"), 4096)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(server.LastParams(t)[0]); got != want {
		t.Fatalf("got verifier %q, want %q", got, want)
	}
	if client.URI().Password != "new-password" {
		t.Fatal("the client keeps the old password")
	}
	if err := client.RotatePassword(t.Context(), ""); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v for an empty password", err)
	}

	anonymous := newTestClient(t, fakeserver.New(t, fakeserver.WithHello(usersHandler)), nil)
	if err := anonymous.RotatePassword(t.Context(), "x"); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v for a client without a user", err)
	}
}

func TestDeleteReturningRetainsAcknowledgementAfterDisconnect(t *testing.T) {
	for _, malformed := range []bool{false, true} {
		name := "valid row"
		if malformed {
			name = "malformed row"
		}
		t.Run(name, func(t *testing.T) {
			var primary atomic.Bool
			primary.Store(true)
			first := fakeserver.FailoverPeer(t, &primary, testfixture.WatchEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
				if command == "DELETE BLOCK 0 0 FROM world RETURNING OLD id" {
					value := testfixture.RespInt(3)
					if malformed {
						value = testfixture.RespBulk("invalid integer")
					}
					rows := testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), value))
					fakeserver.WriteRaw(conn, testfixture.RespMap("applied", testfixture.RespBool(true), "version", testfixture.RespInt(7), "rows", rows))
					_ = conn.Close()
				}
			})
			second := fakeserver.FailoverPeer(t, &atomic.Bool{}, promotedEpoch, "u8", fakeserver.GenericHandler)
			client := connectFailover(t, first, second, 1)
			result, err := client.DeleteBlockReturning(t.Context(), "", 0, 0, Returning{Old: true, Columns: []string{"id"}})
			if !result.Applied || result.Version == nil || *result.Version != 7 {
				t.Fatal(result, err)
			}
			if malformed {
				if !errors.Is(err, ErrProtocol) || len(result.Rows) != 0 {
					t.Fatal(result, err)
				}
			} else if err != nil || len(result.Rows) != 1 || result.Rows[0].Values["id"] != uint64(3) {
				t.Fatal(result, err)
			}
			want := []string{"HELLO 3", "DESCRIBE world", "DESCRIBE world", "DELETE BLOCK 0 0 FROM world RETURNING OLD id"}
			if !slices.Equal(first.Commands(), want) {
				t.Fatal(first.Commands())
			}
		})
	}
}

type backupFile struct{ name, contents string }

func backupStreamFixture() ([]byte, int) {
	container := backupContainer(backupFile{"chunkdb.manifest", "root\x00\r\n"}, backupFile{"tables/world/table.manifest", "table"})
	return container, bytes.Index(container, []byte("root\x00"))
}

// backupContainer encodes files and one table as the CKST v1 wire container.
func backupContainer(files ...backupFile) []byte {
	le := binary.LittleEndian
	container := append([]byte("CKST\x01\x00\x00\x00"), make([]byte, 8)...)
	container = le.AppendUint32(container, 1)
	container = le.AppendUint32(container, uint32(len(files)))
	table := le.AppendUint32(nil, 5)
	table = append(table, "world"...)
	table = append(table, []byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2}...)
	table = le.AppendUint64(table, 27)
	container = append(container, table...)
	digest := crc32.ChecksumIEEE(container)
	for _, file := range files {
		descriptor := le.AppendUint32(nil, uint32(len(file.name)))
		descriptor = append(descriptor, file.name...)
		descriptor = le.AppendUint64(descriptor, uint64(len(file.contents)))
		descriptor = le.AppendUint32(descriptor, crc32.ChecksumIEEE([]byte(file.contents)))
		container = append(container, descriptor...)
		container = append(container, file.contents...)
		digest = crc32.Update(digest, crc32.IEEETable, descriptor)
	}
	container = append(container, "CKBE"...)
	return le.AppendUint32(container, digest)
}

func TestBackupStreamValidatesBeforeWriting(t *testing.T) {
	container, fileStart := backupStreamFixture()
	badFile, badTrailer := bytes.Clone(container), bytes.Clone(container)
	badFile[fileStart] ^= 1
	badTrailer[len(badTrailer)-1] ^= 1
	frames := func(data []byte) string {
		// Split headers, descriptors and file data across RESP bulks.
		return testfixture.RespBulk(string(data[:7])) + testfixture.RespBulk(string(data[7:25])) + testfixture.RespBulk(string(data[25:]))
	}
	for _, test := range []struct {
		name    string
		wire    string
		success bool
	}{
		{"valid", "+BACKUP STREAM\r\n" + frames(container) + testfixture.RespBulk(""), true},
		{"file checksum", "+BACKUP STREAM\r\n" + frames(badFile) + testfixture.RespBulk(""), false},
		{"trailer checksum", "+BACKUP STREAM\r\n" + frames(badTrailer) + testfixture.RespBulk(""), false},
		{"truncated trailer", "+BACKUP STREAM\r\n" + frames(container[:len(container)-1]) + testfixture.RespBulk(""), false},
		{"trailing payload", "+BACKUP STREAM\r\n" + frames(container) + testfixture.RespBulk("extra") + testfixture.RespBulk(""), false},
		{"missing terminator", "+BACKUP STREAM\r\n" + frames(container), false},
		{"bad terminator", "+BACKUP STREAM\r\n" + frames(container) + "$0\r\nxx", false},
		{"bad trailer frame end", "+BACKUP STREAM\r\n" + frames(container[:len(container)-8]) + "$8\r\n" + string(container[len(container)-8:]) + "xx" + testfixture.RespBulk(""), false},
		{"oversized frame", "+BACKUP STREAM\r\n$65409\r\n", false},
		{"start line", "+BACKUP STREAM\n" + frames(container) + testfixture.RespBulk(""), false},
		{"server refusal", "-ERR PERMISSION_DENIED reason=permission denied\r\n", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
				switch line {
				case "BACKUP STREAM":
					fakeserver.WriteRaw(conn, test.wire)
					_ = conn.Close()
				case "PING":
					fakeserver.WriteSimple(conn, "PONG")
				}
			}))
			c := newTestClient(t, server, nil)
			var dst bytes.Buffer
			backup, err := c.BackupStream(t.Context(), &dst)
			if test.success {
				if err != nil || !bytes.Equal(dst.Bytes(), container) || backup.Tables != 1 || backup.Files != 2 || backup.Bytes != 12 ||
					len(backup.Cuts) != 1 || backup.Cuts[0] != (BackupCut{Table: "world", Position: Position{Epoch: "01000000000000000000000000000002", Revision: 27}}) {
					t.Fatal(backup, dst.Len(), err)
				}
			} else if err == nil || dst.Len() != 0 {
				t.Fatal("invalid stream published", dst.Len(), err)
			}
			if test.name == "server refusal" && !IsCode(err, CodePermissionDenied) {
				t.Fatal(err)
			}
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestBackupStreamCancellationBeforeTerminator(t *testing.T) {
	container, _ := backupStreamFixture()
	sent := make(chan struct{})
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		if line == "BACKUP STREAM" {
			fakeserver.WriteRaw(conn, "+BACKUP STREAM\r\n"+testfixture.RespBulk(string(container)))
			close(sent)
		}
	}))
	c := newTestClient(t, server, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	var dst bytes.Buffer
	go func() {
		_, err := c.BackupStream(ctx, &dst)
		finished <- err
	}()
	select {
	case <-sent:
	case <-time.After(2 * time.Second):
		t.Fatal("backup never started")
	}
	cancel()
	if err := <-finished; !errors.Is(err, ErrTimeout) || dst.Len() != 0 {
		t.Fatal(err, dst.Len())
	}
}

func TestApplyCatalogPositionsWire(t *testing.T) {
	snapshot := testfixture.Push(append(catalogSnapshotFields(), "#t\r\n", testfixture.RespBulk("snapshot"))...)
	source := fakeCatalogServer(t, catalogHello, snapshot)
	watch, err := newTestClient(t, source, nil).WatchCatalog(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	event := nextWatch(t, watch).(*CatalogEvent)

	position := Position{Epoch: testfixture.WatchEpoch, Revision: math.MaxUint64}
	push := ">3\r\n$8\r\nprogress\r\n$32\r\n" + position.Epoch + "\r\n(18446744073709551615\r\n"
	reply := testfixture.RespMap("epoch", testfixture.RespBulk(position.Epoch), "revision", "(18446744073709551615\r\n", "future", "#t\r\n")
	start := testfixture.RespMap("epoch", testfixture.RespBulk(position.Epoch), "revision", ":6\r\n")
	var applied atomic.Uint32
	s := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, c net.Conn, line string) {
		switch line {
		case "SHOW APPLIED CATALOG":
			switch applied.Load() {
			case 2:
				fakeserver.WriteRaw(c, reply)
			case 1:
				fakeserver.WriteRaw(c, start)
			default:
				fakeserver.WriteRaw(c, "_\r\n")
			}
		case "APPLY CATALOG $1":
			params := s.ParamsOf(c)
			if len(params) != 1 {
				t.Error(params)
				fakeserver.WriteSimple(c, "unexpected")
				return
			}
			switch string(params[0]) {
			case snapshot:
				applied.Store(1)
				fakeserver.WriteRaw(c, start)
			case push:
				if applied.Load() == 0 {
					fakeserver.WriteRaw(c, "-ERR INVALID_ARGUMENT reason=catalog_snapshot_required APPLY CATALOG needs a whole catalog for this epoch\r\n")
					return
				}
				applied.Store(2)
				fakeserver.WriteRaw(c, reply)
			default:
				t.Errorf("unexpected catalog frame: %q", params[0])
				fakeserver.WriteSimple(c, "unexpected")
			}
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(c, "unexpected")
		}
	}))
	c := newTestClient(t, s, nil)
	if got, err := c.AppliedCatalog(t.Context()); got != nil || err != nil {
		t.Fatal(got, err)
	}
	if _, err := c.ApplyCatalogProgress(t.Context(), position); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	} else {
		var rejection *Error
		if !errors.As(err, &rejection) || rejection.Metadata.Reason != "catalog_snapshot_required" {
			t.Fatal(err)
		}
	}
	if got, err := c.AppliedCatalog(t.Context()); got != nil || err != nil {
		t.Fatal(got, err)
	}
	if got, err := c.ApplyCatalog(t.Context(), event.ApplyBytes()); got != event.Position || err != nil {
		t.Fatal(got, err)
	}
	if got, err := c.ApplyCatalogProgress(t.Context(), position); got != position || err != nil {
		t.Fatal(got, err)
	}
	if got, err := c.AppliedCatalog(t.Context()); got == nil || *got != position || err != nil {
		t.Fatal(got, err)
	}
}

func TestPoolCatalogReplayInvalidatesOtherLeases(t *testing.T) {
	const partialFailure = "-ERR INTERNAL reason=internal internal error\r\n"
	for _, tc := range []struct {
		name         string
		partialError bool
	}{
		{name: "typed success"},
		{name: "raw partial failure", partialError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			description := func(typ, epoch string) string {
				reply := fakeserver.DescribeReply("world", 1, []string{
					testfixture.FakeColumn(1, "v", "u8", false, false, "_\r\n"),
					testfixture.FakeColumn(2, "n", typ, false, false, "_\r\n"),
				})
				return strings.Replace(reply, "%6\r\n", "%7\r\n", 1) + testfixture.RespBulk("epoch") + testfixture.RespBulk(epoch)
			}
			oldEpoch, newEpoch := strings.Repeat("c", 32), strings.Repeat("b", 32)
			oldSchema, newSchema := description("text(8)", oldEpoch), description("bytes(8)", newEpoch)
			snapshot := testfixture.Push(append(catalogSnapshotFields(), "#t\r\n", testfixture.RespBulk("snapshot"))...)
			fetchStarted, releaseFetch := make(chan struct{}), make(chan struct{})
			var applied atomic.Bool
			var descriptions atomic.Int32
			server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, line string) {
				switch line {
				case "DESCRIBE world":
					if descriptions.Add(1) == 2 {
						close(fetchStarted)
						select {
						case <-releaseFetch:
						case <-ctx.Done():
							return
						}
						fakeserver.WriteRaw(conn, oldSchema)
						return
					}
					if applied.Load() {
						fakeserver.WriteRaw(conn, newSchema)
					} else {
						fakeserver.WriteRaw(conn, oldSchema)
					}
				case "APPLY CATALOG $1":
					if params := s.ParamsOf(conn); len(params) != 1 || string(params[0]) != snapshot {
						t.Error(params)
					}
					applied.Store(true)
					if tc.partialError {
						fakeserver.WriteRaw(conn, partialFailure)
					} else {
						fakeserver.WriteRaw(conn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", ":6\r\n"))
					}
				case "GET BLOCK 0 0 FROM world COLUMNS n WITH SCHEMA":
					fakeserver.WriteRaw(conn, "*2\r\n:1\r\n*1\r\n$3\r\nnew\r\n")
				default:
					t.Errorf("unexpected request %q", line)
					fakeserver.WriteSimple(conn, "unexpected")
				}
			}))
			pool := newTestPool(t, server, func(opts *PoolOptions) { opts.MinConnections = 2 })
			if err := pool.WithClient(ctx, func(ctx context.Context, reading *Client) error {
				warmed, err := reading.Schema(ctx, "world")
				if err != nil || warmed.Epoch != oldEpoch {
					t.Fatalf("warm schema = %+v, %v", warmed, err)
				}
				fetchDone := make(chan error, 1)
				go func() {
					_, err := reading.Describe(ctx, "world")
					fetchDone <- err
				}()
				select {
				case <-fetchStarted:
				case <-ctx.Done():
					t.Fatal("overlapping DESCRIBE did not start")
				}
				if tc.partialError {
					if _, err := pool.Do(ctx, "APPLY CATALOG $1", []byte(snapshot)); !IsCode(err, CodeInternal) {
						t.Fatal(err)
					}
				} else if _, err := pool.ApplyCatalog(ctx, []byte(snapshot)); err != nil {
					t.Fatal(err)
				}
				close(releaseFetch)
				if err := <-fetchDone; err != nil {
					t.Fatal(err)
				}
				got, err := reading.GetBlockWithOptions(ctx, "world", 0, 0, ReadOptions{WithSchema: true}, "n")
				if err != nil || got.SchemaVersion != 1 || !reflect.DeepEqual(got.Record["n"], []byte("new")) {
					t.Fatalf("after replay: %+v, %v", got, err)
				}
				if descriptions.Load() != 3 || server.AcceptedConns() != 2 {
					t.Fatalf("DESCRIBEs = %d, connections = %d", descriptions.Load(), server.AcceptedConns())
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
