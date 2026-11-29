package chunkdb

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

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

func failoverHello(role string, readOnly bool, features ...string) string {
	return failoverHelloWithSignature(testfixture.RespNull, role, readOnly, features...)
}

func failoverHelloWithSignature(signature, role string, readOnly bool, features ...string) string {
	base := helloReplyWith(signature, append([]string{"failover"}, features...)...)
	return addFailoverFields(base, testfixture.RespMap(
		"replication", testfixture.RespMap("role", testfixture.RespBulk(role), "read_only", testfixture.RespBool(readOnly)),
	))
}

// addFailoverFields appends the entries of one RESP map to another.
func addFailoverFields(base, extra string) string {
	baseHeader, baseFields, _ := strings.Cut(base, "\r\n")
	extraHeader, extraFields, _ := strings.Cut(extra, "\r\n")
	baseCount, _ := strconv.Atoi(baseHeader[1:])
	extraCount, _ := strconv.Atoi(extraHeader[1:])
	return "%" + strconv.Itoa(baseCount+extraCount) + "\r\n" + baseFields + extraFields
}

func failoverSchema(epoch, idType string, follower, fenced bool) string {
	column := testfixture.FakeColumn(1, "id", idType, false, true, testfixture.RespNull)
	base := describeReply("world", 1, []string{column})
	if follower {
		base = strings.Replace(base, testfixture.RespBulk("options")+"%8\r\n", testfixture.RespBulk("options")+"%9\r\n"+
			testfixture.RespBulk("follower")+testfixture.RespBool(true), 1)
	}
	revision := testfixture.RespInt(10)
	fields := []string{"epoch", testfixture.RespBulk(epoch), "revision", revision}
	if fenced {
		fields[3] = testfixture.RespNull
		fields = append(fields, "fenced", testfixture.RespBulk("recovery required"))
	}
	return addFailoverFields(base, testfixture.RespMap(fields...))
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

func failoverPeer(t *testing.T, primary *atomic.Bool, epoch, idType string, handler func(*fakeServer, net.Conn, string), features ...string) *fakeServer {
	t.Helper()
	return newFakeServer(t, func(server *fakeServer, conn net.Conn, command string) {
		switch verbOf(command) {
		case "HELLO":
			role := "follower"
			if primary.Load() {
				role = "primary"
			}
			writeRaw(conn, failoverHello(role, false, features...))
		case "DESCRIBE":
			writeRaw(conn, failoverSchema(epoch, idType, !primary.Load(), false))
		default:
			handler(server, conn, command)
		}
	})
}

func connectFailover(t *testing.T, first, second *fakeServer, depth int) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := Connect(ctx, Options{Addresses: []string{first.addr(), second.addr()}, Table: "world", PipelineDepth: depth})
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
		{name: "legacy", hello: helloReply},
		{name: "read-only", hello: failoverHello("primary", true)},
		{name: "follower", hello: failoverHello("follower", false)},
		{name: "mixed follower", hello: failoverHello("mixed", false),
			describe: failoverSchema(testfixture.WatchEpoch, "u8", true, false), wantProbe: []string{"DESCRIBE world"}},
		{name: "fenced table", hello: failoverHello("unknown", false),
			describe: failoverSchema(testfixture.WatchEpoch, "u8", false, true), wantProbe: []string{"DESCRIBE world"}},
		{name: "frozen status", hello: failoverHello("unknown", false), describe: "-ERR NO_TABLE hidden\r\n",
			status: failoverStatus("world", "frozen", "primary"), wantProbe: []string{"DESCRIBE world", "SHOW STATUS"}},
		{name: "different table", hello: failoverHello("primary", false), describe: "-ERR NO_TABLE missing\r\n",
			status: failoverStatus("other", "ok", "primary"), wantProbe: []string{"DESCRIBE world", "SHOW STATUS"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := newFakeServer(t, func(_ *fakeServer, conn net.Conn, command string) {
				switch command {
				case "HELLO 3":
					writeRaw(conn, tc.hello)
				case "DESCRIBE world":
					writeRaw(conn, tc.describe)
				case "SHOW STATUS":
					writeRaw(conn, tc.status)
				default:
					writeServerError(conn, "ERR INTERNAL unexpected command")
				}
			})
			second := newFakeServer(t, func(server *fakeServer, conn net.Conn, command string) {
				switch command {
				case "HELLO 3":
					writeRaw(conn, failoverHello("mixed", false))
				case "DESCRIBE world":
					writeServerError(conn, "ERR NO_TABLE hidden")
				case "SHOW STATUS":
					writeRaw(conn, failoverStatus("world", "ok", "primary"))
				default:
					genericHandler(server, conn, command)
				}
			})
			c := connectFailover(t, first, second, 1)
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := append([]string{"HELLO 3"}, tc.wantProbe...)
			if got := first.commands(); !slices.Equal(got, want) {
				t.Fatalf("first endpoint got %q, want %q", got, want)
			}
			info := c.ServerInfo()
			if info.Address != second.addr() || info.ReplicationRole != "mixed" ||
				!slices.Equal(second.commands(), []string{"HELLO 3", "DESCRIBE world", "SHOW STATUS", "PING"}) {
				t.Fatal(info, second.commands())
			}
		})
	}
}

func TestPrimaryDiscoveryRetriesOnePassAndRejectsAmbiguity(t *testing.T) {
	t.Run("second pass", func(t *testing.T) {
		var attempts atomic.Int32
		first := newFakeServer(t, func(_ *fakeServer, conn net.Conn, command string) {
			switch command {
			case "HELLO 3":
				role := "follower"
				if attempts.Add(1) == 2 {
					role = "primary"
				}
				writeRaw(conn, failoverHello(role, false))
			case "DESCRIBE world":
				writeRaw(conn, failoverSchema(promotedEpoch, "u8", false, false))
			}
		})
		second := failoverPeer(t, &atomic.Bool{}, testfixture.WatchEpoch, "u8", genericHandler)
		c := connectFailover(t, first, second, 1)
		if c.ServerInfo().Address != first.addr() || second.acceptedConns() != 2 || attempts.Load() != 2 {
			t.Fatal(first.commands(), second.commands())
		}
	})
	t.Run("exhausted", func(t *testing.T) {
		var primary atomic.Bool
		first := failoverPeer(t, &primary, testfixture.WatchEpoch, "u8", genericHandler)
		second := failoverPeer(t, &primary, testfixture.WatchEpoch, "u8", genericHandler)
		_, err := ConnectURI(t.Context(), "chunk://"+first.addr()+","+second.addr()+"/world")
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "no writable primary") ||
			first.acceptedConns() != 2 || second.acceptedConns() != 2 {
			t.Fatal(err, first.commands(), second.commands())
		}
	})
	t.Run("two primaries", func(t *testing.T) {
		var primary atomic.Bool
		primary.Store(true)
		first := failoverPeer(t, &primary, testfixture.WatchEpoch, "u8", genericHandler)
		second := failoverPeer(t, &primary, promotedEpoch, "u8", genericHandler)
		_, err := Connect(t.Context(), Options{Table: "world", Addresses: []string{first.addr(), second.addr()}})
		if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "writable at both") ||
			first.acceptedConns() != 1 || second.acceptedConns() != 1 {
			t.Fatal(err, first.commands(), second.commands())
		}
	})
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := newFakeServer(t, func(_ *fakeServer, _ net.Conn, _ string) { cancel() })
		var primary atomic.Bool
		primary.Store(true)
		second := failoverPeer(t, &primary, promotedEpoch, "u8", genericHandler)
		_, err := Connect(ctx, Options{Table: "world", Addresses: []string{first.addr(), second.addr()}})
		if !errors.Is(err, context.Canceled) || second.acceptedConns() != 0 {
			t.Fatal(err, second.commands())
		}
	})
	t.Run("closed during HELLO", func(t *testing.T) {
		first := newClosingFakeServer(t)
		var primary atomic.Bool
		primary.Store(true)
		second := failoverPeer(t, &primary, promotedEpoch, "u8", genericHandler)
		c := connectFailover(t, first, second, 1)
		if c.ServerInfo().Address != second.addr() || first.acceptedConns() != 1 {
			t.Fatal(first.commands(), second.commands())
		}
	})
}

func TestPrimaryDiscoveryVerifiesEveryAuthenticatedTLSCandidate(t *testing.T) {
	certificate, ca := testfixture.EcdsaCertificate(t)
	config := &tls.Config{Certificates: []tls.Certificate{certificate}}
	makePeer := func(tamper bool) *fakeServer {
		login := &fakeLogin{
			user: "bot", password: "password", tamper: tamper, certificate: certificate.Certificate[0],
			hello: func(signature string) string {
				return failoverHelloWithSignature(signature, "primary", false)
			},
		}
		return newTLSFakeServer(t, config, login.handler(func(server *fakeServer, conn net.Conn, command string) {
			if command == "DESCRIBE world" {
				writeRaw(conn, failoverSchema(promotedEpoch, "u8", false, false))
			} else {
				genericHandler(server, conn, command)
			}
		}))
	}
	first, second := makePeer(true), makePeer(false)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := Connect(ctx, Options{
		URI: "chunks://bot:password@" + first.addr() + "," + second.addr() + "/world",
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
	if client.ServerInfo().Address != second.addr() || !slices.Equal(first.commands(), wantLogin) ||
		!slices.Equal(second.commands(), append(wantLogin, "DESCRIBE world", "PING")) {
		t.Fatal(first.commands(), second.commands())
	}
}

const failoverWrite = "SET BLOCK 0 0 IN world id = 1"

func TestFollowerRefusalKeepsPipelinedOutcomes(t *testing.T) {
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	queuedWrite := "SET BLOCK 1 0 IN world id = 2"
	firstSent := make(chan struct{})
	first := failoverPeer(t, &oldPrimary, testfixture.WatchEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
		switch command {
		case failoverWrite:
			close(firstSent)
		case queuedWrite:
			oldPrimary.Store(false)
			newPrimary.Store(true)
			writeServerError(conn, "ERR INVALID_ARGUMENT reason=follower table=world follower refuses writes")
		}
	})
	second := failoverPeer(t, &newPrimary, promotedEpoch, "u8", genericHandler)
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
	if second.acceptedConns() != 1 || !slices.Equal(second.commands(), []string{"HELLO 3"}) {
		t.Fatal("a failed write was replayed", second.commands())
	}
	if _, err := c.Do(ctx, failoverWrite); err != nil {
		t.Fatal(err)
	}
	if c.ServerInfo().Address != second.addr() || second.lastCommand(t) != failoverWrite {
		t.Fatal(second.commands())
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
	first := failoverPeer(t, &oldPrimary, testfixture.WatchEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
		if commandOf(command) == "SET BLOCK" {
			oldPrimary.Store(false)
			newPrimary.Store(true)
			_ = conn.Close()
		}
	})
	second := failoverPeer(t, &newPrimary, promotedEpoch, "u16", genericHandler)
	c := connectFailover(t, first, second, 1)
	_, err := c.SetBlock(t.Context(), "", 0, 0, Record{"id": 1})
	assertUnknownWrite(t, err, "SET BLOCK")
	if params := first.lastParams(t); len(params) != 1 || len(params[0]) != 8 || binary.LittleEndian.Uint64(params[0]) != 1 {
		t.Fatalf("old write got %v", params)
	}
	if !slices.Equal(second.commands(), []string{"HELLO 3"}) {
		t.Fatal("lost write was replayed", second.commands())
	}
	if _, err := c.SetBlock(t.Context(), "", 0, 0, Record{"id": 256}); err != nil {
		t.Fatal(err)
	}
	if params := second.lastParams(t); len(params) != 1 || len(params[0]) != 8 || binary.LittleEndian.Uint64(params[0]) != 256 {
		t.Fatalf("new write got %v", params)
	}
	if info := c.ServerInfo(); info.Address != second.addr() {
		t.Fatal(info.Address)
	}
}

func TestFailoverDoesNotRepeatTransactionAfterLostCommit(t *testing.T) {
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	first := failoverPeer(t, &oldPrimary, testfixture.WatchEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
		switch commandOf(command) {
		case "BEGIN":
			writeSimple(conn, "OK")
		case "SET BLOCK":
			writeRaw(conn, testfixture.RespNull)
		case "COMMIT":
			oldPrimary.Store(false)
			newPrimary.Store(true)
			_ = conn.Close()
		}
	})
	second := failoverPeer(t, &newPrimary, promotedEpoch, "u8", genericHandler)
	c := connectFailover(t, first, second, 1)
	var runs int
	_, err := c.Transaction(t.Context(), func(tx *Tx) error {
		runs++
		return tx.SetBlock(t.Context(), "", 0, 0, Record{"id": 1})
	})
	assertUnknownWrite(t, err, "COMMIT")
	if runs != 1 || !slices.Equal(second.commands(), []string{"HELLO 3"}) {
		t.Fatal(runs, second.commands())
	}
	if err := c.Ping(t.Context()); err != nil || c.ServerInfo().Address != second.addr() {
		t.Fatal(err, second.commands())
	}
}

func TestFailoverPoolResolvesAgainOnNextLease(t *testing.T) {
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	first := failoverPeer(t, &oldPrimary, testfixture.WatchEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
		if command == failoverWrite {
			oldPrimary.Store(false)
			newPrimary.Store(true)
			_ = conn.Close()
		}
	})
	second := failoverPeer(t, &newPrimary, promotedEpoch, "u8", genericHandler)
	options := []string{first.addr(), second.addr()}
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
	if err := pool.Ping(t.Context()); err != nil || second.lastCommand(t) != "PING" {
		t.Fatal(err, second.commands())
	}
	if slices.Contains(second.commands(), failoverWrite) {
		t.Fatal("the pool replayed a write", second.commands())
	}
}

func TestFailoverRequiresDirectAddressForSourceLocalNumbers(t *testing.T) {
	var primary atomic.Bool
	primary.Store(true)
	first := failoverPeer(t, &primary, testfixture.WatchEpoch, "u8", genericHandler)
	second := failoverPeer(t, &atomic.Bool{}, promotedEpoch, "u8", genericHandler)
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
	for _, command := range first.commands() {
		if verb := verbOf(command); verb != "HELLO" && verb != "DESCRIBE" {
			t.Fatalf("source-local number reached the server in %q", command)
		}
	}
	for _, stmt := range []string{
		"SET BLOCK 0 0 IN world label = 'it''s IF VERSION 7'",
		"DELETE BLOCK 0 0 FROM world IF version = 7",
	} {
		if _, err := client.Do(ctx, stmt); err != nil || first.lastCommand(t) != stmt {
			t.Fatal(stmt, err, first.commands())
		}
	}
}

func TestTypedWritePreservesFollowerRefusal(t *testing.T) {
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	first := failoverPeer(t, &oldPrimary, testfixture.WatchEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
		if commandOf(command) == "SET BLOCK" {
			oldPrimary.Store(false)
			newPrimary.Store(true)
			writeServerError(conn, "ERR INVALID_ARGUMENT reason=follower table=world follower refuses writes")
		}
	})
	second := failoverPeer(t, &newPrimary, promotedEpoch, "u8", genericHandler)
	client := connectFailover(t, first, second, 1)
	_, err := client.SetBlock(t.Context(), "", 0, 0, Record{"id": 1})
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.ServerCode != CodeInvalidArgument ||
		refusal.Metadata.Reason != "follower" || refusal.Metadata.Table != "world" || refusal.RetryClass == RetryUnknownOutcome {
		t.Fatal(err)
	}
	if !slices.Equal(second.commands(), []string{"HELLO 3"}) {
		t.Fatal("typed write was replayed", second.commands())
	}
	if _, err := client.SetBlock(t.Context(), "", 0, 0, Record{"id": 2}); err != nil ||
		client.ServerInfo().Address != second.addr() {
		t.Fatal(err, second.commands())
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
			first := failoverPeer(t, &primary, testfixture.WatchEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
				if command == "DELETE BLOCK 0 0 FROM world RETURNING OLD id" {
					value := testfixture.RespInt(3)
					if malformed {
						value = testfixture.RespBulk("invalid integer")
					}
					rows := testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), value))
					writeRaw(conn, testfixture.RespMap("applied", testfixture.RespBool(true), "version", testfixture.RespInt(7), "rows", rows))
					_ = conn.Close()
				}
			})
			second := failoverPeer(t, &atomic.Bool{}, promotedEpoch, "u8", genericHandler)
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
			if !slices.Equal(first.commands(), want) {
				t.Fatal(first.commands())
			}
		})
	}
}

func TestDiscoveryReprobesWhenFirstPrimaryRetires(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	retire := make(chan struct{})
	retired := make(chan error, 1)
	var promoted atomic.Bool
	first := newFakeServer(t, func(_ *fakeServer, conn net.Conn, command string) {
		switch command {
		case "HELLO 3":
			role := "primary"
			if promoted.Load() {
				role = "follower"
			}
			writeRaw(conn, failoverHello(role, false))
		case "DESCRIBE world":
			writeRaw(conn, failoverSchema(testfixture.WatchEpoch, "u8", false, false))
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
	second := newFakeServer(t, func(server *fakeServer, conn net.Conn, command string) {
		switch command {
		case "HELLO 3":
			writeRaw(conn, failoverHello("mixed", false))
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
			writeRaw(conn, failoverSchema(promotedEpoch, "u8", false, false))
		default:
			genericHandler(server, conn, command)
		}
	})
	client, err := Connect(ctx, Options{Addresses: []string{first.addr(), second.addr()}, Table: "world"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if client.ServerInfo().Address != second.addr() || probes.Load() != 2 || first.acceptedConns() != 2 {
		t.Fatal(first.commands(), second.commands())
	}
}

func TestPinnedOperationOnRetiredSocketDoesNotSend(t *testing.T) {
	var primary atomic.Bool
	primary.Store(true)
	first := failoverPeer(t, &primary, testfixture.WatchEpoch, "u8", genericHandler)
	second := failoverPeer(t, &atomic.Bool{}, promotedEpoch, "u8", genericHandler)
	client := connectFailover(t, first, second, 1)
	ctx, err := client.pinSchemaConnection(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_ = schemaConnection(ctx, client).shutdown(connectionErrorf("", nil, "retired before send"))
	_, err = client.Do(ctx, failoverWrite)
	var outcome *Error
	if !errors.As(err, &outcome) || !errors.Is(err, ErrConnection) || outcome.RetryClass == RetryUnknownOutcome ||
		slices.Contains(first.commands(), failoverWrite) || !slices.Equal(second.commands(), []string{"HELLO 3"}) {
		t.Fatal(err, first.commands(), second.commands())
	}
}
