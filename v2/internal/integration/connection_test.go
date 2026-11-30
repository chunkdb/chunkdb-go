package integration_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestIntegrationServerInfo(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)

	info := client.ServerInfo()
	if info == nil || info.Protocol != 3 || info.ServerVersion == "" {
		t.Fatalf("got %+v", info)
	}
	if info.MaxLineBytes != 65536 || info.MaxParameters != 65535 || info.MaxAreaChunks != 4096 ||
		info.MaxResponseBytes != 64<<20 || info.MaxScanLimit != 1024 {
		t.Fatalf("got limits %+v", info)
	}
	if info.Limits.TxnMaxWrittenChunks != 1024 || info.Limits.TxnMaxReadChunks != 8192 {
		t.Fatalf("unexpected transaction limits: %+v", info.Limits)
	}
	for _, feature := range []string{"write_tags", "secondary_indexes", "watch_channel", "replication_watch",
		"slot_partitions", "slot_members", "block_batches", "failover"} {
		if !info.Supports(feature) {
			t.Errorf("HELLO omitted %q: %v", feature, info.Features)
		}
	}
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if client.DefaultTable() != "" {
		t.Fatalf("got default table %q", client.DefaultTable())
	}
	// A connection without table selection never chooses a named default.
	tables, err := client.Tables(t.Context())
	if err != nil || len(tables) != 0 {
		t.Fatalf("fresh Tables: %v, %v", tables, err)
	}
	if _, err := client.Describe(t.Context(), ""); !errors.Is(err, chunkdb.ErrProtocol) {
		t.Fatalf("fresh Describe: %v, want local table-selection error", err)
	}
	createTable(t, client, "default", chunkdb.TableSpec{
		Columns:    []chunkdb.ColumnDef{{Name: "bits", Type: chunkdb.TypeBits(16)}},
		ChunkWidth: 16, ChunkHeight: 16,
	})
	schema, err := client.Describe(t.Context(), "default")
	if err != nil || schema.Table != "default" || len(schema.Columns) == 0 || schema.Columns[0].ID == 0 {
		t.Fatalf("Describe: %+v, %v", schema, err)
	}
}

func TestIntegrationDo(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	ctx := t.Context()

	if _, err := client.Do(ctx, "CREATE TABLE raw (a u8, b bytes(4) NULL) CHUNK 2 x 2"); err != nil {
		t.Fatalf("Do CREATE: %v", err)
	}
	reply, err := client.Do(ctx, "SET BLOCK 0 0 IN raw a = $1, b = $2", []byte{7, 0, 0, 0, 0, 0, 0, 0}, nil)
	if err != nil || reply.Kind != chunkdb.ReplyInteger {
		t.Fatalf("Do SET: %+v, %v", reply, err)
	}
	reply, err = client.Do(ctx, "GET BLOCK 0 0 FROM raw")
	if err != nil || reply.Kind != chunkdb.ReplyArray || len(reply.Array) != 2 || reply.Array[1].Kind != chunkdb.ReplyNull {
		t.Fatalf("Do GET: %+v, %v", reply, err)
	}
	if a, _ := reply.Array[0].Uint64(); a != 7 {
		t.Fatalf("got %+v", reply.Array[0])
	}
	// A wrong-size parameter is an ordinary error and leaves the connection
	// usable.
	if _, err := client.Do(ctx, "SET BLOCK 0 0 IN raw a = $1", []byte{1}); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
		t.Fatalf("got %v, want INVALID_ARGUMENT", err)
	}
	if _, err := client.Do(ctx, "GET NOTHING"); !chunkdb.IsCode(err, chunkdb.CodeSyntax) {
		t.Fatalf("got %v, want SYNTAX", err)
	}
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestIntegrationLogin(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})

	client := testclient.Connect(t, server, nil)
	if info := client.ServerInfo(); info == nil || !strings.HasPrefix(info.ServerSignature, "v=") {
		t.Fatalf("got ServerInfo %+v, want the server signature", info)
	}
	// The options log in as well.
	_ = testclient.Connect(t, server, func(o *chunkdb.Options) {
		o.URI = server.Base
		o.User, o.Password = integration.Admin, integration.AdminPassword
	}).Close()

	cases := map[string]struct {
		uri  string
		code string
	}{
		"wrong password": {server.URIAs(integration.Admin, "wrong"), chunkdb.CodeAuthFailed},
		"unknown user":   {server.URIAs("nobody", integration.AdminPassword), chunkdb.CodeAuthFailed},
		"no user":        {server.Base, chunkdb.CodeAuthRequired},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			client, err := chunkdb.NewClient(chunkdb.Options{
				URI:            testCase.uri,
				ConnectTimeout: 5 * time.Second,
				CommandTimeout: 5 * time.Second,
			})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer func() { _ = client.Close() }()

			err = client.Connect(t.Context())
			if !errors.Is(err, chunkdb.ErrAuth) {
				t.Fatalf("got %v, want ErrAuth", err)
			}
			var typed *chunkdb.Error
			if !errors.As(err, &typed) {
				t.Fatalf("got %T, want *chunkdb.Error", err)
			}
			if typed.ServerCode != testCase.code || typed.Phase != chunkdb.PhaseAuth {
				t.Fatalf("got code %q phase %q, want %s in phase %s", typed.ServerCode, typed.Phase, testCase.code, chunkdb.PhaseAuth)
			}
			if client.ServerInfo() != nil {
				t.Fatal("a failed handshake left ServerInfo set")
			}
		})
	}
}

func TestIntegrationAuthNone(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{AuthNone: true})
	ctx := t.Context()

	client := testclient.Connect(t, server, nil)
	if info := client.ServerInfo(); info == nil || info.ServerSignature != "" {
		t.Fatalf("got ServerInfo %+v, want no server signature", info)
	}
	createTable(t, client, "world", typesSpec)
	if _, err := client.SetBlock(ctx, "world", 0, 0, chunkdb.Record{"id": 1}); err != nil {
		t.Fatalf("SetBlock: %v", err)
	}

	// A user cannot log in where there are none.
	_, err := chunkdb.Connect(ctx, chunkdb.Options{URI: server.URIAs(integration.Admin, integration.AdminPassword), ConnectTimeout: 5 * time.Second})
	if !errors.Is(err, chunkdb.ErrServer) || errors.Is(err, chunkdb.ErrAuth) {
		t.Fatalf("got %v, want a server error", err)
	}
}

func TestIntegrationPipelining(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.PipelineDepth = 8; o.Table = "things" })
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)

	const writes = 64
	var group sync.WaitGroup
	for i := range writes {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := client.SetBlock(ctx, "", int64(i), 50, chunkdb.Record{"id": i, "name": strconv.Itoa(i)}); err != nil {
				t.Errorf("SetBlock(%d): %v", i, err)
			}
		}()
	}
	group.Wait()

	// Reads in flight together each get their own reply.
	for i := range writes {
		group.Add(1)
		go func() {
			defer group.Done()
			got, err := client.GetBlock(ctx, "", int64(i), 50, "id", "name")
			if err != nil || !sameRecord(got, chunkdb.Record{"id": uint64(i), "name": strconv.Itoa(i)}) {
				t.Errorf("block %d: got %v, %v", i, got, err)
			}
		}()
	}
	group.Wait()
}

func TestIntegrationPool(t *testing.T) {
	// One worker stays occupied per open connection, so the server needs at
	// least as many workers as the pool's connection ceiling.
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 8})

	pool, err := chunkdb.ConnectPool(t.Context(), chunkdb.PoolOptions{
		Options:        chunkdb.Options{URI: server.URI + "things", ConnectTimeout: 5 * time.Second, CommandTimeout: 5 * time.Second},
		MaxConnections: 4,
		MinConnections: 2,
		AcquireTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ConnectPool: %v", err)
	}
	defer func() { _ = pool.Close() }()

	ctx := t.Context()
	if err := pool.WithClient(ctx, func(ctx context.Context, client *chunkdb.Client) error {
		return client.CreateTable(ctx, "", typesSpec)
	}); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	var group sync.WaitGroup
	for i := range 32 {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := pool.SetBlock(ctx, "", int64(i), 60, chunkdb.Record{"id": i}); err != nil {
				t.Errorf("SetBlock(%d): %v", i, err)
			}
		}()
	}
	group.Wait()

	for i := range 32 {
		got, err := pool.GetBlock(ctx, "", int64(i), 60, "id")
		if err != nil || got["id"] != uint64(i) {
			t.Fatalf("block %d: got %v, %v", i, got, err)
		}
	}
	raw, err := pool.GetChunkRaw(ctx, "", 0, 15)
	if err != nil {
		t.Fatalf("GetChunkRaw: %v", err)
	}
	if _, err := pool.SetChunkRaw(ctx, "", 9, 9, raw); err != nil {
		t.Fatalf("SetChunkRaw: %v", err)
	}
	if got, err := pool.GetBlock(ctx, "", 36, 36, "id"); err != nil || got["id"] != uint64(0) {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestIntegrationTLS(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: true})
	ctx := t.Context()

	t.Run("trusted certificate", func(t *testing.T) {
		client, err := chunkdb.Connect(ctx, chunkdb.Options{
			URI:            server.URI,
			CA:             server.CAPEM,
			ConnectTimeout: 5 * time.Second,
			CommandTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		defer func() { _ = client.Close() }()

		// Logged in as the administrator over TLS.
		if info := client.ServerInfo(); info == nil || info.Protocol != 3 || !strings.HasPrefix(info.ServerSignature, "v=") {
			t.Fatalf("got ServerInfo %+v", info)
		}
		createTable(t, client, "things", typesSpec)
		record := chunkdb.Record{"id": uint64(3), "blob": []byte("\r\n\x00tls")}
		if _, err := client.SetBlock(ctx, "things", 1, 1, record); err != nil {
			t.Fatalf("SetBlock: %v", err)
		}
		if got, err := client.GetBlock(ctx, "things", 1, 1, "id", "blob"); err != nil || !sameRecord(got, record) {
			t.Fatalf("GetBlock: %v, %v", got, err)
		}
		if chunk, err := client.GetChunk(ctx, "things", 0, 0); err != nil || chunk.Block(1, 1)["id"] != uint64(3) {
			t.Fatalf("GetChunk: %v", err)
		}
	})

	t.Run("insecure skips verification", func(t *testing.T) {
		client, err := chunkdb.Connect(ctx, chunkdb.Options{
			URI:            server.URI,
			TLSInsecure:    true,
			ConnectTimeout: 5 * time.Second,
			CommandTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		defer func() { _ = client.Close() }()

		if err := client.Ping(ctx); err != nil {
			t.Fatalf("Ping: %v", err)
		}
	})

	t.Run("untrusted certificate is rejected", func(t *testing.T) {
		_, err := chunkdb.Connect(ctx, chunkdb.Options{
			URI:            server.URI,
			ConnectTimeout: 5 * time.Second,
		})
		if !errors.Is(err, chunkdb.ErrTLS) {
			t.Fatalf("got %v, want ErrTLS", err)
		}
	})
}

// startTLSRelay ends TLS with its own certificate and relays each connection
// over a new TLS connection to server. It returns the relay's address and the
// PEM bytes that trust its certificate.
func startTLSRelay(t *testing.T, server *integration.Server) (string, []byte) {
	t.Helper()
	certificate, caPEM := testfixture.EcdsaCertificate(t)
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{certificate}})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(server.CAPEM)
	var relays sync.WaitGroup
	t.Cleanup(func() {
		_ = listener.Close()
		relays.Wait()
	})
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			relays.Add(1)
			go func() {
				defer relays.Done()
				defer client.Close()
				upstream, err := tls.Dial("tcp", server.Address(), &tls.Config{RootCAs: roots})
				if err != nil {
					return
				}
				defer upstream.Close()
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(upstream, client); done <- struct{}{} }()
				go func() { _, _ = io.Copy(client, upstream); done <- struct{}{} }()
				<-done
			}()
		}
	}()
	return listener.Addr().String(), caPEM
}

func TestIntegrationChannelBindingRelay(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: true})
	address, relayPEM := startTLSRelay(t, server)
	relay, _ := chunkdb.ParseURI(server.URI)
	relayAddress, _ := net.ResolveTCPAddr("tcp", address)
	relay.Port = relayAddress.Port
	relayURI := relay.String()

	// The client accepts the relay's certificate; the bound login still fails.
	_, err := chunkdb.Connect(t.Context(), chunkdb.Options{URI: relayURI, CA: relayPEM, ConnectTimeout: 5 * time.Second, CommandTimeout: 5 * time.Second})
	var typed *chunkdb.Error
	if !errors.Is(err, chunkdb.ErrAuth) || !errors.As(err, &typed) || typed.ServerCode != chunkdb.CodeAuthFailed || typed.Metadata.Reason != "channel_binding" {
		t.Fatalf("got %v, want AUTH_FAILED reason=channel_binding", err)
	}

	client, err := chunkdb.Connect(t.Context(), chunkdb.Options{URI: relayURI, CA: relayPEM, ChannelBinding: chunkdb.ChannelBindingOff,
		ConnectTimeout: 5 * time.Second, CommandTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("Connect with channel binding off: %v", err)
	}
	defer func() { _ = client.Close() }()
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestIntegrationConnectionControls(t *testing.T) {
	for _, tlsEnabled := range []bool{false, true} {
		name := "plain"
		if tlsEnabled {
			name = "tls"
		}
		t.Run(name, func(t *testing.T) {
			server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4, TLS: tlsEnabled})
			c := testclient.Connect(t, server, func(o *chunkdb.Options) {
				o.TLSInsecure = tlsEnabled
				o.SessionOptions = map[string]any{"statement_timeout_ms": uint64(0)}
			})
			info := c.ServerInfo()
			if !info.Supports("connection_controls") || !info.Supports("statement_timeout") {
				t.Fatal("matching server lacks connection controls", info)
			}
			timeout, ok := info.Options["statement_timeout_ms"].Uint64()
			if !ok || timeout != 0 {
				t.Fatal(info.Options)
			}
			rows, err := c.ShowConnections(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, row := range rows {
				if row.ID == info.ConnectionID {
					found = true
					if row.Peer == "" || row.State == "" {
						t.Fatal(row)
					}
				}
			}
			if !found {
				t.Fatal("calling connection missing", rows, info.ConnectionID)
			}
			if yes, err := c.Cancel(t.Context(), info.ConnectionID); err != nil || yes {
				t.Fatal(yes, err)
			}
			if yes, err := c.Cancel(t.Context(), math.MaxUint64); err != nil || yes {
				t.Fatal(yes, err)
			}
			if yes, err := c.KillConnection(t.Context(), info.ConnectionID); err != nil || !yes {
				t.Fatal(yes, err)
			}
		})
	}
}

// requireNotApplied checks a statement stopped by the server: a server error,
// not a client deadline, that reports applied=false and keeps the connection.
func requireNotApplied(t *testing.T, err error, code string) {
	t.Helper()
	var typed *chunkdb.Error
	if !errors.As(err, &typed) || typed.ServerCode != code || typed.ServerKeys["applied"] != "false" {
		t.Fatalf("want %s applied=false, got %v", code, err)
	}
	if !errors.Is(err, chunkdb.ErrServer) || errors.Is(err, chunkdb.ErrTimeout) || typed.RetryClass != chunkdb.RetryFatal {
		t.Fatalf("%s must be a fatal server error, got %v", code, err)
	}
}

// TestIntegrationStatementStops runs a large chunk read under a statement
// deadline and under CANCEL from a second connection.
func TestIntegrationStatementStops(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	c := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "stops" })
	createTable(t, c, "stops", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}, {Name: "s", Type: chunkdb.TypeText(64), Null: true}}, ChunkWidth: 64, ChunkHeight: 64})
	schema, err := c.Describe(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	full := chunkdb.NewChunk(schema)
	for i := range 64 {
		for j := range 64 {
			full.SetBlock(i, j, chunkdb.Record{"n": 1, "s": strings.Repeat("x", 64)})
		}
	}
	const side = 8
	for x := range int64(side) {
		for y := range int64(side) {
			if _, err := c.SetChunk(t.Context(), "", x, y, full); err != nil {
				t.Fatal(err)
			}
		}
	}
	if area, err := c.GetArea(t.Context(), "", 0, 0, side-1, side-1); err != nil || len(area) != side*side {
		t.Fatal(len(area), err)
	}

	deadline := testclient.Connect(t, server, func(o *chunkdb.Options) {
		o.Table = "stops"
		o.SessionOptions = map[string]any{"statement_timeout_ms": uint64(1)}
	})
	if value, ok := deadline.ServerInfo().Options["statement_timeout_ms"].Uint64(); !ok || value != 1 {
		t.Fatal(deadline.ServerInfo().Options)
	}
	_, err = deadline.GetArea(t.Context(), "", 0, 0, side-1, side-1)
	requireNotApplied(t, err, chunkdb.CodeTimeout)
	before, err := c.GetChunk(t.Context(), "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	sparse := chunkdb.NewChunk(schema)
	sparse.SetBlock(0, 0, chunkdb.Record{"n": 2})
	if version, err := deadline.SetChunk(t.Context(), "", 0, 0, sparse); err != nil {
		requireNotApplied(t, err, chunkdb.CodeTimeout)
		after, err := c.GetChunk(t.Context(), "", 0, 0)
		if err != nil || after.Version != before.Version {
			t.Fatal("a timed-out write changed the chunk", after, err)
		}
	} else if version <= before.Version {
		t.Fatal(version, before.Version)
	}
	if _, err := deadline.Do(t.Context(), "PING"); err != nil {
		t.Fatal(err)
	}

	reader := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "stops" })
	id := reader.ServerInfo().ConnectionID
	// Cancel only once SHOW CONNECTIONS shows the read running: a CANCEL that
	// reaches the server first finds nothing to cancel.
	running := func() bool {
		rows, err := c.ShowConnections(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			if row.ID == id {
				return row.Statement != nil
			}
		}
		t.Fatal("reader connection missing", rows)
		return false
	}
	accepted := false
	for attempt := 0; attempt < 20 && !accepted; attempt++ {
		done := make(chan error, 1)
		go func() {
			_, err := reader.GetArea(t.Context(), "", 0, 0, side-1, side-1)
			done <- err
		}()
		var readErr error
		for finished := false; !finished; {
			select {
			case readErr = <-done:
				finished = true
				continue
			default:
			}
			if !running() {
				continue
			}
			cancelled, err := c.Cancel(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
			readErr, finished = <-done, true
			if cancelled {
				requireNotApplied(t, readErr, chunkdb.CodeCancelled)
				accepted = true
			}
		}
		if !accepted && readErr != nil {
			t.Fatal("a read without an accepted cancellation failed", readErr)
		}
	}
	if !accepted {
		t.Fatal("no cancellation of a running area read was accepted")
	}
	if _, err := reader.Do(t.Context(), "PING"); err != nil {
		t.Fatal(err)
	}
}

// TestIntegrationUserLimits logs in with channel binding and a statement
// deadline, then reaches both per-user limits.
func TestIntegrationUserLimits(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4, TLS: true})
	admin := testclient.Connect(t, server, func(o *chunkdb.Options) { o.TLSInsecure = true })
	const password = "limited-password"
	if err := admin.CreateUser(t.Context(), "bot", password, chunkdb.CreateUserOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Do(t.Context(), "ALTER USER bot LIMIT max_connections = 1, statements_per_sec = 1"); err != nil {
		t.Fatal(err)
	}
	bot := testclient.Connect(t, server, func(o *chunkdb.Options) {
		o.URI = server.URIAs("bot", password)
		o.TLSInsecure = true
		o.ChannelBinding = chunkdb.ChannelBindingRequire
		o.SessionOptions = map[string]any{"statement_timeout_ms": uint64(5000)}
	})
	if value, ok := bot.ServerInfo().Options["statement_timeout_ms"].Uint64(); !ok || value != 5000 {
		t.Fatal(bot.ServerInfo().Options)
	}
	requireRateLimited := func(err error, reason string) {
		t.Helper()
		var typed *chunkdb.Error
		if !errors.As(err, &typed) || typed.ServerCode != chunkdb.CodeRateLimited || typed.Metadata.Reason != reason || typed.Metadata.RetryAfterMS == nil {
			t.Fatalf("want RATE_LIMITED reason=%s with retry_after_ms, got %v", reason, err)
		}
		if typed.RetryClass != chunkdb.RetryBackoff || errors.Is(err, chunkdb.ErrAuth) {
			t.Fatal(typed.RetryClass, err)
		}
	}
	second, err := chunkdb.Connect(t.Context(), chunkdb.Options{URI: server.URIAs("bot", password), TLSInsecure: true, ConnectTimeout: 5 * time.Second})
	if err == nil {
		_ = second.Close()
	}
	requireRateLimited(err, "max_connections")
	if _, err := bot.Do(t.Context(), "PING"); err != nil {
		t.Fatal(err)
	}
	_, err = bot.Do(t.Context(), "PING")
	requireRateLimited(err, "statements_per_sec")
	if cancelled, err := bot.Cancel(t.Context(), bot.ServerInfo().ConnectionID); err != nil || cancelled {
		t.Fatal("CANCEL must stay available at the statement limit", cancelled, err)
	}
}
