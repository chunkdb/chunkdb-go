package chunkdb_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

// The first term belongs to a, the second to b. Neither table roles nor
// commit_term identify the serving leader.
type testGroup struct {
	a, b    *fakeserver.Server
	opts    Options
	term    atomic.Int64
	monitor bool
	view    func(id string, show bool, group *ReplicationGroup)
	handle  func(id string, conn net.Conn, statement string) bool
}

func (g *testGroup) start(t *testing.T) {
	t.Helper()
	cert, ca := testfixture.EcdsaCertificate(t)
	config := &tls.Config{Certificates: []tls.Certificate{cert}}
	ready := make(chan struct{})
	g.term.Store(1)
	member := func(id string) *fakeserver.Server {
		login := &fakeserver.Login{User: "app", Password: "password", Certificate: cert.Certificate[0],
			Hello: func(signature string) string {
				<-ready
				return fakeserver.AppendMapFields(fakeserver.HelloReplyWith(signature, "failover", "quorum_failover", "watch_catalog", "replication_watch"),
					testfixture.RespMap("replication", testfixture.RespMap("role", testfixture.RespBulk("unknown"),
						"read_only", testfixture.RespBool(true), "group", g.info(id, false))))
			},
		}
		return fakeserver.NewTLS(t, config, login.Handler(func(server *fakeserver.Server, conn net.Conn, statement string) {
			if statement == "SHOW REPLICATION GROUP" {
				if !g.monitor {
					fakeserver.WriteServerError(conn, "ERR PERMISSION_DENIED right=MONITOR table=* denied")
					return
				}
				fakeserver.WriteRaw(conn, g.info(id, true))
				return
			}
			if g.handle != nil && g.handle(id, conn, statement) {
				return
			}
			switch routing.Command(statement) {
			case "DESCRIBE":
				typ, epoch := "u8", testfixture.WatchEpoch
				if id == "b" {
					typ, epoch = "u16", promotedEpoch
				}
				fakeserver.WriteRaw(conn, fakeserver.FailoverSchema(epoch, typ, false, false))
			case "BEGIN", "ROLLBACK", "UNWATCH":
				fakeserver.WriteSimple(conn, "OK")
			case "COMMIT":
				fakeserver.WriteRaw(conn, testfixture.RespNull)
			default:
				fakeserver.GenericHandler(server, conn, statement)
			}
		}))
	}
	g.a, g.b = member("a"), member("b")
	g.opts = Options{TLS: true, CA: ca, User: "app", Password: "password",
		ChannelBinding: ChannelBindingRequire, Addresses: []string{g.b.Addr()}, Group: &GroupOptions{}}
	close(ready)
}

func (g *testGroup) info(id string, show bool) string {
	term := g.term.Load()
	leader, address := "a", g.a.Addr()
	if term == 2 {
		leader, address = "b", g.b.Addr()
	}
	group := ReplicationGroup{
		State: "bootstrapped", GroupID: testfixture.WatchEpoch, MemberID: id,
		Genesis: strings.Repeat("b", 64), RosterDigest: strings.Repeat("a", 64),
		Term: uint64(term), Role: "follower", WritesFenced: id != leader,
		LeaderID: leader, LeaderEndpoint: "chunks://" + address + "/",
	}
	if id == leader {
		group.Role = "leader"
	}
	if g.view != nil {
		g.view(id, show, &group)
	}
	bulk := testfixture.RespBulk
	fields := []string{"state", bulk(group.State), "writes_fenced", testfixture.RespBool(group.WritesFenced),
		"elections_fenced", testfixture.RespBool(group.ElectionsFenced),
		"group_id", bulk(group.GroupID), "member_id", bulk(group.MemberID),
		"genesis", bulk(group.Genesis), "roster_digest", bulk(group.RosterDigest)}
	if group.Role != "" {
		fields = append(fields, "role", bulk(group.Role), "term", testfixture.RespInt(int64(group.Term)),
			"leader_id", bulk(group.LeaderID), "leader_endpoint", bulk(group.LeaderEndpoint))
	}
	if show {
		voter := func(name string, server *fakeserver.Server) string {
			return testfixture.RespMap("member_id", bulk(name), "peer_user", bulk("peer_"+name),
				"endpoint", bulk("chunks://"+server.Addr()+"/"))
		}
		fields = append(fields, "voters", testfixture.RespArray(voter("b", g.b)), "commit_term", testfixture.RespInt(0),
			"incoming_voters", testfixture.RespArray(voter("a", g.a), voter("b", g.b)), "learners", testfixture.RespArray())
	}
	return testfixture.RespMap(fields...)
}

func (g *testGroup) connect(t *testing.T) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := Connect(ctx, g.opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestManagedGroupDiscovery(t *testing.T) {
	for _, monitor := range []bool{true, false} {
		name := "hint"
		if monitor {
			name = "roster"
		}
		t.Run(name, func(t *testing.T) {
			g := &testGroup{monitor: monitor}
			if monitor {
				g.view = func(id string, _ bool, info *ReplicationGroup) {
					if id == "b" {
						info.LeaderID, info.LeaderEndpoint = "", ""
					}
				}
			}
			g.start(t)
			g.opts.Addresses = append([]string{fakeserver.NewClosing(t).Addr()}, g.opts.Addresses...)
			client := g.connect(t)
			info := client.ServerInfo()
			if info.Address != g.a.Addr() || !info.ReadOnly || info.ReplicationRole != "unknown" ||
				info.ReplicationGroup.MemberID != "a" || info.ReplicationGroup.Term != 1 ||
				info.ReplicationGroup.Role != "leader" || !slices.Equal(client.URI().Addresses(), g.opts.Addresses) {
				t.Fatal(info)
			}
			info.ReplicationGroup.MemberID = "changed"
			if client.ServerInfo().ReplicationGroup.MemberID != "a" {
				t.Fatal("mutable group info escaped")
			}
			if _, err := client.Do(t.Context(), failoverWrite); err != nil || g.a.LastCommand(t) != failoverWrite {
				t.Fatal(err, g.a.Commands())
			}
			for _, stmt := range []string{"BEGIN;", "WATCH world", "REPLICATION HELLO", "KILL CONNECTION 1", "PROMOTE TABLE world"} {
				if _, err := client.Do(t.Context(), stmt); !errors.Is(err, ErrProtocol) {
					t.Fatal(stmt, err)
				}
			}
		})
	}
}

func TestManagedReadPreference(t *testing.T) {
	g := &testGroup{monitor: true}
	g.start(t)
	g.opts.Group.ReadPreference = ReadPreferFollower
	g.opts.Addresses = []string{g.a.Addr()}
	client := g.connect(t)
	ctx := t.Context()
	if client.ServerInfo().Address != g.b.Addr() {
		t.Fatal(client.ServerInfo())
	}
	if _, err := client.GetBlock(ctx, "world", 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := client.SetBlock(ctx, "world", 0, 0, Record{"id": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Do(ctx, "  get BLOCK 0 0 FROM other"); err != nil {
		t.Fatal(err)
	}
	for _, readOnly := range []bool{true, false} {
		var opts []TxOption
		if readOnly {
			opts = append(opts, TxReadOnly())
		}
		_, err := client.Transaction(ctx, func(tx *Tx) error {
			_, err := tx.GetBlock(ctx, "world", 0, 0)
			return err
		}, opts...)
		if err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Contains(g.a.Commands(), "BEGIN") || !slices.Contains(g.b.Commands(), "BEGIN READ ONLY") ||
		!slices.Contains(g.b.Commands(), "  get BLOCK 0 0 FROM other") {
		t.Fatal(g.a.Commands(), g.b.Commands())
	}
	for _, server := range []*fakeserver.Server{g.a, g.b} {
		if !slices.Contains(server.Commands(), "DESCRIBE world") {
			t.Fatal(server.Commands())
		}
	}
	for _, statement := range g.b.Commands() {
		if strings.HasPrefix(statement, "SET ") {
			t.Fatal("write reached follower", statement)
		}
	}
	if _, err := client.SetBlock(ctx, "world", 1, 0, Record{"id": 256}); err == nil {
		t.Fatal("leader write used follower schema")
	}
}

func TestManagedLeaderChange(t *testing.T) {
	for _, reason := range []string{"not_leader", "stale_term", "no_quorum"} {
		t.Run(reason, func(t *testing.T) {
			g := &testGroup{monitor: true}
			g.handle = func(id string, conn net.Conn, statement string) bool {
				if id == "a" && routing.Command(statement) == "SET BLOCK" {
					g.term.Store(2)
					fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason="+reason+" refused")
					return true
				}
				return false
			}
			g.start(t)
			client := g.connect(t)
			version, err := client.SetBlock(t.Context(), "world", 0, 0, Record{"id": 1})
			if err != nil || version != 7 || client.ServerInfo().ReplicationGroup.Term != 2 {
				t.Fatal(version, err, g.a.Commands(), g.b.Commands())
			}
			for _, server := range []*fakeserver.Server{g.a, g.b} {
				var describes, writes int
				for _, stmt := range server.Commands() {
					switch routing.Command(stmt) {
					case "DESCRIBE":
						describes++
					case "SET BLOCK":
						writes++
					}
				}
				if describes != 1 || writes != 1 {
					t.Fatal(server.Commands())
				}
			}
			if _, err := client.SetBlock(t.Context(), "world", 0, 0, Record{"id": 256}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestManagedDoesNotReplay(t *testing.T) {
	for _, outcome := range []string{"disconnect", "OUTCOME_UNKNOWN stage=replication_membership", "INVALID_ARGUMENT reason=replication_fenced", "INVALID_ARGUMENT reason=membership_pending"} {
		t.Run(outcome, func(t *testing.T) {
			g := &testGroup{}
			g.handle = func(id string, conn net.Conn, stmt string) bool {
				if stmt != failoverWrite || id != "a" {
					return false
				}
				g.term.Store(2)
				if outcome == "disconnect" {
					_ = conn.Close()
				} else {
					fakeserver.WriteServerError(conn, "ERR "+outcome+" refused")
				}
				return true
			}
			g.start(t)
			client := g.connect(t)
			_, err := client.Do(t.Context(), failoverWrite)
			if outcome == "disconnect" {
				assertUnknownWrite(t, err, "SET BLOCK")
			} else if !IsCode(err, strings.Fields(outcome)[0]) {
				t.Fatal(err)
			}
			if slices.Contains(g.b.Commands(), failoverWrite) {
				t.Fatal("replayed", g.b.Commands())
			}
			if err := client.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := g.b
			if strings.Contains(outcome, "membership_pending") {
				want = g.a
			}
			if client.ServerInfo().Address != want.Addr() {
				t.Fatal(client.ServerInfo())
			}
		})
	}
}

func TestManagedPoolPinsLeaseAndInvalidatesOtherSessions(t *testing.T) {
	g := &testGroup{monitor: true}
	g.handle = func(id string, conn net.Conn, stmt string) bool {
		if id != "a" || stmt != failoverWrite {
			return false
		}
		g.term.Store(2)
		fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=not_leader refused")
		return true
	}
	g.start(t)
	ctx := t.Context()
	pool, err := ConnectPool(ctx, PoolOptions{Options: g.opts, MaxConnections: 2, MinConnections: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	err = pool.WithClient(ctx, func(ctx context.Context, client *Client) error {
		if _, err := client.Do(ctx, failoverWrite); !IsCode(err, CodeInvalidArgument) {
			t.Fatalf("lost lease refusal: %v", err)
		}
		if err := client.Ping(ctx); !errors.Is(err, ErrConnection) {
			t.Fatalf("lease changed members: %v", err)
		}
		if client.ServerInfo().Address != g.a.Addr() {
			t.Fatal(client.ServerInfo())
		}
		return pool.Ping(ctx)
	})
	if err != nil || g.b.LastCommand(t) != "PING" || slices.Contains(g.a.Commands(), "PING") ||
		slices.Contains(g.b.Commands(), failoverWrite) {
		t.Fatal(err, g.a.Commands(), g.b.Commands())
	}
}

func TestManagedConcurrentReadWrite(t *testing.T) {
	g := &testGroup{monitor: true}
	g.start(t)
	g.opts.Group.ReadPreference = ReadFollower
	g.opts.PipelineDepth = 4
	client := g.connect(t)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 4 {
				if _, err := client.GetBlock(t.Context(), "world", 0, 0); err != nil {
					t.Error(err)
				}
				if _, err := client.SetBlock(t.Context(), "world", 0, 0, Record{"id": 5}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	for _, stmt := range g.a.Commands() {
		if routing.Command(stmt) == "GET BLOCK" {
			t.Fatal("read reached the leader")
		}
	}
	for _, stmt := range g.b.Commands() {
		if routing.Command(stmt) == "SET BLOCK" {
			t.Fatal("write reached the follower")
		}
	}
}

func TestManagedWatchStaysOnMember(t *testing.T) {
	for _, changeLeader := range []bool{false, true} {
		name := "same member"
		if changeLeader {
			name = "leader changed"
		}
		t.Run(name, func(t *testing.T) {
			g := &testGroup{monitor: true}
			var opened atomic.Int32
			g.handle = func(_ string, conn net.Conn, statement string) bool {
				if !strings.HasPrefix(statement, "WATCH ") {
					return false
				}
				n := opened.Add(1)
				epoch := testfixture.WatchEpoch
				fakeserver.WriteRaw(conn, testfixture.WatchStartReply(epoch, testfixture.RespInt(int64(n)+9))+failoverProgress(epoch, int64(n)+10))
				if n == 1 {
					if changeLeader {
						g.term.Store(2)
					}
					_ = conn.Close()
				}
				return true
			}
			g.start(t)
			g.opts.Group.ReadPreference = ReadFollower
			pool, err := ConnectPool(t.Context(), PoolOptions{Options: g.opts, MaxConnections: 1, MinConnections: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			watch, err := pool.Watch(ctx, "world", WatchOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer watch.Close()
			if first, err := watch.Next(ctx); err != nil || first.GetPosition().Revision != 11 {
				t.Fatal(first, err)
			}
			next, err := watch.Next(ctx)
			if changeLeader {
				if !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "leader changed") || opened.Load() != 1 {
					t.Fatal(next, err, g.a.Commands(), g.b.Commands())
				}
				if _, err := watch.Next(ctx); !errors.Is(err, ErrConnection) || opened.Load() != 1 {
					t.Fatal(err)
				}
			} else if err != nil || next.GetPosition().Revision != 12 || g.a.LastCommand(t) != "WATCH world AFTER "+testfixture.WatchEpoch+" 11" {
				t.Fatal(next, err, g.a.Commands(), g.b.Commands())
			}
		})
	}
}

func TestManagedTransactionDoesNotMove(t *testing.T) {
	g := &testGroup{monitor: true}
	g.handle = func(_ string, conn net.Conn, statement string) bool {
		if statement != "COMMIT" {
			return false
		}
		g.term.Store(2)
		fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=stale_term refused")
		return true
	}
	g.start(t)
	client := g.connect(t)
	var calls int
	_, err := client.Transaction(t.Context(), func(tx *Tx) error {
		calls++
		return nil
	})
	if calls != 1 || !IsCode(err, CodeInvalidArgument) || slices.Contains(g.b.Commands(), "COMMIT") {
		t.Fatal(calls, err, g.b.Commands())
	}
	if err := client.Ping(t.Context()); err != nil || client.ServerInfo().Address != g.b.Addr() {
		t.Fatal(err, client.ServerInfo())
	}
}

func TestManagedRefusesUnsafeRoutes(t *testing.T) {
	for name, change := range map[string]func(string, bool, *ReplicationGroup){
		"foreign group": func(id string, _ bool, info *ReplicationGroup) {
			if id == "a" {
				info.GroupID = promotedEpoch
			}
		},
		"other genesis": func(id string, _ bool, info *ReplicationGroup) {
			if id == "a" {
				info.Genesis = strings.Repeat("f", 64)
			}
		},
		"other member": func(id string, _ bool, info *ReplicationGroup) {
			if id == "a" {
				info.MemberID = "other"
			}
		},
		"newer candidate": func(id string, _ bool, info *ReplicationGroup) {
			if id == "b" {
				info.Term, info.Role = 2, "candidate"
			}
		},
		"conflicting leaders": func(id string, _ bool, info *ReplicationGroup) {
			if id == "b" {
				info.Role, info.WritesFenced = "leader", false
			}
		},
		"changed during login": func(id string, show bool, info *ReplicationGroup) {
			if id == "a" && show {
				info.Term++
			}
		},
		"write fence": func(_ string, _ bool, info *ReplicationGroup) { info.WritesFenced = true },
		"no elections": func(_ string, _ bool, info *ReplicationGroup) {
			info.Role, info.WritesFenced, info.ElectionsFenced = "", true, true
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := &testGroup{monitor: true, view: change}
			g.start(t)
			client, err := NewClient(g.opts)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			_, err = client.Do(t.Context(), failoverWrite)
			if !errors.Is(err, ErrConnection) || slices.Contains(g.a.Commands(), failoverWrite) || slices.Contains(g.b.Commands(), failoverWrite) {
				t.Fatal(err, g.a.Commands(), g.b.Commands())
			}
		})
	}
}

func TestManagedFencedReadAndCancellation(t *testing.T) {
	g := &testGroup{monitor: true, view: func(_ string, _ bool, info *ReplicationGroup) {
		info.Role, info.WritesFenced, info.ElectionsFenced = "", true, true
	}}
	g.start(t)
	g.opts.Group.ReadPreference = ReadAny
	client := g.connect(t)
	if err := client.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := client.Do(ctx, failoverWrite); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := client.Do(t.Context(), failoverWrite); !errors.Is(err, ErrConnection) ||
		slices.Contains(g.a.Commands(), failoverWrite) || slices.Contains(g.b.Commands(), failoverWrite) {
		t.Fatal(err, g.a.Commands(), g.b.Commands())
	}
}

func TestManagedGroupOptions(t *testing.T) {
	for _, opts := range []Options{
		{Group: &GroupOptions{}},
		{URI: "chunks://app:pw@a.example/", TLSInsecure: true, Group: &GroupOptions{}},
		{URI: "chunks://a.example/", Group: &GroupOptions{}},
		{URI: "chunks://app:pw@a.example/", Group: &GroupOptions{ID: "bad"}},
		{URI: "chunks://app:pw@a.example/", Group: &GroupOptions{ReadPreference: "unknown"}},
	} {
		if _, err := NewClient(opts); !errors.Is(err, ErrConnection) {
			t.Fatal(err)
		}
	}
	client, err := NewClient(Options{URI: "chunks://app:pw@a.example,b.example/", Group: &GroupOptions{ID: testfixture.WatchEpoch}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if client.DefaultTable() != "" || len(client.URI().Addresses()) != 2 {
		t.Fatal(client.DefaultTable(), client.URI().Addresses())
	}
}

func TestManagedDiscoveryBackoff(t *testing.T) {
	var probes atomic.Int32
	g := &testGroup{monitor: true}
	g.view = func(id string, show bool, info *ReplicationGroup) {
		if id == "a" {
			if !show {
				probes.Add(1)
			}
			info.WritesFenced = probes.Load() == 1
		}
	}
	g.start(t)
	start := time.Now()
	client := g.connect(t)
	if probes.Load() != 2 || time.Since(start) < 50*time.Millisecond || client.ServerInfo().Address != g.a.Addr() {
		t.Fatal(probes.Load(), client.ServerInfo())
	}
}

func TestManagedPipelinedRefusal(t *testing.T) {
	const queued = "SET BLOCK 1 0 IN world id = 2"
	first := make(chan struct{})
	g := &testGroup{monitor: true}
	g.handle = func(id string, conn net.Conn, stmt string) bool {
		if id != "a" {
			return false
		}
		switch stmt {
		case failoverWrite:
			close(first)
			return true
		case queued:
			g.term.Store(2)
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=stale_term refused")
			return true
		}
		return false
	}
	g.start(t)
	g.opts.PipelineDepth = 2
	client := g.connect(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := client.Do(ctx, failoverWrite)
		result <- err
	}()
	select {
	case <-first:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err := client.Do(ctx, queued)
	assertUnknownWrite(t, err, "SET BLOCK")
	if err := <-result; err != nil || !slices.Contains(g.b.Commands(), failoverWrite) || slices.Contains(g.b.Commands(), queued) {
		t.Fatal(err, g.a.Commands(), g.b.Commands())
	}
}

func TestManagedWatchChecksMetadataLogin(t *testing.T) {
	g := &testGroup{monitor: true}
	var attached atomic.Bool
	g.handle = func(_ string, conn net.Conn, stmt string) bool {
		if !strings.HasPrefix(stmt, "WATCH ") {
			return false
		}
		attached.Store(true)
		fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(1)))
		return true
	}
	g.view = func(_ string, _ bool, info *ReplicationGroup) {
		if attached.Load() {
			info.MemberID = "other"
		}
	}
	g.start(t)
	client := g.connect(t)
	watch, err := client.Watch(t.Context(), "world", WatchOptions{Columns: []string{"id"}})
	if watch != nil {
		_ = watch.Close()
	}
	if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "group member") {
		t.Fatal(err, g.a.Commands())
	}
}

func TestManagedRetryBound(t *testing.T) {
	g := &testGroup{}
	var sent atomic.Int32
	g.handle = func(_ string, conn net.Conn, stmt string) bool {
		if stmt != failoverWrite {
			return false
		}
		sent.Add(1)
		fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=no_quorum refused")
		return true
	}
	g.start(t)
	client := g.connect(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := client.Do(ctx, failoverWrite); !IsCode(err, CodeInvalidArgument) || sent.Load() != 2 {
		t.Fatal(err, sent.Load())
	}
}

func TestManagedReadFallbackAndSameTermFence(t *testing.T) {
	var fenced atomic.Bool
	g := &testGroup{monitor: true}
	g.view = func(id string, _ bool, info *ReplicationGroup) {
		if id == "b" {
			info.Role = "removed"
		} else if fenced.Load() {
			info.WritesFenced = true
		}
	}
	g.start(t)
	g.opts.Group.ReadPreference = ReadPreferFollower
	client := g.connect(t)
	if client.ServerInfo().Address != g.a.Addr() {
		t.Fatal(client.ServerInfo())
	}
	if _, err := client.Do(t.Context(), failoverWrite); err != nil {
		t.Fatal(err)
	}
	fenced.Store(true)
	if _, err := client.WatchCatalog(t.Context()); !errors.Is(err, ErrConnection) {
		t.Fatal(err)
	}
	if _, err := client.Do(t.Context(), "SET BLOCK 1 0 IN world id = 2"); !errors.Is(err, ErrConnection) {
		t.Fatal(err, g.a.Commands())
	}
}
