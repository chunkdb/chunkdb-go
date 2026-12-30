package chunkdb_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"maps"
	"net"
	"slices"
	"strconv"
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

// memberIdentity derives a stable identity from a test name.
func memberIdentity(name string) string {
	digest := sha256.Sum256([]byte(name))
	return hex.EncodeToString(digest[:16])
}

// The first term belongs to a, the second to b. Neither table roles nor
// commit_term identify the serving leader.
type testGroup struct {
	a, b    *fakeserver.Server
	opts    Options
	term    atomic.Int64
	monitor bool
	view    func(id string, show bool, group *ReplicationGroup)
	handle  func(id string, conn net.Conn, statement string) bool
	// features are advertised in addition to those of a managed server.
	features []string
	// older adds the fields that earlier builds of the server sent.
	older bool
	// c joins the group and knows no users yet.
	c *fakeserver.Server
	// logins can end the login on a member in another way. asked counts them.
	loginMu sync.Mutex
	logins  map[string]loginMode
	asked   map[string]int
	users   []*fakeserver.Login
}

type loginMode int

const (
	loginServed loginMode = iota
	loginRefused
	loginDropped
	loginWithoutUsers // The server knows no users of the group and says so.
	loginBanned
	loginTaken // Also c takes the login.
)

// setLogin changes how the members answer a login, and counts from zero.
func (g *testGroup) setLogin(mode loginMode, ids ...string) {
	g.loginMu.Lock()
	defer g.loginMu.Unlock()
	if g.logins == nil {
		g.logins = make(map[string]loginMode)
	}
	for _, id := range ids {
		g.logins[id] = mode
	}
	g.asked = make(map[string]int)
}

// askedLogins returns how often each member got a login.
func (g *testGroup) askedLogins() map[string]int {
	g.loginMu.Lock()
	defer g.loginMu.Unlock()
	return maps.Clone(g.asked)
}

// endLogin reports whether the login ends here.
func (g *testGroup) endLogin(id string, conn net.Conn, statement string) bool {
	hello, proof := strings.HasPrefix(statement, "HELLO "), statement == "AUTH $1"
	if !hello && !proof {
		return false
	}
	g.loginMu.Lock()
	mode := g.logins[id]
	if hello {
		if g.asked == nil {
			g.asked = make(map[string]int)
		}
		g.asked[id]++
	}
	g.loginMu.Unlock()
	switch {
	case mode == loginDropped:
		_ = conn.Close()
		return true
	case proof && mode == loginWithoutUsers:
		fakeserver.WriteServerError(conn, "ERR AUTH_FAILED reason=no_group_users this server has no users of the group yet; use another member")
		return true
	case proof && mode == loginBanned:
		fakeserver.WriteServerError(conn, "ERR RATE_LIMITED reason=auth_ban retry_after_ms=1000 the address is banned")
		_ = conn.Close()
		return true
	case proof && (mode == loginRefused || id == "c" && mode == loginServed):
		fakeserver.WriteServerError(conn, "ERR AUTH_FAILED reason=auth_failed invalid user or password")
		return true
	}
	return false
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
				return fakeserver.AppendMapFields(fakeserver.HelloReplyWith(signature, append([]string{"failover", "quorum_failover", "watch_catalog", "replication_watch", "request_ids", "area_copy", "explain"}, g.features...)...),
					testfixture.RespMap("replication", testfixture.RespMap("role", testfixture.RespBulk("unknown"),
						"read_only", testfixture.RespBool(true), "group", g.info(id, false))))
			},
		}
		g.users = append(g.users, login)
		serve := login.Handler(func(server *fakeserver.Server, conn net.Conn, statement string) {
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
			_, _, statement, _ = routing.CutAfter(statement)
			switch routing.Command(statement) {
			case "DESCRIBE":
				typ, epoch := "u8", testfixture.WatchEpoch
				if id == "b" {
					typ, epoch = "u16", promotedEpoch
				}
				fakeserver.WriteRaw(conn, fakeserver.FailoverSchema(epoch, typ, false, false))
			case "SHOW COMMIT":
				fakeserver.WriteRaw(conn, testfixture.RespNull)
			case "BEGIN", "ROLLBACK", "UNWATCH":
				fakeserver.WriteSimple(conn, "OK")
			case "COMMIT":
				fakeserver.WriteRaw(conn, testfixture.RespNull)
			default:
				fakeserver.GenericHandler(server, conn, statement)
			}
		})
		return fakeserver.NewTLS(t, config, func(server *fakeserver.Server, conn net.Conn, statement string) {
			if !g.endLogin(id, conn, statement) {
				serve(server, conn, statement)
			}
		})
	}
	g.a, g.b, g.c = member("a"), member("b"), member("c")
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
		Identity: memberIdentity(id), Genesis: strings.Repeat("b", 64), ConfigurationIndex: 1,
		Term: uint64(term), Role: "follower", WritesFenced: id != leader,
		LeaderID: leader, LeaderEndpoint: "chunks://" + address + "/",
	}
	if id == leader {
		group.Role = "leader"
	}
	voter := func(name string, server *fakeserver.Server) ReplicationVoter {
		return ReplicationVoter{MemberID: name, Identity: memberIdentity(name), Endpoint: "chunks://" + server.Addr() + "/"}
	}
	both := []ReplicationVoter{voter("a", g.a), voter("b", g.b)}
	group.Voters, group.IncomingVoters = both[1:], both
	if g.view != nil {
		g.view(id, show, &group)
	}
	bulk := testfixture.RespBulk
	fields := []string{"state", bulk(group.State), "writes_fenced", testfixture.RespBool(group.WritesFenced),
		"group_id", bulk(group.GroupID), "member_id", bulk(group.MemberID), "identity", bulk(group.Identity),
		"genesis", bulk(group.Genesis), "configuration_index", testfixture.RespInt(int64(group.ConfigurationIndex))}
	if g.older {
		fields = append(fields, "elections_fenced", testfixture.RespBool(group.Role == "" || group.Role == "fenced"),
			"mode", bulk("synchronous"), "sync_writes", testfixture.RespBool(true))
	}
	if group.Role != "" || show {
		fields = append(fields, "term", testfixture.RespInt(int64(group.Term)))
	}
	if group.Role != "" {
		fields = append(fields, "role", bulk(group.Role), "leader_id", bulk(group.LeaderID), "leader_endpoint", bulk(group.LeaderEndpoint))
	}
	if show {
		list := func(members []ReplicationVoter) string {
			entries := make([]string, len(members))
			for i, m := range members {
				fields := []string{"member_id", bulk(m.MemberID), "identity", bulk(m.Identity), "endpoint", bulk(m.Endpoint)}
				if m.Replaces != "" {
					fields = append(fields, "replaces", bulk(m.Replaces))
				}
				entries[i] = testfixture.RespMap(fields...)
			}
			return testfixture.RespArray(entries...)
		}
		if group.Role == "" {
			fields = append(fields, "commit_term", testfixture.RespInt(0), "commit_index", testfixture.RespInt(0), "voters", list(both))
		} else {
			fields = append(fields, "voted_for", bulk(""), "last_term", testfixture.RespInt(0), "last_index", testfixture.RespInt(0),
				"applied_index", testfixture.RespInt(0), "commit_term", testfixture.RespInt(0), "commit_index", testfixture.RespInt(0),
				"voters", list(group.Voters), "incoming_voters", list(group.IncomingVoters), "learners", list(group.Learners))
		}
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
	for name, g := range map[string]*testGroup{
		"hint": {}, "members": {monitor: true}, "earlier server": {monitor: true, older: true},
	} {
		t.Run(name, func(t *testing.T) {
			if g.monitor {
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

// A member with an empty directory knows no users while it joins, and refuses
// the right password. The others are asked, and it is asked once.
func TestManagedLoginOfAJoiningMember(t *testing.T) {
	for i := range 6 {
		position, mode := i%3, []loginMode{loginRefused, loginWithoutUsers}[i/3]
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()
			g := &testGroup{monitor: true}
			g.start(t)
			g.setLogin(mode, "c")
			g.opts.Addresses = slices.Insert([]string{g.b.Addr(), g.a.Addr()}, position, g.c.Addr())
			client := g.connect(t)
			for range 6 {
				if _, err := client.Do(t.Context(), failoverWrite); err != nil {
					t.Fatal(err)
				}
				g.a.DropConnections()
				_, _ = client.Do(t.Context(), "PING") // It can find out that its connection is lost.
			}
			if asked := g.askedLogins(); asked["c"] == 0 || asked["c"] > 2 || asked["a"] < 6 {
				t.Fatal(asked)
			}
		})
	}
}

// No server takes the login, so the user or the password is wrong. Each server
// is asked once, because it bans an address that fails too often.
func TestManagedLoginRefusedByAll(t *testing.T) {
	for name, test := range map[string]struct{ refuse, drop []string }{
		"all three":             {refuse: []string{"a", "b"}},
		"one, and two are away": {drop: []string{"a", "b"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := &testGroup{monitor: true}
			g.start(t)
			g.setLogin(loginRefused, test.refuse...)
			g.setLogin(loginDropped, test.drop...)
			g.opts.Addresses = []string{g.a.Addr(), g.c.Addr(), g.b.Addr()}
			_, err := Connect(t.Context(), g.opts)
			if !IsCode(err, CodeAuthFailed) || !errors.Is(err, ErrAuth) || errors.Is(err, ErrConnection) {
				t.Fatal(err)
			}
			if asked := g.askedLogins(); !maps.Equal(asked, map[string]int{"a": 1, "b": 1, "c": 1}) {
				t.Fatal(asked)
			}
		})
	}
}

// A server without users of the group has not checked the password. Alone it
// says nothing about it, and the error tells what it answered.
func TestManagedLoginWithoutUsers(t *testing.T) {
	for name, others := range map[string]loginMode{"two are away": loginDropped, "two refuse the password": loginRefused} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := &testGroup{monitor: true}
			g.start(t)
			g.setLogin(others, "a", "b")
			g.setLogin(loginWithoutUsers, "c")
			g.opts.Addresses = []string{g.c.Addr(), g.a.Addr(), g.b.Addr()}
			_, err := Connect(t.Context(), g.opts)
			if asked := g.askedLogins(); asked["c"] != 1 || others == loginRefused && (asked["a"] != 1 || asked["b"] != 1) {
				t.Fatal(asked)
			}
			if others == loginRefused {
				if !IsCode(err, CodeAuthFailed) || IsReason(err, ReasonNoGroupUsers) {
					t.Fatal(err)
				}
			} else if !errors.Is(err, ErrConnection) || IsCode(err, CodeAuthFailed) || !strings.Contains(err.Error(), "this server has no users of the group yet") {
				t.Fatal(err)
			}
		})
	}
}

// The same holds for a client that has worked with the members before.
func TestManagedLoginRefusedAfterReconnect(t *testing.T) {
	t.Parallel()
	g := &testGroup{monitor: true}
	g.start(t)
	g.opts.Addresses = []string{g.a.Addr(), g.b.Addr(), g.c.Addr()}
	client := g.connect(t)
	write := func() error {
		_, err := client.Do(t.Context(), failoverWrite)
		return err
	}
	lost := func(refuse, drop []string) {
		g.setLogin(loginServed, "a", "b")
		g.setLogin(loginRefused, refuse...)
		g.setLogin(loginDropped, drop...)
		g.a.DropConnections()
		g.b.DropConnections()
		_ = write() // It can find out that its connection is lost.
	}
	// The old leader comes back with an empty directory.
	g.term.Store(2)
	lost(nil, nil)
	g.setLogin(loginWithoutUsers, "a")
	g.b.DropConnections()
	_ = write()
	if err := write(); err != nil || g.b.LastCommand(t) != failoverWrite {
		t.Fatal(err, g.b.Commands())
	}
	// The members that took this login are away. That says nothing about the
	// password, so the client looks for them, but it asks c once.
	lost(nil, []string{"a", "b"})
	g.setLogin(loginDropped, "a", "b")
	if err := write(); !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "invalid user or password") {
		t.Fatal(err)
	}
	if asked := g.askedLogins(); asked["c"] > 1 || asked["b"] < 2 {
		t.Fatal(asked)
	}
}

// A member that took the login refuses it now, so the password has changed. It
// is told at once, also while another member is down, and no server gets the
// login again and again.
func TestManagedPasswordChangedWhileAMemberIsDown(t *testing.T) {
	t.Parallel()
	g := &slotGroup{}
	client := g.begin(t)
	w, err := client.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := client.Do(t.Context(), failoverWrite); err != nil {
		t.Fatal(err)
	}
	g.setLogin(loginDropped, "b")
	g.setLogin(loginRefused, "a")
	g.a.DropConnections()
	g.b.DropConnections()
	if event, err := w.Next(t.Context()); event != nil || !IsCode(err, CodeAuthFailed) || errors.Is(err, ErrConnection) {
		t.Fatal(event, err)
	}
	_, _ = client.Do(t.Context(), failoverWrite) // It can find out that its connection is lost.
	for range 20 {
		if _, err := client.Do(t.Context(), failoverWrite); !IsCode(err, CodeAuthFailed) || errors.Is(err, ErrConnection) {
			t.Fatal(err)
		}
	}
	// The watch and the client discover the group each for themselves.
	if asked := g.askedLogins(); asked["a"] == 0 || asked["a"] > 2 {
		t.Fatal(asked)
	}
}

// A client that changes the password and a watch with the old one share the
// group. The refusals of the old password say nothing about the new one.
func TestManagedRefusalsBelongToOnePassword(t *testing.T) {
	t.Parallel()
	g := &slotGroup{other: func(_ string, conn net.Conn, statement string) bool {
		if !strings.HasPrefix(statement, "ALTER USER") {
			return false
		}
		fakeserver.WriteSimple(conn, "OK")
		return true
	}}
	client := g.begin(t)
	w, err := client.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := client.RotatePassword(t.Context(), "new-password"); err != nil {
		t.Fatal(err)
	}
	for _, user := range g.users {
		user.SetPassword("new-password") // The old one is dropped.
	}
	g.setLogin(loginServed)
	g.a.DropConnections()
	g.b.DropConnections()
	if event, err := w.Next(t.Context()); event != nil || !IsCode(err, CodeAuthFailed) {
		t.Fatal(event, err)
	}
	refused := g.askedLogins()["a"]
	_, _ = client.Do(t.Context(), "PING") // It can find out that its connection is lost.
	if _, err := client.Do(t.Context(), failoverWrite); err != nil || g.a.LastCommand(t) != failoverWrite {
		t.Fatal(err, g.askedLogins())
	}
	// The old password stays remembered.
	if event, err := w.Next(t.Context()); event != nil || !IsCode(err, CodeAuthFailed) || refused != 1 {
		t.Fatal(event, err, refused)
	}
}

// Every connection of a pool uses the answer that one of them has got.
func TestManagedPoolAsksARefusingServerOnce(t *testing.T) {
	for name, test := range map[string]struct {
		refuse []string
		works  bool
	}{"a joining member": {nil, true}, "a wrong password": {[]string{"a", "b"}, false}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const connections = 50
			g := &testGroup{monitor: true}
			g.start(t)
			g.setLogin(loginRefused, test.refuse...)
			g.opts.Addresses = []string{g.c.Addr(), g.a.Addr(), g.b.Addr()}
			pool, err := NewPool(PoolOptions{Options: g.opts, MaxConnections: connections})
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			var leased, finished sync.WaitGroup
			leased.Add(connections)
			for range connections {
				finished.Go(func() {
					err := pool.WithClient(t.Context(), func(ctx context.Context, c *Client) error {
						_, err := c.Do(ctx, failoverWrite)
						leased.Done()
						leased.Wait() // Each of them holds a connection of its own.
						return err
					})
					if test.works != (err == nil) || !test.works && !IsCode(err, CodeAuthFailed) {
						t.Error(err)
					}
				})
			}
			finished.Wait()
			asked := g.askedLogins()
			if asked["c"] != 1 || !test.works && (asked["a"] != 1 || asked["b"] != 1) {
				t.Fatal(asked)
			}
		})
	}
}

// A server that waits or joins can take a user of its own, for example the
// first administrator. That says nothing about the members.
func TestManagedLoginAtAServerWithoutTheGroup(t *testing.T) {
	for name, change := range map[string]func(*ReplicationGroup){
		"waiting": func(group *ReplicationGroup) { group.State = "waiting" },
		"joining": func(group *ReplicationGroup) { group.Role = "joining" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := &testGroup{monitor: true}
			g.view = func(id string, _ bool, group *ReplicationGroup) {
				if id == "c" {
					change(group)
				}
			}
			g.start(t)
			g.setLogin(loginTaken, "c")
			g.setLogin(loginRefused, "a")
			g.setLogin(loginDropped, "b")
			g.opts.Addresses = []string{g.c.Addr(), g.a.Addr(), g.b.Addr()}
			if _, err := Connect(t.Context(), g.opts); !IsCode(err, CodeAuthFailed) || errors.Is(err, ErrConnection) {
				t.Fatal(err)
			}
			if asked := g.askedLogins(); asked["a"] != 1 {
				t.Fatal(asked)
			}
		})
	}
}

// A member that has joined and leads meanwhile is asked again at once.
func TestManagedLoginAtAPromotedMember(t *testing.T) {
	t.Parallel()
	g := &testGroup{monitor: true}
	g.start(t)
	g.setLogin(loginWithoutUsers, "b")
	g.opts.Addresses = []string{g.b.Addr(), g.a.Addr()}
	client := g.connect(t)
	if asked := g.askedLogins(); asked["b"] != 1 {
		t.Fatal(asked)
	}
	g.setLogin(loginServed, "b")
	g.term.Store(2)
	g.a.DropConnections()
	_, _ = client.Do(t.Context(), "PING") // It can find out that its connection is lost.
	if _, err := client.Do(t.Context(), failoverWrite); err != nil || g.b.LastCommand(t) != failoverWrite {
		t.Fatal(err, g.b.Commands())
	}
}

func TestManagedLoginBannedByAll(t *testing.T) {
	for name, banned := range map[string][]string{"all": {"a", "b", "c"}, "all that answer": {"a", "c"}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := &testGroup{monitor: true}
			g.start(t)
			g.setLogin(loginDropped, "b")
			g.setLogin(loginBanned, banned...)
			g.opts.Addresses = []string{g.a.Addr(), g.b.Addr(), g.c.Addr()}
			if _, err := Connect(t.Context(), g.opts); !IsCode(err, CodeRateLimited) || !IsReason(err, "auth_ban") {
				t.Fatal(err)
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
	for _, outcome := range []string{"disconnect", "OUTCOME_UNKNOWN stage=replication_membership",
		"OUTCOME_UNKNOWN stage=replication_quorum reason=quorum_timeout", "INVALID_ARGUMENT reason=replication_fenced", "INVALID_ARGUMENT reason=membership_pending"} {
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
				info.MemberID, info.Identity = "other", memberIdentity("other")
			}
		},
		"newer candidate": func(id string, _ bool, info *ReplicationGroup) {
			if id == "b" {
				info.Term, info.Role = 2, "candidate"
			}
		},
		"conflicting leaders with one name": func(id string, _ bool, info *ReplicationGroup) {
			info.MemberID, info.Role, info.WritesFenced = "a", "leader", false
			if id == "b" {
				info.Voters = []ReplicationVoter{{MemberID: "a", Identity: info.Identity, Endpoint: info.LeaderEndpoint}}
				info.IncomingVoters = nil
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
		"write fence":    func(_ string, _ bool, info *ReplicationGroup) { info.WritesFenced = true },
		"no role":        func(_ string, _ bool, info *ReplicationGroup) { info.Role, info.WritesFenced = "", true },
		"failed members": func(_ string, _ bool, info *ReplicationGroup) { info.Role, info.WritesFenced = "fenced", true },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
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
		info.WritesFenced = true
		if info.Role == "leader" {
			info.Role = "candidate"
		}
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
			info.MemberID, info.Identity = "other", memberIdentity("other")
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
	t.Parallel()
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

func TestManagedUnknownOutcomeIsNeverRepeated(t *testing.T) {
	for _, reason := range []string{"quorum_timeout", "leader_changed", "storage"} {
		for name, write := range map[string]func(context.Context, *Client) error{
			"SET BLOCK": func(ctx context.Context, c *Client) error {
				_, err := c.SetBlock(ctx, "world", 0, 0, Record{"id": 1})
				return err
			},
			"COMMIT": func(ctx context.Context, c *Client) error {
				_, err := c.Transaction(ctx, func(tx *Tx) error { return nil })
				return err
			},
		} {
			t.Run(reason+" "+name, func(t *testing.T) {
				g := &testGroup{monitor: true}
				var sent atomic.Int32
				g.handle = func(_ string, conn net.Conn, statement string) bool {
					if routing.Command(statement) != name {
						return false
					}
					sent.Add(1)
					g.term.Store(2)
					fakeserver.WriteServerError(conn, "ERR OUTCOME_UNKNOWN stage=replication_quorum reason="+reason+" not confirmed")
					return true
				}
				g.start(t)
				client := g.connect(t)
				var failure *Error
				err := write(t.Context(), client)
				if !errors.As(err, &failure) || failure.ServerCode != CodeOutcomeUnknown || failure.RetryClass != RetryUnknownOutcome ||
					failure.Metadata.Stage != "replication_quorum" || failure.Metadata.Reason != reason || sent.Load() != 1 {
					t.Fatal(err, sent.Load())
				}
				// The next statement looks for the leader again.
				if err := client.Ping(t.Context()); err != nil || client.ServerInfo().Address != g.b.Addr() || sent.Load() != 1 {
					t.Fatal(err, client.ServerInfo(), sent.Load())
				}
			})
		}
	}
}

func TestManagedRefusalNamesLeader(t *testing.T) {
	for name, write := range map[string]func(context.Context, *Client) error{
		"SET BLOCK": func(ctx context.Context, c *Client) error {
			_, err := c.SetBlock(ctx, "world", 0, 0, Record{"id": 1})
			return err
		},
		"ALTER TABLE": func(ctx context.Context, c *Client) error {
			return c.SetColumnDefault(ctx, "world", "id", 1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := &testGroup{monitor: true}
			var sent atomic.Int32
			moves := true
			g.handle = func(id string, conn net.Conn, statement string) bool {
				if routing.Command(statement) != name {
					return false
				}
				sent.Add(1)
				if moves && id == "b" {
					if name == "ALTER TABLE" {
						fakeserver.WriteSimple(conn, "OK")
						return true
					}
					return false
				}
				if moves {
					g.term.Store(2)
				}
				fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=not_leader leader_id=b leader_endpoint=chunks://b.example:4242/ refused")
				return true
			}
			g.start(t)
			client := g.connect(t)
			if err := write(t.Context(), client); err != nil || client.ServerInfo().Address != g.b.Addr() {
				t.Fatal(err, g.a.Commands(), g.b.Commands())
			}
			// A second refusal reaches the caller with the leader it names.
			moves = false
			sent.Store(0)
			var failure *Error
			err := write(t.Context(), client)
			if !errors.As(err, &failure) || failure.Metadata.Reason != "not_leader" || failure.Metadata.LeaderID != "b" ||
				failure.Metadata.LeaderEndpoint != "chunks://b.example:4242/" || sent.Load() != 2 {
				t.Fatal(err, sent.Load())
			}
		})
	}
}

func TestManagedWaitsForElection(t *testing.T) {
	var elected atomic.Bool
	g := &testGroup{monitor: true}
	g.view = func(id string, _ bool, info *ReplicationGroup) {
		if !elected.Load() {
			info.Role, info.WritesFenced, info.LeaderID, info.LeaderEndpoint = "follower", true, "", ""
		}
	}
	g.start(t)
	timer := time.AfterFunc(600*time.Millisecond, func() {
		g.term.Store(2)
		elected.Store(true)
	})
	defer timer.Stop()
	client := g.connect(t)
	if _, err := client.Do(t.Context(), failoverWrite); err != nil || client.ServerInfo().Address != g.b.Addr() {
		t.Fatal(err, client.ServerInfo())
	}
}

func TestManagedCommitLookupUsesLeader(t *testing.T) {
	g := &testGroup{monitor: true}
	g.handle = func(_ string, conn net.Conn, statement string) bool {
		if strings.HasPrefix(statement, "SHOW ") {
			fakeserver.WriteRaw(conn, testfixture.RespNull)
			return true
		}
		return false
	}
	g.start(t)
	g.opts.Group.ReadPreference = ReadFollower
	client := g.connect(t)
	for _, statement := range []string{"SHOW COMMIT $1", "SHOW STATUS"} {
		var params [][]byte
		if strings.Contains(statement, "$") {
			params = [][]byte{[]byte("id")}
		}
		if _, err := client.Do(t.Context(), statement, params...); err != nil {
			t.Fatal(err)
		}
	}
	if g.a.LastCommand(t) != "SHOW COMMIT $1" || g.b.LastCommand(t) != "SHOW STATUS" {
		t.Fatal(g.a.Commands(), g.b.Commands())
	}
	group, err := client.ShowReplicationGroup(t.Context())
	if err != nil || group.MemberID != "b" || group.LeaderID != "a" || len(group.Voters) != 1 || len(group.IncomingVoters) != 2 {
		t.Fatal(group, err)
	}
}

func TestManagedDoRejectsSessionStatements(t *testing.T) {
	opts := Options{URI: "chunks://app:pw@a.example/", Group: &GroupOptions{}}
	client, err := NewClient(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	pool, err := NewPool(PoolOptions{Options: opts, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, do := range []func(context.Context, string, ...[]byte) (Reply, error){client.Do, pool.Do} {
		for _, statement := range []string{"HELLO 3", "auth $1", "BEGIN", "REPLICATION FETCH SNAPSHOT 1 1", "REPLICATION VOTE 'i' 1 0 0 'p'"} {
			var failure *Error
			if _, err := do(t.Context(), statement); !errors.As(err, &failure) || failure.Phase != PhaseRequest {
				t.Errorf("%s: %v", statement, err)
			}
		}
	}
}

// The members change under an open client: b leaves the group, and then a new
// disk joins under its name and address.
func TestManagedClientFollowsMembers(t *testing.T) {
	const removed, replaced = 1, 2
	var phase, logins, refused atomic.Int32
	g := &testGroup{monitor: true}
	g.view = func(id string, show bool, info *ReplicationGroup) {
		if id == "b" && !show {
			logins.Add(1)
		}
		both := info.IncomingVoters
		switch phase.Load() {
		case removed:
			info.ConfigurationIndex, info.Voters, info.IncomingVoters = 5, both[:1], nil
			if id == "b" {
				info.Role = "removed"
			}
		case replaced:
			next := both[1]
			next.Identity = memberIdentity("new disk")
			info.ConfigurationIndex, info.Voters, info.IncomingVoters, info.Learners = 9, both[:1], nil, []ReplicationVoter{next}
			if id == "b" {
				info.Identity, info.Role = next.Identity, "learner"
			}
		}
	}
	g.handle = func(_ string, conn net.Conn, statement string) bool {
		if statement != failoverWrite || phase.Load() != replaced || refused.Add(1) != 1 {
			return false
		}
		fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=no_quorum refused")
		return true
	}
	g.start(t)
	g.opts.Addresses = []string{g.a.Addr()}
	g.opts.Group.ReadPreference = ReadPreferFollower
	client := g.connect(t)
	read := func(want *fakeserver.Server) {
		t.Helper()
		if _, err := client.GetBlock(t.Context(), "world", 0, 0); err != nil || client.ServerInfo().Address != want.Addr() ||
			routing.Command(want.LastCommand(t)) != "GET BLOCK" {
			t.Fatal(err, g.a.Commands(), g.b.Commands())
		}
	}
	write := func() {
		t.Helper()
		if _, err := client.Do(t.Context(), failoverWrite); err != nil || client.ServerInfo().Address != g.a.Addr() {
			t.Fatal(err, g.a.Commands(), g.b.Commands())
		}
	}
	read(g.b)
	phase.Store(removed)
	before := logins.Load()
	// The login of the write learns that b left, so its open session ends.
	write()
	read(g.a)
	if logins.Load() != before {
		t.Fatal("dialed a member that left")
	}
	phase.Store(replaced)
	write()
	read(g.b)
	if info := client.ServerInfo().ReplicationGroup; info.Identity != memberIdentity("new disk") || info.ConfigurationIndex != 9 {
		t.Fatal(info)
	}
}
