package chunkdb

import (
	"context"
	"crypto/tls"
	"errors"
	"math"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

var testPeer = ReplicationPeerOptions{
	GroupID: strings.Repeat("a", 32), MemberID: "sender", ReceiverID: "receiver",
	Genesis: strings.Repeat("b", 64), RosterDigest: strings.Repeat("c", 64),
}

func groupReply(state string, extra ...string) string {
	fields := []string{"state", testfixture.RespBulk(state)}
	if state != "standalone" {
		fields = append(fields, "writes_fenced", testfixture.RespBool(true), "elections_fenced", testfixture.RespBool(true))
	}
	if state == "bootstrapped" {
		fields = append(fields, "group_id", testfixture.RespBulk(testPeer.GroupID), "member_id", testfixture.RespBulk(testPeer.ReceiverID),
			"genesis", testfixture.RespBulk(testPeer.Genesis), "roster_digest", testfixture.RespBulk(testPeer.RosterDigest))
	}
	return testfixture.RespMap(append(fields, extra...)...)
}

func groupHello(signature, group string) string {
	return fakeserver.AppendMapFields(fakeserver.HelloReplyWith(signature, "quorum_failover"),
		testfixture.RespMap("replication", testfixture.RespMap("role", testfixture.RespBulk("unknown"),
			"read_only", testfixture.RespBool(true), "group", group)))
}

func TestReplicationGroupStates(t *testing.T) {
	const maxUint = "(18446744073709551615\r\n"
	voters := testfixture.RespArray(testfixture.RespMap("member_id", testfixture.RespBulk("receiver"),
		"endpoint", testfixture.RespBulk("localhost:4242"), "peer_user", testfixture.RespBulk("peer")))
	info, err := parseServerInfo(fakeserver.ReadOne(t, fakeserver.HelloReply))
	if err != nil || info.ReplicationGroup != nil {
		t.Fatal(info, err)
	}
	for _, state := range []string{"standalone", "bootstrap_required", "bootstrapped"} {
		info, err := parseServerInfo(fakeserver.ReadOne(t, groupHello(testfixture.RespNull, groupReply(state))))
		if err != nil || info.ReplicationGroup == nil || info.ReplicationGroup.State != state ||
			info.ReplicationGroup.WritesFenced != (state != "standalone") || info.ReplicationGroup.ElectionsFenced != (state != "standalone") {
			t.Fatal(info, err)
		}
		c := &Client{hello: info}
		c.ServerInfo().ReplicationGroup.State = "changed"
		if c.ServerInfo().ReplicationGroup.State != state {
			t.Fatal("shared login metadata")
		}
		var extra []string
		switch state {
		case "bootstrap_required":
			extra = []string{"voters", testfixture.RespArray()}
		case "bootstrapped":
			extra = []string{"voters", voters}
		}
		g, err := parseReplicationGroup(showGroup, fakeserver.ReadOne(t, groupReply(state, extra...)))
		if err != nil || g.State != state || g.Committed != nil || (state == "bootstrapped" && (len(g.Voters) != 1 || g.Voters[0].PeerUser != "peer" || g.MemberID != "receiver")) {
			t.Fatal(g, err)
		}
	}
	parse := func(extra ...string) (ReplicationGroup, error) {
		return parseReplicationGroup(showGroup, fakeserver.ReadOne(t, groupReply("bootstrapped", append([]string{"voters", voters}, extra...)...)))
	}
	g, err := parse("commit_term", maxUint, "commit_index", maxUint)
	if err != nil || g.Committed == nil || *g.Committed != (ReplicationPosition{Term: math.MaxUint64, Index: math.MaxUint64}) {
		t.Fatal(g, err)
	}
	for _, bad := range [][]string{{"commit_term", maxUint}, {"commit_index", maxUint}, {"commit_term", testfixture.RespInt(-1), "commit_index", maxUint}} {
		if _, err := parse(bad...); !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
}

func TestReplicationGroupElectionFields(t *testing.T) {
	bulk, number := testfixture.RespBulk, testfixture.RespInt
	member := func(id string) string {
		return testfixture.RespMap("member_id", bulk(id), "endpoint", bulk("chunks://"+id+".example:4242/"), "peer_user", bulk("peer_"+id))
	}
	show := func(writes, elections bool, extra ...string) string {
		return testfixture.RespMap(append([]string{"state", bulk("bootstrapped"), "writes_fenced", testfixture.RespBool(writes),
			"elections_fenced", testfixture.RespBool(elections), "group_id", bulk(testPeer.GroupID), "member_id", bulk("a"),
			"genesis", bulk(testPeer.Genesis), "roster_digest", bulk(testPeer.RosterDigest)}, extra...)...)
	}
	election := []string{"term", number(8), "role", bulk("leader"), "leader_id", bulk("a"), "leader_endpoint", bulk("chunks://a.example:4242/")}
	log := []string{"voted_for", bulk("a"), "last_term", number(8), "last_index", number(12), "applied_index", number(10),
		"commit_term", number(7), "commit_index", number(11), "voters", testfixture.RespArray(member("a"), member("b")),
		"incoming_voters", testfixture.RespArray(member("a"), member("b"), member("c")), "learners", testfixture.RespArray(member("d"))}
	parse := func(command, reply string) (ReplicationGroup, error) {
		return parseReplicationGroup(command, fakeserver.ReadOne(t, reply))
	}
	g, err := parse(showGroup, show(false, false, append(election, log...)...))
	if err != nil || g.Role != "leader" || g.Term != 8 || g.LeaderID != "a" || g.LeaderEndpoint != "chunks://a.example:4242/" ||
		g.VotedFor != "a" || *g.Last != (ReplicationPosition{8, 12}) || g.AppliedIndex != 10 || *g.Committed != (ReplicationPosition{7, 11}) ||
		len(g.Voters) != 2 || len(g.IncomingVoters) != 3 || len(g.Learners) != 1 || g.Learners[0].MemberID != "d" {
		t.Fatal(g, err)
	}
	if g, err = parse("HELLO", show(false, false, election...)); err != nil || g.Term != 8 || g.Voters != nil || g.Last != nil {
		t.Fatal(g, err)
	}
	// A persisted term without elections has no role.
	if g, err = parse(showGroup, show(true, true, "term", number(3), "voters", testfixture.RespArray(member("a")))); err != nil || g.Term != 3 || g.Role != "" {
		t.Fatal(g, err)
	}
	for name, bad := range map[string]string{
		"open fence without role": show(false, false),
		"role without term":       show(true, false, election[2:]...),
		"unknown role":            show(true, false, "term", number(8), "role", bulk("primary"), "leader_id", bulk(""), "leader_endpoint", bulk("")),
		"missing leader":          show(true, false, "term", number(8), "role", bulk("follower")),
		"follower admits writes":  show(false, false, "term", number(8), "role", bulk("follower"), "leader_id", bulk(""), "leader_endpoint", bulk("")),
		"negative term":           show(true, false, append([]string{"term", number(-1)}, election[2:]...)...),
		"repeated field":          show(false, false, append(election, "term", number(9))...),
	} {
		if _, err := parse("HELLO", bad); !errors.Is(err, ErrProtocol) {
			t.Fatal(name, err)
		}
	}
}

func TestReplicationPeerIsSeparateFromPoolLease(t *testing.T) {
	cert, ca := testfixture.EcdsaCertificate(t)
	login := &fakeserver.Login{User: "peer", Password: "secret", Certificate: cert.Certificate[0], Hello: func(sig string) string {
		return groupHello(sig, groupReply("bootstrapped"))
	}}
	var mu sync.Mutex
	var admitted net.Conn
	opens := 0
	server := fakeserver.NewTLS(t, &tls.Config{Certificates: []tls.Certificate{cert}}, login.Handler(func(_ *fakeserver.Server, cn net.Conn, line string) {
		mu.Lock()
		defer mu.Unlock()
		switch line {
		case showGroup:
			fakeserver.WriteRaw(cn, groupReply("bootstrap_required", "voters", testfixture.RespArray()))
		case "REPLICATION HELLO '" + testPeer.GroupID + "' 'sender' '" + testPeer.Genesis + "' '" + testPeer.RosterDigest + "'":
			if admitted == cn {
				t.Error("reused admitted socket")
			}
			admitted = cn
			opens++
			if opens == 1 {
				fakeserver.WriteRaw(cn, groupReply("bootstrapped", "log_fetch", testfixture.RespBool(true)))
			} else {
				fakeserver.WriteRaw(cn, groupReply("bootstrapped"))
			}
		case "REPLICATION FETCH 1 18446744073709551615", "REPLICATION FETCH 1 18446744073709551615 OFFSET 42":
			if admitted != cn {
				t.Error("fetch left the admitted connection")
			}
			fakeserver.WriteRaw(cn, testfixture.RespMap("state", testfixture.RespBulk("entry")))
		case "PING":
			if cn == admitted {
				t.Error("admitted socket returned to pool")
			}
			fakeserver.WriteSimple(cn, "PONG")
		default:
			t.Error(line)
			fakeserver.WriteServerError(cn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	p := newTestPool(t, server, func(o *PoolOptions) {
		o.MaxConnections = 1
		o.URI = server.URI("peer:secret")
		o.TLS = true
		o.CA = ca
	})
	ctx := t.Context()
	if g, err := p.ShowReplicationGroup(ctx); err != nil || g.State != "bootstrap_required" {
		t.Fatal(g, err)
	}
	open := func(opts ReplicationPeerOptions) (peer *ReplicationPeer, err error) {
		err = p.WithClient(ctx, func(ctx context.Context, c *Client) error {
			peer, err = c.OpenReplicationPeer(ctx, opts)
			return err
		})
		return
	}
	peer, err := open(testPeer)
	if err != nil || !peer.CanFetch() {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := p.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	for _, offset := range []uint64{0, 42} {
		if _, err := peer.Fetch(ctx, ReplicationPosition{Term: 1, Index: math.MaxUint64}, offset); err != nil {
			t.Fatal(err)
		}
	}
	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Fetch(ctx, ReplicationPosition{}, 0); err == nil {
		t.Fatal("fetch after close")
	}
	second, err := open(testPeer)
	if err != nil || second.CanFetch() {
		t.Fatal(err)
	}
	if _, err := second.Fetch(ctx, ReplicationPosition{}, 0); err == nil {
		t.Fatal("fetch without log_fetch")
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	wrong := testPeer
	wrong.ReceiverID = "other"
	if _, err := open(wrong); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}
