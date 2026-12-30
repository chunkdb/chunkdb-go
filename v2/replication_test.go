package chunkdb

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/hex"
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

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

var testPeer = ReplicationPeerOptions{
	Secret:  "bWVtYmVycyBvZiB0aGUgZ3JvdXA=",
	GroupID: strings.Repeat("a", 32), Genesis: strings.Repeat("b", 64),
	MemberID: "db-1", Identity: "0123456789abcdef0123456789abcdef", Endpoint: "chunks://b.example/",
	ReceiverIdentity: strings.Repeat("c", 32),
}

func groupReply(state string, extra ...string) string {
	fields := []string{"state", testfixture.RespBulk(state)}
	if state != "standalone" {
		fields = append(fields, "writes_fenced", testfixture.RespBool(true))
	}
	if state == "bootstrapped" {
		fields = append(fields, "group_id", testfixture.RespBulk(testPeer.GroupID), "member_id", testfixture.RespBulk("receiver"),
			"identity", testfixture.RespBulk(testPeer.ReceiverIdentity), "genesis", testfixture.RespBulk(testPeer.Genesis),
			"configuration_index", "(18446744073709551615\r\n")
	}
	return testfixture.RespMap(append(fields, extra...)...)
}

// groupVoter encodes an entry of a member list. Its identity repeats digit.
func groupVoter(id, digit string, extra ...string) string {
	return testfixture.RespMap(append([]string{"member_id", testfixture.RespBulk(id), "identity", testfixture.RespBulk(strings.Repeat(digit, 32)),
		"endpoint", testfixture.RespBulk("chunks://" + id + ".example:4242/")}, extra...)...)
}

func groupHello(signature, group string) string {
	return fakeserver.AppendMapFields(fakeserver.HelloReplyWith(signature, "quorum_failover"),
		testfixture.RespMap("replication", testfixture.RespMap("role", testfixture.RespBulk("unknown"),
			"read_only", testfixture.RespBool(true), "group", group)))
}

func TestReplicationGroupStates(t *testing.T) {
	const maxUint = "(18446744073709551615\r\n"
	voters := testfixture.RespArray(groupVoter("receiver", "c"))
	info, err := parseServerInfo(fakeserver.ReadOne(t, fakeserver.HelloReply))
	if err != nil || info.ReplicationGroup != nil {
		t.Fatal(info, err)
	}
	for _, state := range []string{"standalone", "bootstrapped", "waiting", "joining", "later_state"} {
		info, err := parseServerInfo(fakeserver.ReadOne(t, groupHello(testfixture.RespNull, groupReply(state))))
		if err != nil || info.ReplicationGroup == nil || info.ReplicationGroup.State != state ||
			info.ReplicationGroup.WritesFenced != (state != "standalone") {
			t.Fatal(info, err)
		}
		c := &Client{hello: info}
		c.ServerInfo().ReplicationGroup.State = "changed"
		if c.ServerInfo().ReplicationGroup.State != state {
			t.Fatal("shared login metadata")
		}
		extra := []string{"later_field", testfixture.RespArray(testfixture.RespInt(1))}
		switch state {
		case "waiting", "joining":
			extra = append(extra, "member_id", testfixture.RespBulk("b"), "endpoint", testfixture.RespBulk("chunks://b.example:4242/"),
				"reason", testfixture.RespBulk("peer_unreachable"), "detail", testfixture.RespBulk("chunks://a.example:4242/ does not answer"))
		case "bootstrapped":
			extra = append(extra, "voters", voters)
		}
		g, err := parseReplicationGroup(showGroup, fakeserver.ReadOne(t, groupReply(state, extra...)))
		if err != nil || g.State != state || g.Committed != nil || (state == "bootstrapped" && (len(g.Voters) != 1 || g.Voters[0].Identity != g.Identity ||
			g.MemberID != "receiver" || g.Identity != testPeer.ReceiverIdentity || g.ConfigurationIndex != math.MaxUint64)) {
			t.Fatal(g, err)
		}
		if waits := state == "waiting" || state == "joining"; waits != (g.Reason == "peer_unreachable") || waits != (g.Endpoint == "chunks://b.example:4242/") ||
			waits != (g.MemberID == "b") || waits != strings.HasSuffix(g.Detail, "does not answer") {
			t.Fatal(g)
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
	member := func(id string) string { return groupVoter(id, id) }
	replacement := groupVoter("b", "d", "replaces", bulk(strings.Repeat("b", 32)))
	show := func(writes bool, extra ...string) string {
		return testfixture.RespMap(append([]string{"state", bulk("bootstrapped"), "writes_fenced", testfixture.RespBool(writes),
			"group_id", bulk(testPeer.GroupID), "member_id", bulk("a"),
			"identity", bulk(strings.Repeat("a", 32)), "genesis", bulk(testPeer.Genesis), "configuration_index", number(11)}, extra...)...)
	}
	election := []string{"term", number(8), "role", bulk("leader"), "leader_id", bulk("a"), "leader_endpoint", bulk("chunks://a.example:4242/")}
	log := []string{"voted_for", bulk(strings.Repeat("e", 32)), "last_term", number(8), "last_index", number(12), "applied_index", number(10),
		"commit_term", number(7), "commit_index", number(11), "voters", testfixture.RespArray(member("a"), member("b")),
		"incoming_voters", testfixture.RespArray(member("a"), replacement), "learners", testfixture.RespArray(member("c"))}
	parse := func(command, reply string) (ReplicationGroup, error) {
		return parseReplicationGroup(command, fakeserver.ReadOne(t, reply))
	}
	g, err := parse(showGroup, show(false, append(election, log...)...))
	if err != nil || g.Role != "leader" || g.Term != 8 || g.LeaderID != "a" || g.LeaderEndpoint != "chunks://a.example:4242/" ||
		g.VotedFor != strings.Repeat("e", 32) || g.ConfigurationIndex != 11 || g.FailuresTolerated != nil || *g.Last != (ReplicationPosition{8, 12}) || g.AppliedIndex != 10 || *g.Committed != (ReplicationPosition{7, 11}) ||
		len(g.Voters) != 2 || len(g.IncomingVoters) != 2 || len(g.Learners) != 1 || g.Learners[0].MemberID != "c" ||
		g.IncomingVoters[1] != (ReplicationVoter{MemberID: "b", Identity: strings.Repeat("d", 32), Endpoint: "chunks://b.example:4242/", Replaces: g.Voters[1].Identity}) || g.Learners[0].WantsVote != nil {
		t.Fatal(g, err)
	}
	// Earlier builds sent more fields. They mean nothing to this client.
	older := []string{"elections_fenced", testfixture.RespBool(false), "mode", bulk("synchronous"), "sync_writes", testfixture.RespBool(true)}
	if with, err := parse(showGroup, show(false, append(append(election, log...), older...)...)); err != nil || !reflect.DeepEqual(with, g) {
		t.Fatal(with, err)
	}
	if g, err = parse("HELLO", show(false, election...)); err != nil || g.Term != 8 || g.Voters != nil || g.Last != nil {
		t.Fatal(g, err)
	}
	yes, no := true, false
	wants := testfixture.RespArray(groupVoter("c", "c", "wants_vote", testfixture.RespBool(true)), groupVoter("d", "e", "wants_vote", testfixture.RespBool(false)))
	log[len(log)-1] = wants
	if g, err = parse(showGroup, show(false, append(election, log...)...)); err != nil ||
		!reflect.DeepEqual([]*bool{g.Learners[0].WantsVote, g.Learners[1].WantsVote, g.Voters[0].WantsVote}, []*bool{&yes, &no, nil}) {
		t.Fatal(g, err)
	}
	log[len(log)-1] = testfixture.RespArray(groupVoter("c", "c", "wants_vote", bulk("yes")))
	if _, err = parse(showGroup, show(false, append(election, log...)...)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	log[len(log)-1] = wants
	// The leader lists the servers that wait in the order of their identities.
	waiting := testfixture.RespArray(groupVoter("c", "e"), groupVoter("b", "f"))
	if g, err = parse(showGroup, show(false, append(append(election, log...), "joining", waiting)...)); err != nil ||
		!slices.Equal(g.Joining, []ReplicationVoter{{MemberID: "c", Identity: strings.Repeat("e", 32), Endpoint: "chunks://c.example:4242/"},
			{MemberID: "b", Identity: strings.Repeat("f", 32), Endpoint: "chunks://b.example:4242/"}}) {
		t.Fatal(g, err)
	}
	// A server can report a role that this client does not know. No route takes it.
	for _, role := range []string{"joining", "later_role"} {
		g, err = parse("HELLO", show(true, "term", number(8), "role", bulk(role), "leader_id", bulk(""), "leader_endpoint", bulk("")))
		if err != nil || g.Role != role || g.rank(ReadAny) != 0 || g.rank(ReadLeader) != 0 {
			t.Fatal(g, err)
		}
	}
	for name, bad := range map[string]string{
		"open fence without role": show(false),
		"role without term":       show(true, election[2:]...),
		"missing leader":          show(true, "term", number(8), "role", bulk("follower")),
		"joining admits writes":   show(false, "term", number(8), "role", bulk("joining"), "leader_id", bulk(""), "leader_endpoint", bulk("")),
		"follower admits writes":  show(false, "term", number(8), "role", bulk("follower"), "leader_id", bulk(""), "leader_endpoint", bulk("")),
		"negative term":           show(true, append([]string{"term", number(-1)}, election[2:]...)...),
		"repeated field":          show(false, append(election, "term", number(9))...),
	} {
		if _, err := parse("HELLO", bad); !errors.Is(err, ErrProtocol) {
			t.Fatal(name, err)
		}
	}
	for name, voters := range map[string]string{
		"no identity":      testfixture.RespMap("member_id", bulk("a"), "endpoint", bulk("chunks://a.example/")),
		"short identity":   testfixture.RespMap("member_id", bulk("a"), "identity", bulk("aa"), "endpoint", bulk("chunks://a.example/")),
		"zero replacement": groupVoter("a", "a", "replaces", bulk(strings.Repeat("0", 32))),
	} {
		if _, err := parse(showGroup, show(true, "voters", testfixture.RespArray(voters))); !errors.Is(err, ErrProtocol) {
			t.Fatal(name, err)
		}
	}
}

func TestReplicationGroupProgress(t *testing.T) {
	bulk, number, flag := testfixture.RespBulk, testfixture.RespInt, testfixture.RespBool
	entry := []string{"member_id", bulk("db-1"), "identity", bulk(strings.Repeat("d", 32)), "connected", flag(true),
		"matched_index", number(7), "applied_index", number(6), "needs_snapshot", flag(true)}
	parse := func(entry []string, extra ...string) (ReplicationGroup, error) {
		return parseReplicationGroup(showGroup, fakeserver.ReadOne(t, groupReply("bootstrapped", append([]string{
			"term", number(1), "voters", testfixture.RespArray(groupVoter("receiver", "c")),
			"progress", testfixture.RespArray(testfixture.RespMap(entry...))}, extra...)...)))
	}
	g, err := parse(entry, "failures_tolerated", number(0))
	if err != nil || g.FailuresTolerated == nil || *g.FailuresTolerated != 0 ||
		!reflect.DeepEqual(g.Progress, []ReplicationProgress{{MemberID: "db-1", Identity: strings.Repeat("d", 32), Connected: true, MatchedIndex: 7, AppliedIndex: 6, NeedsSnapshot: true}}) {
		t.Fatalf("%+v %v", g, err)
	}
	for i := 0; i < len(entry); i += 2 {
		if _, err := parse(slices.Delete(slices.Clone(entry), i, i+2)); !errors.Is(err, ErrProtocol) {
			t.Fatal("accepted progress without", entry[i], err)
		}
	}
	if _, err := parse(entry, "failures_tolerated", bulk("0")); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestReplicationGroupReport(t *testing.T) {
	bulk, number, list, null := testfixture.RespBulk, testfixture.RespInt, testfixture.RespArray, testfixture.RespNull
	const maxUint = "(18446744073709551615\r\n"
	parse := func(extra ...string) (ReplicationGroup, error) {
		return parseReplicationGroup(showGroup, fakeserver.ReadOne(t, groupReply("bootstrapped",
			append([]string{"term", number(1), "voters", list(groupVoter("receiver", "c", "later", list()))}, extra...)...)))
	}
	progress := func(extra ...string) string {
		return testfixture.RespMap(append([]string{"member_id", bulk("db-1"), "identity", bulk(strings.Repeat("d", 32)), "connected", testfixture.RespBool(false),
			"matched_index", number(0), "applied_index", number(0), "needs_snapshot", testfixture.RespBool(false), "later", testfixture.RespMap()}, extra...)...)
	}
	change := func(kind, state string, extra ...string) string {
		return testfixture.RespMap(append([]string{"kind", bulk(kind), "state", bulk(state), "later", list(number(1))}, extra...)...)
	}
	c := []string{"member_id", bulk("c"), "identity", bulk(strings.Repeat("c", 32))}
	successor := []string{"successor_id", bulk("c"), "successor_identity", bulk(strings.Repeat("e", 32))}

	// An earlier server, or a member that does not lead.
	g, err := parse("progress", list(progress()))
	if err != nil || g.EntryVersion != nil || g.KnownFeatures != nil || g.LogEntryVersion != nil || g.LogFeatures != nil ||
		g.PendingChanges != nil || g.PeerSecretDigests != nil || g.Progress[0].EntryVersion != nil || g.Progress[0].KnownFeatures != nil {
		t.Fatalf("%+v %v", g, err)
	}
	g, err = parse("pending_changes", list(), "peer_secret_digests", list())
	if err != nil || g.PendingChanges == nil || len(g.PendingChanges) != 0 || g.PeerSecretDigests == nil || len(g.PeerSecretDigests) != 0 {
		t.Fatalf("%+v %v", g, err)
	}

	one, all, seven := uint64(1), uint64(math.MaxUint64), uint64(7)
	g, err = parse("entry_version", number(1), "known_features", maxUint, "log_entry_version", number(1), "log_features", number(7),
		"progress", list(progress("entry_version", number(1), "known_features", number(7)), progress("entry_version", null, "known_features", null)),
		"peer_secret_digests", list(bulk("first"), bulk("second")), "later", null,
		"pending_changes", list(
			change("replace", "joint", append(append(slices.Clone(c), successor...), "from_configuration", number(7))...),
			change("remove", "proposed", append(slices.Clone(c), "from_configuration", null)...),
			change("add", "later_state", append(slices.Clone(c), "from_configuration", maxUint)...),
			change("later_kind", "later_state", "member_id", bulk("c"), "identity", number(4), "from_configuration", bulk("x")),
			change("later_kind", "proposed")))
	identity := strings.Repeat("c", 32)
	if err != nil || !reflect.DeepEqual([]*uint64{g.EntryVersion, g.KnownFeatures, g.LogEntryVersion, g.LogFeatures}, []*uint64{&one, &all, &one, &seven}) ||
		!reflect.DeepEqual([]*uint64{g.Progress[0].EntryVersion, g.Progress[0].KnownFeatures, g.Progress[1].EntryVersion, g.Progress[1].KnownFeatures}, []*uint64{&one, &seven, nil, nil}) ||
		!slices.Equal(g.PeerSecretDigests, []string{"first", "second"}) ||
		!reflect.DeepEqual(g.PendingChanges, []ReplicationChange{
			{Kind: "replace", State: "joint", MemberID: "c", Identity: identity, SuccessorID: "c", SuccessorIdentity: strings.Repeat("e", 32), FromConfiguration: &seven},
			{Kind: "remove", State: "proposed", MemberID: "c", Identity: identity},
			{Kind: "add", State: "later_state", MemberID: "c", Identity: identity, FromConfiguration: &all},
			{Kind: "later_kind", State: "later_state", MemberID: "c"},
			{Kind: "later_kind", State: "proposed"},
		}) {
		t.Fatalf("%+v %v", g, err)
	}

	for name, bad := range map[string][]string{
		"negative version":            {"entry_version", number(-1)},
		"features as text":            {"log_features", bulk("7")},
		"version of a member":         {"progress", list(progress("entry_version", bulk("1")))},
		"changes as a map":            {"pending_changes", testfixture.RespMap()},
		"change without a kind":       {"pending_changes", list(testfixture.RespMap("state", bulk("joint")))},
		"change without a state":      {"pending_changes", list(testfixture.RespMap("kind", bulk("later_kind")))},
		"removal of nobody":           {"pending_changes", list(change("remove", "proposed"))},
		"replacement by nobody":       {"pending_changes", list(change("replace", "joint", c...))},
		"configuration index as text": {"pending_changes", list(change("remove", "proposed", append(slices.Clone(c), "from_configuration", bulk("7"))...))},
		"digests as text":             {"peer_secret_digests", bulk("first")},
		"digest that is not a string": {"peer_secret_digests", list(number(1))},
	} {
		if _, err := parse(bad...); !errors.Is(err, ErrProtocol) {
			t.Fatal(name, err)
		}
	}
}

// The replies have the form that a server of this version sends.
func TestReplicationCopy(t *testing.T) {
	bulk, number, list, null := testfixture.RespBulk, testfixture.RespInt, testfixture.RespArray, testfixture.RespNull
	copied := func(extra ...string) string {
		return testfixture.RespMap(append([]string{"state", bulk("copying"), "bytes", number(734003200), "total_bytes", number(2147483648),
			"files", number(812), "total_files", number(2400), "failed_tries", number(1), "idle_ms", number(140)}, extra...)...)
	}
	const waiting = "%7\r\n$5\r\nstate\r\n$7\r\nwaiting\r\n$5\r\nbytes\r\n:0\r\n$11\r\ntotal_bytes\r\n_\r\n$5\r\nfiles\r\n:0\r\n" +
		"$11\r\ntotal_files\r\n_\r\n$12\r\nfailed_tries\r\n:0\r\n$7\r\nidle_ms\r\n:0\r\n"
	parse := func(own, member []string) (ReplicationGroup, error) {
		entry := testfixture.RespMap(append([]string{"member_id", bulk("db-1"), "identity", bulk(strings.Repeat("d", 32)), "connected", testfixture.RespBool(true),
			"matched_index", number(0), "applied_index", number(0), "needs_snapshot", testfixture.RespBool(true)}, member...)...)
		return parseReplicationGroup(showGroup, fakeserver.ReadOne(t, groupReply("bootstrapped",
			append([]string{"term", number(1), "voters", list(groupVoter("receiver", "c")), "progress", list(entry)}, own...)...)))
	}
	bytes, files := uint64(2147483648), uint64(2400)
	running := &ReplicationCopy{State: "copying", Bytes: 734003200, TotalBytes: &bytes, Files: 812, TotalFiles: &files, FailedTries: 1, Idle: 140 * time.Millisecond}
	for name, test := range map[string]struct {
		field    []string
		copy     *ReplicationCopy
		reported bool
	}{
		"earlier server": {},
		"no copy":        {[]string{"copy", null}, nil, true},
		"waiting":        {[]string{"copy", waiting}, &ReplicationCopy{State: "waiting"}, true},
		"running":        {[]string{"copy", copied("later", list())}, running, true},
		"later state": {[]string{"copy", strings.Replace(copied(), "copying", "resting", 1)},
			&ReplicationCopy{State: "resting", Bytes: 734003200, TotalBytes: &bytes, Files: 812, TotalFiles: &files, FailedTries: 1, Idle: 140 * time.Millisecond}, true},
	} {
		g, err := parse(test.field, nil)
		if err != nil || !reflect.DeepEqual(g.Copy, test.copy) || g.CopyReported != test.reported || g.Progress[0].Copy != nil || g.Progress[0].CopyReported {
			t.Errorf("%s: %+v %v", name, g, err)
		}
		g, err = parse(nil, test.field)
		if err != nil || !reflect.DeepEqual(g.Progress[0].Copy, test.copy) || g.Progress[0].CopyReported != test.reported || g.Copy != nil || g.CopyReported {
			t.Errorf("%s in progress: %+v %v", name, g, err)
		}
	}
	g, err := parse([]string{"copy", strings.Replace(copied(), ":140\r\n", "(18446744073709551615\r\n", 1)}, nil)
	if err != nil || g.Copy.Idle < 200*365*24*time.Hour {
		t.Error(g.Copy, err)
	}
	for name, bad := range map[string]string{
		"text": bulk("copying"), "list": list(), "no state": strings.Replace(copied(), "state", "stage", 1),
		"negative bytes": strings.Replace(copied(), ":734003200", ":-1", 1), "no idle time": strings.Replace(copied(), "idle_ms", "idle_us", 1),
		"total as text": strings.Replace(copied(), number(2400), bulk("2400"), 1),
	} {
		for _, fields := range [][2][]string{{{"copy", bad}, nil}, {nil, {"copy", bad}}} {
			if _, err := parse(fields[0], fields[1]); !errors.Is(err, ErrProtocol) {
				t.Error(name, err)
			}
		}
	}
}

func TestGroupMembersByIdentity(t *testing.T) {
	voter := func(id, digit, host string) ReplicationVoter {
		return ReplicationVoter{MemberID: id, Identity: strings.Repeat(digit, 32), Endpoint: "chunks://" + host + ".example/"}
	}
	a, b, moved := voter("a", "a", "a"), voter("b", "b", "b"), voter("b", "b", "c")
	next := voter("b", "d", "b")
	next.Replaces = b.Identity
	info := ReplicationGroup{Identity: a.Identity, Role: "leader", Voters: []ReplicationVoter{a, b}, IncomingVoters: []ReplicationVoter{a, next}}
	members, err := groupMembers(info)
	if err != nil || !slices.Equal(members, []groupMember{{a.Identity, "a.example:4242"}, {b.Identity, "b.example:4242"}, {next.Identity, "b.example:4242"}}) {
		t.Fatal(members, err)
	}
	g := groupState{known: members}
	if got := g.addresses([]string{"seed:1"}); !slices.Equal(got, []string{"seed:1", "a.example:4242", "b.example:4242"}) {
		t.Fatal(got)
	}
	many := make([]ReplicationVoter, maxGroupMembers+1)
	for i := range many {
		many[i] = voter("a", "a", "a")
		many[i].Identity = fmt.Sprintf("%032x", i+1)
	}
	for name, info := range map[string]ReplicationGroup{
		"no voters":           {Identity: a.Identity, Role: "follower"},
		"unordered":           {Identity: a.Identity, Role: "follower", Voters: []ReplicationVoter{b, a}},
		"duplicate":           {Identity: a.Identity, Role: "follower", Voters: []ReplicationVoter{a, a}},
		"two endpoints":       {Identity: a.Identity, Role: "follower", Voters: []ReplicationVoter{a, b}, IncomingVoters: []ReplicationVoter{a, moved}},
		"local member absent": {Identity: next.Identity, Role: "follower", Voters: []ReplicationVoter{a, b}},
		"leader is learner":   {Identity: b.Identity, Role: "leader", Voters: []ReplicationVoter{a}, Learners: []ReplicationVoter{b}},
		"too many":            {Identity: many[0].Identity, Role: "follower", Voters: many},
		"plain endpoint":      {Identity: a.Identity, Role: "follower", Voters: []ReplicationVoter{{MemberID: "a", Identity: a.Identity, Endpoint: "chunk://a/"}}},
	} {
		if _, err := groupMembers(info); !errors.Is(err, ErrProtocol) {
			t.Fatal(name, err)
		}
	}
	info = ReplicationGroup{Identity: b.Identity, Role: "removed", Voters: []ReplicationVoter{a}}
	if members, err := groupMembers(info); err != nil || len(members) != 1 {
		t.Fatal(members, err)
	}
}

func TestGroupLearnsByConfigurationIndex(t *testing.T) {
	a, b, c := groupMember{"a", "a:1"}, groupMember{"b", "b:1"}, groupMember{"c", "c:1"}
	g := &groupState{term: 2}
	expect := func(want ...string) {
		t.Helper()
		if got := g.addresses([]string{"seed:1"}); !slices.Equal(got, append([]string{"seed:1"}, want...)) {
			t.Fatal(got, want)
		}
	}
	info := func(identity string, configuration, term uint64) *ReplicationGroup {
		return &ReplicationGroup{Identity: identity, ConfigurationIndex: configuration, Term: term}
	}
	// Leader hints add up until the members change or a full list arrives.
	g.learnLeader("a:1", info("a", 1, 2))
	g.learnLeader("a:1", info("a", 1, 2))
	g.learnLeader("b:1", info("b", 1, 2))
	g.learnLeader("old:1", info("b", 1, 1))
	expect("a:1", "b:1")
	if g.leftLocked(info("c", 1, 2)) {
		t.Fatal("a hint says nothing about the other members")
	}
	g.learn([]groupMember{a, b}, 1)
	g.learn([]groupMember{a, b, c}, 7)
	expect("a:1", "b:1", "c:1")
	g.learn([]groupMember{a, c}, 9)
	g.learn([]groupMember{a, b, c}, 7)
	g.learn([]groupMember{b}, 9)
	expect("a:1", "c:1")
	if !g.leftLocked(info("b", 7, 2)) || g.leftLocked(info("c", 7, 2)) || g.leftLocked(info("d", 12, 2)) {
		t.Fatal("wrong members left")
	}
	g.learnLeader("d:1", info("a", 12, 2))
	expect("d:1")
}

func TestReplicationPeerRecord(t *testing.T) {
	const tail = "00000000000000000000000000000000" + "0464622d31" + "136368756e6b733a2f2f622e6578616d706c652f"
	for want, change := range map[string]func(*ReplicationPeerOptions){
		"4300" + "0123456789abcdef0123456789abcdef" + "0100" + "0100000000000000" + tail: func(*ReplicationPeerOptions) {},
		"4300" + "0123456789abcdef0123456789abcdef" + "0000" + "0203000000000000" + tail: func(o *ReplicationPeerOptions) { o.Learner, o.AdmittedIndex = true, 0x302 },
	} {
		opts := testPeer
		change(&opts)
		if got := hex.EncodeToString(opts.record()); got != want {
			t.Fatal(got)
		}
	}
}

func TestReplicationPeerIsSeparateFromPoolLease(t *testing.T) {
	cert, ca := testfixture.EcdsaCertificate(t)
	hello := func(sig string) string { return groupHello(sig, groupReply("bootstrapped")) }
	user := &fakeserver.Login{User: "app", Password: "password", Certificate: cert.Certificate[0], Hello: hello}
	member := &fakeserver.Login{User: "chunkdb.peer", Password: testPeer.Secret, Certificate: cert.Certificate[0], Hello: hello}
	var mu sync.Mutex
	members := make(map[net.Conn]bool)
	var admitted net.Conn
	opens := 0
	server := fakeserver.NewTLS(t, &tls.Config{Certificates: []tls.Certificate{cert}}, func(server *fakeserver.Server, cn net.Conn, line string) {
		mu.Lock()
		defer mu.Unlock()
		if strings.HasPrefix(line, "HELLO 3 USER chunkdb.peer ") {
			members[cn] = true
			if first := server.ParamsOf(cn)[0]; !bytes.HasPrefix(first, []byte("p=")) {
				t.Errorf("unbound member login %s", first)
			}
		}
		login := user
		if members[cn] {
			login = member
		}
		if strings.HasPrefix(line, "HELLO") || line == "AUTH $1" {
			login.Handler(nil)(server, cn, line)
			return
		}
		if members[cn] != strings.HasPrefix(line, "REPLICATION ") {
			t.Error("statement on the wrong login", line)
		}
		switch line {
		case showGroup:
			fakeserver.WriteRaw(cn, groupReply("waiting", "reason", testfixture.RespBulk("no_group")))
		case "REPLICATION HELLO '" + testPeer.GroupID + "' '" + testPeer.Identity + "' '" + testPeer.Genesis + "' $1":
			if params := server.ParamsOf(cn); len(params) != 1 || !bytes.Equal(params[0], testPeer.record()) {
				t.Error("member record", params)
			}
			if admitted == cn {
				t.Error("reused admitted socket")
			}
			admitted = cn
			opens++
			if opens == 1 {
				// A member that reports no role is accepted too.
				fakeserver.WriteRaw(cn, groupReply("bootstrapped"))
			} else if opens == 2 {
				fakeserver.WriteRaw(cn, groupReply("bootstrapped", "term", testfixture.RespInt(1), "role", testfixture.RespBulk("follower"),
					"leader_id", testfixture.RespBulk(""), "leader_endpoint", testfixture.RespBulk(""), "instance_id", testfixture.RespBulk(strings.Repeat("e", 32))))
			} else {
				fakeserver.WriteServerError(cn, "ERR AUTH_FAILED reason=member_removed this member was removed from the group")
			}
		case "REPLICATION FETCH SNAPSHOT 1 7", "REPLICATION APPEND 'i' 1 0 0 'p' 0 ENTRIES $1":
			if admitted != cn {
				t.Error("a peer statement left the admitted connection")
			}
			if strings.HasSuffix(line, "$1") && string(server.ParamsOf(cn)[0]) != "batch" {
				t.Error("lost the parameter")
			}
			fakeserver.WriteRaw(cn, testfixture.RespMap("state", testfixture.RespBulk("preparing")))
		case "PING":
			if cn == admitted {
				t.Error("admitted socket returned to pool")
			}
			fakeserver.WriteSimple(cn, "PONG")
		default:
			t.Error(line)
			fakeserver.WriteServerError(cn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	})
	p := newTestPool(t, server, func(o *PoolOptions) {
		o.MaxConnections = 1
		o.URI = server.URI("app:password")
		o.TLS = true
		o.CA = ca
	})
	ctx := t.Context()
	if g, err := p.ShowReplicationGroup(ctx); err != nil || g.State != "waiting" || g.Reason != "no_group" {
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
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := p.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Do(ctx, "REPLICATION FETCH SNAPSHOT 1 7"); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Do(ctx, "REPLICATION APPEND 'i' 1 0 0 'p' 0 ENTRIES $1", []byte("batch")); err != nil {
		t.Fatal(err)
	}
	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Do(ctx, "PING"); err == nil {
		t.Fatal("statement after close")
	}
	wrong := testPeer
	wrong.ReceiverIdentity = strings.Repeat("d", 32)
	if _, err := open(wrong); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "did not match") {
		t.Fatal(err)
	}
	if _, err := open(testPeer); !IsReason(err, "member_removed") {
		t.Fatal(err)
	}
	mu.Lock()
	before := opens
	mu.Unlock()
	wrong = testPeer
	wrong.Secret = "c29tZSBvdGhlciBzZWNyZXQ="
	if _, err := open(wrong); !errors.Is(err, ErrAuth) {
		t.Fatal(err)
	}
	for _, change := range []func(*ReplicationPeerOptions){
		func(o *ReplicationPeerOptions) { o.Secret = "" },
		func(o *ReplicationPeerOptions) { o.Secret += "\nthe second line of the file" },
		func(o *ReplicationPeerOptions) { o.GroupID = strings.Repeat("0", 32) },
		func(o *ReplicationPeerOptions) { o.Genesis = "" },
		func(o *ReplicationPeerOptions) { o.Identity = o.ReceiverIdentity },
		func(o *ReplicationPeerOptions) { o.ReceiverIdentity = "" },
		func(o *ReplicationPeerOptions) { o.MemberID = "" },
		func(o *ReplicationPeerOptions) { o.MemberID = strings.Repeat("a", 65) },
		func(o *ReplicationPeerOptions) { o.Endpoint = "chunk://b.example/" },
	} {
		wrong := testPeer
		change(&wrong)
		if _, err := open(wrong); !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if opens != before {
		t.Fatal("invalid options reached the server")
	}
}
