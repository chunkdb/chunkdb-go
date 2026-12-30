package chunkdb_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"net"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

// leaderStatements are the changes that only the leader of a group takes, with
// the reply that a client accepts.
var leaderStatements = map[string]string{
	"CREATE SLOT 'consumer' ON world":                                     "+OK\r\n",
	"DROP SLOT IF EXISTS 'consumer' ON world":                             "+OK\r\n",
	"CREATE TABLE other (id u8) CHUNK 2 x 2":                              "+OK\r\n",
	"ALTER TABLE world ADD COLUMN IF NOT EXISTS n u8 DEFAULT 0":           "+OK\r\n",
	"DROP TABLE IF EXISTS other":                                          "+OK\r\n",
	"SWAP TABLES world, other":                                            "+OK\r\n",
	"CREATE INDEX IF NOT EXISTS by_id ON world (id)":                      "+OK\r\n",
	"DROP INDEX IF EXISTS by_id ON world":                                 "+OK\r\n",
	"COMPACT TOMBSTONES world BEFORE 3":                                   ":3\r\n",
	"ENABLE FEATURE 'messages'":                                           "+OK\r\n",
	"CREATE USER bot VERIFIER 'v'":                                        "+OK\r\n",
	"GRANT READ ON world TO bot":                                          "+OK\r\n",
	"REVOKE READ ON world FROM bot":                                       "+OK\r\n",
	"DROP USER IF EXISTS bot":                                             "+OK\r\n",
	"MIGRATE 'one' DROP TABLE other":                                      "+applied\r\n",
	"ALTER REPLICATION GROUP REMOVE MEMBER 'c' AT CONFIGURATION 7":        "+OK\r\n",
	"alter replication group transfer leadership to 'b'":                  "+OK\r\n",
	"ALTER REPLICATION GROUP REPLACE MEMBER 'c' WITH 'd'":                 "+OK\r\n",
	"ALTER REPLICATION GROUP ADD MEMBER 'transfer' AT CONFIGURATION 1234": "+OK\r\n",
}

func TestManagedChangesGoToTheLeader(t *testing.T) {
	for statement, accepted := range leaderStatements {
		for reply, attempts := range map[string][2]int{
			"INVALID_ARGUMENT reason=not_leader leader_id=b leader_endpoint=chunks://b.example:4242/": {1, 1},
			"OUTCOME_UNKNOWN stage=replication_quorum reason=quorum_timeout":                          {1, 0},
		} {
			t.Run(strings.Fields(reply)[0]+" "+statement, func(t *testing.T) {
				t.Parallel()
				g := &testGroup{monitor: true}
				var sent [2]atomic.Int32
				g.handle = func(id string, conn net.Conn, line string) bool {
					if line != statement {
						return false
					}
					if id == "b" {
						sent[1].Add(1)
						fakeserver.WriteRaw(conn, accepted)
						return true
					}
					sent[0].Add(1)
					g.term.Store(2)
					fakeserver.WriteServerError(conn, "ERR "+reply+" refused")
					return true
				}
				g.start(t)
				g.opts.Group.ReadPreference = ReadPreferFollower
				client := g.connect(t)
				_, err := client.Do(t.Context(), statement)
				if got := [2]int{int(sent[0].Load()), int(sent[1].Load())}; got != attempts || (err == nil) != (attempts[1] == 1) {
					t.Fatal(got, err, g.a.Commands(), g.b.Commands())
				}
				if err != nil && (!IsCode(err, CodeOutcomeUnknown) || !IsReason(err, "quorum_timeout")) {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestMemberChangeStatements(t *testing.T) {
	const member = "ALTER REPLICATION GROUP "
	g := &testGroup{monitor: true, handle: func(_ string, conn net.Conn, statement string) bool {
		if !strings.HasPrefix(statement, member) {
			return false
		}
		if reason, refused := strings.CutPrefix(statement, member+"REMOVE MEMBER 'refuse-"); refused {
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason="+strings.ReplaceAll(strings.TrimSuffix(reason, "'"), "-", "_")+" membership change refused")
			return true
		}
		fakeserver.WriteSimple(conn, "OK")
		return true
	}}
	g.start(t)
	pool, err := ConnectPool(t.Context(), PoolOptions{Options: g.opts, MaxConnections: 1, MinConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx := t.Context()
	at := AtConfiguration(1841)
	for want, change := range map[string]func() error{
		"ADD MEMBER 'db-1'":                                 func() error { return pool.AddReplicationGroupMember(ctx, "db-1") },
		"ADD MEMBER 'd' AT CONFIGURATION 1841":              func() error { return pool.AddReplicationGroupMember(ctx, "d", at) },
		"REMOVE MEMBER 'c' AT CONFIGURATION 1841":           func() error { return pool.RemoveReplicationGroupMember(ctx, "c", at) },
		"REPLACE MEMBER 'c'":                                func() error { return pool.ReplaceReplicationGroupMember(ctx, "c", "") },
		"REPLACE MEMBER 'c' WITH 'd'":                       func() error { return pool.ReplaceReplicationGroupMember(ctx, "c", "d") },
		"REPLACE MEMBER 'c' WITH 'd' AT CONFIGURATION 1841": func() error { return pool.ReplaceReplicationGroupMember(ctx, "c", "d", at) },
	} {
		if err := change(); err != nil || g.a.LastCommand(t) != member+want {
			t.Fatal(want, err, g.a.LastCommand(t))
		}
	}
	for _, reason := range []string{ReasonConfigurationChanged, ReasonWouldLoseQuorum, ReasonLeaderRemoval, ReasonMemberAlive,
		ReasonNoReplacement, ReasonAmbiguousReplacement, ReasonGroupFull, ReasonMembershipPending, ReasonUnknownMember,
		ReasonInvalidMembership, ReasonLearnerBehind, ReasonMemberFeature, ReasonEndpointInUse} {
		before := len(g.a.Commands())
		err := pool.RemoveReplicationGroupMember(ctx, "refuse-"+strings.ReplaceAll(reason, "_", "-"))
		if !IsReason(err, reason) || len(g.a.Commands()) != before+1 {
			t.Fatal(reason, err, g.a.Commands()[before:])
		}
	}
	before := len(g.a.Commands())
	for name, change := range map[string]func() error{
		"zero configuration": func() error { return pool.AddReplicationGroupMember(ctx, "d", AtConfiguration(0)) },
		"member ID":          func() error { return pool.ReplaceReplicationGroupMember(ctx, "C'", "") },
		"successor":          func() error { return pool.ReplaceReplicationGroupMember(ctx, "c", "D") },
		"same member":        func() error { return pool.ReplaceReplicationGroupMember(ctx, "c", "c") },
		"leader": func() error {
			_, err := pool.TransferReplicationLeadership(ctx, "_b")
			return err
		},
	} {
		if err := change(); !errors.Is(err, ErrProtocol) {
			t.Fatal(name, err)
		}
	}
	if len(g.a.Commands()) != before {
		t.Fatal("an invalid change reached the server", g.a.Commands()[before:])
	}
}

func transferReply(leader string, term int64) string {
	return testfixture.RespMap("leader_id", testfixture.RespBulk(leader), "leader_endpoint", testfixture.RespBulk("chunks://"+leader+".example:4242/"),
		"term", testfixture.RespInt(term), "later", testfixture.RespNull)
}

func TestTransferLeadership(t *testing.T) {
	g := &testGroup{monitor: true}
	g.handle = func(id string, conn net.Conn, statement string) bool {
		if statement != "ALTER REPLICATION GROUP TRANSFER LEADERSHIP TO 'b'" {
			return false
		}
		g.term.Store(2)
		fakeserver.WriteRaw(conn, transferReply("b", 2))
		return true
	}
	g.start(t)
	client := g.connect(t)
	want := LeadershipTransfer{LeaderID: "b", LeaderEndpoint: "chunks://b.example:4242/", Term: 2}
	// The second call is the repeat of a caller that lost the first reply.
	for range 2 {
		if got, err := client.TransferReplicationLeadership(t.Context(), "b"); err != nil || got != want {
			t.Fatal(got, err)
		}
	}
	// The next write goes to the new leader without a refusal of the old one.
	if _, err := client.Do(t.Context(), failoverWrite); err != nil || slices.Contains(g.a.Commands(), failoverWrite) {
		t.Fatal(err, g.a.Commands())
	}
	if len(g.b.Commands()) == 0 || client.ServerInfo().Address != g.b.Addr() {
		t.Fatal(client.ServerInfo())
	}
}

// A repeat of a transfer without a name would take the leadership from the
// member that has just won it.
func TestTransferIsRepeatedOnlyWhenThatIsSafe(t *testing.T) {
	const refused = "ERR INVALID_ARGUMENT reason="
	for name, test := range map[string]struct {
		member, reply string
		moves         bool
		sent          [2]int32
		check         func(error) bool
	}{
		"named, another leader":   {"b", refused + "not_leader leader_id=b leader_endpoint= refused", true, [2]int32{1, 1}, func(err error) bool { return err == nil }},
		"unnamed, another leader": {"", refused + "not_leader leader_id=b leader_endpoint= refused", true, [2]int32{1, 0}, func(err error) bool { return IsReason(err, ReasonNotLeader) }},
		"unnamed, same leader":    {"", refused + "stale_term refused", false, [2]int32{2, 0}, func(err error) bool { return err == nil }},
		"failed":                  {"b", refused + "transfer_failed the member is away", false, [2]int32{1, 0}, func(err error) bool { return IsReason(err, ReasonTransferFailed) }},
		"unknown": {"b", "ERR OUTCOME_UNKNOWN stage=replication_transfer no new leader is known yet", true, [2]int32{1, 0}, func(err error) bool {
			var unknown *Error
			return errors.As(err, &unknown) && unknown.RetryClass == RetryUnknownOutcome && unknown.Metadata.Stage == StageReplicationTransfer
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := &testGroup{monitor: true}
			var sent [2]atomic.Int32
			g.handle = func(id string, conn net.Conn, statement string) bool {
				if !strings.HasPrefix(statement, "ALTER REPLICATION GROUP TRANSFER") {
					return false
				}
				at := &sent[0]
				if id == "b" {
					at = &sent[1]
				}
				if at.Add(1) == 1 && id == "a" {
					if test.moves {
						g.term.Store(2)
					}
					fakeserver.WriteServerError(conn, test.reply)
				} else {
					fakeserver.WriteRaw(conn, transferReply("b", 2))
				}
				return true
			}
			g.start(t)
			_, err := g.connect(t).TransferReplicationLeadership(t.Context(), test.member)
			if got := [2]int32{sent[0].Load(), sent[1].Load()}; got != test.sent || !test.check(err) {
				t.Fatal(got, err)
			}
		})
	}
}

// Only the leader knows the progress of the others. The read preference sends
// the ordinary statement elsewhere.
func TestLeaderReplicationGroup(t *testing.T) {
	g := &testGroup{monitor: true}
	g.start(t)
	g.opts.Group.ReadPreference = ReadFollower
	client := g.connect(t)
	if group, err := client.ShowReplicationGroup(t.Context()); err != nil || group.MemberID != "b" {
		t.Fatal(group, err)
	}
	if group, err := client.LeaderReplicationGroup(t.Context()); err != nil || group.MemberID != "a" || group.Role != "leader" {
		t.Fatal(group, err)
	}
	// The open session learns from the reply that its member does not lead any more.
	g.term.Store(2)
	if group, err := client.LeaderReplicationGroup(t.Context()); err != nil || group.MemberID != "b" || group.Role != "leader" {
		t.Fatal(group, err)
	}
	direct := g.opts
	direct.Group, direct.Addresses, direct.URI = nil, nil, "chunks://"+g.a.Addr()+"/"
	single, err := Connect(t.Context(), direct)
	if err != nil {
		t.Fatal(err)
	}
	defer single.Close()
	if _, err := single.LeaderReplicationGroup(t.Context()); !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), `"b"`) {
		t.Fatal(err)
	}
}

// A server that still looks for its group is no member. It must not hide them.
func TestManagedSkipsAWaitingServer(t *testing.T) {
	for _, state := range []string{"waiting", "joining", "later_state"} {
		t.Run(state, func(t *testing.T) {
			g := &testGroup{monitor: true}
			g.view = func(id string, _ bool, info *ReplicationGroup) {
				if id == "b" {
					info.State = state
				}
			}
			g.start(t)
			g.opts.Addresses = []string{g.b.Addr(), g.a.Addr()}
			client := g.connect(t)
			if client.ServerInfo().Address != g.a.Addr() {
				t.Fatal(client.ServerInfo())
			}
			g.opts.Addresses = g.opts.Addresses[:1]
			alone, err := NewClient(g.opts)
			if err != nil {
				t.Fatal(err)
			}
			defer alone.Close()
			if err := alone.Connect(t.Context()); !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "state "+state) {
				t.Fatal(err)
			}
		})
	}
}

// originManifest is a directory manifest of a backup with a replication origin
// behind an option that this client does not know.
func originManifest(t *testing.T, groupID string, term, index uint64) []byte {
	t.Helper()
	le := binary.LittleEndian
	group, err := hex.DecodeString(groupID)
	if err != nil {
		t.Fatal(err)
	}
	origin := le.AppendUint16(nil, 1)
	origin = append(le.AppendUint16(origin, 0), group...)
	origin = append(origin, make([]byte, 32)...)
	origin = le.AppendUint64(le.AppendUint64(origin, term), index)
	origin = append(origin, make([]byte, 32+4)...) // The digest, and bytes of a later format.
	options := append(le.AppendUint16(le.AppendUint16(nil, 1), 8), make([]byte, 8)...)
	options = append(le.AppendUint16(le.AppendUint16(options, 4), uint16(len(origin))), origin...)
	manifest := append([]byte("CKDM\x02\x00\x00\x00"), make([]byte, 12+16)...)
	manifest = append(le.AppendUint32(manifest, uint32(len(options))), options...)
	return le.AppendUint32(manifest, crc32.ChecksumIEEE(manifest))
}

func TestBackupStreamOfAGroupMember(t *testing.T) {
	good := originManifest(t, testfixture.WatchEpoch, 3, 1841)
	damaged := bytes.Clone(good)
	damaged[50] ^= 1
	without := append([]byte("CKDM\x02\x00\x00\x00"), make([]byte, 12+16+4)...)
	without = binary.LittleEndian.AppendUint32(without, crc32.ChecksumIEEE(without))
	for name, test := range map[string]struct {
		manifest []byte
		want     string
	}{
		"origin":      {good, ""},
		"other group": {originManifest(t, promotedEpoch, 3, 1841), "another replication group"},
		"damaged":     {damaged, "damaged record"},
		"without":     {without, "no replication origin"},
		"short":       {[]byte("CKDM"), "damaged record"},
	} {
		t.Run(name, func(t *testing.T) {
			container := backupContainer(
				backupFile{"chunkdb.manifest", string(test.manifest)}, backupFile{"tables/world/table.manifest", "table"},
				// The files of commits with a request ID.
				backupFile{"chunkdb.requests", "ids"}, backupFile{"chunkdb.transactions", "slot"}, backupFile{"chunkdb.transactions.owner", "owner"})
			dir := t.TempDir()
			staged := make(chan int, 1)
			g := &testGroup{monitor: true, handle: func(_ string, conn net.Conn, statement string) bool {
				if statement != "BACKUP STREAM" {
					return false
				}
				files, _ := os.ReadDir(dir)
				staged <- len(files)
				fakeserver.WriteRaw(conn, "+BACKUP STREAM\r\n"+testfixture.RespBulk(string(container))+testfixture.RespBulk(""))
				return true
			}}
			g.start(t)
			client := g.connect(t)
			var dst bytes.Buffer
			result, err := client.BackupStreamWithOptions(t.Context(), &dst, BackupStreamOptions{StagingDir: dir})
			if files, readErr := os.ReadDir(dir); <-staged != 1 || readErr != nil || len(files) != 0 {
				t.Fatal("the staging file is not in the chosen directory, or was left there", files, readErr)
			}
			if test.want != "" {
				if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), test.want) || dst.Len() != 0 {
					t.Fatal(err, dst.Len())
				}
				return
			}
			want := BackupReplication{GroupID: testfixture.WatchEpoch, MemberID: "a", Position: ReplicationPosition{Term: 3, Index: 1841}}
			if err != nil || result.Replication == nil || *result.Replication != want || !bytes.Equal(dst.Bytes(), container) {
				t.Fatal(result.Replication, err)
			}
		})
	}
	client := newTestClient(t, fakeserver.New(t, fakeserver.RespondWith("+OK\r\n")), nil)
	if _, err := client.BackupStreamWithOptions(context.Background(), &bytes.Buffer{}, BackupStreamOptions{StagingDir: t.TempDir() + "/missing"}); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}
