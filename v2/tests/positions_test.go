package chunkdb_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func positionText(index uint64) string {
	return fmt.Sprintf("1:%s:1:%d", testfixture.WatchEpoch, index)
}

func afterPosition(index uint64, statement string) string {
	return "AFTER POSITION '" + positionText(index) + "' WITHIN 1000 " + statement
}

func positionAttribute(index uint64) string {
	return "|2\r\n" + testfixture.RespBulk("position") + testfixture.RespBulk(positionText(index)) +
		testfixture.RespBulk("position_index") + testfixture.RespInt(int64(index))
}

const getOrigin = "GET BLOCK 0 0 FROM world COLUMNS id"

// positionGroup is a group whose members apply the log separately. A write
// adds an entry, and a follower has it only after catchUp.
type positionGroup struct {
	testGroup
	mu      sync.Mutex
	applied map[string]uint64
	// answer can replace the reply to a statement that a member would run.
	answer func(id, statement string) string
}

func newPositionGroup(t *testing.T, preference ReadPreference) *positionGroup {
	t.Helper()
	g := &positionGroup{testGroup: testGroup{monitor: true, features: []string{"read_positions"}}, applied: map[string]uint64{"a": 1, "b": 1}}
	g.handle = g.run
	g.start(t)
	g.opts.Addresses = []string{g.a.Addr()}
	g.opts.Group.ReadPreference = preference
	g.opts.ReadOwnWrites = true
	return g
}

func (g *positionGroup) catchUp(id string, index uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.applied[id] = index
}

func (g *positionGroup) run(id string, conn net.Conn, statement string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	prefix, latest, rest, ok := routing.CutAfter(statement)
	if !ok {
		fakeserver.WriteServerError(conn, "ERR SYNTAX a bad AFTER")
		return true
	}
	leads := (id == "a") == (g.term.Load() == 1)
	if latest && !leads {
		fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=not_leader leader_id= leader_endpoint= refused")
		return true
	}
	if prefix != "" && !latest {
		text := strings.Split(prefix, "'")[1]
		index, _ := strconv.ParseUint(text[strings.LastIndex(text, ":")+1:], 10, 64)
		if index > g.applied[id] {
			fakeserver.WriteServerError(conn, "ERR TIMEOUT reason=position_timeout applied=false applied_index="+strconv.FormatUint(g.applied[id], 10)+" behind")
			return true
		}
	}
	if g.answer != nil {
		if reply := g.answer(id, rest); reply == "close" {
			_ = conn.Close()
			return true
		} else if reply != "" {
			fakeserver.WriteRaw(conn, reply)
			return true
		}
	}
	if strings.HasPrefix(rest, "SET ") {
		g.applied[id]++
	}
	fakeserver.WriteRaw(conn, positionAttribute(g.applied[id]))
	return false
}

// reads returns the statements of a server without the login and DESCRIBE.
func reads(server *fakeserver.Server) []string {
	return slices.DeleteFunc(server.Commands(), func(statement string) bool {
		return strings.HasPrefix(statement, "HELLO ") || statement == "AUTH $1" || statement == "SHOW REPLICATION GROUP" || strings.Contains(statement, "DESCRIBE ")
	})
}

func expectReads(t *testing.T, name string, server *fakeserver.Server, want ...string) {
	t.Helper()
	if got := reads(server); !slices.Equal(got, want) {
		t.Fatalf("member %s got\n%s\nwant\n%s", name, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func setOrigin(t *testing.T, client *Client) {
	t.Helper()
	if _, err := client.Do(t.Context(), failoverWrite); err != nil {
		t.Fatal(err)
	}
}

func readOrigin(ctx context.Context, client *Client) error {
	_, err := client.GetBlock(ctx, "world", 0, 0)
	return err
}

func TestReadOwnWritesOnAFollower(t *testing.T) {
	g := newPositionGroup(t, ReadPreferFollower)
	client := g.connect(t)
	if got := client.ReadPosition(); got != (ReadPosition{}) {
		t.Fatal(got)
	}
	setOrigin(t, client)
	want := ReadPosition{Text: positionText(2), Index: 2, GroupID: testfixture.WatchEpoch}
	if got := client.ReadPosition(); got != want {
		t.Fatal(got)
	}
	g.catchUp("b", 5)
	for range 2 {
		if err := readOrigin(t.Context(), client); err != nil {
			t.Fatal(err)
		}
	}
	// The second read is not older than the first one.
	expectReads(t, "a", g.a, failoverWrite)
	expectReads(t, "b", g.b, afterPosition(5, getOrigin), afterPosition(5, getOrigin))
	if !slices.Contains(g.b.Commands(), afterPosition(2, "DESCRIBE world")) {
		t.Fatal(g.b.Commands())
	}
	// A probe of one server does not wait.
	if err := client.Ping(t.Context()); err != nil || g.b.LastCommand(t) != "PING" {
		t.Fatal(err, g.b.LastCommand(t))
	}
}

func TestReadOwnWritesMovesToTheLeader(t *testing.T) {
	for _, reason := range []string{"", "BUSY reason=read_wait_budget", "INVALID_ARGUMENT reason=position_version", "INVALID_ARGUMENT reason=replication_fenced"} {
		t.Run(reason, func(t *testing.T) {
			g := newPositionGroup(t, ReadPreferFollower)
			client := g.connect(t)
			setOrigin(t, client)
			if reason != "" {
				g.catchUp("b", 2)
				g.answer = func(id, _ string) string {
					if id == "b" {
						return "-ERR " + reason + " refused\r\n"
					}
					return ""
				}
			}
			if err := readOrigin(t.Context(), client); err != nil {
				t.Fatal(err)
			}
			expectReads(t, "a", g.a, failoverWrite, afterPosition(2, getOrigin))
			if reason != "" {
				return
			}
			// The next reads do not wait for the same member again.
			dialed := len(g.b.Commands())
			if _, err := client.Do(t.Context(), "SHOW TABLES"); err != nil || g.a.LastCommand(t) != afterPosition(2, "SHOW TABLES") || len(g.b.Commands()) != dialed {
				t.Fatal(err, g.a.Commands(), g.b.Commands())
			}
		})
	}
}

func TestPositionTimeoutReachesTheCaller(t *testing.T) {
	for _, preference := range []ReadPreference{ReadFollower, ReadLeader} {
		t.Run(string(preference), func(t *testing.T) {
			g := newPositionGroup(t, preference)
			client := g.connect(t)
			ctx := AfterPosition(t.Context(), positionText(9))
			err := readOrigin(ctx, client)
			var failure *Error
			if !errors.As(err, &failure) || failure.ServerCode != CodeTimeout || !IsReason(err, ReasonPositionTimeout) ||
				failure.Metadata.Applied == nil || *failure.Metadata.Applied || failure.ServerKeys["applied_index"] != "1" {
				t.Fatal(err)
			}
			// The connection goes on.
			accepted := g.a.AcceptedConns() + g.b.AcceptedConns()
			if err := readOrigin(t.Context(), client); err != nil || g.a.AcceptedConns()+g.b.AcceptedConns() != accepted {
				t.Fatal(err)
			}
		})
	}
}

func TestReadOwnWritesAfterALeaderChange(t *testing.T) {
	g := newPositionGroup(t, ReadLeader)
	client := g.connect(t)
	setOrigin(t, client)
	g.catchUp("b", 2)
	g.term.Store(2)
	g.a.DropConnections()
	if err := readOrigin(t.Context(), client); errors.Is(err, ErrConnection) {
		err = readOrigin(t.Context(), client)
		if err != nil {
			t.Fatal(err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
	expectReads(t, "b", g.b, afterPosition(2, getOrigin))
}

func TestPoolSharesThePosition(t *testing.T) {
	g := newPositionGroup(t, ReadPreferFollower)
	pool, err := ConnectPool(t.Context(), PoolOptions{Options: g.opts, MaxConnections: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	err = pool.WithClient(t.Context(), func(ctx context.Context, writer *Client) error {
		if _, err := writer.Do(ctx, failoverWrite); err != nil {
			return err
		}
		g.catchUp("b", 2)
		// Another client of the pool reads on another member.
		_, err := pool.GetBlock(ctx, "world", 0, 0)
		return err
	})
	if err != nil || pool.ReadPosition().Index != 2 {
		t.Fatal(err, pool.ReadPosition())
	}
	expectReads(t, "b", g.b, afterPosition(2, getOrigin))
	// A lease stays on the leader and reports what that member answers.
	err = pool.WithClient(t.Context(), func(ctx context.Context, client *Client) error {
		return readOrigin(AfterPosition(ctx, positionText(9)), client)
	})
	if !IsReason(err, ReasonPositionTimeout) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 4 {
				if _, err := pool.Do(t.Context(), failoverWrite); err != nil {
					t.Error(err)
				}
				if _, err := pool.GetBlock(t.Context(), "world", 0, 0); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if got := pool.ReadPosition().Index; got != 18 {
		t.Fatal(got)
	}
}

func TestTransactionBeginsAfterThePosition(t *testing.T) {
	g := newPositionGroup(t, ReadPreferFollower)
	client := g.connect(t)
	setOrigin(t, client)
	read := func(options ...TxOption) {
		t.Helper()
		calls := 0
		_, err := client.Transaction(t.Context(), func(tx *Tx) error {
			calls++
			_, err := tx.GetBlock(t.Context(), "world", 0, 0)
			return err
		}, options...)
		if err != nil || calls != 1 {
			t.Fatal(err, calls)
		}
	}
	g.catchUp("b", 2)
	read(TxReadOnly())
	expectReads(t, "b", g.b, afterPosition(2, "BEGIN READ ONLY"), getOrigin, "COMMIT")
	setOrigin(t, client)
	// The follower lacks the second write, so BEGIN moves to the leader.
	read(TxReadOnly())
	read()
	expectReads(t, "b", g.b, afterPosition(2, "BEGIN READ ONLY"), getOrigin, "COMMIT", afterPosition(3, "BEGIN READ ONLY"))
	expectReads(t, "a", g.a, failoverWrite, failoverWrite, afterPosition(3, "BEGIN READ ONLY"), getOrigin, "COMMIT",
		afterPosition(3, "BEGIN"), getOrigin, "COMMIT")
	if _, err := client.Transaction(AfterLatest(t.Context()), func(*Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := reads(g.a); got[len(got)-2] != "AFTER LATEST WITHIN 1000 BEGIN" {
		t.Fatal(got)
	}
}

func TestScanPagesNeverGoBack(t *testing.T) {
	g := newPositionGroup(t, ReadPreferFollower)
	page := 0
	g.answer = func(id, statement string) string {
		if !strings.HasPrefix(statement, "SCAN ") {
			return ""
		}
		page++
		g.applied[id] += 2
		chunk := testfixture.RespArray(testfixture.RespInt(int64(page)), testfixture.RespInt(0), testfixture.RespInt(4))
		return positionAttribute(g.applied[id]) + testfixture.ScanReplyAtEpoch(testfixture.RespArray(chunk), page < 3, testfixture.RespInt(9), 0, promotedEpoch)
	}
	client := g.connect(t)
	count := 0
	for _, err := range client.AllChunks(t.Context(), "world", 1) {
		if err != nil {
			t.Fatal(err)
		}
		count++
	}
	got := reads(g.b)
	if count != 3 || len(got) != 3 || !strings.HasPrefix(got[1], afterPosition(3, "SCAN ")) || !strings.HasPrefix(got[2], afterPosition(5, "SCAN ")) {
		t.Fatal(count, got)
	}
}

func TestAfterLatestUsesTheLeader(t *testing.T) {
	g := newPositionGroup(t, ReadFollower)
	g.opts.ReadOwnWrites = false
	client := g.connect(t)
	latest := AfterLatest(t.Context())
	if err := readOrigin(latest, client); err != nil {
		t.Fatal(err)
	}
	const read = "AFTER LATEST WITHIN 1000 " + getOrigin
	expectReads(t, "a", g.a, read)
	// The old leader refuses, and the read goes to the new one.
	g.term.Store(2)
	if err := readOrigin(latest, client); err != nil {
		t.Fatal(err)
	}
	expectReads(t, "b", g.b, read)
	// Without the option positions the client learns none.
	if got := client.ReadPosition(); got.Index != 1 {
		t.Fatal("the fake member sends attributes to everyone", got)
	}
}

func TestPositionForAnotherClient(t *testing.T) {
	g := newPositionGroup(t, ReadLeader)
	writer := g.connect(t)
	setOrigin(t, writer)
	position := writer.ReadPosition().Text

	g.opts.ReadOwnWrites = false
	g.opts.Group.ReadPreference = ReadFollower
	reader := g.connect(t)
	ctx := AfterPosition(t.Context(), position)
	if err := readOrigin(ctx, reader); !IsReason(err, ReasonPositionTimeout) {
		t.Fatal(err)
	}
	g.catchUp("b", 2)
	if err := readOrigin(ctx, reader); err != nil {
		t.Fatal(err)
	}
	if err := reader.Ping(ctx); err != nil || g.b.LastCommand(t) != afterPosition(2, "PING") {
		t.Fatal(err, g.b.LastCommand(t))
	}
	// Writes need no position, and an empty one requires nothing.
	if _, err := reader.Do(ctx, failoverWrite); err != nil || g.a.LastCommand(t) != failoverWrite {
		t.Fatal(err, g.a.LastCommand(t))
	}
	if err := reader.Ping(AfterPosition(ctx, "")); err != nil || g.b.LastCommand(t) != "PING" {
		t.Fatal(err, g.b.LastCommand(t))
	}
	if _, err := reader.ShowCommit(AfterLatest(ctx), []byte("id")); err != nil || g.a.LastCommand(t) != "AFTER LATEST WITHIN 1000 SHOW COMMIT $1" {
		t.Fatal(err, g.a.LastCommand(t))
	}
	for _, text := range []string{"a b", "a\r\nPING", "é", strings.Repeat("a", 1025)} {
		if err := readOrigin(AfterPosition(ctx, text), reader); !errors.Is(err, ErrProtocol) {
			t.Fatal(text, err)
		}
	}
	// The text of a caller stays inside its quotes.
	_ = reader.Ping(AfterPosition(ctx, "x'PING"))
	if got := g.b.LastCommand(t); got != "AFTER POSITION 'x''PING' WITHIN 1000 PING" {
		t.Fatal(got)
	}
	if _, err := reader.ShowConnections(ctx); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestPositionWaitLeavesTimeForTheCaller(t *testing.T) {
	g := newPositionGroup(t, ReadLeader)
	g.opts.PositionWait = -1
	client := g.connect(t)
	setOrigin(t, client)
	if _, err := client.Do(t.Context(), "SHOW TABLES"); err != nil || !strings.Contains(g.a.LastCommand(t), "' WITHIN 0 SHOW") {
		t.Fatal(err, g.a.LastCommand(t))
	}
	g.opts.PositionWait = 4 * time.Second
	client = g.connect(t)
	ctx, cancel := context.WithTimeout(AfterLatest(t.Context()), 2*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	fields := strings.Fields(g.a.LastCommand(t))
	if wait, err := strconv.Atoi(fields[3]); err != nil || wait > 1000 || wait < 1 {
		t.Fatal(fields)
	}
	for _, opts := range []Options{
		{PositionWait: 5 * time.Second},
		{PositionWait: 61 * time.Second, CommandTimeout: -1},
		{ReadOwnWrites: true, SessionOptions: map[string]any{"positions": false}},
		{SessionOptions: map[string]any{"positions": "yes"}},
	} {
		if _, err := NewClient(opts); err == nil {
			t.Fatal(opts)
		}
	}
}

func TestLostWriteNeedsTheLatestState(t *testing.T) {
	for _, outcome := range []string{"close", positionAttribute(1) + "-ERR OUTCOME_UNKNOWN stage=replication_quorum reason=quorum_timeout refused\r\n"} {
		t.Run(outcome[:5], func(t *testing.T) {
			g := newPositionGroup(t, ReadPreferFollower)
			g.answer = func(id, statement string) string {
				if statement == failoverWrite {
					g.answer = nil
					g.applied[id] = 4
					return outcome
				}
				return ""
			}
			client := g.connect(t)
			if _, err := client.Do(t.Context(), failoverWrite); err == nil {
				t.Fatal("the write succeeded")
			}
			if _, err := client.Do(t.Context(), "SHOW TABLES"); err != nil {
				t.Fatal(err)
			}
			g.catchUp("b", 4)
			if _, err := client.Do(t.Context(), "SHOW TABLES"); err != nil {
				t.Fatal(err)
			}
			expectReads(t, "a", g.a, failoverWrite, "AFTER LATEST WITHIN 1000 SHOW TABLES")
			expectReads(t, "b", g.b, afterPosition(4, "SHOW TABLES"))
		})
	}
	t.Run("a later write covers it", func(t *testing.T) {
		g := newPositionGroup(t, ReadPreferFollower)
		lost := false
		g.answer = func(_, statement string) string {
			if statement == failoverWrite && !lost {
				lost = true
				return "close"
			}
			return ""
		}
		client := g.connect(t)
		_, _ = client.Do(t.Context(), failoverWrite)
		setOrigin(t, client)
		g.catchUp("b", 2)
		if _, err := client.Do(t.Context(), "SHOW TABLES"); err != nil {
			t.Fatal(err)
		}
		expectReads(t, "b", g.b, afterPosition(2, "SHOW TABLES"))
	})
}

func TestPositionsAreOptIn(t *testing.T) {
	g := newPositionGroup(t, ReadPreferFollower)
	g.opts.ReadOwnWrites = false
	client := g.connect(t)
	setOrigin(t, client)
	if err := readOrigin(t.Context(), client); err != nil {
		t.Fatal(err)
	}
	expectReads(t, "b", g.b, getOrigin)
	for _, statement := range append(g.a.Commands(), g.b.Commands()...) {
		if strings.Contains(statement, "AFTER ") || strings.Contains(statement, "positions") {
			t.Fatal(statement)
		}
	}
}

func TestReadOwnWritesNeedsTheFeature(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(fakeserver.GenericHandler))
	if _, err := Connect(t.Context(), Options{URI: server.URI(""), ReadOwnWrites: true}); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "read_positions") {
		t.Fatal(err)
	}
	client, err := ConnectURI(t.Context(), server.URI(""))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	commands, accepted := len(server.Commands()), server.AcceptedConns()
	for _, ctx := range []context.Context{AfterLatest(t.Context()), AfterPosition(t.Context(), positionText(1))} {
		if err := client.Ping(ctx); !errors.Is(err, ErrProtocol) || len(server.Commands()) != commands {
			t.Fatal(err, server.Commands())
		}
		if _, err := client.Transaction(ctx, func(*Tx) error { return nil }); !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
	// Nothing was sent, so the connection goes on.
	if err := client.Ping(t.Context()); err != nil || server.AcceptedConns() != accepted {
		t.Fatal(err, server.AcceptedConns())
	}
	declined := strings.Replace(fakeserver.HelloReplyWith(testfixture.RespNull, "read_positions"),
		testfixture.RespBulk("not_applied")+"%0\r\n", testfixture.RespBulk("not_applied")+
			testfixture.RespMap("positions", testfixture.RespMap("reason", testfixture.RespBulk("unknown_option"))), 1)
	server = fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, _ string) { fakeserver.WriteRaw(conn, declined) })
	if _, err := Connect(t.Context(), Options{URI: server.URI(""), ReadOwnWrites: true}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestReadOwnWritesOnAStandaloneServer(t *testing.T) {
	server := fakeserver.New(t, func(s *fakeserver.Server, conn net.Conn, statement string) {
		if strings.HasPrefix(statement, "HELLO ") {
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "read_positions"))
			return
		}
		prefix, latest, rest, _ := routing.CutAfter(statement)
		if prefix != "" && !latest {
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=position_group another group")
			return
		}
		fakeserver.GenericHandler(s, conn, rest)
	})
	client, err := Connect(t.Context(), Options{URI: server.URI(""), ReadOwnWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if server.Commands()[0] != "HELLO 3 WITH positions = TRUE" {
		t.Fatal(server.Commands())
	}
	if _, err := client.Do(t.Context(), failoverWrite); err != nil {
		t.Fatal(err)
	}
	if err := readOrigin(t.Context(), client); err != nil || strings.HasPrefix(server.LastCommand(t), "AFTER") {
		t.Fatal(err, server.LastCommand(t))
	}
	if err := readOrigin(AfterLatest(t.Context()), client); err != nil {
		t.Fatal(err)
	}
	accepted, describes := server.AcceptedConns(), len(server.Commands())
	if err := readOrigin(AfterPosition(t.Context(), positionText(1)), client); !IsReason(err, ReasonPositionGroup) ||
		server.AcceptedConns() != accepted || len(server.Commands()) != describes+1 {
		t.Fatal(err, server.Commands())
	}
}

// A restore makes a new group. The client keeps the position of the first one,
// so that its reads fail instead of missing the writes that the restore lost.
func TestPositionOfAnotherGroupIsRefused(t *testing.T) {
	group := testfixture.WatchEpoch
	server := fakeserver.New(t, func(s *fakeserver.Server, conn net.Conn, statement string) {
		if strings.HasPrefix(statement, "HELLO ") {
			bulk := testfixture.RespBulk
			fakeserver.WriteRaw(conn, fakeserver.AppendMapFields(fakeserver.HelloReplyWith(testfixture.RespNull, "read_positions"),
				testfixture.RespMap("replication", testfixture.RespMap("role", bulk("primary"), "read_only", testfixture.RespBool(false),
					"group", testfixture.RespMap("state", bulk("bootstrapped"), "writes_fenced", testfixture.RespBool(true), "elections_fenced", testfixture.RespBool(true),
						"group_id", bulk(group), "member_id", bulk("a"), "identity", bulk(memberIdentity("a")), "genesis", bulk(strings.Repeat("b", 64)),
						"configuration_index", testfixture.RespInt(1))))))
			return
		}
		prefix, _, rest, _ := routing.CutAfter(statement)
		if prefix != "" && !strings.Contains(prefix, group) {
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=position_group another group")
			return
		}
		fakeserver.WriteRaw(conn, strings.Replace(positionAttribute(5), testfixture.WatchEpoch, group, 1))
		fakeserver.GenericHandler(s, conn, rest)
	})
	client, err := Connect(t.Context(), Options{URI: server.URI(""), ReadOwnWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	setOrigin(t, client)
	group = promotedEpoch
	server.DropConnections()
	for range 3 {
		if _, err = client.Do(t.Context(), "SHOW TABLES"); !errors.Is(err, ErrConnection) {
			break
		}
	}
	if !IsReason(err, ReasonPositionGroup) {
		t.Fatal(err)
	}
	setOrigin(t, client)
	if _, err := client.Do(t.Context(), "SHOW TABLES"); !IsReason(err, ReasonPositionGroup) || client.ReadPosition().GroupID != testfixture.WatchEpoch {
		t.Fatal(err, client.ReadPosition())
	}
}

func TestDoRecognizesAStatementBehindAfter(t *testing.T) {
	g := newPositionGroup(t, ReadPreferFollower)
	client := g.connect(t)
	setOrigin(t, client)
	for statement, server := range map[string]*fakeserver.Server{
		"after position '" + positionText(1) + "' get area 0 0 to 1 1 from world": g.b,
		"AFTER LATEST WITHIN 20 SHOW TABLES":                                      g.a,
		"AFTER LATEST " + failoverWrite:                                           g.a,
	} {
		if _, err := client.Do(t.Context(), statement); err != nil || server.LastCommand(t) != statement {
			t.Fatal(statement, err, server.LastCommand(t))
		}
	}
	for _, statement := range []string{"AFTER LATEST BEGIN", "AFTER LATEST WITHIN 5BEGIN", "after position 'x'commit", "AFTER LATEST WATCH world",
		"AFTER", "AFTER LATEST", "AFTER POSITION x PING", "AFTER LATEST AFTER LATEST PING", "AFTER LATEST WITHIN PING"} {
		if _, err := client.Do(t.Context(), statement); !errors.Is(err, ErrProtocol) {
			t.Fatal(statement, err)
		}
	}
}

func TestWatchCarriesNoPosition(t *testing.T) {
	g := newPositionGroup(t, ReadPreferFollower)
	client := g.connect(t)
	setOrigin(t, client)
	g.answer = func(_, statement string) string {
		if statement == "WATCH CATALOG" {
			return testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(3))
		}
		return ""
	}
	watch, err := client.WatchCatalog(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	var greetings []string
	for _, statement := range g.a.Commands() {
		if strings.HasPrefix(statement, "HELLO ") {
			greetings = append(greetings, statement)
		}
	}
	if !strings.HasSuffix(greetings[0], "WITH positions = TRUE") || strings.Contains(greetings[len(greetings)-1], "positions") || client.ReadPosition().Index != 2 {
		t.Fatal(greetings, client.ReadPosition())
	}
}

func TestMalformedPositionEndsTheConnection(t *testing.T) {
	bulk := testfixture.RespBulk
	for _, attribute := range []string{
		"|1\r\n" + bulk("position") + bulk("x"),
		"|2\r\n" + bulk("position") + ":1\r\n" + bulk("position_index") + ":1\r\n",
		"|2\r\n" + bulk("position") + bulk("a b") + bulk("position_index") + ":1\r\n",
	} {
		server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, _ string) {
			fakeserver.WriteRaw(conn, attribute+"+PONG\r\n")
		}))
		client, err := ConnectURI(t.Context(), server.URI(""))
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Ping(t.Context()); !errors.Is(err, ErrProtocol) {
			t.Fatal(attribute, err)
		}
		_ = client.Close()
	}
}
