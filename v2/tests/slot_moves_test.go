package chunkdb_test

import (
	"context"
	"errors"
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
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

const movedToB = "ERR INVALID_ARGUMENT reason=not_leader leader_id=b leader_endpoint=chunks://b.example:4242/ this member does not lead any more"

func slotChange(revision int64) string {
	return testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(revision),
		testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray(testfixture.RespArray(
			testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(7)))),
		testfixture.RespNull, testfixture.RespNull, testfixture.RespArray())
}

// slotGroup is a group whose members all hold one slot. Only the leader
// delivers it, from the saved position on.
type slotGroup struct {
	testGroup
	saved, latest atomic.Int64
	// open can answer a WATCH of the slot instead of the leader.
	open func(id string, conn net.Conn, statement string) bool
	// acked runs for each ACK. Only true saves it for the next leader.
	acked func(id string, conn net.Conn, revision int64) bool
	// other answers the remaining statements.
	other func(id string, conn net.Conn, statement string) bool
	// greet is the reply to an accepted WATCH.
	greet func(id string, saved int64) string

	mu      sync.Mutex
	watches []string
	acks    []string
}

func (g *slotGroup) leads(id string) bool { return (id == "b") == (g.term.Load() == 2) }

func (g *slotGroup) begin(t *testing.T) *Client {
	t.Helper()
	g.monitor = true
	g.handle = func(id string, conn net.Conn, statement string) bool {
		switch fakeserver.VerbOf(statement) {
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, fakeserver.FailoverSchema(testfixture.WatchEpoch, "u8", false, false))
		case "WATCH":
			g.mu.Lock()
			g.watches = append(g.watches, id+": "+statement)
			g.mu.Unlock()
			if g.open != nil && g.open(id, conn, statement) {
				return true
			}
			if !g.leads(id) {
				fakeserver.WriteServerError(conn, movedToB)
				return true
			}
			saved := g.saved.Load()
			reply := testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(saved))
			if g.greet != nil {
				reply = g.greet(id, saved)
			}
			for revision := saved + 1; revision <= g.latest.Load(); revision++ {
				reply += slotChange(revision)
			}
			fakeserver.WriteRaw(conn, reply)
		case "ACK":
			g.mu.Lock()
			g.acks = append(g.acks, id+": "+statement)
			g.mu.Unlock()
			revision, _ := strconv.ParseInt(strings.Fields(statement)[1], 10, 64)
			if g.acked == nil || g.acked(id, conn, revision) {
				g.saved.Store(revision)
			}
		default:
			return g.other != nil && g.other(id, conn, statement)
		}
		return true
	}
	g.testGroup.start(t)
	return g.connect(t)
}

func (g *slotGroup) log() (watches, acks []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.watches), slices.Clone(g.acks)
}

func nextRevision(t *testing.T, w *Watch, want uint64) {
	t.Helper()
	event, ok := nextWatch(t, w).(*ChangeEvent)
	if !ok || event.Position.Revision != want {
		t.Fatalf("got %+v, want change %d", event, want)
	}
}

// The old leader hands over with not_leader, or dies. The ACK of 12 is lost on
// its way in both cases.
func TestManagedSlotGoesOnAtTheNextLeader(t *testing.T) {
	for name, end := range map[string]func(net.Conn){
		"handover": func(conn net.Conn) {
			fakeserver.WriteServerError(conn, movedToB)
			_ = conn.Close()
		},
		"failover": func(conn net.Conn) { _ = conn.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := &slotGroup{}
			g.saved.Store(10)
			g.latest.Store(13)
			ended := make(chan struct{})
			g.acked = func(id string, conn net.Conn, revision int64) bool {
				if id == "a" && revision == 12 {
					g.latest.Store(14)
					g.term.Store(2)
					end(conn)
					close(ended)
					return false
				}
				return true
			}
			client := g.begin(t)
			ctx := t.Context()
			w, err := client.Watch(ctx, "world", WatchOptions{Slot: "consumer", Takeover: true, AckTimeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			for _, revision := range []uint64{11, 12} {
				nextRevision(t, w, revision)
				if err := w.Ack(ctx, revision); err != nil {
					t.Fatal(err)
				}
			}
			<-ended
			// An application can acknowledge while the leader is gone.
			if err := w.Ack(ctx, 12); err != nil {
				t.Fatal(err)
			}
			event := nextWatch(t, w)
			if change, ok := event.(*ChangeEvent); ok && change.Position.Revision == 13 {
				event = nextWatch(t, w) // Still queued from the old leader.
			}
			resumed, ok := event.(*ResumedEvent)
			if !ok || resumed.Position != (Position{Epoch: testfixture.WatchEpoch, Revision: 11}) || resumed.MemberID != "b" {
				t.Fatalf("%+v", event)
			}
			if err := w.Ack(ctx, 14); !errors.Is(err, ErrProtocol) {
				t.Fatal("acknowledged a change that Next has not returned", err)
			}
			// 12 was acknowledged, so it does not come again. 13 was not.
			nextRevision(t, w, 13)
			nextRevision(t, w, 14)
			if err := w.Ack(ctx, 14); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			watches, acks := g.log()
			if !slices.Equal(watches, []string{"a: WATCH world SLOT 'consumer' TAKEOVER ACK TIMEOUT 1000", "b: WATCH world SLOT 'consumer' ACK TIMEOUT 1000"}) ||
				!slices.Contains(acks, "b: ACK 12") || acks[len(acks)-1] != "b: ACK 14" || g.saved.Load() != 14 {
				t.Fatal(watches, acks)
			}
		})
	}
}

// A new leader can refuse the slot for a moment. None of these replies ends the
// watch, and none makes it start over from a wrong place.
func TestManagedSlotWaitsForAServingLeader(t *testing.T) {
	t.Parallel()
	refusals := []string{
		"ERR INVALID_ARGUMENT reason=no_quorum still applies inherited entries",
		"ERR INVALID_ARGUMENT reason=stale_term the leadership changed",
		"ERR SLOT_BUSY reason=slot_attached another connection holds the slot",
		"ERR OUTCOME_UNKNOWN stage=replication_quorum reason=quorum_timeout not confirmed",
		"ERR RATE_LIMITED reason=statements_per_sec retry_after_ms=1 later",
	}
	g := &slotGroup{}
	g.latest.Store(1)
	var asked atomic.Int32
	g.open = func(id string, conn net.Conn, _ string) bool {
		n := int(asked.Add(1)) - 1
		if id == "a" {
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(0)))
			g.term.Store(2)
			_ = conn.Close()
			return true
		}
		if n > len(refusals) {
			return false
		}
		fakeserver.WriteServerError(conn, refusals[n-1])
		return true
	}
	client := g.begin(t)
	w, err := client.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if event, err := w.Next(ctx); err != nil || event.GetPosition().Revision != 0 {
		t.Fatal(event, err)
	}
	nextRevision(t, w, 1)
	if watches, _ := g.log(); len(watches) != len(refusals)+2 {
		t.Fatal(watches)
	}
}

func TestManagedSlotOpensOnTheLeader(t *testing.T) {
	g := &slotGroup{}
	g.latest.Store(1)
	g.open = func(id string, conn net.Conn, _ string) bool {
		if id == "a" {
			g.term.Store(2)
		}
		return false
	}
	client := g.begin(t)
	w, err := client.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	nextRevision(t, w, 1)
	if watches, _ := g.log(); len(watches) != 2 || !strings.HasPrefix(watches[1], "b: ") {
		t.Fatal(watches)
	}
}

// Every connection breaks right after WATCH. The watch reports it in the end
// instead of connecting for ever.
func TestManagedSlotStopsMovingWithoutProgress(t *testing.T) {
	t.Parallel()
	g := &slotGroup{}
	g.saved.Store(5)
	g.open = func(_ string, conn net.Conn, _ string) bool {
		fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(5)))
		_ = conn.Close()
		return true
	}
	client := g.begin(t)
	w, err := client.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for moves := 0; ; moves++ {
		event, err := w.Next(ctx)
		if err != nil {
			if !errors.Is(err, ErrConnection) || moves == 0 || moves > 20 {
				t.Fatal(moves, err)
			}
			return
		}
		if _, ok := event.(*ResumedEvent); !ok {
			t.Fatal(event)
		}
	}
}

func TestManagedSlotEndsForItsOwnReasons(t *testing.T) {
	other := testfixture.WatchStartReply(promotedEpoch, testfixture.RespInt(3))
	ahead := testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(9))
	for name, test := range map[string]struct {
		stream, reply string
		check         func(error) bool
	}{
		"taken over": {stream: "-ERR KILLED reason=slot_takeover another connection took over the slot\r\n",
			check: func(err error) bool { return IsReason(err, "slot_takeover") }},
		"dropped": {stream: "-ERR SLOT_LOST reason=slot_watch_failed slot_reason=slot_dropped the slot was dropped\r\n",
			check: func(err error) bool { return IsReason(err, ReasonSlotDropped) }},
		"too slow": {stream: "-ERR TIMEOUT reason=ack_timeout no ACK in time\r\n",
			check: func(err error) bool { return IsReason(err, "ack_timeout") }},
		"dropped meanwhile": {reply: "-ERR SLOT_LOST reason=slot_dropped the slot was dropped\r\n",
			check: func(err error) bool { return IsReason(err, ReasonSlotDropped) }},
		"another table": {reply: other, check: func(err error) bool {
			return errors.Is(err, ErrProtocol) && strings.Contains(err.Error(), "rebuild state")
		}},
		"another consumer went ahead": {reply: ahead, check: func(err error) bool {
			return errors.Is(err, ErrProtocol) && strings.Contains(err.Error(), "ahead of requested")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := &slotGroup{}
			g.latest.Store(1)
			g.open = func(id string, conn net.Conn, _ string) bool {
				if id == "b" {
					fakeserver.WriteRaw(conn, test.reply)
					return true
				}
				fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(0))+slotChange(1)+test.stream)
				if test.reply != "" {
					g.term.Store(2)
				}
				_ = conn.Close()
				return true
			}
			client := g.begin(t)
			w, err := client.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			nextRevision(t, w, 1)
			for range 2 {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				event, err := w.Next(ctx)
				cancel()
				if event != nil || !test.check(err) {
					t.Fatal(event, err)
				}
			}
		})
	}
}

// Each partition has its own saved position. The next leader can be ahead on
// one of them only if another consumer was there.
func TestManagedSlotChecksPartitionsAtTheNextLeader(t *testing.T) {
	for name, acked := range map[string][2]int64{"same": {10, 10}, "one ahead": {10, 13}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			g := &slotGroup{}
			g.features = []string{"slot_partitions"}
			g.saved.Store(10)
			g.latest.Store(12)
			g.other = func(id string, conn net.Conn, statement string) bool {
				if !strings.HasPrefix(statement, "SHOW SLOTS") {
					return false
				}
				positions := [2]int64{10, 10}
				if id == "b" {
					positions = acked
				}
				var parts []string
				for i, position := range positions {
					parts = append(parts, testfixture.RespMap("partition", testfixture.RespInt(int64(i)), "acked", testfixture.RespInt(position),
						"attached", testfixture.RespBool(true), "peer", testfixture.RespNull, "last_ack_ms", testfixture.RespNull))
				}
				fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespMap("table", testfixture.RespBulk("world"), "name", testfixture.RespBulk("consumer"),
					"epoch", testfixture.RespBulk(testfixture.WatchEpoch), "acked", testfixture.RespInt(10), "retained_bytes", testfixture.RespInt(0),
					"lost", testfixture.RespBool(false), "partitions", testfixture.RespArray(parts...))))
				return true
			}
			client := g.begin(t)
			w, err := client.Watch(t.Context(), "world", WatchOptions{Slot: "consumer", Partitions: []int{0, 1}})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			nextRevision(t, w, 11)
			g.term.Store(2)
			g.a.DropConnections()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			event, err := w.Next(ctx)
			if change, ok := event.(*ChangeEvent); ok && change.Position.Revision == 12 {
				event, err = w.Next(ctx) // It had arrived before the connection was lost.
			}
			if name == "same" {
				if _, ok := event.(*ResumedEvent); !ok || err != nil {
					t.Fatal(event, err)
				}
				nextRevision(t, w, 11)
				if watches, _ := g.log(); watches[1] != "b: WATCH world SLOT 'consumer' PARTITION 0, 1" {
					t.Fatal(watches)
				}
			} else if event != nil || !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "partition 1") {
				t.Fatal(event, err)
			}
		})
	}
}

// The members of a slot group get new partitions on the next leader. The old
// leader keeps the place of a lost member for a while.
func TestManagedSlotMemberRejoinsAtTheNextLeader(t *testing.T) {
	for _, sameLeader := range []bool{false, true} {
		t.Run("same leader "+strconv.FormatBool(sameLeader), func(t *testing.T) {
			t.Parallel()
			g := &slotGroup{}
			g.features = []string{"slot_members"}
			g.saved.Store(10)
			g.latest.Store(11)
			var joins, busy atomic.Int32
			g.greet = func(id string, saved int64) string {
				partition := int64(joins.Add(1)) - 1
				return testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(saved),
					"generation", testfixture.RespBulk("token-"+strconv.FormatInt(partition, 10)), "partitions", testfixture.RespArray(testfixture.RespInt(partition)))
			}
			g.open = func(_ string, conn net.Conn, _ string) bool {
				if joins.Load() == 1 && busy.Add(1) <= 2 {
					fakeserver.WriteServerError(conn, "ERR SLOT_BUSY reason=member_busy the place of this member is reserved")
					return true
				}
				return false
			}
			client := g.begin(t)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			w, err := client.Watch(ctx, "world", WatchOptions{Slot: "consumer", Member: "alpha", AckTimeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			nextRevision(t, w, 11)
			if !sameLeader {
				g.term.Store(2)
			}
			g.a.DropConnections()
			// The partitions can go to another worker now, so an ACK is never held.
			if event, ok := nextWatch(t, w).(*RebalanceEvent); !ok || event.Position != w.Start() {
				t.Fatal(event)
			}
			if err := w.Ack(ctx, 11); !errors.Is(err, ErrClosed) {
				t.Fatal(err)
			}
			next, err := w.Rejoin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer next.Close()
			if assignment, ok := next.MemberAssignment(); !ok || assignment.Generation != "token-1" || !slices.Equal(assignment.Partitions, []int{1}) {
				t.Fatal(assignment)
			}
			nextRevision(t, next, 11)
			if err := next.Ack(ctx, 11); err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(next.Close(), w.Close()); err != nil {
				t.Fatal(err)
			}
			leader := "b"
			if sameLeader {
				leader = "a"
			}
			if watches, acks := g.log(); len(watches) != 4 || !slices.Equal(acks, []string{leader + ": ACK 11 GENERATION 'token-1'"}) {
				t.Fatal(watches, acks)
			}
		})
	}
}

// Closing the watch ends a search for the next leader.
func TestManagedSlotCloseEndsTheSearch(t *testing.T) {
	t.Parallel()
	g := &slotGroup{}
	asked := make(chan struct{})
	var once sync.Once
	g.open = func(_ string, conn net.Conn, _ string) bool {
		if g.term.Load() == 1 {
			g.term.Store(2)
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(0)))
			_ = conn.Close()
			return true
		}
		fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=no_quorum refused")
		once.Do(func() { close(asked) })
		return true
	}
	client := g.begin(t)
	w, err := client.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := w.Next(t.Context())
		result <- err
	}()
	<-asked
	_ = w.Close()
	if err := <-result; !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

// An application acknowledges what it has applied while Next still looks for a
// leader. That does not wait for the leader, and the leader gets the ACK.
func TestManagedSlotKeepsAnAckDuringTheSearch(t *testing.T) {
	t.Parallel()
	g := &slotGroup{}
	g.latest.Store(3)
	asked, sent := make(chan struct{}), make(chan struct{})
	var once, last sync.Once
	var acknowledged atomic.Bool
	g.open = func(id string, conn net.Conn, _ string) bool {
		if id == "a" {
			g.term.Store(2)
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(0))+slotChange(1)+slotChange(2))
			_ = conn.Close()
			return true
		}
		if acknowledged.Load() {
			return false
		}
		fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=no_quorum still applies inherited entries")
		once.Do(func() { close(asked) })
		return true
	}
	g.acked = func(id string, _ net.Conn, revision int64) bool {
		if id == "b" && revision == 2 {
			last.Do(func() { close(sent) })
		}
		return true
	}
	client := g.begin(t)
	w, err := client.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	nextRevision(t, w, 1)
	nextRevision(t, w, 2)
	type outcome struct {
		event Event
		err   error
	}
	result := make(chan outcome, 1)
	go func() {
		event, err := w.Next(t.Context())
		result <- outcome{event, err}
	}()
	<-asked
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := w.Ack(ctx, 3); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if err := w.Ack(ctx, 2); err != nil {
		t.Fatal(err)
	}
	acknowledged.Store(true) // Only now a leader takes the slot.
	moved := <-result
	if event, ok := moved.event.(*ResumedEvent); moved.err != nil || !ok || event.Position.Revision != 0 {
		t.Fatal(moved)
	}
	nextRevision(t, w, 3)
	select {
	case <-sent:
	case <-ctx.Done():
		t.Fatal(g.log())
	}
}
