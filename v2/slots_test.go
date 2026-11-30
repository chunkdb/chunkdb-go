package chunkdb

import (
	"bufio"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestSlotMemberValidation(t *testing.T) {
	server := fakeserver.New(t, fakeserver.RespondWith("+OK\r\n"))
	c := newTestClient(t, server, nil)
	for _, opts := range []WatchOptions{
		{Member: "alpha", AckTimeout: time.Second},
		{Slot: "workers", Member: "alpha"},
		{Slot: "workers", Member: "alpha", AckTimeout: maxMemberAckTimeout + time.Millisecond},
		{Slot: "workers", Member: "alpha", AckTimeout: time.Millisecond / 2},
		{Slot: "workers", Member: "alpha", AckTimeout: time.Second, Partitions: []int{0}},
		{Slot: "workers", Member: "alpha", AckTimeout: time.Second, After: &Position{testfixture.WatchEpoch, 9}},
		{Slot: "workers", Member: "alpha", AckTimeout: time.Second, Takeover: true},
	} {
		if _, err := c.Watch(t.Context(), "world", opts); !errors.Is(err, ErrProtocol) {
			t.Fatal(opts, err)
		}
	}
	if got := server.Commands(); !slices.Equal(got, []string{"HELLO 3"}) {
		t.Fatal(got)
	}
	for _, parts := range []string{
		testfixture.RespArray(), testfixture.RespArray(testfixture.RespInt(256)),
		testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(1)),
		testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(1)),
	} {
		reply := testfixture.RespMap("generation", testfixture.RespBulk("token"), "partitions", parts)
		if _, err := parseSlotAssignment(fakeserver.ReadOne(t, reply)); !errors.Is(err, ErrProtocol) {
			t.Fatal(parts, err)
		}
	}
}

func TestSlotPartitionValidation(t *testing.T) {
	server := fakeserver.New(t, fakeserver.RespondWith("+OK\r\n"))
	c := newTestClient(t, server, nil)
	for _, opts := range []WatchOptions{
		{Partitions: []int{0}},
		{Slot: "workers", Partitions: []int{-1}},
		{Slot: "workers", Partitions: []int{256}},
		{Slot: "workers", Partitions: []int{0, 0}},
	} {
		if _, err := c.Watch(t.Context(), "world", opts); !errors.Is(err, ErrProtocol) {
			t.Fatal(opts, err)
		}
	}
	for _, count := range []int{-1, 257} {
		if err := c.CreateSlotWithOptions(t.Context(), "world", "workers", SlotOptions{Partitions: count}); !errors.Is(err, ErrProtocol) {
			t.Fatal(count, err)
		}
	}
	if !slices.Equal(server.Commands(), []string{"HELLO 3"}) {
		t.Fatal(server.Commands())
	}
	bad := testfixture.RespArray(testfixture.RespMap("partition", testfixture.RespInt(0), "acked", testfixture.RespInt(7),
		"attached", testfixture.RespBool(false), "peer", testfixture.RespNull, "last_ack_ms", testfixture.RespBulk("invalid")))
	if _, err := parseSlotPartitions(fakeserver.ReadOne(t, bad)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestWatchAndSlotChannelValidation(t *testing.T) {
	server := fakeserver.New(t, fakeserver.RespondWith("+OK\r\n"))
	c := newTestClient(t, server, nil)
	many := make([]string, 65)
	for i := range many {
		many[i] = "events"
	}
	for _, channels := range [][]string{{""}, {"9events"}, {"Events"}, {"bad'channel"}, {strings.Repeat("a", 64)}, many} {
		if _, err := c.Watch(t.Context(), "world", WatchOptions{Channels: channels}); !errors.Is(err, ErrProtocol) {
			t.Fatal(channels, err)
		}
		if err := c.CreateSlotWithOptions(t.Context(), "world", "workers", SlotOptions{Channels: channels}); !errors.Is(err, ErrProtocol) {
			t.Fatal(channels, err)
		}
	}
	if got := server.Commands(); !slices.Equal(got, []string{"HELLO 3"}) {
		t.Fatal(got)
	}

	fields := []string{"area", testfixture.RespNull, "areas", testfixture.RespNull, "column_ids", testfixture.RespNull, "columns", testfixture.RespNull,
		"no_before", testfixture.RespBool(false), "chunks", testfixture.RespBool(false)}
	filtersWire := func(channels string) string {
		return testfixture.RespMap(append(fields, "channels", channels)...)
	}
	for _, wire := range []string{testfixture.RespMap(fields...), filtersWire(testfixture.RespNull)} {
		filters, err := parseSlotFilters(fakeserver.ReadOne(t, wire))
		if err != nil || filters.Channels != nil {
			t.Fatal(filters, err)
		}
	}
	for _, value := range []string{
		testfixture.RespBulk("events"),
		testfixture.RespArray(),
		testfixture.RespArray(testfixture.RespNull),
		testfixture.RespArray(testfixture.RespBulk("not valid")),
		testfixture.RespArray(testfixture.RespBulk("b"), testfixture.RespBulk("a")),
		testfixture.RespArray(testfixture.RespBulk("a"), testfixture.RespBulk("a")),
	} {
		if _, err := parseSlotFilters(fakeserver.ReadOne(t, filtersWire(value))); !errors.Is(err, ErrProtocol) {
			t.Fatalf("invalid channels %q: %v", value, err)
		}
	}
}

type memberHandoffWriter struct {
	io.Writer
	sent chan struct{}
	once sync.Once
}

func (w *memberHandoffWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if err == nil {
		w.once.Do(func() { close(w.sent) })
	}
	return n, err
}

func TestSlotMemberAssignmentAckAndRebalance(t *testing.T) {
	const watch = "WATCH world SLOT 'workers' MEMBER 'alpha' ACK TIMEOUT 5000"
	const first = "0123456789abcdef0123456789abcdef-1"
	const second = "0123456789abcdef0123456789abcdef-2"
	start := func(rev int64, generation string, partitions ...string) string {
		return testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(rev),
			"generation", testfixture.RespBulk(generation), "partitions", testfixture.RespArray(partitions...),
			"future", testfixture.RespBool(true))
	}
	push := func(kind string, rev int64) string {
		return testfixture.Push(testfixture.RespBulk(kind), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(rev))
	}
	var holderMu sync.Mutex
	var holder net.Conn
	returned := make(chan struct{})
	returnSocket := sync.OnceFunc(func() { close(returned) })
	defer returnSocket()
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "slot_members", "future_feature"))
		case "DESCRIBE world":
			holderMu.Lock()
			rejoining := holder == conn
			holderMu.Unlock()
			description := fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns)
			if rejoining {
				// An old one-way ACK can reach the ordinary handler at return.
				description = "-ERR INVALID_ARGUMENT no slot watch is open\r\n" + description
			}
			fakeserver.WriteRaw(conn, description)
		case watch:
			holderMu.Lock()
			firstJoin := holder == nil
			if firstJoin {
				holder = conn
			}
			sameSocket := holder == conn
			holderMu.Unlock()
			switch {
			case firstJoin:
				fakeserver.WriteRaw(conn, start(9, first, testfixture.RespInt(0), testfixture.RespInt(1)))
			case !sameSocket:
				fakeserver.WriteServerError(conn, "ERR SLOT_BUSY reason=member_busy slot member is already registered")
			default:
				select {
				case <-returned:
					fakeserver.WriteRaw(conn, start(12, second, testfixture.RespInt(0)))
				default:
					t.Error("rejoin was processed before the server returned the socket")
					fakeserver.WriteServerError(conn, "ERR SLOT_BUSY reason=member_busy slot member is already registered")
				}
			}
		case "ACK 9 GENERATION '" + first + "'":
			fakeserver.WriteRaw(conn, "-ERR INVALID_ARGUMENT reason=slot_generation ACK generation does not match the watch\r\n"+push("progress", 14))
		case "ACK 14 GENERATION '" + first + "'":
			fakeserver.WriteRaw(conn, push("rebalance", 12))
			<-returned // Pause between writing the push and returning the socket.
		case "ACK 12 GENERATION '" + second + "'":
			// Accepted ACK has no reply.
		case "UNWATCH":
			fakeserver.WriteSimple(conn, "OK")
		default:
			t.Error("unexpected statement", line)
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	})
	c := newTestClient(t, server, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	opts := WatchOptions{Slot: "workers", Member: "alpha", AckTimeout: 5 * time.Second}
	w, err := c.Watch(ctx, "world", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Rejoin(ctx); !errors.Is(err, ErrProtocol) {
		t.Fatal("rejoin before rebalance:", err)
	}
	a, ok := w.MemberAssignment()
	if !ok || a.Generation != first || !slices.Equal(a.Partitions, []int{0, 1}) || w.Start().Revision != 9 {
		t.Fatal(a, ok, w.Start())
	}
	a.Partitions[0] = 5
	if again, _ := w.MemberAssignment(); again.Partitions[0] != 0 {
		t.Fatal(again)
	}
	if err := w.Ack(ctx, 9); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Next(ctx); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	} else if refusal, ok := err.(*Error); !ok || refusal.ServerKeys["reason"] != "slot_generation" {
		t.Fatal(err)
	}
	if e := nextWatch(t, w).(*ProgressEvent); e.Position.Revision != 14 {
		t.Fatal(e)
	}
	if err := w.Ack(ctx, 14); err != nil {
		t.Fatal(err)
	}
	if e := nextWatch(t, w).(*RebalanceEvent); e.Position != (Position{testfixture.WatchEpoch, 12}) {
		t.Fatal(e)
	}
	if err := w.Ack(ctx, 14); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if _, err := w.Next(ctx); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	other, err := c.Watch(ctx, "world", opts)
	if other != nil {
		_ = other.Close()
	}
	var busy *Error
	if !IsCode(err, CodeSlotBusy) || !errors.As(err, &busy) || busy.Metadata.Reason != "member_busy" {
		t.Fatal("new socket joined before old socket returned", err)
	}
	observed := &memberHandoffWriter{Writer: w.conn.netConn, sent: make(chan struct{})}
	w.conn.writer = bufio.NewWriter(observed)
	type rejoinResult struct {
		watch *Watch
		err   error
	}
	result := make(chan rejoinResult, 1)
	go func() {
		next, err := w.Rejoin(ctx)
		result <- rejoinResult{next, err}
	}()
	select {
	case <-observed.sent:
	case r := <-result:
		t.Fatal("rejoin ended before writing on the original socket", r.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case r := <-result:
		t.Fatal("rejoin ended before the socket was returned", r.err)
	default:
	}
	returnSocket()
	r := <-result
	if r.err != nil {
		t.Fatal(r.err)
	}
	rejoined := r.watch
	defer rejoined.Close()
	if rejoined.conn != w.conn {
		t.Fatal("rejoin changed sockets")
	}
	if _, err := w.Rejoin(ctx); !errors.Is(err, ErrClosed) {
		t.Fatal("old handle rejoined twice:", err)
	}
	if err := w.Close(); err != nil || slices.Contains(server.Commands(), "UNWATCH") {
		t.Fatal(err, server.Commands())
	}
	if a, ok := rejoined.MemberAssignment(); !ok || a.Generation != second || !slices.Equal(a.Partitions, []int{0}) {
		t.Fatal(a, ok)
	}
	if err := rejoined.Ack(ctx, 12); err != nil {
		t.Fatal(err)
	}
	if err := rejoined.Close(); err != nil {
		t.Fatal(err)
	}
	if got := server.Commands(); !slices.Contains(got, "ACK 12 GENERATION '"+second+"'") || got[len(got)-1] != "UNWATCH" {
		t.Fatal(got)
	}
}

func TestFoundationPersistedSlotMetadata(t *testing.T) {
	slot := testfixture.RespMap("table", testfixture.RespBulk("world"), "name", testfixture.RespBulk("consumer"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch), "acked", testfixture.RespInt(12), "retained_bytes", testfixture.RespInt(50), "lost", testfixture.RespBool(true), "filters", testfixture.SlotFiltersReply(), "lost_reason", testfixture.RespBulk("future_loss"), "future", testfixture.RespMap())
	server := fakeserver.New(t, fakeserver.RespondWith(testfixture.RespArray(slot)))
	c := newTestClient(t, server, nil)
	slots, err := c.Slots(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	got := slots[0]
	if got.LostReason == nil || *got.LostReason != "future_loss" || len(got.Filters.Area) != 6 || *got.Filters.Columns[0] != "renamed" || got.Filters.Columns[1] != nil || got.Filters.ColumnIDs[1] != math.MaxUint64 || !got.Filters.Chunks || !got.Filters.NoBefore || got.Fields["future"].Kind != ReplyMap {
		t.Fatal(got)
	}
	r := fakeserver.ReadOne(t, testfixture.SlotFiltersReply())
	for key, value := range map[string]string{"area": testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(3)), "columns": testfixture.RespNull, "column_ids": testfixture.RespArray(testfixture.RespInt(7)), "no_before": testfixture.RespNull, "chunks": testfixture.RespInt(1)} {
		if _, err := parseSlotFilters(replaceMapValue(r, key, fakeserver.ReadOne(t, value))); !errors.Is(err, ErrProtocol) {
			t.Fatal(key, err)
		}
	}
	noProjection := replaceMapValue(replaceMapValue(replaceMapValue(r, "area", Reply{Kind: ReplyNull}), "columns", Reply{Kind: ReplyNull}), "column_ids", Reply{Kind: ReplyNull})
	filters, err := parseSlotFilters(noProjection)
	if err != nil || filters.Columns != nil || filters.ColumnIDs != nil || filters.Area != nil {
		t.Fatal(filters, err)
	}
}
