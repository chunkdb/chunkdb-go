package chunkdb

import (
	"bufio"
	"context"
	"errors"
	"math"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func slotReply(acked, retained string) string {
	return respMap("table", respBulk("world"), "name", respBulk("consumer"), "epoch", respBulk(watchEpoch), "acked", acked, "retained_bytes", retained, "lost", respBool(true))
}
func TestSlotsStatementsAndTypes(t *testing.T) {
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		if strings.HasPrefix(command, "SHOW SLOTS") {
			writeRaw(cn, respArray(slotReply(":18446744073709551615\r\n", ":18446744073709551615\r\n")))
		} else {
			writeSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, func(o *Options) { o.Table = "world" })
	if err := c.CreateSlot(t.Context(), "", "consumer"); err != nil {
		t.Fatal(err)
	}
	if s.lastCommand(t) != "CREATE SLOT 'consumer' ON world" {
		t.Fatal(s.commands())
	}
	if err := c.DropSlot(t.Context(), "world", "consumer"); err != nil {
		t.Fatal(err)
	}
	if s.lastCommand(t) != "DROP SLOT 'consumer' ON world" {
		t.Fatal(s.commands())
	}
	for _, table := range []string{"", "world"} {
		got, err := c.Slots(t.Context(), table)
		if len(got) == 1 {
			if len(got[0].Fields) != 6 {
				t.Fatal("missing raw slot fields")
			}
			got[0].Fields = nil
		}
		if err != nil || !reflect.DeepEqual(got, []Slot{{Table: "world", Name: "consumer", Epoch: watchEpoch, Acked: math.MaxUint64, RetainedBytes: math.MaxUint64, Lost: true}}) {
			t.Fatal(got, err)
		}
		want := "SHOW SLOTS"
		if table != "" {
			want += " ON world"
		}
		if s.lastCommand(t) != want {
			t.Fatal(s.commands())
		}
	}
	p, err := NewPool(PoolOptions{Options: Options{URI: s.uri("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.CreateSlot(t.Context(), "world", "consumer"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Slots(t.Context(), "world"); err != nil {
		t.Fatal(err)
	}
	if err := p.DropSlot(t.Context(), "world", "consumer"); err != nil {
		t.Fatal(err)
	}
}
func TestSlotsInvalidInputAndReplies(t *testing.T) {
	for _, name := range []string{"", "bad'name", "Upper", strings.Repeat("a", 64)} {
		c, _ := NewClient(Options{})
		if err := c.CreateSlot(t.Context(), "world", name); !errors.Is(err, ErrProtocol) {
			t.Fatal(name, err)
		}
		if err := c.DropSlot(t.Context(), "world", name); !errors.Is(err, ErrProtocol) {
			t.Fatal(name, err)
		}
		if name != "" {
			if _, err := c.Watch(t.Context(), "world", WatchOptions{Slot: name}); !errors.Is(err, ErrProtocol) {
				t.Fatal(name, err)
			}
		}
	}
	for _, frame := range []string{respNull, respArray(respInt(1)), respArray(respMap()), respArray(slotReply(respInt(-1), respInt(1))), respArray(slotReply(respBulk("1"), respInt(1))), respArray(slotReply(respInt(1), respInt(-1))), respArray(respMap("table", respBulk("world"), "table", respBulk("world")))} {
		t.Run(frame, func(t *testing.T) {
			s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, _ string) { writeRaw(cn, frame) }))
			c := newTestClient(t, s, nil)
			if _, err := c.Slots(t.Context(), ""); !errors.Is(err, ErrProtocol) {
				t.Fatal(err)
			}
		})
	}
}
func TestSlotWatchAckNoReplyAndRecoverableError(t *testing.T) {
	commands := make(chan string, 8)
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			writeRaw(cn, describeReply("world", 1, []string{fakeColumn(1, "v", "u8", false, false, respNull)}))
		case "WATCH":
			commands <- command
			writeRaw(cn, watchStartReply(watchEpoch, respInt(10))+changePush(1, respNull, respArray(respInt(2))))
		case "ACK":
			commands <- command
			if command == "ACK 11" {
				writeServerError(cn, "ERR INVALID_ARGUMENT rejected")
				writeRaw(cn, push(respBulk("resync"), respBulk(watchEpoch), respInt(12), respNull, respNull))
			}
		case "UNWATCH":
			commands <- command
			writeSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer", Area: &Area{0, 0, 1, 1}, After: &Position{watchEpoch, 9}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if got := <-commands; got != "WATCH world SLOT 'consumer' AREA 0 0 TO 1 1 AFTER "+watchEpoch+" 9" {
		t.Fatal(got)
	}
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if err := w.Ack(t.Context(), 10); err != nil {
		t.Fatal(err)
	} // no reply; must return
	if got := <-commands; got != "ACK 10" {
		t.Fatal(got)
	}
	nextWatch(t, w)
	if err := w.Ack(t.Context(), 11); err != nil {
		t.Fatal(err)
	}
	if got := <-commands; got != "ACK 11" {
		t.Fatal(got)
	}
	if _, err := w.Next(t.Context()); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	}
	if nextWatch(t, w).GetPosition().Revision != 12 {
		t.Fatal("stream ended after ACK rejection")
	}
	if err := w.Ack(t.Context(), 10); err != nil {
		t.Fatal("lower ACK after rejection:", err)
	}
	if got := <-commands; got != "ACK 10" {
		t.Fatal(got)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := <-commands; got != "UNWATCH" {
		t.Fatal(got)
	}
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	_, ordinary := fakeWatch(t, "", worldColumns)
	if err := ordinary.Ack(t.Context(), 10); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}
func TestSlotAckBoundOnlyAdvancesOnChanges(t *testing.T) {
	commands := make(chan string, 8)
	columns := []string{fakeColumn(1, "v", "u8", false, false, respNull)}
	frames := watchSchemaPush(watchEpoch, 11, 1, columns...) +
		changePush(1, respNull, respArray(respInt(2))) +
		push(respBulk("resync"), respBulk(watchEpoch), respInt(12), respNull, respNull) +
		watchSchemaPush(watchEpoch, 13, 2, columns...)
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			writeRaw(cn, describeReply("world", 1, columns))
		case "WATCH":
			writeRaw(cn, watchStartReply(watchEpoch, respInt(10))+frames)
		case "ACK":
			commands <- command
		case "UNWATCH":
			writeSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, ok := nextWatch(t, w).(*SchemaEvent); !ok {
		t.Fatal("expected historical schema")
	}
	if err := w.Ack(t.Context(), 11); !errors.Is(err, ErrProtocol) {
		t.Fatal("historical schema advanced ACK bound:", err)
	}
	if err := w.Ack(t.Context(), 10); err != nil {
		t.Fatal("start position ACK:", err)
	}
	if _, ok := nextWatch(t, w).(*ChangeEvent); !ok {
		t.Fatal("expected change")
	}
	if err := w.Ack(t.Context(), 11); err != nil {
		t.Fatal("returned change ACK:", err)
	}
	if _, ok := nextWatch(t, w).(*ResyncEvent); !ok {
		t.Fatal("expected resync")
	}
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrProtocol) {
		t.Fatal("resync advanced ACK bound:", err)
	}
	if _, ok := nextWatch(t, w).(*SchemaEvent); !ok {
		t.Fatal("expected live schema")
	}
	if err := w.Ack(t.Context(), 13); !errors.Is(err, ErrProtocol) {
		t.Fatal("live schema advanced ACK bound:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"ACK 10", "ACK 11"} {
		select {
		case got := <-commands:
			if got != want {
				t.Fatal(got, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("missing", want)
		}
	}
	select {
	case got := <-commands:
		t.Fatal("unexpected ACK:", got)
	default:
	}
}

func TestSlotCloseDiscardsAckRejections(t *testing.T) {
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			writeRaw(cn, describeReply("world", 1, worldColumns))
		case "WATCH":
			writeRaw(cn, watchStartReply(watchEpoch, respInt(10)))
		case "UNWATCH":
			writeRaw(cn, "-ERR INVALID_ARGUMENT rejected ACK\r\n+OK\r\n")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Ack(t.Context(), 10); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("closing must discard recoverable ACK rejection:", err)
	}
	if _, err := w.Next(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestSlotWatchStartupInvalidArgument(t *testing.T) {
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		if verbOf(command) == "DESCRIBE" {
			writeRaw(cn, describeReply("world", 1, worldColumns))
		} else {
			writeServerError(cn, "ERR INVALID_ARGUMENT denied")
		}
	}))
	c := newTestClient(t, s, nil)
	if _, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"}); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	}
}

type ackBlockingConn struct {
	net.Conn
	entered chan struct{}
	once    sync.Once
}

func (c *ackBlockingConn) Write(b []byte) (int, error) {
	c.once.Do(func() { close(c.entered) })
	return c.Conn.Write(b)
}
func TestWatchAckInterruptedWrite(t *testing.T) {
	for _, closeWatch := range []bool{false, true} {
		t.Run(map[bool]string{false: "context", true: "close"}[closeWatch], func(t *testing.T) {
			left, right := net.Pipe()
			defer right.Close()
			observed := &ackBlockingConn{Conn: left, entered: make(chan struct{})}
			c, _ := NewClient(Options{CommandTimeout: -1})
			w := &Watch{client: c, slot: "consumer", start: Position{watchEpoch, 10}, delivered: Position{watchEpoch, 10}, controlGate: make(chan struct{}, 1), closing: make(chan struct{}), done: make(chan struct{})}
			w.ackContext, w.ackCancel = context.WithCancel(context.Background())
			defer w.ackCancel()
			w.conn = &conn{client: c, netConn: observed, writer: bufio.NewWriter(observed), writeTurn: make(chan struct{}, 1), watch: w}
			c.active = w.conn
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- w.Ack(ctx, 10) }()
			<-observed.entered
			if closeWatch {
				if err := w.Close(); !errors.Is(err, ErrConnection) || errors.Is(err, ErrTimeout) {
					t.Fatal("Close must report the aborted write:", err)
				}
			} else {
				cancel()
			}
			select {
			case err := <-result:
				want := ErrTimeout
				if closeWatch {
					want = ErrConnection
				}
				if !errors.Is(err, want) || (closeWatch && errors.Is(err, ErrTimeout)) {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("ACK write did not stop")
			}
			want := ErrTimeout
			if closeWatch {
				want = ErrConnection
			}
			if err := w.conn.terminalError(); !errors.Is(err, want) || (closeWatch && errors.Is(err, ErrTimeout)) {
				t.Fatal(err)
			}
		})
	}
}

func TestSlotAckUint64AndConcurrentControls(t *testing.T) {
	received := make(chan string, 16)
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			writeRaw(cn, describeReply("world", 1, worldColumns))
		case "WATCH":
			writeRaw(cn, watchStartReply(watchEpoch, "(18446744073709551615\r\n"))
		case "ACK":
			received <- command
		case "UNWATCH":
			received <- command
			writeSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.Ack(canceled, math.MaxUint64); !errors.Is(err, ErrTimeout) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.Ack(t.Context(), math.MaxUint64); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	for range 8 {
		if got := <-received; got != "ACK 18446744073709551615" {
			t.Fatal(got)
		}
	}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := <-received; got != "UNWATCH" {
		t.Fatal(got)
	}
}
func TestSlotOwner(t *testing.T) {
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, _ string) { writeSimple(cn, "OK") }))
	c := newTestClient(t, s, nil)
	if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", SlotOptions{Columns: []string{"id"}, IfNotExists: true, Owner: "reader"}); err != nil {
		t.Fatal(err)
	}
	if got := s.lastCommand(t); got != "CREATE SLOT IF NOT EXISTS 'consumer' ON world COLUMNS (id) OWNER reader" {
		t.Fatal(got)
	}
	if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", SlotOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := s.lastCommand(t); got != "CREATE SLOT 'consumer' ON world" {
		t.Fatal(got)
	}
	sent := len(s.commands())
	for _, owner := range []string{"Reader", "bad name", "x'", "1st"} {
		if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", SlotOptions{Owner: owner}); !errors.Is(err, ErrProtocol) {
			t.Fatal(owner, err)
		}
	}
	if len(s.commands()) != sent {
		t.Fatal("invalid owner reached the server", s.commands())
	}

	reader := "reader"
	withOwner := func(owner string) string {
		return respArray(respMap("table", respBulk("world"), "name", respBulk("consumer"), "epoch", respBulk(watchEpoch), "acked", respInt(1), "retained_bytes", respInt(0), "lost", respBool(false), "owner", owner))
	}
	for frame, want := range map[string]*string{withOwner(respBulk("reader")): &reader, withOwner(respNull): nil, respArray(slotReply(respInt(1), respInt(0))): nil} {
		server := newFakeServer(t, respondWith(frame))
		slots, err := newTestClient(t, server, nil).Slots(t.Context(), "")
		if err != nil || len(slots) != 1 || !reflect.DeepEqual(slots[0].Owner, want) {
			t.Fatal(frame, slots, err)
		}
	}
	for _, invalid := range []string{respBulk("Reader"), respBulk(""), respInt(1), respArray()} {
		server := newFakeServer(t, respondWith(withOwner(invalid)))
		if _, err := newTestClient(t, server, nil).Slots(t.Context(), ""); !errors.Is(err, ErrProtocol) {
			t.Fatal(invalid, err)
		}
	}
}

func TestSlotWatchContinuesAfterRateLimitedAck(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		switch verbOf(line) {
		case "DESCRIBE":
			writeRaw(conn, describeReply("world", 1, worldColumns))
		case "WATCH":
			writeRaw(conn, watchStartReply(watchEpoch, respInt(10)))
		case "ACK":
			writeRaw(conn, "-ERR RATE_LIMITED reason=statements_per_sec retry_after_ms=25 statement quota reached\r\n"+
				push(respBulk("progress"), respBulk(watchEpoch), respInt(11)))
		case "UNWATCH":
			writeSimple(conn, "OK")
		}
	}))
	c := newTestClient(t, server, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	w, err := c.Watch(ctx, "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Ack(ctx, 10); err != nil {
		t.Fatal(err)
	}
	event, err := w.Next(ctx)
	var refused *Error
	if event != nil || !errors.As(err, &refused) || !IsCode(err, CodeRateLimited) || refused.Command != "ACK" ||
		refused.RetryClass != RetryBackoff || refused.Metadata.RetryAfterMS == nil || *refused.Metadata.RetryAfterMS != 25 {
		t.Fatalf("ACK refusal: %v, %v", event, err)
	}
	event, err = w.Next(ctx)
	progress, ok := event.(*ProgressEvent)
	if err != nil || !ok || progress.Position != (Position{watchEpoch, 11}) {
		t.Fatalf("progress after ACK refusal: %v, %v", event, err)
	}
	if err := w.Close(); err != nil || server.lastCommand(t) != "UNWATCH" {
		t.Fatalf("failed to unwatch on the original socket: %v", err)
	}
}
