package chunkdb

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"math"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

// FakeWatchForTest opens the socket fixture for the external watch-wait tests.
var FakeWatchForTest = fakeWatch

func watchStartReply(epoch, revision string) string {
	return testfixture.RespMap("epoch", testfixture.RespBulk(epoch), "revision", revision)
}

func fakeWatch(t *testing.T, frames string, columns []string) (*Client, *Watch) {
	t.Helper()
	server := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			writeRaw(cn, describeReply("world", 1, columns))
		case "WATCH":
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+frames)
		case "UNWATCH":
			writeSimple(cn, "OK")
		case "PING":
			writeSimple(cn, "PONG")
		}
	}))
	c := newTestClient(t, server, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return c, w
}

func nextWatch(t *testing.T, w *Watch) Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	e, err := w.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestWatchTypedPushes(t *testing.T) {
	row := testfixture.RespArray(testfixture.RespInt(7), testfixture.RespInt(-2), testfixture.RespBool(true), ",1.25\r\n", ",2.5\r\n", testfixture.RespBulk("\x05"), testfixture.RespBulk("hello"), testfixture.RespBulk("\x00\xff"))
	frames := testfixture.ChangePush(1, testfixture.RespNull, row) + testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespNull, testfixture.RespNull)
	c, w := fakeWatch(t, frames, worldColumns)
	if w.Start() != (Position{testfixture.WatchEpoch, 10}) {
		t.Fatal(w.Start())
	}
	e := nextWatch(t, w).(*ChangeEvent)
	if e.Position.Revision != 11 || e.CommitTimeMs != 123 || *e.User != "writer" || e.SchemaVersion != 1 {
		t.Fatal(e)
	}
	b := e.Blocks[0]
	if b.X != int64(-1) || b.Y != (ChunkOffset{math.MaxInt64, 3}) || b.Before != nil {
		t.Fatal(b)
	}
	want := Record{"id": uint64(7), "temp": int64(-2), "solid": true, "h": float32(1.25), "d": float64(2.5), "mask": Bits{N: 3, Bytes: []byte{5}}, "name": "hello", "blob": []byte{0, 255}}
	if !reflect.DeepEqual(b.After, want) {
		t.Fatalf("%#v != %#v", b.After, want)
	}
	if nextWatch(t, w).(*ResyncEvent).Position.Revision != 12 {
		t.Fatal("resync")
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestWatchSchemaCacheAndCloseDrain(t *testing.T) {
	old := []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}
	changed := []string{testfixture.FakeColumn(1, "v", "text(16)", false, false, testfixture.RespNull)}
	frames := testfixture.ChangePush(1, testfixture.RespArray(testfixture.RespInt(1)), testfixture.RespArray(testfixture.RespInt(2))) + testfixture.WatchSchemaPush(testfixture.WatchEpoch, 12, 2, changed...) + testfixture.ChangePush(2, testfixture.RespArray(testfixture.RespBulk("a")), testfixture.RespArray(testfixture.RespBulk("b")))
	_, w := fakeWatch(t, frames, old)
	if nextWatch(t, w).(*ChangeEvent).Blocks[0].After["v"] != uint64(2) {
		t.Fatal("old schema")
	}
	schema := nextWatch(t, w).(*SchemaEvent)
	schema.Columns[0].Name = "wrong"
	e := nextWatch(t, w).(*ChangeEvent)
	if e.Blocks[0].Before["v"] != "a" || e.Blocks[0].After["v"] != "b" {
		t.Fatal(e)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// Close must consume pushes even if the consumer never calls Next.
	_, w2 := fakeWatch(t, frames+frames, old)
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWatchUnknownSchemaFetch(t *testing.T) {
	col := []string{testfixture.FakeColumn(1, "v", "i8", false, false, testfixture.RespNull)}
	var mu sync.Mutex
	describes := 0
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			mu.Lock()
			describes++
			n := describes
			mu.Unlock()
			writeRaw(cn, describeReply("world", int64(n), col))
		case "WATCH":
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+testfixture.ChangePush(2, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(-4))))
		case "UNWATCH":
			writeSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if nextWatch(t, w).(*ChangeEvent).Blocks[0].After["v"] != int64(-4) {
		t.Fatal("schema lookup")
	}
	mu.Lock()
	defer mu.Unlock()
	if describes != 2 {
		t.Fatal(describes)
	}
}

func TestWatchErrors(t *testing.T) {
	for _, code := range []string{CodeNoTable, CodeBusy, CodeProtocol} {
		t.Run(code, func(t *testing.T) {
			s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
				if verbOf(command) == "DESCRIBE" {
					writeRaw(cn, describeReply("world", 1, worldColumns))
				} else {
					writeServerError(cn, "ERR "+code+" refused")
				}
			}))
			c := newTestClient(t, s, nil)
			_, err := c.Watch(t.Context(), "world", WatchOptions{})
			var typed *Error
			if !errors.As(err, &typed) || typed.ServerCode != code {
				t.Fatalf("%v", err)
			}
		})
	}
	for _, frames := range []string{">3\r\n" + testfixture.RespBulk("resync") + testfixture.RespBulk("bad") + testfixture.RespInt(1), testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(1)))} {
		_, w := fakeWatch(t, frames, worldColumns)
		_, err := w.Next(t.Context())
		if !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
}

func TestWatchCancellationAndConcurrentClose(t *testing.T) {
	_, w := fakeWatch(t, "", worldColumns)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := w.Next(ctx); !errors.Is(err, ErrTimeout) {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { _, err := w.Next(t.Context()); result <- err }()
	var wg sync.WaitGroup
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
	if err := <-result; !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestWatchLostConnection(t *testing.T) {
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		if verbOf(command) == "DESCRIBE" {
			writeRaw(cn, describeReply("world", 1, worldColumns))
		} else if verbOf(command) == "WATCH" {
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10)))
			cn.Close()
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Next(t.Context()); !errors.Is(err, ErrConnection) {
		t.Fatal(err)
	}
}

func TestWatchOptionsAndStartValidation(t *testing.T) {
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		if verbOf(command) == "DESCRIBE" {
			writeRaw(cn, describeReply("world", 1, worldColumns))
		} else {
			writeRaw(cn, "+OK bad 1\r\n")
		}
	}))
	c := newTestClient(t, s, nil)
	for _, opts := range []WatchOptions{{Area: &Area{1, 0, 0, 0}}, {After: &Position{Epoch: "bad", Revision: 1}}} {
		if _, err := c.Watch(t.Context(), "world", opts); !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
	if _, err := c.Watch(t.Context(), "world", WatchOptions{Area: &Area{-1, -2, 3, 4}, After: &Position{testfixture.WatchEpoch, math.MaxUint64}}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if got := s.lastCommand(t); got != "WATCH world AREA -1 -2 TO 3 4 AFTER "+testfixture.WatchEpoch+" 18446744073709551615" {
		t.Fatal(got)
	}
}

func TestWatchHistoricalSchemaUnavailable(t *testing.T) {
	col := []string{testfixture.FakeColumn(1, "v", "i8", false, false, testfixture.RespNull)}
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		if verbOf(command) == "DESCRIBE" {
			writeRaw(cn, describeReply("world", 2, col))
		} else if verbOf(command) == "WATCH" {
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(1))))
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Next(t.Context()); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "schema version 1 unavailable") {
		t.Fatal(err)
	}
	if _, err := w.Next(t.Context()); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestWatchNextCancellationThenResume(t *testing.T) {
	ready := make(chan net.Conn, 1)
	server := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			writeRaw(cn, describeReply("world", 1, worldColumns))
		case "WATCH":
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10)))
			ready <- cn
		case "UNWATCH":
			writeSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, server, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	cn := <-ready
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := w.Next(ctx); !errors.Is(err, ErrTimeout) {
		t.Fatal(err)
	}
	if err := w.conn.terminalError(); err != nil {
		t.Fatal(err)
	}
	writeRaw(cn, testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespNull, testfixture.RespNull))
	if nextWatch(t, w).(*ResyncEvent).Position.Revision != 11 {
		t.Fatal("cancelled wait consumed event")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPushOutsideWatchRejected(t *testing.T) {
	s := newFakeServer(t, respondWith(testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespNull, testfixture.RespNull)))
	c := newTestClient(t, s, nil)
	if err := c.Ping(t.Context()); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestWatchInvalidSchemaColumns(t *testing.T) {
	for name, columns := range map[string][]string{
		"empty":          {},
		"duplicate_name": {testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(2, "v", "u8", false, false, testfixture.RespNull)},
		"duplicate_id":   {testfixture.FakeColumn(1, "a", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(1, "b", "u8", false, false, testfixture.RespNull)},
	} {
		t.Run(name, func(t *testing.T) {
			_, w := fakeWatch(t, testfixture.WatchSchemaPush(testfixture.WatchEpoch, 11, 2, columns...), worldColumns)
			if _, err := w.Next(t.Context()); !errors.Is(err, ErrProtocol) {
				t.Fatal(err)
			}
		})
	}
}

func TestWatchRejectsNestedPush(t *testing.T) {
	_, w := fakeWatch(t, testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.Push(testfixture.RespInt(11))), worldColumns)
	if _, err := w.Next(t.Context()); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestWatchCloseCancelsSchemaHandshake(t *testing.T) {
	var mu sync.Mutex
	described := false
	stalled := make(chan struct{}, 1)
	server := newFakeServer(t, func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "HELLO":
			mu.Lock()
			stop := described
			mu.Unlock()
			if stop {
				stalled <- struct{}{}
			} else {
				answerHello(cn, command)
			}
		case "DESCRIBE":
			writeRaw(cn, describeReply("world", 1, worldColumns))
		case "WATCH":
			mu.Lock()
			described = true
			mu.Unlock()
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+testfixture.ChangePush(2, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(1))))
		case "UNWATCH":
			writeSimple(cn, "OK")
		}
	})
	c := newTestClient(t, server, func(o *Options) { o.ConnectTimeout = -1; o.CommandTimeout = -1 })
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pending := make(chan error, 1)
	go func() { _, err := w.Next(t.Context()); pending <- err }()
	select {
	case <-stalled:
	case <-time.After(3 * time.Second):
		t.Fatal("schema handshake did not start")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-pending:
		if !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close left Next blocked in HELLO")
	}
}

// A push taken from the stream cannot be put back, so the caller's
// cancellation during its schema lookup neither loses it nor ends the watch.
func TestWatchNextCancellationDuringSchemaLookupKeepsTheStream(t *testing.T) {
	col := []string{testfixture.FakeColumn(1, "v", "i8", false, false, testfixture.RespNull)}
	looking := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	var mu sync.Mutex
	describes := 0
	server := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			mu.Lock()
			describes++
			n := describes
			mu.Unlock()
			if n == 2 {
				close(looking)
				<-release
			}
			writeRaw(cn, describeReply("world", int64(n), col))
		case "WATCH":
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+testfixture.ChangePush(2, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(-4))))
		case "UNWATCH":
			writeSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, server, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	ctx, cancel := context.WithCancel(t.Context())
	type next struct {
		event Event
		err   error
	}
	result := make(chan next, 1)
	go func() {
		event, err := w.Next(ctx)
		result <- next{event, err}
	}()
	select {
	case <-looking:
	case <-time.After(3 * time.Second):
		t.Fatal("the schema lookup did not start")
	}
	cancel()
	once.Do(func() { close(release) })
	got := <-result
	change, ok := got.event.(*ChangeEvent)
	if got.err != nil || !ok || change.Blocks[0].After["v"] != int64(-4) {
		t.Fatalf("got %v, %v; want the change", got.event, got.err)
	}
	if err := w.conn.terminalError(); err != nil {
		t.Fatalf("the watch ended: %v", err)
	}
}

func TestWatchRejectsLegacyPushShapes(t *testing.T) {
	for _, wire := range []string{
		testfixture.Push(testfixture.RespBulk("schema"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(1), testfixture.RespArray(worldColumns...)),
		testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray()),
		testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11)),
	} {
		w := &Watch{}
		if event, err := w.decode(t.Context(), readOne(t, wire)); event != nil || !errors.Is(err, ErrProtocol) {
			t.Fatalf("legacy push: %v, %v", event, err)
		}
	}
}

// catalogHello is a HELLO reply that advertises watch_catalog.
var catalogHello = helloReplyWith(testfixture.RespNull, "watch_catalog")

func catalogEntry(kind, action, name, table, data string) string {
	return testfixture.RespMap("kind", testfixture.RespBulk(kind), "action", testfixture.RespBulk(action), "name", testfixture.RespBulk(name), "table", table, "data", data)
}

func fakeCatalogServer(t *testing.T, hello string, frames string) *fakeServer {
	t.Helper()
	return newFakeServer(t, func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "HELLO":
			writeRaw(cn, hello)
		case "WATCH":
			writeRaw(cn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(5))+frames)
		case "UNWATCH":
			writeSimple(cn, "OK")
		default:
			writeServerError(cn, "ERR INVALID_ARGUMENT reason=invalid_argument unexpected "+command)
		}
	})
}

func TestWatchCatalogDecodesEvents(t *testing.T) {
	user := testfixture.RespMap("name", testfixture.RespBulk("bot"), "manages_users", testfixture.RespBool(false), "grants", testfixture.RespMap("world", testfixture.RespBulk("READ")),
		"server_rights", testfixture.RespArray(testfixture.RespBulk("MONITOR")), "verifiers", testfixture.RespInt(1))
	area := testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(1), testfixture.RespInt(1))
	filters := testfixture.RespMap("area", area, "areas", testfixture.RespArray(area), "column_ids", testfixture.RespNull, "columns", testfixture.RespNull,
		"no_before", testfixture.RespBool(true), "chunks", testfixture.RespBool(false), "channels", testfixture.RespArray(testfixture.RespBulk("world.changes")))
	slot := testfixture.RespMap("filters", filters, "owner", testfixture.RespBulk("bot"))
	whole := testfixture.Push(testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(6), testfixture.RespInt(1000), testfixture.RespNull, testfixture.RespArray(
		catalogEntry("table", "create", "world", testfixture.RespNull, describeReply("world", 1, worldColumns)),
		catalogEntry("user", "create", "bot", testfixture.RespNull, user),
		catalogEntry("slot", "create", "consumer", testfixture.RespBulk("world"), slot),
	), testfixture.RespNull, testfixture.RespBool(true))
	dropped := testfixture.Push(testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(7), testfixture.RespInt(1001), testfixture.RespBulk("admin"), testfixture.RespArray(
		catalogEntry("table", "drop", "world", testfixture.RespNull, testfixture.RespNull),
		catalogEntry("user", "alter", "bot", testfixture.RespNull, testfixture.RespMap(
			"name", testfixture.RespBulk("bot"), "manages_users", testfixture.RespBool(false),
			"requires_channel_binding", testfixture.RespBool(false), "verifiers", testfixture.RespInt(1),
			"grants", testfixture.RespMap(), "server_rights", testfixture.RespArray(testfixture.RespBulk("MONITOR")),
		)),
	), testfixture.RespNull, testfixture.RespBool(false))
	progress := testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(8))
	resync := testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(9), testfixture.RespNull, testfixture.RespNull)
	tableChange := testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespNull)
	server := fakeCatalogServer(t, helloReplyWith(testfixture.RespNull, "watch_catalog", "watch_channel"), whole+dropped+progress+resync+tableChange)
	client := newTestClient(t, server, nil)
	watch, err := client.WatchCatalog(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	if watch.Start() != (Position{testfixture.WatchEpoch, 5}) {
		t.Fatal(watch.Start())
	}

	event := nextWatch(t, watch).(*CatalogEvent)
	if event.Position.Revision != 6 || event.CommitTimeMs != 1000 || event.User != nil || event.Txn != nil || len(event.Events) != 3 || !event.Whole {
		t.Fatalf("%+v", event)
	}
	table, err := event.Events[0].TableSchema()
	if err != nil || table.Table != "world" || len(table.Columns) != len(worldColumns) {
		t.Fatalf("%+v %v", table, err)
	}
	if _, err := event.Events[0].UserData(); err == nil {
		t.Fatal("a table entry decoded as a user")
	}
	bot, err := event.Events[1].UserData()
	if err != nil || bot.Name != "bot" || bot.Grants["world"] != RightRead || !slices.Equal(bot.ServerRights, []Right{RightMonitor}) || bot.Verifiers != 1 {
		t.Fatalf("%+v %v", bot, err)
	}
	consumer, err := event.Events[2].SlotData()
	if err != nil || *event.Events[2].Table != "world" || *consumer.Owner != "bot" || !consumer.Filters.NoBefore ||
		!slices.Equal(consumer.Filters.Area, []int64{0, 0, 1, 1}) || !slices.Equal(consumer.Filters.Channels, []string{"world.changes"}) {
		t.Fatalf("%+v %v", consumer, err)
	}

	event = nextWatch(t, watch).(*CatalogEvent)
	if *event.User != "admin" || *event.Events[0].Action != "drop" || event.Whole || len(event.Events) != 2 {
		t.Fatalf("%+v", event)
	}
	if table, err := event.Events[0].TableSchema(); table != nil || err != nil {
		t.Fatalf("a drop decoded as %+v %v", table, err)
	}
	bot, err = event.Events[1].UserData()
	if err != nil || bot.Name != "bot" || len(bot.Grants) != 0 || *event.Events[1].Action != "alter" {
		t.Fatalf("drop grant update: %+v %v", bot, err)
	}
	if nextWatch(t, watch).(*ProgressEvent).Position.Revision != 8 {
		t.Fatal("progress")
	}
	if resync := nextWatch(t, watch).(*ResyncEvent); resync.Position.Revision != 9 || resync.ParentEpoch != nil {
		t.Fatalf("%+v", resync)
	}
	if err := watch.Ack(t.Context(), 8); err == nil {
		t.Fatal("a catalog watch accepted ACK")
	}
	// A table change has no place in a catalog stream.
	if _, err := watch.Next(t.Context()); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v, want ErrProtocol", err)
	}
}

func TestCatalogCompletenessLegacyAndMalformed(t *testing.T) {
	legacy := []string{testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch),
		testfixture.RespInt(6), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespArray(), testfixture.RespNull}
	w := &Watch{catalog: true}
	event, err := w.decode(t.Context(), readOne(t, testfixture.Push(legacy...)))
	if err != nil || event.(*CatalogEvent).Whole {
		t.Fatal(event, err)
	}
	for _, invalid := range []string{testfixture.RespNull, testfixture.RespInt(1)} {
		event, err = w.decode(t.Context(), readOne(t, testfixture.Push(append(legacy, invalid)...)))
		if event != nil || !errors.Is(err, ErrProtocol) {
			t.Fatalf("whole field %q: %v, %v", invalid, event, err)
		}
	}
}

func TestWatchCatalogNeedsTheFeature(t *testing.T) {
	server := fakeCatalogServer(t, helloReply, "")
	client := newTestClient(t, server, nil)
	if _, err := client.WatchCatalog(t.Context()); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "watch_catalog") {
		t.Fatalf("got %v, want a watch_catalog error", err)
	}
	if slices.Contains(server.commands(), "WATCH CATALOG") {
		t.Fatal("WATCH CATALOG was sent to a server without the feature")
	}
}

func TestWatchCatalogClosesWithUnwatch(t *testing.T) {
	server := fakeCatalogServer(t, catalogHello, "")
	client := newTestClient(t, server, nil)
	watch, err := client.WatchCatalog(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := watch.Close(); err != nil {
		t.Fatal(err)
	}
	if commands := server.commands(); !slices.Contains(commands, "UNWATCH") {
		t.Fatalf("got statements %q", commands)
	}
}

const replacementWatchEpoch = "fedcba9876543210fedcba9876543210"

func epochDescription(epoch string, version int64, column string) string {
	description := describeReply("world", version, []string{testfixture.FakeColumn(1, column, "u8", false, false, testfixture.RespNull)})
	if epoch == "" {
		return description
	}
	return strings.Replace(description, "%6\r\n", "%10\r\n", 1) +
		testfixture.RespBulk("epoch") + testfixture.RespBulk(epoch) + testfixture.RespBulk("revision") + testfixture.RespInt(10) +
		testfixture.RespBulk("dims") + testfixture.RespInt(2) + testfixture.RespBulk("chunk_columns") + testfixture.RespArray()
}

func epochChange(epoch string) string {
	return testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(epoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(1),
		testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(7)))), testfixture.RespNull, testfixture.RespNull, testfixture.RespArray())
}

func TestWatchEpochReplacementWithoutSchemaPush(t *testing.T) {
	for _, test := range []struct {
		name, seedEpoch, seedColumn, fallbackEpoch string
		fallbackVersion                            int64
		wantError                                  bool
		wantDescribes                              int32
	}{
		{"modern", testfixture.WatchEpoch, "old", replacementWatchEpoch, 1, false, 2},
		{"wrong_fallback_epoch", testfixture.WatchEpoch, "old", strings.Repeat("f", 32), 1, true, 2},
		{"wrong_fallback_version", testfixture.WatchEpoch, "old", replacementWatchEpoch, 2, true, 2},
		{"legacy_fallback", testfixture.WatchEpoch, "old", "", 1, false, 2},
		{"legacy_seed", "", "new", "", 1, false, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			described, requested, attach := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var describes atomic.Int32
			server := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
				switch verbOf(command) {
				case "DESCRIBE":
					if describes.Add(1) == 1 {
						writeRaw(cn, epochDescription(test.seedEpoch, 1, test.seedColumn))
						close(described)
					} else {
						select {
						case <-attach:
							writeRaw(cn, epochDescription(test.fallbackEpoch, test.fallbackVersion, "new"))
						case <-ctx.Done():
						}
					}
				case "WATCH":
					select {
					case requested <- struct{}{}:
					case <-ctx.Done():
						return
					}
					select {
					case <-attach:
						// Replace A with B only after DESCRIBE(A) and before
						// WATCH's reply. No initial schema push hides the race.
						writeRaw(cn, testfixture.RespMap("epoch", testfixture.RespBulk(replacementWatchEpoch), "revision", testfixture.RespInt(10))+epochChange(replacementWatchEpoch))
					case <-ctx.Done():
					}
				case "UNWATCH":
					writeSimple(cn, "OK")
				}
			}))
			c := newTestClient(t, server, nil)
			type watchResult struct {
				watch *Watch
				err   error
			}
			result := make(chan watchResult)
			constructorDone := make(chan struct{})
			go func() {
				defer close(constructorDone)
				w, err := c.Watch(ctx, "world", WatchOptions{})
				select {
				case result <- watchResult{w, err}:
				case <-ctx.Done():
					if w != nil {
						_ = w.Close()
					}
				}
			}()
			t.Cleanup(func() {
				cancel()
				select {
				case <-constructorDone:
				case <-time.After(3 * time.Second):
					t.Fatal("WATCH constructor did not stop after cancellation")
				}
			})
			for _, gate := range []<-chan struct{}{described, requested} {
				select {
				case <-gate:
				case <-ctx.Done():
					t.Fatal("waiting for DESCRIBE/WATCH replacement request gates", ctx.Err())
				}
			}
			close(attach)
			var constructed watchResult
			select {
			case constructed = <-result:
			case <-ctx.Done():
				t.Fatal("waiting for replacement WATCH construction", ctx.Err())
			}
			if constructed.err != nil {
				t.Fatal(constructed.err)
			}
			w := constructed.watch
			defer w.Close()
			event, err := w.Next(ctx)
			if test.wantError {
				if !errors.Is(err, ErrProtocol) || event != nil {
					t.Fatal("mismatched fallback must not return a decoded row", event, err)
				}
				if w.schemaDetails[watchSchemaKey{replacementWatchEpoch, 1}] != nil {
					t.Fatal("mismatched fallback polluted the replacement cache")
				}
			} else {
				change, ok := event.(*ChangeEvent)
				if err != nil || !ok || len(change.Blocks) != 1 || !reflect.DeepEqual(change.Blocks[0].After, Record{"new": uint64(7)}) {
					t.Fatal("replacement row used another epoch's layout", event, err)
				}
			}
			if w.Start() != (Position{replacementWatchEpoch, 10}) || describes.Load() != test.wantDescribes {
				t.Fatal("replacement start or fallback count", w.Start(), describes.Load())
			}
		})
	}
}

func TestWatchEpochSchemaPushOwnership(t *testing.T) {
	w := &Watch{}
	owners := []struct{ epoch, column string }{{testfixture.WatchEpoch, "old"}, {replacementWatchEpoch, "new"}}
	for _, owner := range owners {
		frame := testfixture.WatchSchemaPush(owner.epoch, 10, 1, testfixture.FakeColumn(1, owner.column, "u8", false, false, testfixture.RespNull))
		event, err := w.decode(t.Context(), readOne(t, frame))
		if err != nil {
			t.Fatal(err)
		}
		event.(*SchemaEvent).Columns[0].Name = "caller mutation"
	}
	for _, owner := range owners {
		event, err := w.decode(t.Context(), readOne(t, epochChange(owner.epoch)))
		if err != nil || !reflect.DeepEqual(event.(*ChangeEvent).Blocks[0].After, Record{owner.column: uint64(7)}) {
			t.Fatal("schema push overwrote another epoch or retained caller alias", owner, event, err)
		}
	}
}

func TestWatchEpochUnknownAfterResync(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var describes atomic.Int32
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			describes.Add(1)
			writeRaw(cn, epochDescription(replacementWatchEpoch, 1, "new"))
		case "WATCH":
			writeRaw(cn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(5))+
				testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(replacementWatchEpoch), testfixture.RespInt(10), testfixture.RespNull, testfixture.RespNull)+epochChange(replacementWatchEpoch))
		case "UNWATCH":
			writeSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, nil)
	requested := Position{testfixture.WatchEpoch, 5}
	w, err := c.Watch(ctx, "world", WatchOptions{After: &requested})
	if err != nil {
		t.Fatal("actual description and unknown AFTER remain legal", err)
	}
	defer w.Close()
	event, err := w.Next(ctx)
	resync, ok := event.(*ResyncEvent)
	if err != nil || !ok || resync.Position != (Position{replacementWatchEpoch, 10}) {
		t.Fatal("unknown AFTER resync", event, err)
	}
	w.ackMu.Lock()
	delivered := w.delivered
	w.ackMu.Unlock()
	if delivered != requested {
		t.Fatal("resync advanced ACK eligibility", delivered)
	}
	event, err = w.Next(ctx)
	change, ok := event.(*ChangeEvent)
	if err != nil || !ok || !reflect.DeepEqual(change.Blocks[0].After, Record{"new": uint64(7)}) || w.Start() != requested || describes.Load() != 1 {
		t.Fatal("description authority was replaced by requested start", event, err, w.Start(), describes.Load())
	}
	w.ackMu.Lock()
	delivered = w.delivered
	w.ackMu.Unlock()
	if delivered != requested {
		t.Fatal("mutation promoted an old ACK bound across epochs", delivered)
	}
	if err := w.Ack(ctx, 11); !errors.Is(err, ErrProtocol) {
		t.Fatal("ordinary resynced watch unexpectedly allowed ACK", err)
	}
}

func TestWatchProjectionFallbackAfterRename(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var describes atomic.Int32
	server := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			version, name := int64(1), "old"
			if describes.Add(1) > 1 {
				version, name = 2, "renamed"
			}
			columns := []string{testfixture.FakeColumn(1, name, "u8", false, false, testfixture.RespNull),
				testfixture.FakeColumn(2, "ignored", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(3, "text", "text(16)", false, false, testfixture.RespNull)}
			description := strings.Replace(describeReply("world", version, columns), "%6\r\n", "%10\r\n", 1) +
				testfixture.RespBulk("epoch") + testfixture.RespBulk(testfixture.WatchEpoch) + testfixture.RespBulk("revision") + testfixture.RespInt(10) +
				testfixture.RespBulk("dims") + testfixture.RespInt(2) + testfixture.RespBulk("chunk_columns") + testfixture.RespArray(testfixture.FakeColumn(4, "owner", "u8", false, false, testfixture.RespNull))
			writeRaw(cn, description)
		case "WATCH":
			// The new schema is available only through DESCRIBE. Its column
			// name changed while the projection's stable IDs and order did not.
			writeRaw(cn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(10))+
				testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(2),
					testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, testfixture.RespArray(testfixture.RespBulk("selected"), testfixture.RespInt(7)))),
					testfixture.RespNull, testfixture.RespNull, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(9))))))
		case "UNWATCH":
			writeSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, server, nil)
	w, err := c.Watch(ctx, "world", WatchOptions{Columns: []string{"text", "old"}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	event, err := w.Next(ctx)
	change, ok := event.(*ChangeEvent)
	if err != nil || !ok || len(change.Blocks) != 1 || len(change.ChunkChanges) != 1 ||
		!reflect.DeepEqual(change.Blocks[0].After, Record{"text": "selected", "renamed": uint64(7)}) ||
		!reflect.DeepEqual(change.ChunkChanges[0].After, Record{"owner": uint64(9)}) || describes.Load() != 2 {
		t.Fatal("renamed projection fallback", event, err, describes.Load())
	}
}

func TestWatchProjectionEpochBinding(t *testing.T) {
	for _, mode := range []string{"start_race", "resync", "schema_then_rename", "unprojected_schema_add"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			announced := strings.Contains(mode, "schema")
			projected := mode != "unprojected_schema_add"
			var describes atomic.Int32
			newEpoch := replacementWatchEpoch
			if !projected {
				newEpoch = testfixture.WatchEpoch
			}
			version := int64(1)
			if announced {
				version = 2
			}
			server := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
				switch verbOf(command) {
				case "DESCRIBE":
					epoch, schemaVersion := testfixture.WatchEpoch, int64(1)
					columns := []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespNull)}
					if describes.Add(1) > 1 {
						epoch, schemaVersion = newEpoch, version
						name := "id"
						if announced {
							name = "renamed"
						}
						columns = []string{testfixture.FakeColumn(1, "unused", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(2, name, "u8", false, false, testfixture.RespNull)}
						if !projected {
							columns = []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(2, "added", "u8", false, false, testfixture.RespNull)}
						}
					}
					description := strings.Replace(describeReply("world", schemaVersion, columns), "%6\r\n", "%10\r\n", 1) +
						testfixture.RespBulk("epoch") + testfixture.RespBulk(epoch) + testfixture.RespBulk("revision") + testfixture.RespInt(10) +
						testfixture.RespBulk("dims") + testfixture.RespInt(2) + testfixture.RespBulk("chunk_columns") + testfixture.RespArray()
					writeRaw(cn, description)
				case "WATCH":
					startEpoch := newEpoch
					if mode == "resync" {
						startEpoch = testfixture.WatchEpoch
					}
					frames := testfixture.RespMap("epoch", testfixture.RespBulk(startEpoch), "revision", testfixture.RespInt(10))
					if mode == "resync" {
						frames += testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(newEpoch), testfixture.RespInt(10), testfixture.RespNull, testfixture.RespNull)
					}
					if announced {
						id := int64(2)
						if !projected {
							id = 1
						}
						frames += testfixture.WatchSchemaPush(newEpoch, 10, 1, testfixture.FakeColumn(id, "id", "u8", false, false, testfixture.RespNull))
					}
					row := testfixture.RespArray(testfixture.RespInt(7))
					if !projected {
						row = testfixture.RespArray(testfixture.RespInt(7), testfixture.RespInt(9))
					}
					frames += testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(newEpoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(version),
						testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, row)), testfixture.RespNull, testfixture.RespNull, testfixture.RespArray())
					writeRaw(cn, frames)
				case "UNWATCH":
					writeSimple(cn, "OK")
				}
			}))
			c := newTestClient(t, server, nil)
			var names []string
			if projected {
				names = []string{"id"}
			}
			w, err := c.Watch(ctx, "world", WatchOptions{Columns: names})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if projected {
				names[0] = "unused"
			}
			if mode == "resync" || announced {
				event, err := w.Next(ctx)
				if err != nil || event.GetPosition().Epoch != newEpoch {
					t.Fatal("new epoch announcement", event, err)
				}
				if announced {
					schema, ok := event.(*SchemaEvent)
					if !ok || len(schema.Columns) != 1 {
						t.Fatal("projected schema", event)
					}
					schema.Columns[0].ID = 99
					schema.Columns[0].Name = "caller mutation"
				} else if _, ok := event.(*ResyncEvent); !ok {
					t.Fatal("resync", event)
				}
			}
			event, err := w.Next(ctx)
			change, ok := event.(*ChangeEvent)
			want := Record{"id": uint64(7)}
			if announced && projected {
				want = Record{"renamed": uint64(7)}
			} else if !projected {
				want["added"] = uint64(9)
			}
			if err != nil || !ok || len(change.Blocks) != 1 || !reflect.DeepEqual(change.Blocks[0].After, want) || describes.Load() != 2 {
				t.Fatal("epoch-owned projection", event, err, describes.Load())
			}
		})
	}
}

func TestWatchProjectionKeepsIDsAcrossDescribes(t *testing.T) {
	for _, mode := range []string{"start_race", "legacy_describe"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			legacy := mode == "legacy_describe"
			streamEpoch := replacementWatchEpoch
			if legacy {
				streamEpoch = testfixture.WatchEpoch
			}
			var describes atomic.Int32
			server := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
				switch verbOf(command) {
				case "DESCRIBE":
					// start_race: the seed is from the replaced epoch, then the
					// stream epoch is described twice, the second time after a rename.
					// legacy_describe: no DESCRIBE reply carries an epoch.
					epoch, version := testfixture.WatchEpoch, int64(1)
					columns := []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespNull)}
					switch describes.Add(1) {
					case 2:
						epoch = replacementWatchEpoch
						columns = []string{testfixture.FakeColumn(1, "unused", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(2, "id", "u8", false, false, testfixture.RespNull)}
					case 3:
						epoch, version = replacementWatchEpoch, 2
						columns = []string{testfixture.FakeColumn(1, "unused", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(2, "renamed", "u8", false, false, testfixture.RespNull)}
					}
					if legacy {
						if describes.Load() > 1 {
							version = 2
							columns = []string{testfixture.FakeColumn(1, "renamed", "u8", false, false, testfixture.RespNull)}
						}
						writeRaw(cn, describeReply("world", version, columns))
						return
					}
					writeRaw(cn, strings.Replace(describeReply("world", version, columns), "%6\r\n", "%10\r\n", 1)+
						testfixture.RespBulk("epoch")+testfixture.RespBulk(epoch)+testfixture.RespBulk("revision")+testfixture.RespInt(10)+
						testfixture.RespBulk("dims")+testfixture.RespInt(2)+testfixture.RespBulk("chunk_columns")+testfixture.RespArray())
				case "WATCH":
					// No schema push binds the IDs; only DESCRIBE supplies them.
					change := func(revision, version, value int64) string {
						return testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(streamEpoch), testfixture.RespInt(revision), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(version),
							testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(value)))), testfixture.RespNull, testfixture.RespNull, testfixture.RespArray())
					}
					frames := testfixture.RespMap("epoch", testfixture.RespBulk(streamEpoch), "revision", testfixture.RespInt(10))
					if !legacy {
						frames += change(11, 1, 7)
					}
					writeRaw(cn, frames+change(12, 2, 8))
				case "UNWATCH":
					writeSimple(cn, "OK")
				}
			}))
			c := newTestClient(t, server, nil)
			w, err := c.Watch(ctx, "world", WatchOptions{Columns: []string{"id"}})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			wants := []Record{{"id": uint64(7)}, {"renamed": uint64(8)}}
			if legacy {
				wants = wants[1:]
			}
			for _, want := range wants {
				event, err := w.Next(ctx)
				change, ok := event.(*ChangeEvent)
				if err != nil || !ok || len(change.Blocks) != 1 || !reflect.DeepEqual(change.Blocks[0].After, want) {
					t.Fatal("projection after DESCRIBE", want, event, err)
				}
			}
			if want := int32(len(wants) + 1); describes.Load() != want {
				t.Fatal("DESCRIBE count", describes.Load(), want)
			}
		})
	}
}

func slotReply(acked, retained string) string {
	return testfixture.RespMap("table", testfixture.RespBulk("world"), "name", testfixture.RespBulk("consumer"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch), "acked", acked, "retained_bytes", retained, "lost", testfixture.RespBool(true))
}

func TestSlotsStatementsAndTypes(t *testing.T) {
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		if strings.HasPrefix(command, "SHOW SLOTS") {
			writeRaw(cn, testfixture.RespArray(slotReply(":18446744073709551615\r\n", ":18446744073709551615\r\n")))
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
		if err != nil || !reflect.DeepEqual(got, []Slot{{Table: "world", Name: "consumer", Epoch: testfixture.WatchEpoch, Acked: math.MaxUint64, RetainedBytes: math.MaxUint64, Lost: true}}) {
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
	for _, frame := range []string{testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(1)), testfixture.RespArray(testfixture.RespMap()), testfixture.RespArray(slotReply(testfixture.RespInt(-1), testfixture.RespInt(1))), testfixture.RespArray(slotReply(testfixture.RespBulk("1"), testfixture.RespInt(1))), testfixture.RespArray(slotReply(testfixture.RespInt(1), testfixture.RespInt(-1))), testfixture.RespArray(testfixture.RespMap("table", testfixture.RespBulk("world"), "table", testfixture.RespBulk("world")))} {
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
			writeRaw(cn, describeReply("world", 1, []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}))
		case "WATCH":
			commands <- command
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(2))))
		case "ACK":
			commands <- command
			if command == "ACK 11" {
				writeServerError(cn, "ERR INVALID_ARGUMENT rejected")
				writeRaw(cn, testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespNull, testfixture.RespNull))
			}
		case "UNWATCH":
			commands <- command
			writeSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer", Area: &Area{0, 0, 1, 1}, After: &Position{testfixture.WatchEpoch, 9}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if got := <-commands; got != "WATCH world SLOT 'consumer' AREA 0 0 TO 1 1 AFTER "+testfixture.WatchEpoch+" 9" {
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
	columns := []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}
	frames := testfixture.WatchSchemaPush(testfixture.WatchEpoch, 11, 1, columns...) +
		testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(2))) +
		testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespNull, testfixture.RespNull) +
		testfixture.WatchSchemaPush(testfixture.WatchEpoch, 13, 2, columns...)
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		switch verbOf(command) {
		case "DESCRIBE":
			writeRaw(cn, describeReply("world", 1, columns))
		case "WATCH":
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+frames)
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
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10)))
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

func TestSlotWatchTakeoverPendingWire(t *testing.T) {
	s := newFakeServer(t, withHello(func(_ *fakeServer, cn net.Conn, command string) {
		if verbOf(command) == "DESCRIBE" {
			writeRaw(cn, describeReply("world", 1, worldColumns))
		} else {
			writeServerError(cn, "ERR SLOT_BUSY reason=takeover_pending feed slot ownership handoff is pending")
		}
	}))
	c := newTestClient(t, s, nil)
	_, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer", Takeover: true})
	var typed *Error
	if !IsCode(err, CodeSlotBusy) || !errors.As(err, &typed) || typed.Metadata.Reason != "takeover_pending" {
		t.Fatalf("got %v, want SLOT_BUSY reason=takeover_pending", err)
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
			w := &Watch{client: c, slot: "consumer", start: Position{testfixture.WatchEpoch, 10}, delivered: Position{testfixture.WatchEpoch, 10}, controlGate: make(chan struct{}, 1), closing: make(chan struct{}), done: make(chan struct{})}
			w.ackContext, w.ackCancel = context.WithCancel(context.Background())
			defer w.ackCancel()
			w.conn = &conn{client: c, netConn: observed, writer: bufio.NewWriter(observed), writeTurn: make(chan struct{}, 1),
				watch: &watchSubscription{Watch: w, pushes: w.pushes, done: w.done}}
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
			writeRaw(cn, watchStartReply(testfixture.WatchEpoch, "(18446744073709551615\r\n"))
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
		return testfixture.RespArray(testfixture.RespMap("table", testfixture.RespBulk("world"), "name", testfixture.RespBulk("consumer"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch), "acked", testfixture.RespInt(1), "retained_bytes", testfixture.RespInt(0), "lost", testfixture.RespBool(false), "owner", owner))
	}
	for frame, want := range map[string]*string{withOwner(testfixture.RespBulk("reader")): &reader, withOwner(testfixture.RespNull): nil, testfixture.RespArray(slotReply(testfixture.RespInt(1), testfixture.RespInt(0))): nil} {
		server := newFakeServer(t, respondWith(frame))
		slots, err := newTestClient(t, server, nil).Slots(t.Context(), "")
		if err != nil || len(slots) != 1 || !reflect.DeepEqual(slots[0].Owner, want) {
			t.Fatal(frame, slots, err)
		}
	}
	for _, invalid := range []string{testfixture.RespBulk("Reader"), testfixture.RespBulk(""), testfixture.RespInt(1), testfixture.RespArray()} {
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
			writeRaw(conn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10)))
		case "ACK":
			writeRaw(conn, "-ERR RATE_LIMITED reason=statements_per_sec retry_after_ms=25 statement quota reached\r\n"+
				testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11)))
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
	if err != nil || !ok || progress.Position != (Position{testfixture.WatchEpoch, 11}) {
		t.Fatalf("progress after ACK refusal: %v, %v", event, err)
	}
	if err := w.Close(); err != nil || server.lastCommand(t) != "UNWATCH" {
		t.Fatalf("failed to unwatch on the original socket: %v", err)
	}
}

func TestWatchCloseReturnsRateLimitedUnwatch(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		switch verbOf(line) {
		case "DESCRIBE":
			writeRaw(conn, describeReply("world", 1, worldColumns))
		case "WATCH":
			writeRaw(conn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10)))
		case "UNWATCH":
			writeRaw(conn, "-ERR RATE_LIMITED reason=statements_per_sec retry_after_ms=25 statement quota reached\r\n")
		}
	}))
	c := newTestClient(t, server, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	err = w.Close()
	var refused *Error
	if !errors.As(err, &refused) || !IsCode(err, CodeRateLimited) || refused.Command != "UNWATCH" ||
		refused.Metadata.RetryAfterMS == nil || *refused.Metadata.RetryAfterMS != 25 {
		t.Fatalf("UNWATCH refusal: %+v", err)
	}
}

func foundationSchemaPush(dims int64) string {
	return testfixture.Push(testfixture.RespBulk("schema"), testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(11), "schema_version", testfixture.RespInt(2), "dims", testfixture.RespInt(dims), "columns", testfixture.RespArray(testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0)), testfixture.FakeColumn(2, "future", "new_type", false, false, testfixture.RespBulk("raw"))), "chunk_columns", testfixture.RespArray(testfixture.FakeColumn(3, "meta", "bool", false, false, testfixture.RespBool(false))), "extra", testfixture.RespArray()), testfixture.RespNull)
}

func TestFoundationFeedPrefixes(t *testing.T) {
	for _, dims := range []int64{2, 3} {
		w := &Watch{}
		schemaEvent, err := w.decode(t.Context(), readOne(t, foundationSchemaPush(dims)))
		if err != nil {
			t.Fatal(err)
		}
		se := schemaEvent.(*SchemaEvent)
		se.Columns[0].Name = "changed"
		se.ChunkColumns[0].Name = "changed"
		axes := []string{testfixture.RespInt(-1), testfixture.RespArray(testfixture.RespInt(math.MaxInt64), testfixture.RespInt(3), testfixture.RespNull)}
		chunkAxes := []string{testfixture.RespInt(-2), testfixture.RespInt(4)}
		if dims == 3 {
			axes = append(axes, testfixture.RespInt(5))
			chunkAxes = append(chunkAxes, testfixture.RespInt(6))
		}
		block := append(append([]string{}, axes...), testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(9), testfixture.RespBulk("new"), testfixture.RespNull), testfixture.RespNull)
		chunk := append(append([]string{}, chunkAxes...), testfixture.RespNull, testfixture.RespArray(testfixture.RespBool(true), testfixture.RespNull), testfixture.RespNull)
		a := []string{testfixture.RespBulk("change"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(2), testfixture.RespArray(testfixture.RespArray(block...)), testfixture.RespBulk(""), "(18446744073709551615\r\n", testfixture.RespArray(testfixture.RespArray(chunk...)), testfixture.RespNull}
		event, err := w.decode(t.Context(), readOne(t, testfixture.Push(a...)))
		if err != nil {
			t.Fatal(err)
		}
		e := event.(*ChangeEvent)
		if e.Tag == nil || len(e.Tag) != 0 || e.Txn == nil || *e.Txn != math.MaxUint64 || e.Blocks[0].After["id"] != uint64(9) || string(e.Blocks[0].After["future"].([]byte)) != "new" || e.ChunkChanges[0].After["meta"] != true {
			t.Fatal(e)
		}
		if dims == 3 && (e.Blocks[0].Z != int64(5) || e.ChunkChanges[0].CZ == nil || *e.ChunkChanges[0].CZ != 6) {
			t.Fatal(e)
		}
		frame := append(append([]string{}, chunkAxes...), "(18446744073709551615\r\n", testfixture.RespBulk("rawform"), testfixture.RespNull)
		chunks, err := w.decode(t.Context(), readOne(t, testfixture.Push(testfixture.RespBulk("chunks"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(13), testfixture.RespInt(124), testfixture.RespBulk("writer"), testfixture.RespInt(2), testfixture.RespArray(testfixture.RespArray(frame...)), testfixture.RespNull, testfixture.RespNull, testfixture.RespNull)))
		if err != nil || string(chunks.(*ChunksEvent).Chunks[0].Form) != "rawform" || chunks.(*ChunksEvent).Chunks[0].Version != math.MaxUint64 {
			t.Fatal(chunks, err)
		}
		for index, wire := range map[int]string{3: testfixture.RespBulk("bad"), 4: testfixture.RespInt(1), 5: testfixture.RespNull, 6: testfixture.RespNull, 7: testfixture.RespInt(1), 8: testfixture.RespBulk("id"), 9: testfixture.RespNull} {
			invalid := append([]string{}, a...)
			invalid[index] = wire
			if _, err := w.decode(t.Context(), readOne(t, testfixture.Push(invalid...))); !errors.Is(err, ErrProtocol) {
				t.Fatal(index, err)
			}
		}
	}
	w := &Watch{}
	catalog, err := w.decode(t.Context(), readOne(t, testfixture.Push(
		testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(14),
		testfixture.RespInt(125), testfixture.RespNull, testfixture.RespArray(testfixture.RespMap(
			"kind", testfixture.RespBulk("table"), "action", testfixture.RespBulk("create"),
			"name", testfixture.RespBulk("world"), "table", testfixture.RespNull,
			"data", testfixture.RespMap("future", testfixture.RespNull), "extra", testfixture.RespNull,
		)),
		"(18446744073709551615\r\n", testfixture.RespBool(true), testfixture.RespNull,
	)))
	if err != nil {
		t.Fatal(catalog, err)
	}
	ce := catalog.(*CatalogEvent)
	if ce.Txn == nil || *ce.Txn != math.MaxUint64 || !ce.Whole {
		t.Fatalf("catalog prefix: %+v", ce)
	}
	for _, wire := range []string{testfixture.RespInt(-1), "(18446744073709551616\r\n", testfixture.RespBulk("1")} {
		if _, err := nullableUint64(readOne(t, wire)); !errors.Is(err, ErrProtocol) {
			t.Fatal(wire, err)
		}
	}
	resync, err := w.decode(t.Context(), readOne(t, testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(15), testfixture.RespBulk(testfixture.WatchEpoch), "(18446744073709551615\r\n", testfixture.RespNull)))
	if err != nil || *resync.(*ResyncEvent).ForkRevision != math.MaxUint64 {
		t.Fatal(resync, err)
	}
}

func TestFoundationProgressDeliveryAckAndFilters(t *testing.T) {
	acked := make(chan string, 4)
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, statement string) {
		switch verbOf(statement) {
		case "HELLO":
			writeRaw(conn, foundationHelloReply())
		case "DESCRIBE":
			writeRaw(conn, describeReply("world", 1, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0))}))
		case "CREATE":
			if statement != "CREATE SLOT IF NOT EXISTS 'consumer' ON world AREA -1 -2 TO 3 4 COLUMNS (id) NO BEFORE CHUNKS" {
				t.Errorf("slot: %s", statement)
			}
			writeSimple(conn, "OK")
		case "WATCH":
			if statement != "WATCH world SLOT 'consumer' COLUMNS (id) NO BEFORE CHUNKS TAKEOVER ACK TIMEOUT 1000" {
				t.Errorf("watch: %s", statement)
			}
			writeRaw(conn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(10), "extra", testfixture.RespNull)+testfixture.Push(testfixture.RespBulk("future"), testfixture.RespArray("(18446744073709551616\r\n"))+foundationSchemaPush(2)+testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespNull)+testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(13), testfixture.RespNull, testfixture.RespNull, testfixture.RespNull))
		case "ACK":
			acked <- statement
		case "UNWATCH":
			writeSimple(conn, "OK")
		}
	})
	c := newTestClient(t, server, nil)
	if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", SlotOptions{Area: &Area{-1, -2, 3, 4}, Columns: []string{"id"}, NoBefore: true, Chunks: true, IfNotExists: true}); err != nil {
		t.Fatal(err)
	}
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer", Columns: []string{"id"}, NoBefore: true, Chunks: true, Takeover: true, AckTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrProtocol) {
		t.Fatal("undelivered progress advanced ACK", err)
	}
	if _, ok := nextWatch(t, w).(*SchemaEvent); !ok {
		t.Fatal("schema")
	}
	if err := w.Ack(t.Context(), 11); !errors.Is(err, ErrProtocol) {
		t.Fatal("schema advanced ACK", err)
	}
	if nextWatch(t, w).(*ProgressEvent).Position.Revision != 12 {
		t.Fatal("progress")
	}
	if err := w.Ack(t.Context(), 12); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-acked:
		if got != "ACK 12" {
			t.Fatal(got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ACK did not reach server")
	}
	if _, ok := nextWatch(t, w).(*ResyncEvent); !ok {
		t.Fatal("resync")
	}
	if err := w.Ack(t.Context(), 13); !errors.Is(err, ErrProtocol) {
		t.Fatal("resync advanced ACK", err)
	}
	for _, opts := range []WatchOptions{{Takeover: true}, {AckTimeout: time.Second}, {Slot: "consumer", AckTimeout: -1}, {Slot: "consumer", AckTimeout: time.Nanosecond}, {Columns: []string{}}, {Columns: []string{"id", "id"}}} {
		if _, err := c.Watch(t.Context(), "world", opts); !errors.Is(err, ErrProtocol) {
			t.Fatal(opts, err)
		}
	}
}

func TestWatchSeveralAreasClause(t *testing.T) {
	clause, err := feedFilterClause("WATCH", []Area{{0, 0, 1, 1}, {4, 4, 5, 5}}, nil, nil, false, false, nil)
	if err != nil || clause != " AREA 0 0 TO 1 1, AREA 4 4 TO 5 5" {
		t.Fatalf("%q %v", clause, err)
	}
	clause, err = feedFilterClause("WATCH", nil, []Area3D{{0, 0, 0, 1, 1, 1}, {2, 2, 2, 3, 3, 3}}, []string{"a"}, true, false, nil)
	if err != nil || clause != " AREA 0 0 0 TO 1 1 1, AREA 2 2 2 TO 3 3 3 COLUMNS (a) NO BEFORE" {
		t.Fatalf("%q %v", clause, err)
	}
	if _, err := feedFilterClause("WATCH", []Area{{0, 0, 0, 0}}, []Area3D{{}}, nil, false, false, nil); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestMultiAreaSlotFiltersAndCreateWire(t *testing.T) {
	first := testfixture.RespArray(testfixture.RespInt(-2), testfixture.RespInt(0), testfixture.RespInt(-1), testfixture.RespInt(1))
	second := testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0), testfixture.RespInt(2), testfixture.RespInt(1))
	filtersWire := func(area, areas string) string {
		return testfixture.RespMap("area", area, "areas", areas, "column_ids", testfixture.RespNull, "columns", testfixture.RespNull, "no_before", testfixture.RespBool(false), "chunks", testfixture.RespBool(true))
	}
	wire := filtersWire(testfixture.RespNull, testfixture.RespArray(first, second))
	filters, err := parseSlotFilters(readOne(t, wire))
	if err != nil || filters.Area != nil || !filters.Chunks || !reflect.DeepEqual(filters.Areas, [][]int64{{-2, 0, -1, 1}, {1, 0, 2, 1}}) {
		t.Fatalf("%+v, %v", filters, err)
	}
	for _, wire := range []string{filtersWire(first, testfixture.RespArray(first, second)), filtersWire(testfixture.RespNull, testfixture.RespArray(second, first)),
		filtersWire(testfixture.RespNull, testfixture.RespArray(first, first)), filtersWire(testfixture.RespNull, testfixture.RespArray()), filtersWire(first, testfixture.RespNull)} {
		if _, err := parseSlotFilters(readOne(t, wire)); !errors.Is(err, ErrProtocol) {
			t.Fatal("accepted invalid areas", err)
		}
	}
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, _ string) { writeSimple(conn, "OK") }))
	c := newTestClient(t, server, nil)
	opts := SlotOptions{Area: &Area{-2, 0, -1, 1}, Areas: []Area{{1, 0, 2, 1}}, Chunks: true}
	if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", opts); err != nil {
		t.Fatal(err)
	}
	if got := server.lastCommand(t); got != "CREATE SLOT 'consumer' ON world AREA -2 0 TO -1 1, AREA 1 0 TO 2 1 CHUNKS" {
		t.Fatal(got)
	}
}

func TestWatchAreaReplacementDrainsOldPushAndKeepsRecoverableError(t *testing.T) {
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			writeRaw(conn, helloReplyWith(testfixture.RespNull, "watch_area_replace"))
		case "DESCRIBE world":
			writeRaw(conn, describeReply("world", 1, []string{testfixture.FakeColumn(1, "n", "u8", false, false, testfixture.RespNull)}))
		case "WATCH world AREA 0 0 TO 0 0":
			writeRaw(conn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(10)))
		case "WATCH AREA 1 0 0 TO 1 0 0":
			writeRaw(conn, "-ERR INVALID_ARGUMENT reason=invalid_argument wrong dimensions\r\n")
		case "WATCH AREA 1 0 TO 1 0, AREA 2 0 TO 2 0":
			writeRaw(conn, testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11))+
				testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(11))+
				testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12)))
		case "UNWATCH":
			writeSimple(conn, "OK")
		default:
			writeRaw(conn, "-ERR SYNTAX reason=syntax unexpected statement\r\n")
		}
	})
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	w, err := c.Watch(ctx, "world", WatchOptions{Area: &Area{0, 0, 0, 0}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.ReplaceAreas3D(ctx, Area3D{1, 0, 0, 1, 0, 0}); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	}
	type positionResult struct {
		position Position
		err      error
	}
	result := make(chan positionResult, 1)
	go func() {
		position, err := w.ReplaceAreas(ctx, Area{1, 0, 1, 0}, Area{2, 0, 2, 0})
		result <- positionResult{position, err}
	}()
	if old := nextWatch(t, w).GetPosition(); old.Revision != 11 {
		t.Fatal(old)
	}
	replaced := <-result
	if replaced.err != nil || replaced.position != (Position{testfixture.WatchEpoch, 11}) {
		t.Fatal(replaced)
	}
	if newer := nextWatch(t, w).GetPosition(); newer.Revision != 12 {
		t.Fatal(newer)
	}
}

func TestCatalogAfterWire(t *testing.T) {
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			writeRaw(conn, helloReplyWith(testfixture.RespNull, "watch_catalog"))
		case "UNWATCH":
			writeSimple(conn, "OK")
		default:
			writeRaw(conn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", "(18446744073709551615\r\n"))
		}
	})
	c := newTestClient(t, server, nil)
	position := Position{testfixture.WatchEpoch, math.MaxUint64}
	w, err := c.WatchCatalogAfter(t.Context(), position)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.Start() != position || server.lastCommand(t) != "WATCH CATALOG AFTER "+testfixture.WatchEpoch+" 18446744073709551615" {
		t.Fatalf("start=%+v, command=%q", w.Start(), server.lastCommand(t))
	}
}

func TestPublishRequestAndMessagesPushes(t *testing.T) {
	payload := []byte{0, '\r', '\n', 255}
	header := []string{testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray(), testfixture.RespNull, testfixture.RespNull}
	messages := testfixture.RespArray(testfixture.RespArray(testfixture.RespBulk("world.changes"), testfixture.RespBulk(string(payload))), testfixture.RespArray(testfixture.RespBulk("_empty"), testfixture.RespBulk("")))
	change := testfixture.Push(append([]string{testfixture.RespBulk("change")}, append(header, testfixture.RespArray(), messages)...)...)
	chunks := testfixture.Push(append([]string{testfixture.RespBulk("chunks")}, append(header, messages)...)...)
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch commandOf(line) {
		case "HELLO":
			writeRaw(conn, helloReplyWith(testfixture.RespNull, "messages"))
		case "DESCRIBE":
			writeRaw(conn, describeReply("world", 1, []string{testfixture.FakeColumn(1, "n", "u8", false, false, testfixture.RespNull)}))
		case "WATCH":
			writeRaw(conn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(10))+change+chunks)
		case "UNWATCH":
			writeSimple(conn, "OK")
		default:
			writeRaw(conn, testfixture.RespInt(2))
		}
	})
	c := newTestClient(t, server, nil)
	if _, err := c.SetBlock(t.Context(), "world", 0, 0, Record{"n": 3}, If("n = $1"), WithArgs(Arg{"n", 2}), WithPublish("world.changes", payload)); err != nil {
		t.Fatal(err)
	}
	if got := server.lastCommand(t); got != "SET BLOCK 0 0 IN world n = $2 IF n = $1 PUBLISH 'world.changes' $3" {
		t.Fatal(got)
	}
	if params := server.lastParams(t); !reflect.DeepEqual(params, [][]byte{{2, 0, 0, 0, 0, 0, 0, 0}, {3, 0, 0, 0, 0, 0, 0, 0}, payload}) {
		t.Fatal(params)
	}

	if _, err := c.DeleteBlock(t.Context(), "world", 0, 0, WithPublish("_empty", []byte{})); err != nil {
		t.Fatal(err)
	}
	if params := server.lastParams(t); server.lastCommand(t) != "DELETE BLOCK 0 0 FROM world PUBLISH '_empty' $1" ||
		len(params) != 1 || params[0] == nil || len(params[0]) != 0 {
		t.Fatal(server.lastCommand(t), params)
	}
	schema, err := c.Schema(t.Context(), "world")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetChunk(t.Context(), "world", 0, 0, NewChunk(schema), WithPublish("world.changes", payload)); err != nil {
		t.Fatal(err)
	}
	if params := server.lastParams(t); server.lastCommand(t) != "SET CHUNK 0 0 IN world $1 PUBLISH 'world.changes' $2" ||
		len(params) != 2 || !bytes.HasPrefix(params[0], []byte("CKCF")) || !bytes.Equal(params[1], payload) {
		t.Fatal(server.lastCommand(t), params)
	}

	watch, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	for _, got := range [][]Message{nextWatch(t, watch).(*ChangeEvent).Messages, nextWatch(t, watch).(*ChunksEvent).Messages} {
		if len(got) != 2 || got[0].Channel != "world.changes" || !bytes.Equal(got[0].Payload, payload) || got[1].Payload == nil || len(got[1].Payload) != 0 {
			t.Fatal(got)
		}
	}
	bad := readOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespBulk("bad channel"), testfixture.RespNull)))
	if _, err := parseMessages(bad); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

// RelayPendingChunksForTest checks the ACK bound before Next delivers a native push.
func RelayPendingChunksForTest(t *testing.T, ctx context.Context, w *Watch, revision uint64) <-chan struct{} {
	t.Helper()
	// Receive a fully parsed native wire reply before Next returns it to
	// the application. This test-only relay uses the existing channel;
	// no decoder/socket hook or replacement server frame is installed.
	var pending Reply
	pendingChunks := false
	for !pendingChunks {
		select {
		case reply := <-w.pushes:
			event, err := w.decode(ctx, reply)
			if err != nil {
				t.Fatal("decode pending native CHUNKS", err)
			}
			switch e := event.(type) {
			case *SchemaEvent:
				if e.Version != 1 || e.Position.Epoch != w.Start().Epoch || e.Position.Revision > revision {
					t.Fatal("pending CHUNKS schema", e)
				}
			case *ChunksEvent:
				if e.Position != (Position{Epoch: w.Start().Epoch, Revision: revision}) || len(e.Chunks) != 1 {
					t.Fatal("pending native CHUNKS", e)
				}
				pending = reply
				pendingChunks = true
			default:
				t.Fatalf("waiting for pending native CHUNKS: %#v", event)
			}
		case <-w.done:
			t.Fatal("pending native CHUNKS ended", w.conn.terminalError())
		case <-ctx.Done():
			t.Fatal("waiting for pending native CHUNKS", ctx.Err())
		}
	}
	if err := w.Ack(ctx, revision); !errors.Is(err, ErrProtocol) {
		t.Fatal("decoded but not application-delivered CHUNKS allowed ACK", err)
	}
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		select {
		case w.pushes <- pending:
		case <-ctx.Done():
		case <-w.closing:
		}
	}()
	return relayDone
}
