package chunkdb

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"math"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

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

func TestWatchDrainedSchemaHistoryIsBounded(t *testing.T) {
	w := &Watch{pushes: make(chan Reply, 1), nextGate: make(chan struct{}, 1), closing: make(chan struct{}), done: make(chan struct{})}
	for version := int64(1); version <= 100; version++ {
		name := "column" + strconv.FormatInt(version, 10)
		column := testfixture.FakeColumn(1, name, "u8", false, false, testfixture.RespNull)
		w.pushes <- fakeserver.ReadOne(t, testfixture.WatchSchemaPush(testfixture.WatchEpoch, version, version, column))
		if got := nextWatch(t, w).(*SchemaEvent); got.Columns[0].Name != name {
			t.Fatal(got)
		}
		w.pushes <- fakeserver.ReadOne(t, testfixture.ChangePush(version, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(5))))
		if got := nextWatch(t, w).(*ChangeEvent); got.Blocks[0].After[name] != uint64(5) {
			t.Fatal(got)
		}
		if len(w.schemaDetails) > watchSchemaHistory || len(w.schemaOrder) > watchSchemaHistory {
			t.Fatal("retained layouts", len(w.schemaDetails), len(w.schemaOrder))
		}
	}
	if w.schemaDetails[watchSchemaKey{testfixture.WatchEpoch, 1}] != nil {
		t.Fatal("retained first layout")
	}
}

func TestEvictedWatchLayoutNeedsMatchingDescribe(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, line string) {
		if line != "DESCRIBE world" {
			t.Error(line)
		}
		fakeserver.WriteRaw(cn, fakeserver.EpochDescription(testfixture.WatchEpoch, 1, "original"))
	}))
	c := newTestClient(t, server, nil)
	w := c.newWatch("world", "", "")
	defer w.client.Close()
	defer w.ackCancel()
	for version := uint64(1); version <= watchSchemaHistory+2; version++ {
		w.cacheSchema(&Schema{Epoch: testfixture.WatchEpoch, Version: version})
	}
	restored, err := w.eventSchema(t.Context(), testfixture.WatchEpoch, 1)
	if err != nil || len(restored.Columns) != 1 || restored.Columns[0].Name != "original" || len(w.schemaDetails) != watchSchemaHistory {
		t.Fatal(restored, err)
	}
	if _, err := w.eventSchema(t.Context(), testfixture.WatchEpoch, 2); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestWatchRejectsLegacyPushShapes(t *testing.T) {
	for _, wire := range []string{
		testfixture.Push(testfixture.RespBulk("schema"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(1), testfixture.RespArray(fakeserver.WorldColumns...)),
		testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray()),
		testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11)),
	} {
		w := &Watch{}
		if event, err := w.decode(t.Context(), fakeserver.ReadOne(t, wire)); event != nil || !errors.Is(err, ErrProtocol) {
			t.Fatalf("legacy push: %v, %v", event, err)
		}
	}
}

func TestCatalogCompletenessLegacyAndMalformed(t *testing.T) {
	legacy := []string{testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch),
		testfixture.RespInt(6), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespArray(), testfixture.RespNull}
	w := &Watch{catalog: true}
	event, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.Push(legacy...)))
	if err != nil || event.(*CatalogEvent).Whole {
		t.Fatal(event, err)
	}
	for _, invalid := range []string{testfixture.RespNull, testfixture.RespInt(1)} {
		event, err = w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.Push(append(legacy, invalid)...)))
		if event != nil || !errors.Is(err, ErrProtocol) {
			t.Fatalf("whole field %q: %v, %v", invalid, event, err)
		}
	}
}

const replacementWatchEpoch = "fedcba9876543210fedcba9876543210"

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
			server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
				switch fakeserver.VerbOf(command) {
				case "DESCRIBE":
					if describes.Add(1) == 1 {
						fakeserver.WriteRaw(cn, fakeserver.EpochDescription(test.seedEpoch, 1, test.seedColumn))
						close(described)
					} else {
						select {
						case <-attach:
							fakeserver.WriteRaw(cn, fakeserver.EpochDescription(test.fallbackEpoch, test.fallbackVersion, "new"))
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
						fakeserver.WriteRaw(cn, testfixture.RespMap("epoch", testfixture.RespBulk(replacementWatchEpoch), "revision", testfixture.RespInt(10))+testfixture.EpochChange(replacementWatchEpoch))
					case <-ctx.Done():
					}
				case "UNWATCH":
					fakeserver.WriteSimple(cn, "OK")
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
		event, err := w.decode(t.Context(), fakeserver.ReadOne(t, frame))
		if err != nil {
			t.Fatal(err)
		}
		event.(*SchemaEvent).Columns[0].Name = "caller mutation"
	}
	for _, owner := range owners {
		event, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.EpochChange(owner.epoch)))
		if err != nil || !reflect.DeepEqual(event.(*ChangeEvent).Blocks[0].After, Record{owner.column: uint64(7)}) {
			t.Fatal("schema push overwrote another epoch or retained caller alias", owner, event, err)
		}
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

func TestFoundationFeedPrefixes(t *testing.T) {
	for _, dims := range []int64{2, 3} {
		w := &Watch{}
		schemaEvent, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.FoundationSchemaPush(dims)))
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
		event, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.Push(a...)))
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
		chunks, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.Push(testfixture.RespBulk("chunks"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(13), testfixture.RespInt(124), testfixture.RespBulk("writer"), testfixture.RespInt(2), testfixture.RespArray(testfixture.RespArray(frame...)), testfixture.RespNull, testfixture.RespNull, testfixture.RespNull)))
		if err != nil || string(chunks.(*ChunksEvent).Chunks[0].Form) != "rawform" || chunks.(*ChunksEvent).Chunks[0].Version != math.MaxUint64 {
			t.Fatal(chunks, err)
		}
		for index, wire := range map[int]string{3: testfixture.RespBulk("bad"), 4: testfixture.RespInt(1), 5: testfixture.RespNull, 6: testfixture.RespNull, 7: testfixture.RespInt(1), 8: testfixture.RespBulk("id"), 9: testfixture.RespNull} {
			invalid := append([]string{}, a...)
			invalid[index] = wire
			if _, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.Push(invalid...))); !errors.Is(err, ErrProtocol) {
				t.Fatal(index, err)
			}
		}
	}
	w := &Watch{}
	catalog, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.Push(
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
		if _, err := nullableUint64(fakeserver.ReadOne(t, wire)); !errors.Is(err, ErrProtocol) {
			t.Fatal(wire, err)
		}
	}
	resync, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(15), testfixture.RespBulk(testfixture.WatchEpoch), "(18446744073709551615\r\n", testfixture.RespNull)))
	if err != nil || *resync.(*ResyncEvent).ForkRevision != math.MaxUint64 {
		t.Fatal(resync, err)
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
	filters, err := parseSlotFilters(fakeserver.ReadOne(t, wire))
	if err != nil || filters.Area != nil || !filters.Chunks || !reflect.DeepEqual(filters.Areas, [][]int64{{-2, 0, -1, 1}, {1, 0, 2, 1}}) {
		t.Fatalf("%+v, %v", filters, err)
	}
	for _, wire := range []string{filtersWire(first, testfixture.RespArray(first, second)), filtersWire(testfixture.RespNull, testfixture.RespArray(second, first)),
		filtersWire(testfixture.RespNull, testfixture.RespArray(first, first)), filtersWire(testfixture.RespNull, testfixture.RespArray()), filtersWire(first, testfixture.RespNull)} {
		if _, err := parseSlotFilters(fakeserver.ReadOne(t, wire)); !errors.Is(err, ErrProtocol) {
			t.Fatal("accepted invalid areas", err)
		}
	}
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, _ string) { fakeserver.WriteSimple(conn, "OK") }))
	c := newTestClient(t, server, nil)
	opts := SlotOptions{Area: &Area{-2, 0, -1, 1}, Areas: []Area{{1, 0, 2, 1}}, Chunks: true}
	if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", opts); err != nil {
		t.Fatal(err)
	}
	if got := server.LastCommand(t); got != "CREATE SLOT 'consumer' ON world AREA -2 0 TO -1 1, AREA 1 0 TO 2 1 CHUNKS" {
		t.Fatal(got)
	}
}

func TestPublishRequestAndMessagesPushes(t *testing.T) {
	payload := []byte{0, '\r', '\n', 255}
	header := []string{testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray(), testfixture.RespNull, testfixture.RespNull}
	messages := testfixture.RespArray(testfixture.RespArray(testfixture.RespBulk("world.changes"), testfixture.RespBulk(string(payload))), testfixture.RespArray(testfixture.RespBulk("_empty"), testfixture.RespBulk("")))
	change := testfixture.Push(append([]string{testfixture.RespBulk("change")}, append(header, testfixture.RespArray(), messages)...)...)
	chunks := testfixture.Push(append([]string{testfixture.RespBulk("chunks")}, append(header, messages)...)...)
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch routing.Command(line) {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "messages"))
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", 1, []string{testfixture.FakeColumn(1, "n", "u8", false, false, testfixture.RespNull)}))
		case "WATCH":
			fakeserver.WriteRaw(conn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(10))+change+chunks)
		case "UNWATCH":
			fakeserver.WriteSimple(conn, "OK")
		default:
			fakeserver.WriteRaw(conn, testfixture.RespInt(2))
		}
	})
	c := newTestClient(t, server, nil)
	if _, err := c.SetBlock(t.Context(), "world", 0, 0, Record{"n": 3}, If("n = $1"), WithArgs(Arg{"n", 2}), WithPublish("world.changes", payload)); err != nil {
		t.Fatal(err)
	}
	if got := server.LastCommand(t); got != "SET BLOCK 0 0 IN world n = $2 IF n = $1 PUBLISH 'world.changes' $3" {
		t.Fatal(got)
	}
	if params := server.LastParams(t); !reflect.DeepEqual(params, [][]byte{{2, 0, 0, 0, 0, 0, 0, 0}, {3, 0, 0, 0, 0, 0, 0, 0}, payload}) {
		t.Fatal(params)
	}

	if _, err := c.DeleteBlock(t.Context(), "world", 0, 0, WithPublish("_empty", []byte{})); err != nil {
		t.Fatal(err)
	}
	if params := server.LastParams(t); server.LastCommand(t) != "DELETE BLOCK 0 0 FROM world PUBLISH '_empty' $1" ||
		len(params) != 1 || params[0] == nil || len(params[0]) != 0 {
		t.Fatal(server.LastCommand(t), params)
	}
	schema, err := c.Schema(t.Context(), "world")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetChunk(t.Context(), "world", 0, 0, NewChunk(schema), WithPublish("world.changes", payload)); err != nil {
		t.Fatal(err)
	}
	if params := server.LastParams(t); server.LastCommand(t) != "SET CHUNK 0 0 IN world $1 PUBLISH 'world.changes' $2" ||
		len(params) != 2 || !bytes.HasPrefix(params[0], []byte("CKCF")) || !bytes.Equal(params[1], payload) {
		t.Fatal(server.LastCommand(t), params)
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
	bad := fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespBulk("bad channel"), testfixture.RespNull)))
	if _, err := parseMessages(bad); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestWatchNextCancellationThenResume(t *testing.T) {
	ready := make(chan net.Conn, 1)
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "DESCRIBE":
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		case "WATCH":
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10)))
			ready <- cn
		case "UNWATCH":
			fakeserver.WriteSimple(cn, "OK")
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
	fakeserver.WriteRaw(cn, testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespNull, testfixture.RespNull))
	if nextWatch(t, w).(*ResyncEvent).Position.Revision != 11 {
		t.Fatal("cancelled wait consumed event")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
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
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "DESCRIBE":
			mu.Lock()
			describes++
			n := describes
			mu.Unlock()
			if n == 2 {
				close(looking)
				<-release
			}
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", int64(n), col))
		case "WATCH":
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+testfixture.ChangePush(2, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(-4))))
		case "UNWATCH":
			fakeserver.WriteSimple(cn, "OK")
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

func TestWatchEpochUnknownAfterResync(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var describes atomic.Int32
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "DESCRIBE":
			describes.Add(1)
			fakeserver.WriteRaw(cn, fakeserver.EpochDescription(replacementWatchEpoch, 1, "new"))
		case "WATCH":
			fakeserver.WriteRaw(cn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(5))+
				testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(replacementWatchEpoch), testfixture.RespInt(10), testfixture.RespNull, testfixture.RespNull)+testfixture.EpochChange(replacementWatchEpoch))
		case "UNWATCH":
			fakeserver.WriteSimple(cn, "OK")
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

func TestFoundationChunksApplicationDeliveryAck(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	c, err := NewClient(Options{})
	if err != nil {
		t.Fatal(err)
	}
	w := &Watch{client: c, slot: "consumer", start: Position{testfixture.WatchEpoch, 10}, delivered: Position{testfixture.WatchEpoch, 10}, pushes: make(chan Reply, 5), closing: make(chan struct{}), done: make(chan struct{}), nextGate: make(chan struct{}, 1), controlGate: make(chan struct{}, 1)}
	w.cacheSchema(&Schema{Epoch: testfixture.WatchEpoch, Version: 1, Dims: 2, Columns: []Column{{ID: 1, Name: "id", Type: TypeUint(8)}}})
	w.ackContext, w.ackCancel = context.WithCancel(context.Background())
	defer w.ackCancel()
	w.conn = &conn{client: c, netConn: left, writer: bufio.NewWriter(left), writeTurn: make(chan struct{}, 1)}
	frames := []string{
		testfixture.Push(testfixture.RespBulk("chunks"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(11), testfixture.RespBulk("form"), testfixture.RespNull)), testfixture.RespNull, testfixture.RespNull, testfixture.RespNull),
		testfixture.Push(testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespArray(), testfixture.RespNull),
		testfixture.FoundationSchemaPush(2),
		testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(14), testfixture.RespNull, testfixture.RespNull),
		testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(15)),
	}
	for _, frame := range frames {
		w.pushes <- fakeserver.ReadOne(t, frame)
	}
	if len(w.pushes) != 5 {
		t.Fatal("fixture did not queue decoded events")
	}
	if err := w.Ack(t.Context(), 11); !errors.Is(err, ErrProtocol) {
		t.Fatal("queued CHUNKS advanced ACK", err)
	}
	if _, ok := nextWatch(t, w).(*ChunksEvent); !ok {
		t.Fatal("expected chunks")
	}
	lines := make(chan string, 2)
	go func() {
		reader := bufio.NewReader(right)
		for range 2 {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			lines <- line
		}
	}()
	if err := w.Ack(t.Context(), 11); err != nil {
		t.Fatal(err)
	}
	select {
	case line := <-lines:
		if line != "ACK 11\r\n" {
			t.Fatal(line)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("delivered CHUNKS ACK not received")
	}
	if _, ok := nextWatch(t, w).(*CatalogEvent); !ok {
		t.Fatal("catalog")
	}
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrProtocol) {
		t.Fatal("reserved catalog advanced ACK", err)
	}
	if _, ok := nextWatch(t, w).(*SchemaEvent); !ok {
		t.Fatal("schema")
	}
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrProtocol) {
		t.Fatal("schema advanced ACK", err)
	}
	if _, ok := nextWatch(t, w).(*ResyncEvent); !ok {
		t.Fatal("resync")
	}
	if err := w.Ack(t.Context(), 14); !errors.Is(err, ErrProtocol) {
		t.Fatal("resync advanced ACK", err)
	}
	nextWatch(t, w)
	if err := w.Ack(t.Context(), 15); err != nil {
		t.Fatal(err)
	}
	select {
	case line := <-lines:
		if line != "ACK 15\r\n" {
			t.Fatal(line)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("delivered progress ACK not received")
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
