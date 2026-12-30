package chunkdb_test

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"net"
	"regexp"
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

var areaFeatures = []string{"scan_area", "watch_area_replace", "feed_progress"}

type areaPoint [3]int64

// areaRow is the state of a chunk. A nil id means that it is empty.
type areaRow struct {
	version int64
	id      *uint64
}

type areaWatcher struct {
	conn   net.Conn
	boxes  [][2]areaPoint
	column string
	// ready is false until WATCH is answered. early keeps the pushes until then.
	ready bool
	early []string
}

// areaWorld is one table with WATCH CHUNKS and SCAN CHUNKS. Each commit
// reaches the open watches at once, or with hold when flush releases it.
type areaWorld struct {
	t      *testing.T
	server *fakeserver.Server
	dims   int

	mu       sync.Mutex
	epoch    string
	revision int64
	version  int64
	names    []string
	features []string
	chunks   map[areaPoint]areaRow
	watchers []*areaWatcher
	hold     bool
	held     []func()
	// before runs before a statement is handled. A text replaces the reply,
	// and "-" sends none. after runs when the reply is ready.
	before func(line string, conn net.Conn) string
	after  func(line string)
}

func newAreaWorld(t *testing.T, dims int) *areaWorld {
	t.Helper()
	return &areaWorld{t: t, dims: dims, epoch: strings.Repeat("a", 32), revision: 10, version: 1,
		names: []string{"id", "h"}, features: areaFeatures, chunks: map[areaPoint]areaRow{}}
}

func startAreaWorld(t *testing.T, dims int) *areaWorld {
	t.Helper()
	w := newAreaWorld(t, dims)
	w.server = fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		if strings.HasPrefix(line, "HELLO") {
			w.mu.Lock()
			features := w.features
			w.mu.Unlock()
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, features...))
			return
		}
		w.answer(conn, line)
	})
	return w
}

func (w *areaWorld) hooks(before func(string, net.Conn) string, after func(string)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.before, w.after = before, after
}

func (w *areaWorld) answer(conn net.Conn, line string) {
	w.mu.Lock()
	before := w.before
	w.mu.Unlock()
	reply := ""
	if before != nil {
		reply = before(line, conn)
	}
	if reply == "-" {
		return
	}
	if reply == "" {
		reply = w.reply(conn, line)
	}
	w.mu.Lock()
	after := w.after
	w.mu.Unlock()
	if after != nil {
		after(line)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	fakeserver.WriteRaw(conn, reply)
	for _, watcher := range w.watchers {
		if watcher.conn == conn && !watcher.ready {
			watcher.ready = true
			for _, push := range watcher.early {
				fakeserver.WriteRaw(conn, push)
			}
		}
	}
}

// once runs act at the first statement with this start.
func once(start string, act func(line string) string) func(string, net.Conn) string {
	var ran atomic.Bool
	return func(line string, _ net.Conn) string {
		if !strings.HasPrefix(line, start) || !ran.CompareAndSwap(false, true) {
			return ""
		}
		return act(line)
	}
}

func (w *areaWorld) columns(only string) []string {
	var columns []string
	for i, name := range w.names {
		if only == "" || only == name {
			columns = append(columns, testfixture.FakeColumn(int64(i+1), name, []string{"u10", "u8"}[i], false, false, testfixture.RespNull))
		}
	}
	return columns
}

func (w *areaWorld) describe() string {
	reply := fakeserver.DescribeReply("t", w.version, w.columns(""))
	if w.dims == 3 {
		two, eight := testfixture.RespInt(2), testfixture.RespInt(8)
		reply = strings.Replace(reply, testfixture.RespArray(two, two), testfixture.RespArray(two, two, two), 1)
		reply = strings.Replace(reply, testfixture.RespArray(eight, eight), testfixture.RespArray(eight, eight, eight), 1)
	}
	return fakeserver.AppendMapFields(reply, testfixture.RespMap("epoch", testfixture.RespBulk(w.epoch), "revision", testfixture.RespInt(w.revision),
		"dims", testfixture.RespInt(int64(w.dims)), "chunk_columns", testfixture.RespArray()))
}

// form has one present block. Both columns hold the id.
func (w *areaWorld) form(version int64, id uint64, column string) string {
	schema := &Schema{Table: "t", Epoch: w.epoch, Version: uint64(w.version), Dims: w.dims, ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 1,
		LargeWidth: 8, LargeHeight: 8, LargeDepth: 1, Options: TableOptions{VarMaxChunkBytes: 1 << 20}}
	if w.dims == 3 {
		schema.ChunkDepth, schema.LargeDepth = 2, 8
	}
	for i, name := range w.names {
		if column == "" || column == name {
			schema.Columns = append(schema.Columns, Column{ID: uint32(i + 1), Name: name, Type: TypeUint([]int{10, 8}[i])})
		}
	}
	chunk := NewChunk(schema)
	chunk.Present[0] = true
	for _, c := range schema.Columns {
		chunk.Columns[c.Name][0] = id
	}
	form, err := EncodeChunk(schema, chunk)
	if err != nil {
		w.t.Error(err)
		return testfixture.RespNull
	}
	if column != "" {
		binary.LittleEndian.PutUint16(form[6:], 1)
	}
	binary.LittleEndian.PutUint64(form[8:], uint64(version))
	return testfixture.RespBulk(string(form))
}

func insideArea(boxes [][2]areaPoint, point areaPoint) bool {
	return slices.ContainsFunc(boxes, func(box [2]areaPoint) bool {
		for axis, value := range point {
			if value < box[0][axis] || value > box[1][axis] {
				return false
			}
		}
		return true
	})
}

var areaClause = regexp.MustCompile(`AREA ([-\d ]+) TO ([-\d]+(?: [-\d]+)*)`)

func parseAreaPoint(text string) (point areaPoint) {
	for i, field := range strings.Fields(text) {
		point[i], _ = strconv.ParseInt(field, 10, 64)
	}
	return point
}

func parseAreas(text string) (boxes [][2]areaPoint) {
	for _, match := range areaClause.FindAllStringSubmatch(text, -1) {
		boxes = append(boxes, [2]areaPoint{parseAreaPoint(match[1]), parseAreaPoint(match[2])})
	}
	return boxes
}

func (w *areaWorld) send(frame func(*areaWatcher) string) {
	// The filter of a watch applies when the change is made, not when it arrives.
	for _, watcher := range w.watchers {
		push := frame(watcher)
		if push == "" {
			continue
		}
		write := func() {
			if watcher.ready {
				fakeserver.WriteRaw(watcher.conn, push)
			} else {
				watcher.early = append(watcher.early, push)
			}
		}
		if w.hold {
			w.held = append(w.held, write)
		} else {
			write()
		}
	}
}

func (w *areaWorld) flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.hold = false
	for _, write := range w.held {
		write()
	}
	w.held = nil
}

func (w *areaWorld) setHold(hold bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.hold = hold
}

// edit is x, y, z and an id, or -1 to empty the chunk.
type edit [4]int64

func (w *areaWorld) commit(edits ...edit) int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.revision++
	revision := w.revision
	for _, e := range edits {
		row := areaRow{version: revision}
		if e[3] >= 0 {
			id := uint64(e[3])
			row.id = &id
		}
		w.chunks[areaPoint(e[:3])] = row
	}
	w.send(func(watcher *areaWatcher) string {
		var rows []string
		for _, e := range edits {
			point := areaPoint(e[:3])
			if !insideArea(watcher.boxes, point) {
				continue
			}
			rows = append(rows, w.row(point, w.chunks[point], true, watcher.column))
		}
		if rows == nil {
			return ""
		}
		return testfixture.Push(testfixture.RespBulk("chunks"), testfixture.RespBulk(w.epoch), testfixture.RespInt(revision), testfixture.RespInt(1),
			testfixture.RespNull, testfixture.RespInt(w.version), testfixture.RespArray(rows...), testfixture.RespNull, testfixture.RespNull)
	})
	return revision
}

func (w *areaWorld) row(point areaPoint, row areaRow, withData bool, column string) string {
	var fields []string
	for _, axis := range point[:w.dims] {
		fields = append(fields, testfixture.RespInt(axis))
	}
	fields = append(fields, testfixture.RespInt(row.version))
	if withData {
		form := testfixture.RespNull
		if row.id != nil {
			form = w.form(row.version, *row.id, column)
		}
		fields = append(fields, form)
	}
	return testfixture.RespArray(fields...)
}

func (w *areaWorld) progressFrame(revision int64) string {
	return testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(w.epoch), testfixture.RespInt(revision))
}

func (w *areaWorld) progress(revision int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if revision == 0 {
		revision = w.revision
	}
	w.send(func(*areaWatcher) string { return w.progressFrame(revision) })
}

func (w *areaWorld) resync(epoch string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if epoch != "" {
		w.epoch = epoch
	}
	w.send(func(*areaWatcher) string {
		return testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(w.epoch), testfixture.RespInt(w.revision), testfixture.RespNull, testfixture.RespNull)
	})
}

// set changes chunks without telling the watches, as a server that dropped the pushes.
func (w *areaWorld) set(revision int64, rows map[areaPoint]int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.revision = revision
	for point, value := range rows {
		row := areaRow{version: revision}
		if value >= 0 {
			id := uint64(value)
			row.id = &id
		}
		w.chunks[point] = row
	}
}

// alter renames the second column, which gives the table a new schema version.
func (w *areaWorld) alter(name string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	old := w.names[1]
	w.revision++
	w.version++
	w.names = []string{w.names[0], name}
	for _, watcher := range w.watchers {
		if watcher.column == old {
			watcher.column = name
		}
	}
	w.send(func(watcher *areaWatcher) string {
		push := testfixture.WatchSchemaPush(w.epoch, w.revision, w.version, w.columns(watcher.column)...)
		return strings.Replace(push, testfixture.RespBulk("dims")+":2", testfixture.RespBulk("dims")+":"+strconv.Itoa(w.dims), 1)
	})
}

func (w *areaWorld) altered() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.version != 1
}

func (w *areaWorld) disconnect() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, watcher := range w.watchers {
		_ = watcher.conn.Close()
	}
	w.watchers = nil
}

var (
	areaWatch = regexp.MustCompile(`^WATCH t (AREA .+?)(?: COLUMNS \((\w+)\))? CHUNKS(?: AFTER ([0-9a-f]{32}) (\d+))?$`)
	areaScan  = regexp.MustCompile(`^SCAN CHUNKS FROM t (AREA [-\d ]+ TO [-\d ]+?)(?: AFTER ([-\d ]+?))?(?: SINCE (\d+))?(?: LIMIT (\d+))?( WITH DATA)?(?: COLUMNS (\w+))?$`)
)

func (w *areaWorld) reply(conn net.Conn, line string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	position := testfixture.WatchStartReply(w.epoch, testfixture.RespInt(w.revision))
	switch {
	case line == "DESCRIBE t":
		return w.describe()
	case line == "UNWATCH":
		w.watchers = slices.DeleteFunc(w.watchers, func(watcher *areaWatcher) bool { return watcher.conn == conn })
		return "+OK\r\n"
	case strings.HasPrefix(line, "WATCH AREA "):
		for _, watcher := range w.watchers {
			if watcher.conn == conn {
				watcher.boxes = parseAreas(line)
			}
		}
		return position
	}
	if match := areaWatch.FindStringSubmatch(line); match != nil {
		w.watchers = append(w.watchers, &areaWatcher{conn: conn, boxes: parseAreas(match[1]), column: match[2]})
		if match[3] != "" {
			after, _ := strconv.ParseInt(match[4], 10, 64)
			return testfixture.WatchStartReply(match[3], testfixture.RespInt(after))
		}
		return position
	}
	match := areaScan.FindStringSubmatch(line)
	if match == nil {
		return "-ERR SYNTAX unexpected statement\r\n"
	}
	boxes, limit := parseAreas(match[1]), 1024
	if match[4] != "" {
		limit, _ = strconv.Atoi(match[4])
	}
	since, _ := strconv.ParseInt(match[3], 10, 64)
	if match[6] != "" && !slices.Contains(w.names, match[6]) {
		return "-ERR INVALID_ARGUMENT unknown column\r\n"
	}
	var points []areaPoint
	for point, row := range w.chunks {
		if !insideArea(boxes, point) || (match[2] != "" && slices.Compare(point[:], ptr(parseAreaPoint(match[2]))[:]) <= 0) {
			continue
		}
		if match[3] == "" && row.id != nil || match[3] != "" && row.version > since {
			points = append(points, point)
		}
	}
	slices.SortFunc(points, func(a, b areaPoint) int { return slices.Compare(a[:], b[:]) })
	more := len(points) > limit
	var rows []string
	for _, point := range points[:min(limit, len(points))] {
		rows = append(rows, w.row(point, w.chunks[point], match[5] != "", match[6]))
	}
	return testfixture.ScanReplyAtEpoch(testfixture.RespArray(rows...), more, testfixture.RespInt(w.revision), 0, w.epoch)
}

func ptr[T any](value T) *T { return &value }

// area returns the chunks inside a box as text.
func (w *areaWorld) area(x0, x1 int64) map[string]uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string]uint64{}
	for point, row := range w.chunks {
		if row.id != nil && insideArea([][2]areaPoint{{{x0}, {x1}}}, point) {
			out[fmt.Sprint(point[:w.dims])] = *row.id
		}
	}
	return out
}

func (w *areaWorld) lines(start string) []string {
	return slices.DeleteFunc(w.server.Commands(), func(line string) bool { return !strings.HasPrefix(line, start) })
}

func areaRowOf(x0, x1 int64) Area { return Area{CX0: x0, CX1: x1} }
func areaText(x0, x1 int64) string {
	return fmt.Sprintf("AREA %d 0 TO %d 0", x0, x1)
}

func openArea(t *testing.T, w *areaWorld, opts AreaOptions) (*AreaSubscription, error) {
	t.Helper()
	client, err := ConnectURI(t.Context(), w.server.URI(""))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if opts.Area == nil && opts.Area3D == nil {
		opts.Area = ptr(areaRowOf(0, 3))
	}
	if opts.ReconnectDelay == 0 {
		opts.ReconnectDelay, opts.MaxReconnectDelay = time.Millisecond, 2*time.Millisecond
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := client.SubscribeArea(ctx, "t", opts)
	if err == nil {
		t.Cleanup(func() { _ = s.Close() })
	}
	return s, err
}

func subscribeArea(t *testing.T, w *areaWorld, opts AreaOptions) *AreaSubscription {
	t.Helper()
	s, err := openArea(t, w, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func cachedArea(t *testing.T, s *AreaSubscription) map[string]uint64 {
	t.Helper()
	out := map[string]uint64{}
	for _, cached := range s.Chunks() {
		chunk, err := cached.Decode()
		if err != nil {
			t.Fatal(err)
		}
		key := []int64{cached.CX, cached.CY}
		if cached.CZ != nil {
			key = append(key, *cached.CZ)
		}
		for _, values := range chunk.Columns {
			out[fmt.Sprint(key)] = values[0].(uint64)
		}
	}
	return out
}

// waitUntil waits for a state that the test can observe.
func waitUntil(t *testing.T, reached func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !reached(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Error("the expected state did not come")
			return
		}
	}
}

func wantArea(t *testing.T, s *AreaSubscription, want map[string]uint64) {
	t.Helper()
	if got := cachedArea(t, s); !maps.Equal(got, want) {
		t.Fatalf("cache %v, want %v", got, want)
	}
}

func nextArea[T Event](t *testing.T, s *AreaSubscription) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	event, err := s.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	typed, ok := event.(T)
	if !ok {
		t.Fatalf("got %#v, want %T", event, typed)
	}
	return typed
}

// settleArea reads events until the cache is a complete copy at the server's revision.
func settleArea(t *testing.T, s *AreaSubscription, w *areaWorld) []Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				w.progress(0)
			}
		}
	}()
	var events []Event
	for {
		w.mu.Lock()
		revision := uint64(w.revision)
		w.mu.Unlock()
		if s.Consistent() && s.Position().Revision >= revision {
			return events
		}
		event, err := s.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
}

func TestAreaSubscriptionLoadsAndFollows(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 5}, edit{1, 0, 0, 6}, edit{9, 9, 0, 7})
	w.commit(edit{1, 0, 0, -1}, edit{2, 0, 0, 8})
	s := subscribeArea(t, w, AreaOptions{})
	wantArea(t, s, map[string]uint64{"[0 0]": 5, "[2 0]": 8})
	if !s.Complete() || !s.Consistent() || s.Len() != 2 || s.Position() != (Position{Epoch: w.epoch, Revision: 12}) {
		t.Fatal(s.Complete(), s.Consistent(), s.Len(), s.Position())
	}
	first, ok := s.Chunk(0, 0)
	if !ok || first.Version != 11 || first.CZ != nil {
		t.Fatalf("%+v", first)
	}
	if _, ok := s.Chunk(1, 0); ok {
		t.Fatal("an empty chunk is cached")
	}
	if _, ok := s.Chunk3D(0, 0, 0); ok {
		t.Fatal("a flat area has no third axis")
	}

	w.commit(edit{0, 0, 0, 9}, edit{2, 0, 0, -1}, edit{8, 0, 0, 1})
	event := nextArea[*AreaChangeEvent](t, s)
	if event.Position != (Position{Epoch: w.epoch, Revision: 13}) || event.CommitTimeMs != 1 || len(event.Chunks) != 2 ||
		event.Chunks[0].CX != 0 || event.Chunks[0].Chunk.Version != 13 || event.Chunks[1].CX != 2 || event.Chunks[1].Chunk != nil || event.Chunks[1].Version != 13 {
		t.Fatalf("%+v", event)
	}
	wantArea(t, s, map[string]uint64{"[0 0]": 9})
	// An earlier chunk keeps its version.
	if chunk, err := first.Decode(); err != nil || chunk.Columns["id"][0] != uint64(5) {
		t.Fatal(chunk, err)
	}
	w.progress(20)
	if e := nextArea[*ProgressEvent](t, s); e.Position.Revision != 20 || s.Position().Revision != 20 {
		t.Fatal(e)
	}
	// A cancelled wait leaves the subscription open.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	if _, err := s.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	w.commit(edit{3, 0, 0, 4})
	nextArea[*AreaChangeEvent](t, s)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Next(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	wantArea(t, s, map[string]uint64{"[0 0]": 9, "[3 0]": 4})
	if got, want := w.lines("SCAN"), []string{"SCAN CHUNKS FROM t " + areaText(0, 3) + " LIMIT 256 WITH DATA", "SCAN CHUNKS FROM t " + areaText(0, 3) + " SINCE 12 LIMIT 1024"}; !slices.Equal(got, want) {
		t.Fatal(got)
	}
	if len(w.lines("UNWATCH")) != 1 {
		t.Fatal("the watch was not closed")
	}
}

func TestAreaSubscriptionChangesDuringTheLoad(t *testing.T) {
	scan := "SCAN CHUNKS FROM t " + areaText(0, 5)
	for _, start := range []string{"DESCRIBE", "WATCH t", scan + " LIMIT 2", scan + " SINCE", scan + " AFTER 1 0 LIMIT 2", scan + " AFTER 1 0 SINCE"} {
		for _, point := range []string{"before", "after"} {
			for _, hold := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s %s late=%t", point, start, hold), func(t *testing.T) {
					w := startAreaWorld(t, 2)
					w.commit(edit{0, 0, 0, 1}, edit{1, 0, 0, 2}, edit{2, 0, 0, 3}, edit{3, 0, 0, 4})
					write := func(string) string {
						w.setHold(hold)
						w.commit(edit{0, 0, 0, 11}, edit{3, 0, 0, -1})
						w.commit(edit{1, 0, 0, -1}, edit{4, 0, 0, 14})
						w.commit(edit{1, 0, 0, 21}, edit{4, 0, 0, -1}, edit{5, 0, 0, 25})
						w.commit(edit{2, 0, 0, -1})
						return ""
					}
					hook := once(start, write)
					if point == "before" {
						w.hooks(hook, nil)
					} else {
						w.hooks(nil, func(line string) { hook(line, nil) })
					}
					s := subscribeArea(t, w, AreaOptions{Area: ptr(areaRowOf(0, 5)), PageSize: 2})
					// What the caller holds now, and the version of each change after it.
					versions := map[int64]uint64{}
					for _, chunk := range s.Chunks() {
						versions[chunk.CX] = chunk.Version
					}
					w.flush()
					for _, event := range settleArea(t, s, w) {
						change, ok := event.(*AreaChangeEvent)
						if !ok {
							if _, ok := event.(*ProgressEvent); !ok {
								t.Fatalf("%#v", event)
							}
							continue
						}
						for _, chunk := range change.Chunks {
							if chunk.Version <= versions[chunk.CX] {
								t.Fatalf("chunk %d repeats version %d", chunk.CX, chunk.Version)
							}
							versions[chunk.CX] = chunk.Version
						}
					}
					wantArea(t, s, w.area(0, 5))
					wantArea(t, s, map[string]uint64{"[0 0]": 11, "[1 0]": 21, "[5 0]": 25})
				})
			}
		}
	}
}

func TestAreaSubscriptionIgnoresLatePushOfDeletedChunk(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 1})
	// The page has the position before both commits and reads the chunk after them.
	w.hooks(once("SCAN CHUNKS", func(line string) string {
		w.setHold(true)
		w.commit(edit{0, 0, 0, 2})
		w.commit(edit{0, 0, 0, -1})
		return strings.Replace(w.reply(nil, line), testfixture.RespBulk("position")+":13", testfixture.RespBulk("position")+":11", 1)
	}), nil)
	s := subscribeArea(t, w, AreaOptions{})
	if s.Len() != 0 || !s.Complete() || s.Consistent() {
		t.Fatal(s.Len(), s.Complete(), s.Consistent())
	}
	w.flush()
	w.commit(edit{1, 0, 0, 5})
	if e := nextArea[*ProgressEvent](t, s); e.Position.Revision != 13 {
		t.Fatal(e)
	}
	if e := nextArea[*AreaChangeEvent](t, s); len(e.Chunks) != 1 || e.Chunks[0].CX != 1 {
		t.Fatal(e)
	}
}

func TestAreaSubscriptionMoves(t *testing.T) {
	w := startAreaWorld(t, 2)
	var row []edit
	for x := range int64(8) {
		row = append(row, edit{x, 0, 0, x + 1})
	}
	w.commit(row...)
	s := subscribeArea(t, w, AreaOptions{})
	if err := s.Move(areaRowOf(2, 5)); err != nil {
		t.Fatal(err)
	}
	move := nextArea[*AreaMoveEvent](t, s)
	if !slices.Equal(move.Released, []AreaCoord{{CX: 0}, {CX: 1}}) || !slices.Equal(move.Areas, []Area{areaRowOf(2, 5)}) || s.Complete() {
		t.Fatalf("%+v", move)
	}
	wantArea(t, s, map[string]uint64{"[2 0]": 3, "[3 0]": 4})
	if load := nextArea[*AreaLoadEvent](t, s); !load.Complete || len(load.Chunks) != 2 || load.Chunks[0].CX != 4 {
		t.Fatalf("%+v", load)
	}
	// Only the new part is read, and the old part is no longer followed.
	if scans := w.lines("SCAN"); scans[len(scans)-1] != "SCAN CHUNKS FROM t "+areaText(4, 5)+" SINCE 11 LIMIT 1024" {
		t.Fatal(scans)
	}
	w.commit(edit{0, 0, 0, 99})
	w.commit(edit{5, 0, 0, 60})
	if e := nextArea[*AreaChangeEvent](t, s); len(e.Chunks) != 1 || e.Chunks[0].CX != 5 {
		t.Fatal(e)
	}
	// The same areas again and calls replaced before they started change nothing.
	for _, area := range []Area{areaRowOf(2, 5), areaRowOf(7, 9), areaRowOf(3, 5)} {
		if err := s.Move(area); err != nil {
			t.Fatal(err)
		}
	}
	if move := nextArea[*AreaMoveEvent](t, s); !slices.Equal(move.Released, []AreaCoord{{CX: 2}}) || !s.Complete() {
		t.Fatal(move)
	}
	if err := s.Move3D(Area3D{}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	_ = s.Close()
	if err := s.Move(areaRowOf(0, 1)); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestAreaSubscriptionMovesDuringALoad(t *testing.T) {
	scan := "SCAN CHUNKS FROM t " + areaText(4, 7)
	for _, start := range []string{scan + " LIMIT", scan + " SINCE", scan + " AFTER 5 0 LIMIT"} {
		t.Run(start, func(t *testing.T) {
			w := startAreaWorld(t, 2)
			var row []edit
			for x := range int64(12) {
				row = append(row, edit{x, 0, 0, x + 1})
			}
			w.commit(row...)
			s := subscribeArea(t, w, AreaOptions{PageSize: 2})
			_ = s.Move(areaRowOf(2, 7))
			nextArea[*AreaMoveEvent](t, s)
			answered := make(chan struct{})
			// The page waits until the server has the next areas.
			w.hooks(once(start, func(string) string {
				_ = s.Move(areaRowOf(5, 9))
				<-answered
				w.commit(edit{5, 0, 0, 50}, edit{6, 0, 0, -1}, edit{8, 0, 0, 80})
				w.commit(edit{4, 0, 0, 40}, edit{3, 0, 0, 30})
				return ""
			}), func(line string) {
				if strings.HasPrefix(line, "WATCH AREA") {
					close(answered)
				}
			})
			// The caller can follow the cache from the events alone.
			mirror := map[int64]bool{2: true, 3: true}
			for _, event := range settleArea(t, s, w) {
				switch e := event.(type) {
				case *AreaMoveEvent:
					for _, chunk := range e.Released {
						if !mirror[chunk.CX] {
							t.Fatalf("released unknown chunk %d", chunk.CX)
						}
						delete(mirror, chunk.CX)
					}
				case *AreaLoadEvent:
					for _, chunk := range e.Chunks {
						mirror[chunk.CX] = true
					}
				case *AreaChangeEvent:
					for _, chunk := range e.Chunks {
						if chunk.Chunk == nil {
							delete(mirror, chunk.CX)
						} else {
							mirror[chunk.CX] = true
						}
					}
				}
			}
			wantArea(t, s, map[string]uint64{"[5 0]": 50, "[7 0]": 8, "[8 0]": 80, "[9 0]": 10})
			wantArea(t, s, w.area(5, 9))
			if got := slices.Sorted(maps.Keys(mirror)); !slices.Equal(got, []int64{5, 7, 8, 9}) {
				t.Fatal(got)
			}
		})
	}
}

func TestAreaSubscriptionMovesInStreamOrder(t *testing.T) {
	// The reply and the push reached the client in two goroutines.
	for range 20 {
		w := startAreaWorld(t, 2)
		w.commit(edit{0, 0, 0, 1}, edit{3, 0, 0, 4})
		s := subscribeArea(t, w, AreaOptions{})
		// The server follows the new areas from its reply on. The change of
		// chunk 0 is outside them, and the progress past it comes in the same read.
		w.hooks(func(line string, conn net.Conn) string {
			if !strings.HasPrefix(line, "WATCH AREA") {
				return ""
			}
			reply := w.reply(conn, line)
			return reply + w.progressFrame(w.commit(edit{0, 0, 0, 9}))
		}, nil)
		if err := s.Move(areaRowOf(3, 5)); err != nil {
			t.Fatal(err)
		}
		// Progress past the change of chunk 0 must not come while it is cached.
		nextArea[*AreaMoveEvent](t, s)
		wantArea(t, s, map[string]uint64{"[3 0]": 4})
		// A loss now, with a way back to the changed chunk, must not hide it.
		w.disconnect()
		if err := s.Move(areaRowOf(0, 3)); err != nil {
			t.Fatal(err)
		}
		untilArea(t, s, w, 0)
		wantArea(t, s, map[string]uint64{"[0 0]": 9, "[3 0]": 4})
		_ = s.Close()
	}
}

// untilArea reads events until the last move, to an area that starts at first, is complete.
func untilArea(t *testing.T, s *AreaSubscription, w *areaWorld, first int64) {
	t.Helper()
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
				w.mu.Lock()
				w.revision++
				w.mu.Unlock()
				w.progress(0)
			}
		}
	}()
	for range 5000 {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		event, err := s.Next(ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		if move, ok := event.(*AreaMoveEvent); ok && move.Areas[0].CX0 == first {
			for !s.Consistent() {
				if _, err := s.Next(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			return
		}
	}
	t.Fatal("the last move was lost")
}

func TestAreaSubscriptionMovesDuringAReconnect(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 1}, edit{6, 0, 0, 7})
	s := subscribeArea(t, w, AreaOptions{})
	w.disconnect()
	if err := s.Move(areaRowOf(5, 8)); err != nil {
		t.Fatal(err)
	}
	w.hooks(once("WATCH t", func(string) string { _ = s.Move(areaRowOf(0, 3)); return "" }), nil)
	if move := nextArea[*AreaMoveEvent](t, s); move.Areas[0] != areaRowOf(5, 8) {
		t.Fatal(move)
	}
	untilArea(t, s, w, 0)
	wantArea(t, s, map[string]uint64{"[0 0]": 1})
}

func TestAreaSubscriptionMoveWaitsForASlowCaller(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 1}, edit{3, 0, 0, 4})
	client, err := NewClient(Options{URI: w.server.URI(""), CommandTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	s, err := client.SubscribeArea(t.Context(), "t", AreaOptions{Area: ptr(areaRowOf(0, 3)), ReconnectDelay: time.Millisecond, MaxReconnectDelay: 2 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// Pushes of the old area precede the reply.
	w.hooks(once("WATCH AREA", func(string) string {
		for id := range int64(5) {
			w.commit(edit{0, 0, 0, id})
		}
		return ""
	}), nil)
	_ = s.Move(areaRowOf(3, 5))
	nextArea[*AreaChangeEvent](t, s)
	time.Sleep(2500 * time.Millisecond)
	for range 4 {
		nextArea[*AreaChangeEvent](t, s)
	}
	nextArea[*AreaMoveEvent](t, s)
	nextArea[*AreaLoadEvent](t, s)
	if watches := w.lines("WATCH t"); len(watches) != 1 {
		t.Fatal(watches)
	}
	// A server that does not answer still ends the attachment.
	w.hooks(once("WATCH AREA", func(string) string { return "-" }), nil)
	_ = s.Move(areaRowOf(2, 5))
	if move := nextArea[*AreaMoveEvent](t, s); move.Areas[0] != areaRowOf(2, 5) {
		t.Fatal(move)
	}
	if watches := w.lines("WATCH t"); len(watches) != 2 {
		t.Fatal(watches)
	}
}

func TestSubscribeAreaEndsWithItsContext(t *testing.T) {
	w := startAreaWorld(t, 2)
	client, err := NewClient(Options{URI: w.server.URI(""), CommandTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithCancel(t.Context())
	// The server answers neither the page nor UNWATCH.
	w.hooks(func(line string, _ net.Conn) string {
		if strings.HasPrefix(line, "SCAN") {
			cancel()
			return "-"
		}
		if line == "UNWATCH" {
			return "-"
		}
		return ""
	}, nil)
	done := make(chan error, 1)
	go func() {
		_, err := client.SubscribeArea(ctx, "t", AreaOptions{Area: ptr(areaRowOf(0, 3))})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the call outlasted its context")
	}
}

func TestAreaSubscriptionResets(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 1}, edit{1, 0, 0, 2})
	s := subscribeArea(t, w, AreaOptions{PageSize: 1})
	// The server drops the changes of a slow reader and says so.
	w.set(16, map[areaPoint]int64{{0}: 77, {1}: -1})
	w.resync("")
	if e := nextArea[*AreaResetEvent](t, s); e.Reason != AreaResetResync || e.Position.Revision != 16 || s.Len() != 0 || s.Complete() {
		t.Fatal(e)
	}
	if e := nextArea[*AreaLoadEvent](t, s); !e.Complete {
		t.Fatal(e)
	}
	wantArea(t, s, map[string]uint64{"[0 0]": 77})

	// Another resync in the middle of the load discards the pages read so far.
	w.commit(edit{2, 0, 0, 3}, edit{3, 0, 0, 4})
	nextArea[*AreaChangeEvent](t, s)
	next := strings.Repeat("b", 32)
	w.hooks(once("SCAN CHUNKS FROM t "+areaText(0, 3)+" AFTER 0 0 LIMIT", func(string) string {
		w.set(30, map[areaPoint]int64{{0}: 88})
		w.resync(next)
		// The page waits until the client has seen the new epoch in the feed.
		waitUntil(t, func() bool { return s.Position().Epoch == next })
		return ""
	}), nil)
	w.resync("")
	nextArea[*AreaResetEvent](t, s)
	if e := nextArea[*AreaLoadEvent](t, s); len(e.Chunks) != 1 || e.Chunks[0].Version != 16 {
		t.Fatal(e)
	}
	if e := nextArea[*AreaResetEvent](t, s); e.Reason != AreaResetEpoch || e.Position.Epoch != next {
		t.Fatal(e)
	}
	settleArea(t, s, w)
	wantArea(t, s, map[string]uint64{"[0 0]": 88, "[2 0]": 3, "[3 0]": 4})

	w.alter("height")
	if e := nextArea[*AreaResetEvent](t, s); e.Reason != AreaResetSchema {
		t.Fatal(e)
	}
	settleArea(t, s, w)
	cached, _ := s.Chunk(0, 0)
	if chunk, err := cached.Decode(); err != nil || chunk.Columns["height"] == nil {
		t.Fatal(chunk, err)
	}
	if watches := w.lines("WATCH"); len(watches) != 1 {
		t.Fatal(watches)
	}
}

func TestAreaSubscriptionSchemaChangeDuringALoad(t *testing.T) {
	scan := "SCAN CHUNKS FROM t " + areaText(0, 3)
	for _, start := range []string{scan + " LIMIT", scan + " AFTER 0 0 LIMIT"} {
		for _, hold := range []bool{false, true} {
			for _, columns := range [][]string{nil, {"h"}} {
				t.Run(fmt.Sprint(start, hold, columns), func(t *testing.T) {
					w := startAreaWorld(t, 2)
					w.commit(edit{0, 0, 0, 1}, edit{1, 0, 0, 2})
					rename := once(start, func(string) string {
						w.setHold(hold)
						w.alter("height")
						w.commit(edit{1, 0, 0, 9})
						return ""
					})
					w.hooks(func(line string, conn net.Conn) string {
						// The late push follows once the client reads the new schema.
						if line == "DESCRIBE t" && w.altered() {
							w.flush()
						}
						return rename(line, conn)
					}, nil)
					s := subscribeArea(t, w, AreaOptions{PageSize: 1, Columns: columns, ReconnectAttempts: 1000})
					settleArea(t, s, w)
					wantArea(t, s, map[string]uint64{"[0 0]": 1, "[1 0]": 9})
					for _, cached := range s.Chunks() {
						if chunk, err := cached.Decode(); err != nil || chunk.Columns["height"] == nil || len(chunk.Columns) != cmp.Or(len(columns), 2) {
							t.Fatal(chunk, err)
						}
					}
				})
			}
		}
	}
}

func TestAreaSubscriptionReconnects(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 1}, edit{1, 0, 0, 2})
	s := subscribeArea(t, w, AreaOptions{})
	w.commit(edit{0, 0, 0, 3})
	nextArea[*AreaChangeEvent](t, s)
	// The server sends what the watch missed after its position.
	w.hooks(nil, func(line string) {
		if strings.HasPrefix(line, "WATCH t") {
			w.commit(edit{1, 0, 0, 4})
		}
	})
	_ = s.Move(areaRowOf(1, 4))
	w.commit(edit{4, 0, 0, 8})
	w.disconnect()
	if e := nextArea[*AreaMoveEvent](t, s); !slices.Equal(e.Released, []AreaCoord{{CX: 0}}) {
		t.Fatal(e)
	}
	for _, event := range settleArea(t, s, w) {
		if reset, ok := event.(*AreaResetEvent); ok {
			t.Fatal(reset)
		}
	}
	wantArea(t, s, map[string]uint64{"[1 0]": 4, "[4 0]": 8})
	if watches := w.lines("WATCH t"); watches[len(watches)-1] != "WATCH t "+areaText(1, 4)+" CHUNKS AFTER "+w.epoch+" 12" {
		t.Fatal(watches)
	}

	// The server cannot continue this one.
	w.hooks(nil, func(line string) {
		if strings.HasPrefix(line, "WATCH t") {
			w.resync("")
		}
	})
	w.set(40, map[areaPoint]int64{{1}: -1, {2}: 6})
	w.disconnect()
	if e := nextArea[*AreaResetEvent](t, s); e.Reason != AreaResetResync {
		t.Fatal(e)
	}
	settleArea(t, s, w)
	wantArea(t, s, map[string]uint64{"[2 0]": 6, "[4 0]": 8})
}

func TestAreaSubscriptionLosesItsConnectionDuringTheLoad(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 1}, edit{1, 0, 0, 2}, edit{2, 0, 0, 3})
	scan := "SCAN CHUNKS FROM t " + areaText(0, 3)
	w.hooks(once(scan+" AFTER 0 0 LIMIT", func(string) string { w.disconnect(); return "" }), nil)
	s := subscribeArea(t, w, AreaOptions{PageSize: 1})
	w.commit(edit{1, 0, 0, 7})
	nextArea[*AreaChangeEvent](t, s)
	wantArea(t, s, map[string]uint64{"[0 0]": 1, "[1 0]": 7, "[2 0]": 3})
	// The pages of the same server remain valid.
	if pages := w.lines(scan + " LIMIT 1 "); len(pages) != 1 {
		t.Fatal(pages)
	}

	w.hooks(func(line string, conn net.Conn) string {
		if strings.HasPrefix(line, "WATCH t") {
			_ = conn.Close()
			return "-"
		}
		return ""
	}, nil)
	before := len(w.lines("WATCH t"))
	limited := subscribeAreaBefore(t, w, AreaOptions{ReconnectAttempts: 2})
	w.disconnect()
	for range 2 {
		if _, err := limited.Next(t.Context()); !errors.Is(err, ErrConnection) {
			t.Fatal(err)
		}
	}
	if err := limited.Move(areaRowOf(0, 1)); !errors.Is(err, ErrConnection) {
		t.Fatal(err)
	}
	if n := len(w.lines("WATCH t")) - before; n < 3 {
		t.Fatal(n)
	}
}

// subscribeAreaBefore opens a subscription while the hooks are off.
func subscribeAreaBefore(t *testing.T, w *areaWorld, opts AreaOptions) *AreaSubscription {
	t.Helper()
	w.mu.Lock()
	before, after := w.before, w.after
	w.mu.Unlock()
	w.hooks(nil, nil)
	s := subscribeArea(t, w, opts)
	w.hooks(before, after)
	return s
}

func TestAreaSubscriptionRefusesForeignPages(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 1})
	w.hooks(once("SCAN", func(string) string { return "-ERR NO_TABLE table does not exist\r\n" }), nil)
	if _, err := openArea(t, w, AreaOptions{}); !IsCode(err, CodeNoTable) {
		t.Fatal(err)
	}
	foreign := func(line string) string {
		return strings.Replace(w.reply(nil, line), testfixture.RespBulk("position")+":11", testfixture.RespBulk("position")+":3", 1)
	}
	w.hooks(once("SCAN", foreign), nil)
	s := subscribeArea(t, w, AreaOptions{})
	wantArea(t, s, map[string]uint64{"[0 0]": 1})
	// The table is the same, so the reset does not name another epoch.
	w.hooks(once("SCAN", foreign), nil)
	_ = s.Move(areaRowOf(0, 4))
	nextArea[*AreaMoveEvent](t, s)
	if e := nextArea[*AreaResetEvent](t, s); e.Reason != AreaResetResync {
		t.Fatal(e)
	}
	nextArea[*AreaLoadEvent](t, s)
	w.hooks(func(line string, _ net.Conn) string {
		if strings.HasPrefix(line, "SCAN") {
			return foreign(line)
		}
		return ""
	}, nil)
	if _, err := openArea(t, w, AreaOptions{ReconnectAttempts: 2}); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "one server directly") {
		t.Fatal(err)
	}
}

func TestAreaSubscriptionRepeatsRefusedStatements(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 1}, edit{4, 0, 0, 5})
	limited := "-ERR RATE_LIMITED reason=statements_per_sec retry_after_ms=1 slow down\r\n"
	var mu sync.Mutex
	replies := map[string][]string{
		"SCAN CHUNKS": {limited, "-ERR RESYNC_REQUIRED reason=history_lost floor=11 epoch=" + w.epoch + " history is gone\r\n"},
		"WATCH AREA":  {limited, limited},
	}
	w.hooks(func(line string, _ net.Conn) string {
		mu.Lock()
		defer mu.Unlock()
		for start, queued := range replies {
			if strings.HasPrefix(line, start) && len(queued) != 0 {
				replies[start] = queued[1:]
				return queued[0]
			}
		}
		return ""
	}, nil)
	s := subscribeArea(t, w, AreaOptions{})
	wantArea(t, s, map[string]uint64{"[0 0]": 1})
	_ = s.Move(areaRowOf(3, 4))
	nextArea[*AreaMoveEvent](t, s)
	nextArea[*AreaLoadEvent](t, s)
	wantArea(t, s, map[string]uint64{"[4 0]": 5})
}

func TestAreaSubscriptionCacheBound(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 1}, edit{1, 0, 0, 2})
	size := subscribeArea(t, w, AreaOptions{}).CacheBytes() / 2
	var limit *AreaCacheError
	if _, err := openArea(t, w, AreaOptions{MaxCacheBytes: 2*size - 1}); !errors.Is(err, ErrAreaCacheLimit) || !errors.As(err, &limit) || limit.Bytes != 2*size {
		t.Fatal(err)
	}
	s := subscribeArea(t, w, AreaOptions{MaxCacheBytes: 2 * size})
	w.commit(edit{0, 0, 0, 3})
	nextArea[*AreaChangeEvent](t, s)
	w.commit(edit{2, 0, 0, 3})
	for range 2 {
		if _, err := s.Next(t.Context()); !errors.Is(err, ErrAreaCacheLimit) {
			t.Fatal(err)
		}
	}

	// Three chunks change while a page is read, which is above the bound.
	// They are empty again before the next page.
	s = subscribeArea(t, w, AreaOptions{Area: ptr(areaRowOf(20, 20)), MaxCacheBytes: 2*size + 100})
	scan := "SCAN CHUNKS FROM t " + areaText(4, 9) + " LIMIT"
	hook := once(scan, func(string) string {
		w.commit(edit{4, 0, 0, 3})
		waitUntil(t, func() bool { return s.CacheBytes() == size })
		w.commit(edit{5, 0, 0, 4}, edit{6, 0, 0, 5})
		// The client gives the page up and drops what waited for it.
		waitUntil(t, func() bool { return s.CacheBytes() == 0 })
		w.commit(edit{4, 0, 0, -1}, edit{5, 0, 0, -1}, edit{6, 0, 0, -1})
		return ""
	})
	w.hooks(nil, func(line string) { hook(line, nil) })
	if err := s.Move(areaRowOf(4, 9)); err != nil {
		t.Fatal(err)
	}
	nextArea[*AreaMoveEvent](t, s)
	settleArea(t, s, w)
	w.commit(edit{7, 0, 0, 1})
	settleArea(t, s, w)
	wantArea(t, s, map[string]uint64{"[7 0]": 1})
	if pages := w.lines(scan); len(pages) != 2 {
		t.Fatal(pages)
	}
}

func TestAreaSubscriptionThreeAxes(t *testing.T) {
	w := startAreaWorld(t, 3)
	w.commit(edit{0, 0, 0, 1}, edit{0, 0, 1, 2}, edit{0, 0, 5, 3})
	s := subscribeArea(t, w, AreaOptions{Area3D: &Area3D{CX1: 1, CY1: 1, CZ1: 2}, PageSize: 1})
	wantArea(t, s, map[string]uint64{"[0 0 0]": 1, "[0 0 1]": 2})
	if _, ok := s.Chunk(0, 0); ok {
		t.Fatal("a chunk of this table has three axes")
	}
	if chunk, ok := s.Chunk3D(0, 0, 1); !ok || *chunk.CZ != 1 {
		t.Fatal(chunk)
	}
	if err := s.Move(areaRowOf(0, 1)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if err := s.Move3D(Area3D{CX1: 1, CY1: 1, CZ0: 1, CZ1: 5}); err != nil {
		t.Fatal(err)
	}
	if move := nextArea[*AreaMoveEvent](t, s); len(move.Released) != 1 || *move.Released[0].CZ != 0 || len(move.Areas3D) != 1 {
		t.Fatal(move)
	}
	w.commit(edit{0, 0, 2, 9})
	settleArea(t, s, w)
	wantArea(t, s, map[string]uint64{"[0 0 1]": 2, "[0 0 2]": 9, "[0 0 5]": 3})
}

func TestAreaSubscriptionCloseInterrupts(t *testing.T) {
	w := startAreaWorld(t, 2)
	w.commit(edit{0, 0, 0, 1}, edit{4, 0, 0, 2})
	loading := subscribeArea(t, w, AreaOptions{})
	reached := make(chan struct{})
	w.hooks(once("SCAN", func(string) string { close(reached); return "-" }), nil)
	_ = loading.Move(areaRowOf(1, 4))
	nextArea[*AreaMoveEvent](t, loading)
	wait := func(s *AreaSubscription) chan error {
		done := make(chan error, 1)
		go func() { _, err := s.Next(context.Background()); done <- err }()
		return done
	}
	done := wait(loading)
	<-reached
	if err := loading.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}

	w.hooks(nil, nil)
	lost := subscribeArea(t, w, AreaOptions{ReconnectDelay: time.Hour, MaxReconnectDelay: time.Hour})
	w.disconnect()
	done = wait(lost)
	waitUntil(t, func() bool { return !lost.Complete() })
	_ = lost.Close()
	if err := <-done; !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestAreaSubscriptionOptions(t *testing.T) {
	w := startAreaWorld(t, 2)
	client, err := NewClient(Options{URI: w.server.URI("")})
	if err != nil {
		t.Fatal(err)
	}
	area := ptr(areaRowOf(0, 1))
	for _, opts := range []AreaOptions{{}, {Area: area, Area3D: &Area3D{}}, {Area: &Area{CX0: 1}}, {Area: area, MaxCacheBytes: -1}, {Area: area, PageSize: 1025},
		{Area: area, PageSize: -1}, {Area: area, ReconnectDelay: 2, MaxReconnectDelay: 1}} {
		if _, err := client.SubscribeArea(t.Context(), "t", opts); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%+v: %v", opts, err)
		}
	}
	if n := w.server.AcceptedConns(); n != 0 {
		t.Fatal(n)
	}
	w.features = []string{"scan_area", "feed_progress"}
	if _, err := client.SubscribeArea(t.Context(), "t", AreaOptions{Area: area}); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "watch_area_replace") {
		t.Fatal(err)
	}
	_ = client.Close()
	if _, err := client.SubscribeArea(t.Context(), "t", AreaOptions{Area: area}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	w.mu.Lock()
	w.features = areaFeatures
	w.mu.Unlock()
	pool, err := NewPool(PoolOptions{Options: Options{URI: w.server.URI("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	s, err := pool.SubscribeArea(t.Context(), "t", AreaOptions{Area: area})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_ = pool.Close()
	w.commit(edit{0, 0, 0, 1})
	nextArea[*AreaChangeEvent](t, s)
	if _, err := pool.SubscribeArea(t.Context(), "t", AreaOptions{Area: area}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestManagedAreaSubscriptionReadsFromTheMemberOfItsWatch(t *testing.T) {
	worlds := map[string]*areaWorld{"a": newAreaWorld(t, 2), "b": newAreaWorld(t, 2)}
	worlds["a"].commit(edit{0, 0, 0, 1}, edit{1, 0, 0, 2})
	// The next leader is ahead. A position of the old one says nothing about it.
	worlds["b"].commit(edit{0, 0, 0, 1}, edit{1, 0, 0, 2})
	worlds["b"].commit(edit{1, 0, 0, -1}, edit{2, 0, 0, 3})
	var scans [2]atomic.Int32
	var swap, swapped atomic.Bool
	g := &testGroup{monitor: true, features: areaFeatures}
	g.handle = func(id string, conn net.Conn, line string) bool {
		verb, _, _ := strings.Cut(line, " ")
		if !slices.Contains([]string{"DESCRIBE", "WATCH", "SCAN", "UNWATCH"}, verb) {
			return false
		}
		if verb == "SCAN" {
			scans[id[0]-'a'].Add(1)
		}
		if verb == "WATCH" && swap.CompareAndSwap(true, false) {
			swapped.Store(true)
		}
		worlds[id].answer(conn, line)
		return true
	}
	g.view = func(_ string, show bool, group *ReplicationGroup) {
		// The address of the watch answers once as another member.
		if !show && swapped.CompareAndSwap(true, false) {
			group.Identity = memberIdentity("other")
		}
	}
	g.start(t)
	client := g.connect(t)
	open := func() *AreaSubscription {
		s, err := client.SubscribeArea(t.Context(), "t", AreaOptions{Area: ptr(areaRowOf(0, 3)), ReconnectDelay: time.Millisecond, MaxReconnectDelay: 2 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	s := open()
	wantArea(t, s, map[string]uint64{"[0 0]": 1, "[1 0]": 2})
	if scans[1].Load() != 0 {
		t.Fatal("a page came from another member")
	}

	// The reconnect applies the move and loads again from the other member.
	// The caller hears of both: first the move, then the reset.
	if err := s.Move(areaRowOf(1, 3)); err != nil {
		t.Fatal(err)
	}
	g.term.Store(2)
	worlds["a"].disconnect()
	if e := nextArea[*AreaMoveEvent](t, s); !slices.Equal(e.Released, []AreaCoord{{CX: 0}}) || e.Position.Revision != 11 {
		t.Fatal(e)
	}
	wantArea(t, s, map[string]uint64{"[1 0]": 2})
	if e := nextArea[*AreaResetEvent](t, s); e.Reason != AreaResetServer || e.Position.Revision != 12 {
		t.Fatal(e)
	}
	nextArea[*AreaLoadEvent](t, s)
	wantArea(t, s, map[string]uint64{"[2 0]": 3})

	// The page of the other member is not read, and another watch replaces the first.
	before := scans[1].Load()
	swap.Store(true)
	second := open()
	wantArea(t, second, map[string]uint64{"[0 0]": 1, "[2 0]": 3})
	if swap.Load() || swapped.Load() || scans[1].Load()-before != 2 {
		t.Fatal(scans[1].Load() - before)
	}
}
