package integration_test

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationWatchSeveralAreas(t *testing.T) {
	s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 2, Args: []string{"--feed-linger-ms", "0"}})
	c := testclient.Connect(t, s, nil)
	createTable(t, c, "multi", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeUint(64)}}, ChunkWidth: 2, ChunkHeight: 2})
	w, err := c.Watch(t.Context(), "multi", chunkdb.WatchOptions{Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 0, CY1: 0}, Areas: []chunkdb.Area{{CX0: 4, CY0: 4, CX1: 4, CY1: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := c.SetBlock(t.Context(), "multi", 4, 4, chunkdb.Record{"v": 9}); err != nil {
		t.Fatal(err)
	}
	first, err := c.SetBlock(t.Context(), "multi", 0, 0, chunkdb.Record{"v": 1})
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.SetBlock(t.Context(), "multi", 8, 8, chunkdb.Record{"v": 2})
	if err != nil {
		t.Fatal(err)
	}
	inside, err := c.SetBlock(t.Context(), "multi", 9, 9, chunkdb.Record{"v": 3})
	if err != nil {
		t.Fatal(err)
	}
	e := testclient.NextExpected(t, w, "change", first, 1).(*chunkdb.ChangeEvent)
	if len(e.Blocks) != 1 || e.Blocks[0].After["v"] != uint64(1) {
		t.Fatal(e)
	}
	e = testclient.NextExpected(t, w, "change", second, 1, e.Position).(*chunkdb.ChangeEvent)
	if e.Blocks[0].After["v"] != uint64(2) {
		t.Fatal(e)
	}
	e = testclient.NextExpected(t, w, "change", inside, 1, e.Position).(*chunkdb.ChangeEvent)
	if e.Blocks[0].After["v"] != uint64(3) {
		t.Fatal(e)
	}
}

func TestIntegrationMultiAreaSlotAndReplacement(t *testing.T) {
	c := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "regions", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	schema, err := c.Schema(ctx, "regions")
	if err != nil {
		t.Fatal(err)
	}
	origin, east := chunkdb.Area{CX0: 0, CY0: 0, CX1: 0, CY1: 0}, chunkdb.Area{CX0: 1, CY0: 0, CX1: 1, CY1: 0}
	if err := c.CreateSlotWithOptions(ctx, "regions", "reader", chunkdb.SlotOptions{Areas: []chunkdb.Area{east, origin, east}}); err != nil {
		t.Fatal(err)
	}
	slots, err := c.Slots(ctx, "regions")
	if err != nil || len(slots) != 1 || slots[0].Filters == nil || slots[0].Filters.Area != nil ||
		!reflect.DeepEqual(slots[0].Filters.Areas, [][]int64{{0, 0, 0, 0}, {1, 0, 1, 0}}) {
		t.Fatalf("%+v, %v", slots, err)
	}
	slotted, err := c.Watch(ctx, "regions", chunkdb.WatchOptions{Slot: "reader", Areas: []chunkdb.Area{origin, east}})
	if err != nil {
		t.Fatal(err)
	}
	if err := slotted.Close(); err != nil {
		t.Fatal(err)
	}

	w, err := c.Watch(ctx, "regions", chunkdb.WatchOptions{Area: &origin})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	first, err := c.SetBlock(ctx, "regions", 0, 0, chunkdb.Record{"n": 1})
	if err != nil {
		t.Fatal(err)
	}
	testclient.NextExpected(t, w, "change", first, schema.Version)

	drainCtx, cancel := context.WithCancel(ctx)
	drained := make(chan error, 1)
	go func() {
		for {
			if _, err := w.Next(drainCtx); err != nil {
				drained <- err
				return
			}
		}
	}()
	boundary, err := w.ReplaceAreas(ctx, east)
	cancel()
	if drainErr := <-drained; !errors.Is(drainErr, chunkdb.ErrTimeout) {
		t.Fatal(drainErr)
	}
	if err != nil || boundary.Epoch != w.Start().Epoch || boundary.Revision < first {
		t.Fatal(boundary, err)
	}
	if _, err := c.SetBlock(ctx, "regions", 0, 0, chunkdb.Record{"n": 2}); err != nil {
		t.Fatal(err)
	}
	version, err := c.SetBlock(ctx, "regions", 2, 0, chunkdb.Record{"n": 3})
	if err != nil {
		t.Fatal(err)
	}
	change := testclient.NextExpected(t, w, "change", version, schema.Version, boundary).(*chunkdb.ChangeEvent)
	if len(change.Blocks) != 1 || change.Blocks[0].X != int64(2) {
		t.Fatal(change)
	}
}

func TestIntegrationCatalogAfterRestart(t *testing.T) {
	dir := t.TempDir()
	spec := chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2}
	var saved chunkdb.Position
	t.Run("save position", func(t *testing.T) {
		c := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{AuthNone: true, DataDir: dir}), nil)
		createTable(t, c, "before", spec)
		w, err := c.WatchCatalog(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		saved = nextCatalogEvent(t, w).Position
	})
	if saved.Epoch == "" {
		return
	}
	t.Run("resume", func(t *testing.T) {
		c := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{AuthNone: true, DataDir: dir}), nil)
		w, err := c.WatchCatalogAfter(t.Context(), saved)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if w.Start() != saved {
			t.Fatalf("started at %+v, saved %+v", w.Start(), saved)
		}
		createTable(t, c, "after_restart", spec)
		event := nextCatalogEvent(t, w)
		if event.Position.Epoch != saved.Epoch || event.Position.Revision <= saved.Revision ||
			len(event.Events) != 1 || *event.Events[0].Name != "after_restart" {
			t.Fatal(event)
		}
	})
}

func TestIntegrationSlotChannelFilter(t *testing.T) {
	c := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "events", chunkdb.TableSpec{ChunkWidth: 2, ChunkHeight: 2, Columns: []chunkdb.ColumnDef{
		{Name: "n", Type: chunkdb.TypeUint(8)},
	}})
	if !c.ServerInfo().Supports("watch_channel") {
		t.Fatal("watch_channel capability missing")
	}
	if err := c.CreateSlotWithOptions(ctx, "events", "worker", chunkdb.SlotOptions{
		Channels: []string{"events.saved", "_alerts", "events.saved"}, Partitions: 2,
	}); err != nil {
		t.Fatal(err)
	}
	slots, err := c.Slots(ctx, "events")
	if err != nil || len(slots) != 1 || slots[0].Filters == nil || !reflect.DeepEqual(slots[0].Filters.Channels, []string{"_alerts", "events.saved"}) {
		t.Fatalf("slot filters: %+v, %v", slots, err)
	}
	_, err = c.Watch(ctx, "events", chunkdb.WatchOptions{Slot: "worker", Channels: []string{"events.other"}})
	var serverErr *chunkdb.Error
	if !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) || !errors.As(err, &serverErr) || serverErr.Metadata.Reason != "slot_filters" {
		t.Fatalf("got %v, want INVALID_ARGUMENT reason=slot_filters", err)
	}
	w, err := c.Watch(ctx, "events", chunkdb.WatchOptions{Slot: "worker", Partitions: []int{1, 0}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := c.SetBlock(ctx, "events", 0, 0, chunkdb.Record{"n": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetBlock(ctx, "events", 0, 0, chunkdb.Record{"n": 2}, chunkdb.WithPublish("events.other", []byte("skip"))); err != nil {
		t.Fatal(err)
	}
	version, err := c.SetBlock(ctx, "events", 0, 0, chunkdb.Record{"n": 3}, chunkdb.WithPublish("events.saved", []byte{0, 255}))
	if err != nil {
		t.Fatal(err)
	}
	event := testclient.NextExpected(t, w, "change", version, 1).(*chunkdb.ChangeEvent)
	if len(event.Blocks) != 1 || event.Blocks[0].Before["n"] != uint64(2) || event.Blocks[0].After["n"] != uint64(3) ||
		len(event.Messages) != 1 || event.Messages[0].Channel != "events.saved" || !bytes.Equal(event.Messages[0].Payload, []byte{0, 255}) {
		t.Fatalf("filtered change: %+v", event)
	}
}

func TestIntegrationMessagesCommitTimeExpiryAndDiskBudget(t *testing.T) {
	c := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "events", chunkdb.TableSpec{
		Columns:    []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}, {Name: "stamp", Type: chunkdb.TypeUint(64), DefaultCommitTime: true}, {Name: "expiry", Type: chunkdb.TypeUint(64), Null: true}},
		ChunkWidth: 2, ChunkHeight: 2, Options: chunkdb.TableOptions{ExpireColumn: "expiry"},
	})
	schema, err := c.Schema(ctx, "events")
	if err != nil || schema.Options.ExpireColumn != "expiry" || !schema.Columns[1].DefaultCommitTime {
		t.Fatal(schema, err)
	}
	for _, chunks := range []bool{false, true} {
		w, err := c.Watch(ctx, "events", chunkdb.WatchOptions{Chunks: chunks, Channels: []string{"events.saved"}})
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		payload := []byte{0, 7, 255}
		version, err := c.SetBlock(ctx, "events", 0, 0, chunkdb.Record{"n": 5}, chunkdb.WithPublish("events.saved", payload))
		if err != nil {
			t.Fatal(err)
		}
		kind := "change"
		if chunks {
			kind = "chunks"
		}
		event := testclient.NextExpected(t, w, kind, version, schema.Version)
		var messages []chunkdb.Message
		switch event := event.(type) {
		case *chunkdb.ChangeEvent:
			messages = event.Messages
			if event.CommitTimeMs == 0 || len(event.Blocks) != 1 || event.Blocks[0].After["stamp"] != event.CommitTimeMs {
				t.Fatal(event)
			}
		case *chunkdb.ChunksEvent:
			messages = event.Messages
		}
		if len(messages) != 1 || messages[0].Channel != "events.saved" || !bytes.Equal(messages[0].Payload, payload) {
			t.Fatal(messages)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.DropColumnDefault(ctx, "events", "stamp"); err != nil {
		t.Fatal(err)
	}
	if err := c.SetColumnDefaultCommitTime(ctx, "events", "stamp"); err != nil {
		t.Fatal(err)
	}
	if err := c.SetExpiryColumn(ctx, "events", ""); err != nil {
		t.Fatal(err)
	}
	if err := c.SetMaxDiskBytes(ctx, "events", 1); err != nil {
		t.Fatal(err)
	}
	schema, err = c.Describe(ctx, "events")
	if err != nil || schema.Options.ExpireColumn != "" || schema.Options.MaxDiskBytes != 1 || !schema.Columns[1].DefaultCommitTime {
		t.Fatal(schema, err)
	}
	_, err = c.SetBlock(ctx, "events", 2, 0, chunkdb.Record{"n": 6})
	var disk *chunkdb.Error
	if !chunkdb.IsCode(err, chunkdb.CodeDiskFull) || !errors.As(err, &disk) || disk.Metadata.Reason != "max_disk_bytes" ||
		disk.Metadata.Limit == nil || *disk.Metadata.Limit != 1 || disk.Metadata.Used == nil || disk.Metadata.Table != "events" {
		t.Fatal(err)
	}
	if err := c.SetMaxDiskBytes(ctx, "events", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetBlock(ctx, "events", 2, 0, chunkdb.Record{"n": 6}); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationWatch(t *testing.T) {
	for _, secure := range []bool{false, true} {
		name := "plain"
		if secure {
			name = "tls"
		}
		t.Run(name, func(t *testing.T) {
			s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: secure, Workers: 2, Args: []string{"--feed-linger-ms", "0"}})
			c := testclient.Connect(t, s, func(o *chunkdb.Options) {
				if secure {
					o.CA = s.CAPEM
				}
			})
			createTable(t, c, "watched", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeUint(64)}}, ChunkWidth: 2, ChunkHeight: 2})
			w, err := c.Watch(t.Context(), "watched", chunkdb.WatchOptions{Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 0, CY1: 0}})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			start := w.Start()
			if _, err := c.SetBlock(t.Context(), "watched", 8, 8, chunkdb.Record{"v": 90}); err != nil {
				t.Fatal(err)
			}
			first, err := c.SetBlock(t.Context(), "watched", 0, 0, chunkdb.Record{"v": 1})
			if err != nil {
				t.Fatal(err)
			}
			second, err := c.SetBlock(t.Context(), "watched", 0, 0, chunkdb.Record{"v": 2})
			if err != nil {
				t.Fatal(err)
			}
			e := testclient.NextExpected(t, w, "change", first, 1).(*chunkdb.ChangeEvent)
			if e.Position.Revision != first || e.Position.Epoch != start.Epoch || e.User == nil || *e.User != integration.Admin || len(e.Blocks) != 1 || e.Blocks[0].Before != nil || e.Blocks[0].After["v"] != uint64(1) {
				t.Fatal(e)
			}
			last := e.Position
			e = testclient.NextExpected(t, w, "change", second, 1, last).(*chunkdb.ChangeEvent)
			if e.Position.Revision != second || e.Blocks[0].Before["v"] != uint64(1) || e.Blocks[0].After["v"] != uint64(2) {
				t.Fatal(e)
			}
			// Keep the original feed active while the resumed subscriber catches up.
			resumed, err := c.Watch(t.Context(), "watched", chunkdb.WatchOptions{Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 0, CY1: 0}, After: &last})
			if err != nil {
				t.Fatal(err)
			}
			defer resumed.Close()
			if testclient.NextExpected(t, resumed, "change", second, 1, last).(*chunkdb.ChangeEvent).Position.Revision != second {
				t.Fatal("resume lost retained change")
			}
			if err := resumed.Close(); err != nil {
				t.Fatal(err)
			}
			if err := c.AddColumn(t.Context(), "watched", chunkdb.ColumnDef{Name: "label", Type: chunkdb.TypeText(16), Null: true}); err != nil {
				t.Fatal(err)
			}
			described, err := c.Describe(t.Context(), "watched")
			if err != nil || described.Revision == nil {
				t.Fatal(described, err)
			}
			schema := testclient.NextExpected(t, w, "schema", *described.Revision, described.Version, chunkdb.Position{Epoch: start.Epoch, Revision: second}).(*chunkdb.SchemaEvent)
			if len(schema.Columns) != 2 || schema.Columns[1].Name != "label" {
				t.Fatal(schema)
			}
			third, err := c.SetBlock(t.Context(), "watched", 0, 0, chunkdb.Record{"v": 3, "label": "new"})
			if err != nil {
				t.Fatal(err)
			}
			e = testclient.NextExpected(t, w, "change", third, schema.Version, chunkdb.Position{Epoch: start.Epoch, Revision: second}).(*chunkdb.ChangeEvent)
			if e.SchemaVersion != schema.Version || !reflect.DeepEqual(e.Blocks[0].Before, chunkdb.Record{"v": uint64(2), "label": nil}) || e.Blocks[0].After["label"] != "new" {
				t.Fatal(e)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
			// With linger disabled, closing the last subscriber frees retained history.
			fresh, err := c.Watch(t.Context(), "watched", chunkdb.WatchOptions{After: &last})
			if err != nil {
				t.Fatal(err)
			}
			defer fresh.Close()
			// WATCH AFTER returns the requested position; resync carries the
			// completed producer frontier, which can include reserved-clock gaps.
			// No mutation occurs between this DESCRIBE and the resync assertion.
			frontier, err := c.Describe(t.Context(), "watched")
			if err != nil || frontier.Revision == nil || frontier.Epoch != start.Epoch || frontier.Version != schema.Version || *frontier.Revision < third {
				t.Fatal("completed frontier for resync", frontier, err)
			}
			resync := testclient.NextExpected(t, fresh, "resync", *frontier.Revision, frontier.Version).(*chunkdb.ResyncEvent)
			if resync.Position.Epoch != start.Epoch {
				t.Fatal("resync epoch")
			}
			if err := c.DropTable(t.Context(), "watched"); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			for {
				event, err := fresh.Next(ctx)
				if err != nil {
					if !chunkdb.IsCode(err, chunkdb.CodeNoTable) {
						t.Fatal("waiting for NO_TABLE after drop", err)
					}
					break
				}
				progress, ok := event.(*chunkdb.ProgressEvent)
				if !ok || progress.Position.Epoch != start.Epoch || progress.Position.Revision != resync.Position.Revision {
					t.Fatalf("unexpected event while waiting for NO_TABLE: %#v", event)
				}
			}
		})
	}
}

func TestIntegrationPoolWatch(t *testing.T) {
	s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 2})
	c := testclient.Connect(t, s, nil)
	createTable(t, c, "watched", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeInt(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	pool, err := chunkdb.NewPool(chunkdb.PoolOptions{Options: chunkdb.Options{URI: s.URI}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	w, err := pool.Watch(t.Context(), "watched", chunkdb.WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	first, err := pool.SetBlock(t.Context(), "watched", 0, 0, chunkdb.Record{"v": -3})
	if err != nil {
		t.Fatal(err)
	}
	if testclient.NextExpected(t, w, "change", first, 1).(*chunkdb.ChangeEvent).Blocks[0].After["v"] != int64(-3) {
		t.Fatal("pool change")
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	// The stream owns its connections independently of the originating pool.
	second, err := c.SetBlock(t.Context(), "watched", 0, 0, chunkdb.Record{"v": -4})
	if err != nil {
		t.Fatal(err)
	}
	if testclient.NextExpected(t, w, "change", second, 1, chunkdb.Position{Epoch: w.Start().Epoch, Revision: first}).(*chunkdb.ChangeEvent).Blocks[0].After["v"] != int64(-4) {
		t.Fatal("closed pool interrupted watch")
	}
	if _, err := pool.Watch(t.Context(), "watched", chunkdb.WatchOptions{}); !errors.Is(err, chunkdb.ErrClosed) {
		t.Fatal(err)
	}
}

func TestIntegrationWatchLinger(t *testing.T) {
	s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 2})
	c := testclient.Connect(t, s, nil)
	createTable(t, c, "watched", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	w, err := c.Watch(t.Context(), "watched", chunkdb.WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	firstRevision, err := c.SetBlock(t.Context(), "watched", 0, 0, chunkdb.Record{"v": 1})
	if err != nil {
		t.Fatal(err)
	}
	first, ok := testclient.NextExpected(t, w, "change", firstRevision, 1).(*chunkdb.ChangeEvent)
	if !ok {
		t.Fatal("first write did not produce a change")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	version, err := c.SetBlock(t.Context(), "watched", 0, 0, chunkdb.Record{"v": 2})
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := c.Watch(t.Context(), "watched", chunkdb.WatchOptions{After: &first.Position})
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	event := testclient.NextExpected(t, resumed, "change", version, 1, first.Position)
	change, ok := event.(*chunkdb.ChangeEvent)
	if !ok || change.Position.Revision != version || change.Blocks[0].Before["v"] != uint64(1) || change.Blocks[0].After["v"] != uint64(2) {
		t.Fatalf("default linger lost the disconnected write: %#v", event)
	}
}

// A terminal error must come from the server, not the wait context. Schema
// does not advance the applied position; progress cannot pass this mutation.
func nativeFeedTerminal(t *testing.T, ctx context.Context, w *chunkdb.Watch, at chunkdb.Position, code, reason string) int {
	t.Helper()
	progressCount := 0
	for {
		event, err := w.Next(ctx)
		if err != nil {
			var serverError *chunkdb.Error
			if ctx.Err() != nil || !errors.As(err, &serverError) || serverError.Kind != chunkdb.KindServer || serverError.ServerCode != code || serverError.ServerKeys["reason"] != reason || serverError.RetryClass != chunkdb.RetryFatal {
				t.Fatalf("waiting for server %s reason=%s at %v: %v", code, reason, at, err)
			}
			return progressCount
		}
		switch e := event.(type) {
		case *chunkdb.ProgressEvent:
			if e.Position != at {
				t.Fatalf("waiting for %s: unexpected progress %#v", code, e)
			}
			progressCount++
		case *chunkdb.SchemaEvent:
			if e.Position.Epoch != at.Epoch || e.Position.Revision > at.Revision || e.Version != 1 {
				t.Fatalf("waiting for %s: unexpected schema %#v", code, e)
			}
		default:
			t.Fatalf("waiting for %s: unexpected event %#v", code, event)
		}
	}
}

func TestIntegrationFoundationSlotTakeover(t *testing.T) {
	for _, tls := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "tls"}[tls], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			c := testclient.NativeFeed(t, ctx, integration.RepositoryRoot, tls, "--feed-progress-ms", "60000")
			if !c.ServerInfo().Supports("slot_takeover") {
				t.Fatal("native takeover capability missing")
			}
			if err := c.CreateSlot(ctx, "feed", "consumer"); err != nil {
				t.Fatal(err)
			}
			initial, err := c.Watch(ctx, "feed", chunkdb.WatchOptions{Slot: "consumer"})
			if err != nil {
				t.Fatal(err)
			}
			defer initial.Close()
			// A successful WATCH reply is enough to take over. Leave every push
			// from the initial watcher unread.
			old, err := c.Watch(ctx, "feed", chunkdb.WatchOptions{Slot: "consumer", Takeover: true})
			if err != nil {
				t.Fatal("takeover immediately after WATCH", err)
			}
			defer old.Close()
			if old.Start() != initial.Start() {
				t.Fatal("takeover changed the persisted start", old.Start(), initial.Start())
			}
			first, err := c.SetBlock(ctx, "feed", 0, 0, chunkdb.Record{"v": 7})
			if err != nil {
				t.Fatal(err)
			}
			delivered := testclient.NativeMutation(t, ctx, old, "change", first, old.Start()).(*chunkdb.ChangeEvent)
			if len(delivered.Blocks) != 1 || delivered.Blocks[0].After["v"] != uint64(7) {
				t.Fatal("old owner mutation", delivered)
			}
			// The complete small frame leaves a clear output boundary. No old
			// ACK was issued, so takeover must replay this delivered mutation.
			replacement, err := c.Watch(ctx, "feed", chunkdb.WatchOptions{Slot: "consumer", Takeover: true})
			if err != nil {
				t.Fatal("native slot takeover", err)
			}
			defer replacement.Close()
			nativeFeedTerminal(t, ctx, old, delivered.Position, chunkdb.CodeKilled, "slot_takeover")
			if replacement.Start() != old.Start() || testclient.NativeSlotPosition(t, ctx, c) != old.Start() {
				t.Fatal("takeover acknowledged an unacknowledged mutation", replacement.Start(), old.Start())
			}
			replay := testclient.NativeMutation(t, ctx, replacement, "change", first, replacement.Start()).(*chunkdb.ChangeEvent)
			if !reflect.DeepEqual(replay.Blocks, delivered.Blocks) {
				t.Fatal("takeover replay body", replay, delivered)
			}
			second, err := c.SetBlock(ctx, "feed", 0, 0, chunkdb.Record{"v": 8})
			if err != nil {
				t.Fatal(err)
			}
			change := testclient.NativeMutation(t, ctx, replacement, "change", second, replay.Position).(*chunkdb.ChangeEvent)
			if len(change.Blocks) != 1 || change.Blocks[0].Before["v"] != uint64(7) || change.Blocks[0].After["v"] != uint64(8) {
				t.Fatal("replacement owner mutation", change)
			}
			if err := replacement.Ack(ctx, second); err != nil {
				t.Fatal(err)
			}
			if err := replacement.Close(); err != nil {
				t.Fatal("persist replacement ACK", err)
			}
			if got := testclient.NativeSlotPosition(t, ctx, c); got != change.Position {
				t.Fatal("replacement ACK persistence", got, change.Position)
			}
		})
	}
}

func TestIntegrationFoundationAckDeadline(t *testing.T) {
	for _, tls := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "tls"}[tls], func(t *testing.T) {
			for _, chunks := range []bool{false, true} {
				t.Run(map[bool]string{false: "change", true: "chunks"}[chunks], func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
					defer cancel()
					c := testclient.NativeFeed(t, ctx, integration.RepositoryRoot, tls, "--feed-progress-ms", "100")
					if err := c.CreateSlotWithOptions(ctx, "feed", "consumer", chunkdb.SlotOptions{Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 0, CY1: 0}, Chunks: chunks}); err != nil {
						t.Fatal(err)
					}
					w, err := c.Watch(ctx, "feed", chunkdb.WatchOptions{Slot: "consumer", AckTimeout: 50 * time.Millisecond})
					if err != nil {
						t.Fatal(err)
					}
					defer w.Close()
					outside, err := c.SetBlock(ctx, "feed", 8, 0, chunkdb.Record{"v": 1})
					if err != nil {
						t.Fatal(err)
					}
					progress := w.Start()
					for count := 0; count < 3; {
						event, err := w.Next(ctx)
						if err != nil {
							t.Fatal("waiting for three real progress frames without a mutation deadline", err)
						}
						switch e := event.(type) {
						case *chunkdb.SchemaEvent:
							if e.Version != 1 || e.Position.Epoch != progress.Epoch || e.Position.Revision > outside {
								t.Fatal("progress-only schema", e)
							}
						case *chunkdb.ProgressEvent:
							if e.Position.Epoch != progress.Epoch || e.Position.Revision < progress.Revision || e.Position.Revision > outside {
								t.Fatal("progress-only frontier", e)
							}
							progress = e.Position
							if progress.Revision == outside {
								count++
							}
						default:
							t.Fatalf("filtered write produced a mutation: %#v", event)
						}
					}
					// Withhold ACK through all three ticks: acknowledging each
					// tick could conceal a mutation clock wrongly started by it.
					if err := w.Ack(ctx, outside); err != nil {
						t.Fatal("application-delivered progress ACK", err)
					}
					if err := w.Close(); err != nil {
						t.Fatal("progress cannot start the mutation timeout", err)
					}
					if got := testclient.NativeSlotPosition(t, ctx, c); got != progress {
						t.Fatal("progress ACK persistence", got, progress)
					}
					kind := map[bool]string{false: "change", true: "chunks"}[chunks]
					open := func() *chunkdb.Watch {
						watch, err := c.Watch(ctx, "feed", chunkdb.WatchOptions{Slot: "consumer", AckTimeout: 2 * time.Second})
						if err != nil {
							t.Fatal("open native deadline watch", err)
						}
						return watch
					}
					acked := open()
					defer acked.Close()
					first, err := c.SetBlock(ctx, "feed", 0, 0, chunkdb.Record{"v": 2})
					if err != nil {
						t.Fatal(err)
					}
					firstEvent := testclient.NativeMutation(t, ctx, acked, kind, first, acked.Start())
					if err := acked.Ack(ctx, first); err != nil {
						t.Fatal("first native mutation ACK", err)
					}
					if err := acked.Close(); err != nil {
						t.Fatal("first native ACK persistence barrier", err)
					}
					if got := testclient.NativeSlotPosition(t, ctx, c); got != firstEvent.GetPosition() {
						t.Fatal("first native mutation persisted ACK", got, firstEvent)
					}
					unacked := open()
					defer unacked.Close()
					if unacked.Start() != firstEvent.GetPosition() {
						t.Fatal("native deadline watch resumed before ACK", unacked.Start(), firstEvent)
					}
					second, err := c.SetBlock(ctx, "feed", 0, 0, chunkdb.Record{"v": 3})
					if err != nil {
						t.Fatal(err)
					}
					secondEvent := testclient.NativeMutation(t, ctx, unacked, kind, second, unacked.Start())
					if nativeFeedTerminal(t, ctx, unacked, secondEvent.GetPosition(), chunkdb.CodeTimeout, "ack_timeout") == 0 {
						t.Fatal("mutation deadline fixture observed no intervening progress")
					}
					if got := testclient.NativeSlotPosition(t, ctx, c); got != firstEvent.GetPosition() {
						t.Fatal("timeout acknowledged an unacknowledged mutation", got, firstEvent)
					}
					replay, err := c.Watch(ctx, "feed", chunkdb.WatchOptions{Slot: "consumer"})
					if err != nil {
						t.Fatal("reopen after native ACK timeout", err)
					}
					defer replay.Close()
					if replay.Start() != firstEvent.GetPosition() {
						t.Fatal("timeout replay start", replay.Start(), firstEvent)
					}
					if event := testclient.NativeMutation(t, ctx, replay, kind, second, replay.Start()); !reflect.DeepEqual(event, secondEvent) {
						t.Fatal("native timeout replay body", event, secondEvent)
					}
					if err := replay.Ack(ctx, second); err != nil {
						t.Fatal(err)
					}
					if err := replay.Close(); err != nil {
						t.Fatal("persist native timeout replay ACK", err)
					}
					if got := testclient.NativeSlotPosition(t, ctx, c); got != secondEvent.GetPosition() {
						t.Fatal("native timeout replay persisted ACK", got, secondEvent)
					}
				})
			}
		})
	}
}

func TestIntegrationChunkModelFeedForms(t *testing.T) {
	modelReadCases(t, func(t *testing.T, tlsEnabled bool, dims int) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: tlsEnabled, Workers: 4})
		c := testclient.Connect(t, server, func(o *chunkdb.Options) { o.TLSInsecure = tlsEnabled })
		spec := chunkdb.TableSpec{ChunkWidth: 2, ChunkHeight: 2,
			Columns:      []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}, {Name: "ignored", Type: chunkdb.TypeUint(8)}, {Name: "text", Type: chunkdb.TypeText(16)}},
			ChunkColumns: []chunkdb.ColumnDef{{Name: "label", Type: chunkdb.TypeText(16), Null: true}}}
		if dims == 3 {
			spec.ChunkDepth = 2
		}
		createTable(t, c, "feed_forms", spec)
		schema, err := c.Describe(ctx, "feed_forms")
		if err != nil {
			t.Fatal(err)
		}
		var unknown *chunkdb.Error
		if _, err := c.Watch(ctx, "feed_forms", chunkdb.WatchOptions{Columns: []string{"text", "missing"}}); !errors.As(err, &unknown) || unknown.Phase != chunkdb.PhaseRequest {
			t.Fatal("projection naming no column", err)
		}
		changes, err := c.Watch(ctx, "feed_forms", chunkdb.WatchOptions{Columns: []string{"text", "n"}})
		if err != nil {
			t.Fatal(err)
		}
		defer changes.Close()
		chunks, err := c.Watch(ctx, "feed_forms", chunkdb.WatchOptions{Columns: []string{"text", "n"}, Chunks: true})
		if err != nil {
			t.Fatal(err)
		}
		defer chunks.Close()
		point := chunkdb.ChunkCoord3D{CX: -1}
		localZ := 0
		if dims == 3 {
			point.CZ, localZ = -1, 1
		}
		a := modelReadAPI{c, "feed_forms", dims}
		data := chunkdb.NewChunk(schema)
		data.Metadata = chunkdb.Record{"label": "before"}
		data.SetBlock3D(1, 0, localZ, chunkdb.Record{"n": 7, "ignored": 9, "text": "selected"})
		first := a.put(t, point, data)
		committed, err := a.get(t, point)
		if err != nil || committed == nil {
			t.Fatal(committed, err)
		}
		deleted := a.put(t, point, chunkdb.NewChunk(schema))
		empty, err := a.get(t, point)
		if err != nil || empty == nil {
			t.Fatal(empty, err)
		}
		// Both commits are queued before reading, so a later deletion cannot
		// replace the earlier complete form or its metadata and timestamp.
		for i, revision := range []uint64{first, deleted} {
			observed, err := testclient.WaitEvent(ctx, func(ctx context.Context) (chunkdb.Event, error) {
				event, err := changes.Next(ctx)
				if announced, ok := event.(*chunkdb.SchemaEvent); ok && (announced.Dims != dims || len(announced.Columns) != 2 || !reflect.DeepEqual(announced.ChunkColumns, schema.ChunkColumns)) {
					t.Fatalf("projected schema: %+v", announced)
				}
				return event, err
			}, changes.Start(), "change", revision, schema.Version)
			if err != nil {
				t.Fatal(err)
			}
			event := observed.(*chunkdb.ChangeEvent)
			wantTime := committed.CommitTimeMS
			if i == 1 {
				wantTime = empty.CommitTimeMS
			}
			if event.CommitTimeMs != wantTime || event.Tag != nil || event.Txn != nil || len(event.Blocks) != 1 || len(event.ChunkChanges) != 1 {
				t.Fatalf("change envelope: %+v", event)
			}
			block := event.Blocks[0]
			if block.X != int64(-1) || block.Y != int64(0) || (dims == 3 && block.Z != int64(-1)) || (dims == 2 && block.Z != nil) {
				t.Fatalf("block coordinates: %+v", block)
			}
			row := event.ChunkChanges[0]
			if row.CX != point.CX || row.CY != point.CY || (dims == 3 && (row.CZ == nil || *row.CZ != point.CZ)) || (dims == 2 && row.CZ != nil) {
				t.Fatalf("metadata coordinates: %+v", row)
			}
			if i == 0 {
				if block.Before != nil || !reflect.DeepEqual(block.After, chunkdb.Record{"text": "selected", "n": uint64(7)}) || row.Before != nil || !reflect.DeepEqual(row.After, data.Metadata) {
					t.Fatalf("first identity: %+v, %+v", block, row)
				}
			} else if !reflect.DeepEqual(block.Before, chunkdb.Record{"text": "selected", "n": uint64(7)}) || block.After != nil || !reflect.DeepEqual(row.Before, data.Metadata) || !reflect.DeepEqual(row.After, chunkdb.Record{"label": nil}) {
				t.Fatalf("deleted identity: %+v, %+v", block, row)
			}
			whole := testclient.NativeMutation(t, ctx, chunks, "chunks", revision, chunks.Start()).(*chunkdb.ChunksEvent)
			if whole.CommitTimeMs != wantTime || whole.Tag != nil || whole.Txn != nil || len(whole.Chunks) != 1 {
				t.Fatalf("chunks envelope: %+v", whole)
			}
			frame := whole.Chunks[0]
			if frame.Version != revision || frame.CX != point.CX || frame.CY != point.CY || (dims == 3 && (frame.CZ == nil || *frame.CZ != point.CZ)) || (dims == 2 && frame.CZ != nil) {
				t.Fatalf("chunk identity: %+v", frame)
			}
			if i == 1 {
				if frame.Form != nil {
					t.Fatal("deleted CHUNKS frame retained a form")
				}
				continue
			}
			decoded, err := chunkdb.DecodeChunk(schema, frame.Form, "text", "n")
			if err != nil || decoded.Version != first || decoded.CommitTimeMS != committed.CommitTimeMS || !decoded.Projected || decoded.Private ||
				!reflect.DeepEqual(decoded.Metadata, data.Metadata) || !reflect.DeepEqual(decoded.Block3D(1, 0, localZ), chunkdb.Record{"text": "selected", "n": uint64(7)}) {
				t.Fatalf("queued projected form: %+v, %v", decoded, err)
			}
		}
		// Schema pushes carry only the projected block columns, in requested
		// order, and keep their stable IDs across a rename.
		for _, statement := range []string{"ALTER TABLE feed_forms ADD COLUMN extra u8 DEFAULT 0", "ALTER TABLE feed_forms RENAME COLUMN n TO count"} {
			if _, err := c.Do(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		var written uint64
		if dims == 3 {
			written, err = c.SetBlock3D(ctx, "feed_forms", 10, 10, 10, chunkdb.Record{"count": 5, "text": "renamed"})
		} else {
			written, err = c.SetBlock(ctx, "feed_forms", 10, 10, chunkdb.Record{"count": 5, "text": "renamed"})
		}
		if err != nil {
			t.Fatal(err)
		}
		textColumn, _ := schema.Column("text")
		countColumn, _ := schema.Column("n")
		var versions []uint64
		for {
			event, err := changes.Next(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if announced, ok := event.(*chunkdb.SchemaEvent); ok {
				last := "n"
				if len(versions) == 1 {
					last = "count"
				}
				if announced.Dims != dims || len(announced.Columns) != 2 || announced.Columns[0].ID != textColumn.ID || announced.Columns[0].Name != "text" ||
					announced.Columns[1].ID != countColumn.ID || announced.Columns[1].Name != last || !reflect.DeepEqual(announced.ChunkColumns, schema.ChunkColumns) {
					t.Fatalf("projected altered schema: %+v", announced)
				}
				versions = append(versions, announced.Version)
				continue
			}
			change, ok := event.(*chunkdb.ChangeEvent)
			if !ok {
				continue
			}
			if change.Position.Revision != written || change.SchemaVersion != schema.Version+2 || len(change.Blocks) != 1 ||
				!reflect.DeepEqual(change.Blocks[0].After, chunkdb.Record{"text": "renamed", "count": uint64(5)}) {
				t.Fatalf("change after rename: %+v", change)
			}
			break
		}
		if !reflect.DeepEqual(versions, []uint64{schema.Version + 1, schema.Version + 2}) {
			t.Fatalf("schema pushes: %v", versions)
		}
	})
}
