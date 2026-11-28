package chunkdb

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestIntegrationSelectionsAndExtendedStats(t *testing.T) {
	c := connectIntegration(t, startServer(t, serverConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "spatial", TableSpec{Columns: []ColumnDef{{Name: "n", Type: TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	for x, n := range map[int64]int{-2: 5, -1: 7, 0: 1, 1: 9} {
		if _, err := c.SetBlock(ctx, "spatial", x, 0, Record{"n": n}); err != nil {
			t.Fatal(err)
		}
	}

	bounds := BlockRange{-1, 0, 0, 0}
	first, err := c.GetBlocksPage(ctx, "spatial", bounds, AreaPageOptions{Limit: 1})
	if err != nil || !first.More || first.After == nil || *first.After != (ChunkCoord{-1, 0}) || len(first.Chunks) != 1 ||
		first.Chunks[0].Chunk.Block(0, 0) != nil || first.Chunks[0].Chunk.Block(1, 0)["n"] != uint64(7) {
		t.Fatalf("clipped first page: %+v, %v", first, err)
	}
	second, err := c.GetBlocksPage(ctx, "spatial", bounds, AreaPageOptions{Limit: 1, After: first.After, Where: Where("n > $1", Arg{"n", 1})})
	if err != nil || second.More || len(second.Chunks) != 0 {
		t.Fatalf("filtered final page: %+v, %v", second, err)
	}
	area, err := c.GetAreaPage(ctx, "spatial", -1, 0, 0, 0, AreaPageOptions{Where: Where("n >= $1", Arg{"n", 7})})
	if err != nil || area.More || len(area.Chunks) != 2 || area.Chunks[0].Chunk.Block(0, 0) != nil || area.Chunks[1].Chunk.Block(0, 0) != nil {
		t.Fatalf("filtered area: %+v, %v", area, err)
	}

	for _, selector := range []ChunkSelector{
		{Area: &Area{-1, 0, -1, 0}},
		{Around: &Around{-1, 0, 0}},
	} {
		scan, err := c.ScanChunksWithOptions(ctx, "spatial", ScanOptions{Selector: &selector})
		if err != nil || scan.More || len(scan.Chunks) != 1 || scan.Chunks[0].CX != -1 {
			t.Fatalf("area scan: %+v, %v", scan, err)
		}
	}
	selector := ChunkSelector{Blocks: &bounds}
	scan, err := c.ScanChunksWithOptions(ctx, "spatial", ScanOptions{Selector: &selector, WithData: true})
	if err != nil || len(scan.Chunks) != 2 || scan.Chunks[0].Chunk == nil || scan.Chunks[1].Chunk == nil || scan.Chunks[0].Chunk.Block(0, 0) != nil || scan.Chunks[1].Chunk.Block(1, 0) != nil {
		t.Fatalf("clipped scan: %+v, %v", scan, err)
	}
	aggregate, err := c.Aggregate(ctx, "spatial", selector, CountAll(), SumOf("n"))
	if err != nil || !reflect.DeepEqual(aggregate.Values, []any{int64(2), int64(8)}) {
		t.Fatalf("clipped aggregate: %+v, %v", aggregate, err)
	}

	stats, err := c.TableStats(ctx, "spatial")
	if err != nil || stats.Chunks != 2 {
		t.Fatalf("%+v, %v", stats, err)
	}
	for name, got := range map[string]uint64{
		"cache_bytes": stats.CacheBytes, "history_bytes": stats.HistoryBytes, "open_transactions": stats.OpenTransactions,
		"feed_bytes": stats.FeedBytes, "image_bytes": stats.ImageBytes, "wal_bytes": stats.WALBytes,
		"archive_bytes": stats.ArchiveBytes, "index_bytes": stats.IndexBytes,
	} {
		if want, ok := stats.Fields[name].Uint64(); !ok || got != want {
			t.Fatalf("%s = %d, raw value %+v", name, got, stats.Fields[name])
		}
	}
}

func TestIntegrationMultiAreaSlotAndReplacement(t *testing.T) {
	c := connectIntegration(t, startServer(t, serverConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "regions", TableSpec{Columns: []ColumnDef{{Name: "n", Type: TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	schema, err := c.Schema(ctx, "regions")
	if err != nil {
		t.Fatal(err)
	}
	origin, east := Area{0, 0, 0, 0}, Area{1, 0, 1, 0}
	if err := c.CreateSlotWithOptions(ctx, "regions", "reader", SlotOptions{Areas: []Area{east, origin, east}}); err != nil {
		t.Fatal(err)
	}
	slots, err := c.Slots(ctx, "regions")
	if err != nil || len(slots) != 1 || slots[0].Filters == nil || slots[0].Filters.Area != nil ||
		!reflect.DeepEqual(slots[0].Filters.Areas, [][]int64{{0, 0, 0, 0}, {1, 0, 1, 0}}) {
		t.Fatalf("%+v, %v", slots, err)
	}
	slotted, err := c.Watch(ctx, "regions", WatchOptions{Slot: "reader", Areas: []Area{origin, east}})
	if err != nil {
		t.Fatal(err)
	}
	if err := slotted.Close(); err != nil {
		t.Fatal(err)
	}

	w, err := c.Watch(ctx, "regions", WatchOptions{Area: &origin})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	first, err := c.SetBlock(ctx, "regions", 0, 0, Record{"n": 1})
	if err != nil {
		t.Fatal(err)
	}
	nextExpectedWatch(t, w, "change", first, schema.Version)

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
	if drainErr := <-drained; !errors.Is(drainErr, ErrTimeout) {
		t.Fatal(drainErr)
	}
	if err != nil || boundary.Epoch != w.Start().Epoch || boundary.Revision < first {
		t.Fatal(boundary, err)
	}
	if _, err := c.SetBlock(ctx, "regions", 0, 0, Record{"n": 2}); err != nil {
		t.Fatal(err)
	}
	version, err := c.SetBlock(ctx, "regions", 2, 0, Record{"n": 3})
	if err != nil {
		t.Fatal(err)
	}
	change := nextExpectedWatch(t, w, "change", version, schema.Version, boundary).(*ChangeEvent)
	if len(change.Blocks) != 1 || change.Blocks[0].X != int64(2) {
		t.Fatal(change)
	}
}

func TestIntegrationCatalogAfterRestart(t *testing.T) {
	dir := t.TempDir()
	spec := TableSpec{Columns: []ColumnDef{{Name: "n", Type: TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2}
	var saved Position
	t.Run("save position", func(t *testing.T) {
		c := connectIntegration(t, startServer(t, serverConfig{authNone: true, dataDir: dir}), nil)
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
		c := connectIntegration(t, startServer(t, serverConfig{authNone: true, dataDir: dir}), nil)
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

func TestIntegrationMigrationUnitAtomicity(t *testing.T) {
	c := connectIntegration(t, startServer(t, serverConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "upgrades", TableSpec{Columns: []ColumnDef{{Name: "n", Type: TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	add := "ALTER TABLE upgrades ADD COLUMN staged u8"
	if _, err := c.MigrateUnit(ctx, "refused", add, "ALTER TABLE upgrades ADD COLUMN n u8"); err == nil {
		t.Fatal("duplicate column migration succeeded")
	}
	schema, err := c.Describe(ctx, "upgrades")
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := schema.Column("staged"); exists {
		t.Fatal("the first step leaked from a refused unit")
	}
	unit := []string{add, "ALTER TABLE upgrades RENAME COLUMN staged TO live"}
	for _, status := range []string{"applied", "skipped"} {
		result, err := c.MigrateUnit(ctx, "accepted", unit...)
		if err != nil || result.Status != status {
			t.Fatal(result, err)
		}
	}
	records, err := c.Migrations(ctx)
	if err != nil || len(records) != 1 || records[0].Name != "accepted" || records[0].Statement != unit[0]+"; "+unit[1] {
		t.Fatal(records, err)
	}
}

func TestIntegrationMessagesCommitTimeExpiryAndDiskBudget(t *testing.T) {
	c := connectIntegration(t, startServer(t, serverConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "events", TableSpec{
		Columns:    []ColumnDef{{Name: "n", Type: TypeUint(8)}, {Name: "stamp", Type: TypeUint(64), DefaultCommitTime: true}, {Name: "expiry", Type: TypeUint(64), Null: true}},
		ChunkWidth: 2, ChunkHeight: 2, Options: TableOptions{ExpireColumn: "expiry"},
	})
	schema, err := c.Schema(ctx, "events")
	if err != nil || schema.Options.ExpireColumn != "expiry" || !schema.Columns[1].DefaultCommitTime {
		t.Fatal(schema, err)
	}
	for _, chunks := range []bool{false, true} {
		w, err := c.Watch(ctx, "events", WatchOptions{Chunks: chunks})
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		payload := []byte{0, 7, 255}
		version, err := c.SetBlock(ctx, "events", 0, 0, Record{"n": 5}, WithPublish("events.saved", payload))
		if err != nil {
			t.Fatal(err)
		}
		kind := "change"
		if chunks {
			kind = "chunks"
		}
		event := nextExpectedWatch(t, w, kind, version, schema.Version)
		var messages []Message
		switch event := event.(type) {
		case *ChangeEvent:
			messages = event.Messages
			if event.CommitTimeMs == 0 || len(event.Blocks) != 1 || event.Blocks[0].After["stamp"] != event.CommitTimeMs {
				t.Fatal(event)
			}
		case *ChunksEvent:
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
	_, err = c.SetBlock(ctx, "events", 2, 0, Record{"n": 6})
	var disk *Error
	if !IsCode(err, CodeDiskFull) || !errors.As(err, &disk) || disk.Metadata.Reason != "max_disk_bytes" ||
		disk.Metadata.Limit == nil || *disk.Metadata.Limit != 1 || disk.Metadata.Used == nil || disk.Metadata.Table != "events" {
		t.Fatal(err)
	}
	if err := c.SetMaxDiskBytes(ctx, "events", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetBlock(ctx, "events", 2, 0, Record{"n": 6}); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationFollowerApply(t *testing.T) {
	c := connectIntegration(t, startServer(t, serverConfig{authNone: true}), nil)
	ctx := t.Context()
	createTable(t, c, "replica", TableSpec{
		Columns: []ColumnDef{{Name: "n", Type: TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2, FollowerEpoch: watchEpoch,
	})
	schema, err := c.Describe(ctx, "replica")
	if err != nil || !schema.Follower || schema.Epoch != watchEpoch {
		t.Fatal(schema, err)
	}
	if _, err := c.SetBlock(ctx, "replica", 0, 0, Record{"n": 9}); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	}
	if result, err := c.ApplyProgress(ctx, Position{watchEpoch, 32}); err != nil || result != ApplyApplied {
		t.Fatal(result, err)
	}
	rows := respArray(respArray(respArray(respInt(0), respInt(0), respArray(respBulk("\x07\x00\x00\x00\x00\x00\x00\x00")))), respNull)
	chunks := respArray(respArray(respInt(0), respInt(0), respInt(33), respBulk("rows"), rows))
	frame := []byte(push(respBulk("replication"), respBulk(watchEpoch), respInt(33), respInt(10000), respBulk("primary"),
		respInt(int64(schema.Version)), chunks, respNull, respNull))
	for _, want := range []ApplyResult{ApplyApplied, ApplySkipped} {
		if got, err := c.Apply(ctx, frame); err != nil || got != want {
			t.Fatal(got, err)
		}
	}
	chunk, err := c.GetChunk(ctx, "replica", 0, 0)
	if err != nil || chunk == nil || chunk.Version != 33 || chunk.CommitTimeMS != 10000 || chunk.Block(0, 0)["n"] != uint64(7) {
		t.Fatal(chunk, err)
	}
}

func TestIntegrationBackupStream(t *testing.T) {
	server := startServer(t, serverConfig{tls: true})
	c := connectIntegration(t, server, func(opts *Options) { opts.CA = server.caPEM })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	createTable(t, c, "streamed", TableSpec{Columns: []ColumnDef{{Name: "n", Type: TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	version, err := c.SetBlock(ctx, "streamed", 0, 0, Record{"n": 7})
	if err != nil {
		t.Fatal(err)
	}
	var dst bytes.Buffer
	result, err := c.BackupStream(ctx, &dst)
	if err != nil || result.Tables != 1 || result.Files == 0 || result.Bytes == 0 || !bytes.HasPrefix(dst.Bytes(), []byte("CKST")) ||
		len(result.Cuts) != 1 || result.Cuts[0].Table != "streamed" || result.Cuts[0].Position.Revision < version ||
		!validEpoch(result.Cuts[0].Position.Epoch) {
		t.Fatal(result, dst.Len(), err)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationBlockSelection3D(t *testing.T) {
	c := connectIntegration(t, startServer(t, serverConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "volume", TableSpec{
		Columns:    []ColumnDef{{Name: "n", Type: TypeUint(8)}},
		ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 2,
	})
	for _, z := range []int64{-2, -1, 0} {
		if _, err := c.SetBlock3D(ctx, "volume", 0, 0, z, Record{"n": 7}); err != nil {
			t.Fatal(err)
		}
	}
	bounds := BlockRange3D{0, 0, -1, 0, 0, -1}
	page, err := c.GetBlocksPage3D(ctx, "volume", bounds, AreaPageOptions3D{})
	if err != nil || page.More || len(page.Chunks) != 1 || page.Chunks[0].CZ != -1 ||
		page.Chunks[0].Chunk.Block3D(0, 0, 0) != nil || page.Chunks[0].Chunk.Block3D(0, 0, 1)["n"] != uint64(7) {
		t.Fatal(page, err)
	}
	selector := ChunkSelector{Blocks3D: &bounds}
	scan, err := c.ScanChunks3DWithOptions(ctx, "volume", ScanOptions3D{Selector: &selector})
	if err != nil || scan.More || len(scan.Chunks) != 1 || scan.Chunks[0].CZ != -1 {
		t.Fatal(scan, err)
	}
	rows, err := c.AggregateByChunk(ctx, "volume", selector, CountAll())
	if err != nil || !reflect.DeepEqual(rows, []AggregateRow{{CZ: -1, Values: []any{int64(1)}}}) {
		t.Fatal(rows, err)
	}
}
