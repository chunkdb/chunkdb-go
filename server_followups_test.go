package chunkdb

import (
	"bytes"
	"errors"
	"math"
	"net"
	"reflect"
	"strings"
	"testing"
)

func followupHello(features ...string) string {
	items := make([]string, 0, len(features))
	for _, feature := range features {
		items = append(items, respBulk(feature))
	}
	return strings.Replace(helloReply, "%8\r\n", "%9\r\n", 1) + respBulk("features") + respArray(items...)
}

func TestFrozenStatusAndExtendedStatsReplies(t *testing.T) {
	features := []string{"enabled", respArray(), "compat", respInt(0), "ro_compat", respInt(0), "incompat", respInt(0)}
	reason := "its slots' durable frontier stopped because durability failure"
	table := respMap(append([]string{"name", respBulk("world"), "state", respBulk("frozen"), "reason", respBulk(reason)}, features...)...)
	statusWire := respMap("directory", respMap(features...), "activation_pending", respBool(false), "tables", respArray(table))
	status, err := parseStatus(readOne(t, statusWire))
	if err != nil || len(status.Tables) != 1 || status.Tables[0].State != "frozen" || status.Tables[0].Reason == nil || *status.Tables[0].Reason != reason {
		t.Fatalf("%+v, %v", status, err)
	}
	if _, err := parseStatus(readOne(t, strings.Replace(statusWire, respBulk(reason), respNull, 1))); !errors.Is(err, ErrProtocol) {
		t.Fatal("accepted a frozen table without its reason", err)
	}

	statsWire := respMap("epoch", respBulk(watchEpoch), "revision", respNull, "dims", respInt(3),
		"tombstones", respInt(2), "retained_deletion_floor", respInt(9), "cache_bytes", "(18446744073709551615\r\n",
		"history_bytes", respInt(200), "open_transactions", respInt(1), "feed_bytes", respInt(300),
		"image_bytes", respInt(400), "wal_bytes", respInt(500), "archive_bytes", respInt(600), "index_bytes", respInt(700))
	stats, err := parseTableStats(readOne(t, statsWire))
	if err != nil || stats.Revision != nil || stats.CacheBytes != math.MaxUint64 || stats.HistoryBytes != 200 ||
		stats.OpenTransactions != 1 || stats.FeedBytes != 300 || stats.ImageBytes != 400 || stats.WALBytes != 500 ||
		stats.ArchiveBytes != 600 || stats.IndexBytes != 700 {
		t.Fatalf("%+v, %v", stats, err)
	}
	if _, err := parseTableStats(readOne(t, strings.Replace(statsWire, respInt(700), respInt(-1), 1))); !errors.Is(err, ErrProtocol) {
		t.Fatal("accepted a negative byte count", err)
	}
}

func TestMultiAreaSlotFiltersAndCreateWire(t *testing.T) {
	first := respArray(respInt(-2), respInt(0), respInt(-1), respInt(1))
	second := respArray(respInt(1), respInt(0), respInt(2), respInt(1))
	filtersWire := func(area, areas string) string {
		return respMap("area", area, "areas", areas, "column_ids", respNull, "columns", respNull, "no_before", respBool(false), "chunks", respBool(true))
	}
	wire := filtersWire(respNull, respArray(first, second))
	filters, err := parseSlotFilters(readOne(t, wire))
	if err != nil || filters.Area != nil || !filters.Chunks || !reflect.DeepEqual(filters.Areas, [][]int64{{-2, 0, -1, 1}, {1, 0, 2, 1}}) {
		t.Fatalf("%+v, %v", filters, err)
	}
	for _, wire := range []string{filtersWire(first, respArray(first, second)), filtersWire(respNull, respArray(second, first)),
		filtersWire(respNull, respArray(first, first)), filtersWire(respNull, respArray()), filtersWire(first, respNull)} {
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
			writeRaw(conn, followupHello("watch_area_replace"))
		case "DESCRIBE world":
			writeRaw(conn, describeReply("world", 1, []string{fakeColumn(1, "n", "u8", false, false, respNull)}))
		case "WATCH world AREA 0 0 TO 0 0":
			writeRaw(conn, respMap("epoch", respBulk(watchEpoch), "revision", respInt(10)))
		case "WATCH AREA 1 0 0 TO 1 0 0":
			writeRaw(conn, "-ERR INVALID_ARGUMENT reason=invalid_argument wrong dimensions\r\n")
		case "WATCH AREA 1 0 TO 1 0, AREA 2 0 TO 2 0":
			writeRaw(conn, push(respBulk("progress"), respBulk(watchEpoch), respInt(11))+
				respMap("epoch", respBulk(watchEpoch), "revision", respInt(11))+
				push(respBulk("progress"), respBulk(watchEpoch), respInt(12)))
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
	if replaced.err != nil || replaced.position != (Position{watchEpoch, 11}) {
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
			writeRaw(conn, followupHello("watch_catalog"))
		case "UNWATCH":
			writeSimple(conn, "OK")
		default:
			writeRaw(conn, respMap("epoch", respBulk(watchEpoch), "revision", "(18446744073709551615\r\n"))
		}
	})
	c := newTestClient(t, server, nil)
	position := Position{watchEpoch, math.MaxUint64}
	w, err := c.WatchCatalogAfter(t.Context(), position)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.Start() != position || server.lastCommand(t) != "WATCH CATALOG AFTER "+watchEpoch+" 18446744073709551615" {
		t.Fatalf("start=%+v, command=%q", w.Start(), server.lastCommand(t))
	}
}

func TestMigrationUnitAndApplyReplies(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, statement string) {
		if strings.HasPrefix(statement, "MIGRATE") {
			writeSimple(conn, "applied")
		} else {
			writeSimple(conn, "skipped")
		}
	}))
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	result, err := c.MigrateUnit(ctx, "upgrade", " ALTER TABLE world ADD COLUMN title text(12) DEFAULT 'a;b' ", "ALTER TABLE world ADD COLUMN v u8")
	if err != nil || result != (MigrationResult{"upgrade", "applied"}) || server.lastCommand(t) != "MIGRATE 'upgrade' ALTER TABLE world ADD COLUMN title text(12) DEFAULT 'a;b'; ALTER TABLE world ADD COLUMN v u8" {
		t.Fatal(result, err, server.lastCommand(t))
	}
	applied, err := c.ApplyProgress(ctx, Position{watchEpoch, math.MaxUint64})
	params := server.lastParams(t)
	if err != nil || applied != ApplySkipped || server.lastCommand(t) != "APPLY $1" || len(params) != 1 ||
		string(params[0]) != push(respBulk("progress"), respBulk(watchEpoch), "(18446744073709551615\r\n") {
		t.Fatal(applied, err, params)
	}
}

func TestTableOptionsAndDiskFullReplies(t *testing.T) {
	columns := respArray(fakeColumn(1, "stamp", "u64", false, false, respBulk("COMMIT_TIME")),
		fakeColumn(2, "expiry", "u64", true, false, respNull),
		fakeColumn(3, "label", "text(16)", false, false, respBulk("COMMIT_TIME")))
	description := respMap("table", respBulk("world"), "epoch", respBulk(watchEpoch), "version", respInt(1), "columns", columns,
		"chunk", respArray(respInt(2), respInt(2)), "large", respArray(respInt(2), respInt(2)),
		"options", respMap("follower", respBool(true), "expire_column", respBulk("expiry"), "max_disk_bytes", "(18446744073709551615\r\n"))
	schema, err := parseSchema(readOne(t, description))
	if err != nil || !schema.Follower || !schema.Columns[0].DefaultCommitTime || schema.Columns[0].Default != nil ||
		schema.Columns[2].DefaultCommitTime || schema.Columns[2].Default != "COMMIT_TIME" || schema.Options.ExpireColumn != "expiry" ||
		schema.Options.MaxDiskBytes != math.MaxUint64 {
		t.Fatalf("%+v, %v", schema, err)
	}
	for _, wire := range []string{
		"-ERR DISK_FULL reason=min_free_disk available=12 limit=20 below floor\r\n",
		"-ERR DISK_FULL reason=max_disk_bytes table=world used=12 limit=10 above budget\r\n",
		"-ERR DISK_FULL reason=disk_full no space\r\n",
	} {
		err := replyError(PhaseResponse, "SET BLOCK", readOne(t, wire))
		var result *Error
		if !errors.As(err, &result) || result.ServerCode != CodeDiskFull || result.RetryClass != RetryBackoff {
			t.Fatal(err)
		}
		m := result.Metadata
		switch m.Reason {
		case "min_free_disk":
			if m.Available == nil || *m.Available != 12 || m.Limit == nil || *m.Limit != 20 || m.Used != nil {
				t.Fatal(m)
			}
		case "max_disk_bytes":
			if m.Used == nil || *m.Used != 12 || m.Limit == nil || *m.Limit != 10 || m.Available != nil || m.Table != "world" {
				t.Fatal(m)
			}
		case "disk_full":
			if m.Available != nil || m.Used != nil || m.Limit != nil {
				t.Fatal(m)
			}
		default:
			t.Fatal(m)
		}
	}
}

func TestPublishRequestAndMessagesPushes(t *testing.T) {
	payload := []byte{0, '\r', '\n', 255}
	header := []string{respBulk(watchEpoch), respInt(11), respInt(123), respNull, respInt(1), respArray(), respNull, respNull}
	messages := respArray(respArray(respBulk("world.changes"), respBulk(string(payload))), respArray(respBulk("_empty"), respBulk("")))
	change := push(append([]string{respBulk("change")}, append(header, respArray(), messages)...)...)
	chunks := push(append([]string{respBulk("chunks")}, append(header, messages)...)...)
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch commandOf(line) {
		case "HELLO":
			writeRaw(conn, followupHello("messages"))
		case "DESCRIBE":
			writeRaw(conn, describeReply("world", 1, []string{fakeColumn(1, "n", "u8", false, false, respNull)}))
		case "WATCH":
			writeRaw(conn, respMap("epoch", respBulk(watchEpoch), "revision", respInt(10))+change+chunks)
		case "UNWATCH":
			writeSimple(conn, "OK")
		default:
			writeRaw(conn, respInt(2))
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
	bad := readOne(t, respArray(respArray(respBulk("bad channel"), respNull)))
	if _, err := parseMessages(bad); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestSelectionStatementsAndFilteredPageReplies(t *testing.T) {
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch commandOf(line) {
		case "HELLO":
			writeRaw(conn, followupHello("area_paging", "scan_area", "block_selection"))
		case "DESCRIBE":
			writeRaw(conn, modelDescription(2, false))
		case "SCAN CHUNKS":
			if strings.Contains(line, "BLOCKS") {
				writeRaw(conn, respMap("chunks", respArray(), "more", respBool(true),
					"epoch", respBulk(strings.Repeat("a", 32)), "position", respInt(9),
					"retained_deletion_floor", respInt(0), "after", respArray(respInt(-1), respInt(0))))
			} else {
				writeRaw(conn, scanReply(respArray(), false, respInt(9), 0))
			}
		case "GET AREA", "GET BLOCKS":
			writeRaw(conn, respArray(respInt(7), areaPageWire(nil, true, []int64{-1, 0})))
		case "AGGREGATE":
			writeRaw(conn, respMap("count(*)", respInt(1)))
		}
	})
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	bounds := BlockRange{-1, 0, 0, 0}
	for _, test := range []struct {
		selector ChunkSelector
		clause   string
	}{
		{ChunkSelector{Area: &Area{-1, 0, 0, 0}}, "AREA -1 0 TO 0 0"},
		{ChunkSelector{Around: &Around{-1, 0, 1}}, "AREA AROUND -1 0 RADIUS 1"},
		{ChunkSelector{Blocks: &bounds}, "BLOCKS -1 0 TO 0 0"},
	} {
		page, err := c.ScanChunksWithOptions(ctx, "space", ScanOptions{Selector: &test.selector, Limit: 1})
		if err != nil || server.lastCommand(t) != "SCAN CHUNKS FROM space "+test.clause+" LIMIT 1" {
			t.Fatal(page, err, server.lastCommand(t))
		}
		if test.selector.Blocks != nil && (!page.More || page.After == nil || *page.After != (ChunkCoord{-1, 0}) || len(page.Chunks) != 0) {
			t.Fatal(page)
		}
	}
	options := AreaPageOptions{Limit: 1, Where: Where("n > $1", Arg{"n", 1})}
	checkPage := func(page AreaPage, err error) {
		t.Helper()
		if err != nil || !page.More || page.After == nil || *page.After != (ChunkCoord{-1, 0}) || len(page.Chunks) != 0 {
			t.Fatal(page, err)
		}
	}
	checkPage(c.GetBlocksPage(ctx, "space", bounds, options, "n"))
	if got := server.lastCommand(t); got != "GET BLOCKS -1 0 TO 0 0 FROM space COLUMNS n LIMIT 1 WITH SCHEMA WHERE n > $1" {
		t.Fatal(got)
	}
	checkPage(c.GetAreaPage(ctx, "space", -1, 0, 0, 0, options, "n"))
	if got := server.lastCommand(t); got != "GET AREA -1 0 TO 0 0 FROM space COLUMNS n LIMIT 1 WITH SCHEMA WHERE n > $1" {
		t.Fatal(got)
	}
	result, err := c.Aggregate(ctx, "space", ChunkSelector{Blocks: &bounds}, CountAll())
	if err != nil || len(result.Values) != 1 || result.Values[0] != int64(1) || server.lastCommand(t) != "AGGREGATE BLOCKS -1 0 TO 0 0 FROM space COUNT(*)" {
		t.Fatal(result, err, server.lastCommand(t))
	}
}
