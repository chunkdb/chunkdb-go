package integration_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationAreasAndScans(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)

	// One block in each of chunks (-1, 0), (0, 0), (0, 1), (2, -1), (5, 5).
	chunks := []chunkdb.ChunkCoord{{CX: -1, CY: 0}, {CX: 0, CY: 0}, {CX: 0, CY: 1}, {CX: 2, CY: -1}, {CX: 5, CY: 5}}
	for i, c := range chunks {
		if _, err := client.SetBlock(ctx, "", c.CX*4+1, c.CY*4+2, chunkdb.Record{"id": i, "name": "n"}); err != nil {
			t.Fatalf("SetBlock: %v", err)
		}
	}

	area, err := client.GetArea(ctx, "", -1, -1, 2, 1)
	if err != nil {
		t.Fatalf("GetArea: %v", err)
	}
	var got []chunkdb.ChunkCoord
	for _, entry := range area {
		got = append(got, chunkdb.ChunkCoord{CX: entry.CX, CY: entry.CY})
		if block := entry.Chunk.Block(1, 2); block == nil || block["name"] != "n" {
			t.Fatalf("chunk %d %d: got %v", entry.CX, entry.CY, block)
		}
	}
	if !slices.Equal(got, chunks[:4]) {
		t.Fatalf("got %v, want %v", got, chunks[:4])
	}

	around, err := client.GetAreaAround(ctx, "", 0, 0, 1, "id")
	if err != nil || len(around) != 3 || len(around[0].Chunk.Columns) != 1 {
		t.Fatalf("GetAreaAround: %+v, %v", around, err)
	}
	if _, err := client.GetArea(ctx, "", 0, 0, int64(client.ServerInfo().MaxAreaChunks), 0); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
		t.Fatalf("got %v, want INVALID_ARGUMENT for a too large area", err)
	}

	page, err := client.ScanChunks(ctx, "", nil, 2)
	if err != nil || !page.More || !slices.Equal(page.Chunks, chunks[:2]) {
		t.Fatalf("ScanChunks: %+v, %v", page, err)
	}
	page, err = client.ScanChunks(ctx, "", &page.Chunks[1], 0)
	if err != nil || page.More || !slices.Equal(page.Chunks, chunks[2:]) {
		t.Fatalf("ScanChunks after: %+v, %v", page, err)
	}
	var all []chunkdb.ChunkCoord
	for coord, err := range client.AllChunks(ctx, "", 2) {
		if err != nil {
			t.Fatalf("AllChunks: %v", err)
		}
		all = append(all, coord)
	}
	if !slices.Equal(all, chunks) {
		t.Fatalf("got %v, want %v", all, chunks)
	}
	for _, err := range client.AllChunks(ctx, "nowhere", 0) {
		if !chunkdb.IsCode(err, chunkdb.CodeNoTable) {
			t.Fatalf("got %v, want NO_TABLE", err)
		}
	}
}

func enableLookupTestIndexes(t *testing.T, client *chunkdb.Client) {
	t.Helper()
	for _, feature := range []string{"feature_activation", "secondary_indexes"} {
		if err := client.EnableFeature(t.Context(), feature); err != nil {
			t.Fatalf("EnableFeature(%s): %v", feature, err)
		}
	}
}

func requireLookupPlanError(t *testing.T, err error, reason string) {
	t.Helper()
	var serverErr *chunkdb.Error
	if !errors.As(err, &serverErr) || serverErr.ServerCode != chunkdb.CodeInvalidArgument || serverErr.Metadata.Reason != reason {
		t.Fatalf("lookup error = %v, want INVALID_ARGUMENT reason=%s", err, reason)
	}
}

func TestIntegrationReadOnlyBlockLookupIndexes(t *testing.T) {
	dir := t.TempDir()
	writer := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{DataDir: dir}), nil)
	ctx := t.Context()
	enableLookupTestIndexes(t, writer)
	const table = "lookup_reader"
	createTable(t, writer, table, chunkdb.TableSpec{
		Columns:    []chunkdb.ColumnDef{{Name: "tile", Type: chunkdb.TypeUint(8)}, {Name: "label", Type: chunkdb.TypeText(16)}},
		ChunkWidth: 2, ChunkHeight: 2,
	})
	if _, err := writer.SetBlock(ctx, table, 0, 0, chunkdb.Record{"tile": 3, "label": "road"}); err != nil {
		t.Fatal(err)
	}
	if err := writer.FlushWAL(ctx); err != nil {
		t.Fatal(err)
	}
	readerConfig := integration.ServerConfig{DataDir: dir, Args: []string{"--read-only"}}
	beforeIndexes := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, readerConfig), nil)
	if err := writer.CreateIndex(ctx, table, "by_tile", "tile"); err != nil {
		t.Fatal(err)
	}
	if err := writer.CreateIndexWithOptions(ctx, table, "by_label", "label", chunkdb.IndexOptions{Prefix: 2}); err != nil {
		t.Fatal(err)
	}

	const tileFirst = "tile = 3 AND label = 'road'"
	const labelFirst = "label = 'road' AND tile = 3"
	assertRoad := func(client *chunkdb.Client, where string, allowScan bool) {
		t.Helper()
		page, err := client.GetBlocksWhere(ctx, table, chunkdb.Where(where), chunkdb.BlockLookupOptions{Dims: 2, AllowScan: allowScan}, "label")
		if err != nil || page.More || len(page.Rows) != 1 || string(page.Rows[0][2].Bulk) != "road" {
			t.Fatalf("lookup %q with AllowScan=%v: %+v, %v", where, allowScan, page, err)
		}
	}
	_, err := beforeIndexes.GetBlocksWhere(ctx, table, chunkdb.Where(tileFirst), chunkdb.BlockLookupOptions{}, "label")
	requireLookupPlanError(t, err, "no_index")
	assertRoad(beforeIndexes, tileFirst, true)

	reader := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, readerConfig), nil)
	assertRoad(reader, tileFirst, false)
	if err := writer.DropIndex(ctx, table, "by_tile"); err != nil {
		t.Fatal(err)
	}
	_, err = reader.GetBlocksWhere(ctx, table, chunkdb.Where(tileFirst), chunkdb.BlockLookupOptions{}, "label")
	requireLookupPlanError(t, err, "index_unavailable")
	assertRoad(reader, tileFirst, true)
	assertRoad(reader, labelFirst, false)
}

// explainLookups checks the plan of each kind of read. indexed selects tiles 1
// to 10 through by_tile, and scanned cannot use it.
func explainLookups(t *testing.T, client *chunkdb.Client, table string, indexed, scanned *chunkdb.Condition) {
	t.Helper()
	ctx := t.Context()
	index := &chunkdb.ReadPlanIndex{Name: "by_tile", Column: "tile", Ranges: []chunkdb.IndexRange{
		{Low: int64(1), IncludeLow: true, High: int64(10), IncludeHigh: true},
	}}
	small := chunkdb.BlockRange{X1: 1, Y1: 1}
	selector := chunkdb.ChunkSelector{Blocks: &small}
	for _, tc := range []struct {
		read chunkdb.ReadSpec
		want chunkdb.ReadPlan
	}{
		{chunkdb.ReadBlocksWhere(table, indexed, chunkdb.BlockLookupOptions{}, "tile"),
			chunkdb.ReadPlan{Statement: "GET BLOCKS", Access: chunkdb.AccessIndex, Index: index, AllowScan: chunkdb.ScanNotNeeded}},
		{chunkdb.ReadBlocksWhere(table, scanned, chunkdb.BlockLookupOptions{}),
			chunkdb.ReadPlan{Statement: "GET BLOCKS", Access: chunkdb.AccessScan, Residual: scanned.Text, Reason: "no_index", AllowScan: chunkdb.ScanNeeded, Refused: true}},
		{chunkdb.ReadBlocksWhere(table, scanned, chunkdb.BlockLookupOptions{AllowScan: true}),
			chunkdb.ReadPlan{Statement: "GET BLOCKS", Access: chunkdb.AccessScan, Residual: scanned.Text, Reason: "no_index", AllowScan: chunkdb.ScanNeeded}},
		{chunkdb.ReadBlocksPage(table, small, chunkdb.AreaPageOptions{Where: indexed}),
			chunkdb.ReadPlan{Statement: "GET BLOCKS", Access: chunkdb.AccessScan, Residual: indexed.Text, Reason: "small_selection", AllowScan: chunkdb.ScanNotNeeded}},
		{chunkdb.ReadAreaPage(table, 0, 0, 1, 1, chunkdb.AreaPageOptions{}),
			chunkdb.ReadPlan{Statement: "GET AREA", Access: chunkdb.AccessScan, Reason: "statement_scans", AllowScan: chunkdb.ScanNotNeeded}},
		{chunkdb.ReadChunkScan(table, chunkdb.ScanOptions{}),
			chunkdb.ReadPlan{Statement: "SCAN CHUNKS", Access: chunkdb.AccessScan, Reason: "statement_scans", AllowScan: chunkdb.ScanNotNeeded}},
		{chunkdb.ReadAggregate(table, selector, indexed, chunkdb.CountAll()),
			chunkdb.ReadPlan{Statement: "AGGREGATE", Access: chunkdb.AccessScan, Residual: indexed.Text, Reason: "statement_scans", AllowScan: chunkdb.ScanNotNeeded}},
	} {
		got, err := client.Explain(ctx, tc.read)
		if err != nil || (got.Detail == "") != (got.Reason == "") {
			t.Fatalf("Explain: %+v, %v", got, err)
		}
		tc.want.Table, got.Detail = table, ""
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("got %+v, want %+v", got, tc.want)
		}
	}
	if _, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		plan, err := tx.Explain(ctx, chunkdb.ReadBlocksWhere(table, indexed, chunkdb.BlockLookupOptions{}))
		if err == nil && (plan.Access != chunkdb.AccessIndex || plan.AllowScan != chunkdb.ScanOnIndexLimit) {
			t.Errorf("got %+v", plan)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Explain(ctx, chunkdb.ReadBlocksWhere("missing", indexed, chunkdb.BlockLookupOptions{})); !chunkdb.IsCode(err, chunkdb.CodeNoTable) {
		t.Fatalf("got %v, want NO_TABLE", err)
	}
}

func TestIntegrationBlockLookupBoundsAndCursorIdentity(t *testing.T) {
	client := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{}), nil)
	ctx := t.Context()
	enableLookupTestIndexes(t, client)
	const table = "lookup_bounds"
	const otherTable = "lookup_other"
	spec := chunkdb.TableSpec{
		Columns:    []chunkdb.ColumnDef{{Name: "tile", Type: chunkdb.TypeUint(8)}, {Name: "min_tile", Type: chunkdb.TypeUint(8)}},
		ChunkWidth: 2, ChunkHeight: 2,
	}
	createTable(t, client, table, spec)
	createTable(t, client, otherTable, spec)
	for i, values := range [][2]int{{3, 1}, {8, 9}, {5, 3}} {
		if _, err := client.SetBlock(ctx, table, int64(i*2), 0, chunkdb.Record{"tile": values[0], "min_tile": values[1]}); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.CreateIndex(ctx, table, "by_tile", "tile"); err != nil {
		t.Fatal(err)
	}
	indexed := chunkdb.Where("tile BETWEEN $1 AND $2", chunkdb.Arg{Column: "tile", Value: 1}, chunkdb.Arg{Column: "tile", Value: 10})
	scanned := chunkdb.Where("tile BETWEEN min_tile AND 10")
	_, err := client.GetBlocksWhere(ctx, table, scanned, chunkdb.BlockLookupOptions{Dims: 2}, "tile")
	requireLookupPlanError(t, err, "no_index")
	if client.ServerInfo().Supports("explain") {
		explainLookups(t, client, table, indexed, scanned)
	}

	assertInvalidCursor := func(target string, where *chunkdb.Condition, opts chunkdb.BlockLookupOptions) {
		t.Helper()
		_, err := client.GetBlocksWhere(ctx, target, where, opts, "tile")
		var serverErr *chunkdb.Error
		if !errors.As(err, &serverErr) || serverErr.ServerCode != chunkdb.CodeInvalidArgument || serverErr.ServerMessage != "invalid GET BLOCKS lookup cursor" {
			t.Fatalf("lookup on %s using cursor from %q: got %v, want invalid lookup cursor", target, where.Text, err)
		}
	}
	cases := []struct {
		where *chunkdb.Condition
		opts  chunkdb.BlockLookupOptions
		want  []int64
	}{
		{indexed, chunkdb.BlockLookupOptions{Dims: 2}, []int64{3, 5, 8}},
		{scanned, chunkdb.BlockLookupOptions{Dims: 2, AllowScan: true}, []int64{3, 5}},
	}
	for i := range cases {
		tc := &cases[i]
		page, err := client.GetBlocksWhere(ctx, table, tc.where, tc.opts, "tile")
		if err != nil || page.More || len(page.Rows) != len(tc.want) {
			t.Fatalf("lookup %q: %+v, %v", tc.where.Text, page, err)
		}
		for j, row := range page.Rows {
			if value, ok := row[2].Int64(); !ok || value != tc.want[j] {
				t.Fatalf("lookup %q row %d: got %v, want tile %d", tc.where.Text, j, row, tc.want[j])
			}
		}
		tc.opts.Limit = 1
		page, err = client.GetBlocksWhere(ctx, table, tc.where, tc.opts, "tile")
		if err != nil || !page.More || page.After == "" || len(page.Rows) != 1 {
			t.Fatalf("first lookup page %q: %+v, %v", tc.where.Text, page, err)
		}
		tc.opts.After = page.After
		assertInvalidCursor(otherTable, tc.where, tc.opts)
	}
	if err := client.AddColumn(ctx, table, chunkdb.ColumnDef{Name: "extra", Type: chunkdb.TypeUint(8)}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		assertInvalidCursor(table, tc.where, tc.opts)
		tc.opts.After = ""
		page, err := client.GetBlocksWhere(ctx, table, tc.where, tc.opts, "tile")
		if err != nil || !page.More || len(page.Rows) != 1 {
			t.Fatalf("restarted lookup %q: %+v, %v", tc.where.Text, page, err)
		}
	}
}

func TestIntegrationFoundationMetadata(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	c := testclient.Connect(t, server, func(o *chunkdb.Options) {
		o.SessionOptions = map[string]any{"client_name": "metadata-check", "statement_timeout_ms": uint64(0), "default_tag": []byte{}, "future_option": true}
	})
	info := c.ServerInfo()
	if info.ConnectionID == 0 || !info.Supports("protocol_foundation") || !info.Supports("read_metadata") {
		t.Fatal(info)
	}
	if info.Supports("write_tags") {
		tag, applied := info.Options["default_tag"]
		_, deferred := info.NotApplied["default_tag"]
		if !applied || tag.Kind != chunkdb.ReplyBulk || len(tag.Bulk) != 0 || deferred {
			t.Fatalf("fresh directory did not apply the empty tag: options=%v, not_applied=%v", info.Options, info.NotApplied)
		}
	} else if info.NotApplied["default_tag"] != "implementation_pending" {
		t.Fatal(info.NotApplied)
	}
	if info.NotApplied["future_option"] != "unknown_option" {
		t.Fatal(info.NotApplied)
	}
	if info.Supports("statement_timeout") {
		if value, ok := info.Options["statement_timeout_ms"].Uint64(); !ok || value != 0 {
			t.Fatal(info.Options)
		}
	} else if info.NotApplied["statement_timeout_ms"] != "implementation_pending" {
		t.Fatal(info.NotApplied)
	}
	if string(info.Options["client_name"].Bulk) != "metadata-check" {
		t.Fatal(info.Options)
	}
	createTable(t, c, "foundation", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "id", Type: chunkdb.TypeUint(8)}, {Name: "other", Type: chunkdb.TypeBool()}}, ChunkWidth: 2, ChunkHeight: 2})
	schema, err := c.Describe(t.Context(), "foundation")
	if err != nil || schema.Revision == nil || schema.Dims != 2 {
		t.Fatal(schema, err)
	}
	absent, err := c.GetBlockWithMetadata(t.Context(), "foundation", 100, 100)
	if err != nil || absent.Record != nil || absent.Version != nil || absent.SchemaVersion != schema.Version {
		t.Fatal(absent, err)
	}
	version, err := c.SetBlock(t.Context(), "foundation", 0, 0, chunkdb.Record{"id": 7})
	if err != nil {
		t.Fatal(err)
	}
	read, err := c.GetBlockWithMetadata(t.Context(), "foundation", 0, 0, "id")
	if err != nil || read.Version == nil || *read.Version != version || read.Record["id"] != uint64(7) {
		t.Fatal(read, err)
	}
	absent, err = c.GetBlockWithMetadata(t.Context(), "foundation", 1, 0)
	if err != nil || absent.Record != nil || absent.Version == nil || *absent.Version != version {
		t.Fatal(absent, err)
	}
	_, err = c.Transaction(t.Context(), func(tx *chunkdb.Tx) error {
		read, err := tx.GetBlockWithMetadata(t.Context(), "foundation", 0, 0, "id")
		if err != nil {
			return err
		}
		if read.Version == nil || *read.Version != version || read.Record["id"] != uint64(7) {
			t.Fatal(read)
		}
		if err := tx.SetBlock(t.Context(), "foundation", 0, 0, chunkdb.Record{"id": 9}); err != nil {
			return err
		}
		read, err = tx.GetBlockWithMetadata(t.Context(), "foundation", 0, 0, "id")
		if err != nil {
			return err
		}
		if read.Version != nil || read.Record["id"] != uint64(9) {
			t.Fatal(read)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	area, err := c.GetAreaWithSchema(t.Context(), "foundation", 0, 0, 0, 0, "id")
	if err != nil || area.SchemaVersion != schema.Version || len(area.Chunks) != 1 || area.Chunks[0].Chunk.Block(0, 0)["id"] != uint64(9) {
		t.Fatal(area, err)
	}
	if err := c.EnableFeature(t.Context(), "feature_activation"); err != nil {
		t.Fatal(err)
	}
	status, err := c.Status(t.Context())
	if err != nil || status.ActivationPending || !slices.Contains(status.Directory.Enabled, "feature_activation") {
		t.Fatal(status, err)
	}
	if len(status.Tables) != 1 || status.Tables[0].Name != "foundation" {
		t.Fatal(status.Tables)
	}
	if err := c.CreateSlotWithOptions(t.Context(), "foundation", "consumer", chunkdb.SlotOptions{Columns: []string{"id"}, NoBefore: true, Chunks: true}); err != nil {
		t.Fatal(err)
	}
	if err := c.RenameColumn(t.Context(), "foundation", "id", "renamed"); err != nil {
		t.Fatal(err)
	}
	slots, err := c.Slots(t.Context(), "foundation")
	if err != nil || len(slots) != 1 || slots[0].Filters == nil {
		t.Fatal(slots, err)
	}
	if len(slots[0].Filters.ColumnIDs) != 1 || len(slots[0].Filters.Columns) != 1 || slots[0].Filters.Columns[0] == nil || slots[0].Filters.ColumnIDs[0] != uint64(schema.Columns[0].ID) || *slots[0].Filters.Columns[0] != "renamed" || !slots[0].Filters.Chunks {
		t.Fatal(slots, err)
	}
	if err := c.DropColumn(t.Context(), "foundation", "renamed"); err != nil {
		t.Fatal(err)
	}
	slots, err = c.Slots(t.Context(), "foundation")
	if err != nil || len(slots) != 1 || slots[0].Filters == nil || len(slots[0].Filters.Columns) != 1 {
		t.Fatal(slots, err)
	}
	if !slots[0].Lost || slots[0].LostReason == nil || *slots[0].LostReason != "schema_filter" || slots[0].Filters.Columns[0] != nil {
		t.Fatal(slots, err)
	}
}

func TestIntegrationAggregate(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	c := testclient.Connect(t, server, nil)
	ctx := t.Context()
	for _, statement := range []string{
		"CREATE TABLE agg (h i16, d f64 NULL, u u64) CHUNK 2 x 2",
		"SET BLOCK 0 0 IN agg h = 12, d = 1.5, u = 18446744073709551615",
		"SET BLOCK 1 0 IN agg h = 5, u = 18446744073709551615",
		"SET BLOCK 2 0 IN agg h = -3, d = 0.5",
		"CREATE TABLE agg3 (h i16) CHUNK 2 x 2 x 2",
		"SET BLOCK 0 0 2 IN agg3 h = 4",
	} {
		if _, err := c.Do(ctx, statement); err != nil {
			t.Fatal(statement, err)
		}
	}
	area := chunkdb.ChunkSelector{Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 1, CY1: 0}}
	result, err := c.Aggregate(ctx, "agg", area, chunkdb.CountAll(), chunkdb.SumOf("h"), chunkdb.MinOf("h"), chunkdb.MaxOf("d"), chunkdb.AvgOf("d"), chunkdb.SumOf("u"))
	if err != nil {
		t.Fatal(err)
	}
	sum, _ := new(big.Int).SetString("36893488147419103230", 10)
	if want := []any{int64(3), int64(14), int64(-3), 1.5, 1.0, sum}; !reflect.DeepEqual(result.Values, want) {
		t.Fatalf("%+v", result)
	}
	rows, err := c.AggregateByChunk(ctx, "agg", area, chunkdb.CountAll(), chunkdb.SumOf("h"))
	if err != nil {
		t.Fatal(err)
	}
	if want := []chunkdb.AggregateRow{{CX: 0, CY: 0, Values: []any{int64(2), int64(17)}}, {CX: 1, CY: 0, Values: []any{int64(1), int64(-3)}}}; !reflect.DeepEqual(rows, want) {
		t.Fatalf("%+v", rows)
	}
	empty, err := c.Aggregate(ctx, "agg", chunkdb.ChunkSelector{Chunk: &chunkdb.ChunkCoord{CX: 5, CY: 5}}, chunkdb.CountAll(), chunkdb.SumOf("h"))
	if err != nil || !reflect.DeepEqual(empty.Values, []any{int64(0), nil}) {
		t.Fatalf("%+v %v", empty, err)
	}
	around, err := c.AggregateByChunk(ctx, "agg", chunkdb.ChunkSelector{Around: &chunkdb.Around{CX: 0, CY: 0, Radius: 1}}, chunkdb.CountAll())
	if err != nil || len(around) != 2 {
		t.Fatalf("%+v %v", around, err)
	}
	rows3D, err := c.AggregateByChunk(ctx, "agg3", chunkdb.ChunkSelector{Area3D: &chunkdb.Area3D{CX0: 0, CY0: 0, CZ0: 0, CX1: 1, CY1: 1, CZ1: 1}}, chunkdb.MaxOf("h"))
	if err != nil || !reflect.DeepEqual(rows3D, []chunkdb.AggregateRow{{CX: 0, CY: 0, CZ: 1, Values: []any{int64(4)}}}) {
		t.Fatalf("%+v %v", rows3D, err)
	}
	one3D, err := c.Aggregate(ctx, "agg3", chunkdb.ChunkSelector{Around3D: &chunkdb.Around3D{CX: 0, CY: 0, CZ: 1, Radius: 0}}, chunkdb.CountAll())
	if err != nil || one3D.Values[0] != int64(1) {
		t.Fatalf("%+v %v", one3D, err)
	}
	if _, err := c.Aggregate(ctx, "agg", area, chunkdb.SumOf("missing")); !chunkdb.IsCode(err, "INVALID_ARGUMENT") {
		t.Fatal(err)
	}

	pool, err := chunkdb.NewPool(chunkdb.PoolOptions{Options: chunkdb.Options{URI: server.URI}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pool.Close() }()
	pooled, err := pool.Aggregate(ctx, "agg", area, chunkdb.CountAll())
	if err != nil || pooled.Values[0] != int64(3) {
		t.Fatalf("%+v %v", pooled, err)
	}
}

func TestIntegrationSelectionsAndExtendedStats(t *testing.T) {
	c := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "spatial", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	for x, n := range map[int64]int{-2: 5, -1: 7, 0: 1, 1: 9} {
		if _, err := c.SetBlock(ctx, "spatial", x, 0, chunkdb.Record{"n": n}); err != nil {
			t.Fatal(err)
		}
	}

	bounds := chunkdb.BlockRange{X0: -1, Y0: 0, X1: 0, Y1: 0}
	first, err := c.GetBlocksPage(ctx, "spatial", bounds, chunkdb.AreaPageOptions{Limit: 1})
	if err != nil || !first.More || first.After == nil || *first.After != (chunkdb.ChunkCoord{CX: -1, CY: 0}) || len(first.Chunks) != 1 ||
		first.Chunks[0].Chunk.Block(0, 0) != nil || first.Chunks[0].Chunk.Block(1, 0)["n"] != uint64(7) {
		t.Fatalf("clipped first page: %+v, %v", first, err)
	}
	second, err := c.GetBlocksPage(ctx, "spatial", bounds, chunkdb.AreaPageOptions{Limit: 1, After: first.After, Where: chunkdb.Where("n > $1", chunkdb.Arg{Column: "n", Value: 1})})
	if err != nil || second.More || len(second.Chunks) != 0 {
		t.Fatalf("filtered final page: %+v, %v", second, err)
	}
	area, err := c.GetAreaPage(ctx, "spatial", -1, 0, 0, 0, chunkdb.AreaPageOptions{Where: chunkdb.Where("n >= $1", chunkdb.Arg{Column: "n", Value: 7})})
	if err != nil || area.More || len(area.Chunks) != 2 || area.Chunks[0].Chunk.Block(0, 0) != nil || area.Chunks[1].Chunk.Block(0, 0) != nil {
		t.Fatalf("filtered area: %+v, %v", area, err)
	}

	for _, selector := range []chunkdb.ChunkSelector{
		{Area: &chunkdb.Area{CX0: -1, CY0: 0, CX1: -1, CY1: 0}},
		{Around: &chunkdb.Around{CX: -1, CY: 0, Radius: 0}},
	} {
		scan, err := c.ScanChunksWithOptions(ctx, "spatial", chunkdb.ScanOptions{Selector: &selector})
		if err != nil || scan.More || len(scan.Chunks) != 1 || scan.Chunks[0].CX != -1 {
			t.Fatalf("area scan: %+v, %v", scan, err)
		}
	}
	selector := chunkdb.ChunkSelector{Blocks: &bounds}
	scan, err := c.ScanChunksWithOptions(ctx, "spatial", chunkdb.ScanOptions{Selector: &selector, WithData: true})
	if err != nil || len(scan.Chunks) != 2 || scan.Chunks[0].Chunk == nil || scan.Chunks[1].Chunk == nil || scan.Chunks[0].Chunk.Block(0, 0) != nil || scan.Chunks[1].Chunk.Block(1, 0) != nil {
		t.Fatalf("clipped scan: %+v, %v", scan, err)
	}
	aggregate, err := c.Aggregate(ctx, "spatial", selector, chunkdb.CountAll(), chunkdb.SumOf("n"))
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

// TestIntegrationAreaWithin divides a round area into two boxes. The parts
// together hold the chunks of the whole one.
func TestIntegrationAreaWithin(t *testing.T) {
	client := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{}), nil)
	if !client.ServerInfo().Supports("area_within") {
		t.Skip("the server does not report area_within")
	}
	ctx := t.Context()
	createTable(t, client, "field", chunkdb.TableSpec{ChunkWidth: 2, ChunkHeight: 2, Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}})
	if _, err := client.SetArea(ctx, "field", chunkdb.ChunkSelector{Blocks: &chunkdb.BlockRange{X0: -4, Y0: -4, X1: 3, Y1: 3}}, chunkdb.Record{"n": 1},
		chunkdb.AreaWriteOptions{Where: chunkdb.Where("NOT EXISTS")}); err != nil {
		t.Fatal(err)
	}
	left, right := &chunkdb.Area{CX0: -9, CY0: -9, CX1: -1, CY1: 9}, &chunkdb.Area{CX0: 0, CY0: -9, CX1: 9, CY1: 9}
	ball := func(within *chunkdb.Area) chunkdb.ChunkSelector {
		return chunkdb.ChunkSelector{Around: &chunkdb.Around{Radius: 1, Within: within}}
	}
	for _, tc := range []struct {
		within *chunkdb.Area
		blocks int64
	}{{nil, 20}, {left, 4}, {right, 16}, {&chunkdb.Area{CX0: 1, CY0: 1, CX1: 9, CY1: 9}, 0}} {
		result, err := client.Aggregate(ctx, "field", ball(tc.within), chunkdb.CountAll())
		if err != nil || result.Values[0] != tc.blocks {
			t.Fatal(tc, result, err)
		}
	}
	whole, err := client.GetAreaAroundPage(ctx, "field", 0, 0, 1, chunkdb.AreaPageOptions{Unpaged: true, Within: left})
	if err != nil || len(whole.Chunks) != 1 || whole.Chunks[0].CX != -1 {
		t.Fatal(whole, err)
	}
	// One cursor continues both parts.
	after := &chunkdb.ChunkCoord{CX: -1, CY: 0}
	page, err := client.GetAreaAroundPage(ctx, "field", 0, 0, 1, chunkdb.AreaPageOptions{Limit: 2, After: after, Within: right})
	if err != nil || !page.More || len(page.Chunks) != 2 || *page.After != (chunkdb.ChunkCoord{}) {
		t.Fatal(page, err)
	}
	if page, err = client.GetAreaAroundPage(ctx, "field", 0, 0, 1, chunkdb.AreaPageOptions{Limit: 2, After: page.After, Within: left}); err != nil || page.More || len(page.Chunks) != 0 {
		t.Fatal(page, err)
	}
	selector := ball(right)
	scan, err := client.ScanChunksWithOptions(ctx, "field", chunkdb.ScanOptions{Selector: &selector})
	if err != nil || len(scan.Chunks) != 4 {
		t.Fatal(scan, err)
	}
	if _, err := client.CheckTable(ctx, "field", ball(left)); err != nil {
		t.Fatal(err)
	}
	if result, err := client.SetArea(ctx, "field", ball(left), chunkdb.Record{"n": 2}, chunkdb.AreaWriteOptions{}); err != nil || result.Chunks != 1 || result.Blocks != 4 {
		t.Fatal(result, err)
	}
	// The position belongs to the corner of the whole ball.
	if result, err := client.CopyArea(ctx, "field", "field", ball(left), chunkdb.BlockPoint3D{X: 98, Y: 98}, chunkdb.AreaCopyOptions{}); err != nil || result.Blocks != 4 {
		t.Fatal(result, err)
	}
	if block, err := client.GetBlock(ctx, "field", 98, 100); err != nil || block["n"] != uint64(2) {
		t.Fatal(block, err)
	}
}

func TestIntegrationBlockSelection3D(t *testing.T) {
	c := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "volume", chunkdb.TableSpec{
		Columns:    []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}},
		ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 2,
	})
	for _, z := range []int64{-2, -1, 0} {
		if _, err := c.SetBlock3D(ctx, "volume", 0, 0, z, chunkdb.Record{"n": 7}); err != nil {
			t.Fatal(err)
		}
	}
	bounds := chunkdb.BlockRange3D{X0: 0, Y0: 0, Z0: -1, X1: 0, Y1: 0, Z1: -1}
	page, err := c.GetBlocksPage3D(ctx, "volume", bounds, chunkdb.AreaPageOptions3D{})
	if err != nil || page.More || len(page.Chunks) != 1 || page.Chunks[0].CZ != -1 ||
		page.Chunks[0].Chunk.Block3D(0, 0, 0) != nil || page.Chunks[0].Chunk.Block3D(0, 0, 1)["n"] != uint64(7) {
		t.Fatal(page, err)
	}
	selector := chunkdb.ChunkSelector{Blocks3D: &bounds}
	scan, err := c.ScanChunks3DWithOptions(ctx, "volume", chunkdb.ScanOptions3D{Selector: &selector})
	if err != nil || scan.More || len(scan.Chunks) != 1 || scan.Chunks[0].CZ != -1 {
		t.Fatal(scan, err)
	}
	rows, err := c.AggregateByChunk(ctx, "volume", selector, chunkdb.CountAll())
	if err != nil || !reflect.DeepEqual(rows, []chunkdb.AggregateRow{{CZ: -1, Values: []any{int64(1)}}}) {
		t.Fatal(rows, err)
	}
}

func TestIntegrationConfiguredAreaPages(t *testing.T) {
	for _, tlsEnabled := range []bool{false, true} {
		for _, dims := range []int{2, 3} {
			t.Run(fmt.Sprintf("tls=%v/dims=%d", tlsEnabled, dims), func(t *testing.T) {
				server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: tlsEnabled, Args: []string{"--max-area-chunks", "2", "--max-area-response-bytes", "256", "--txn-max-written-chunks", "1", "--txn-max-read-chunks", "2"}})
				client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.TLSInsecure = tlsEnabled; o.Table = "space" })
				info := client.ServerInfo()
				if info.MaxAreaChunks != 2 || info.MaxResponseBytes != 256 || info.Limits.TxnMaxWrittenChunks != 1 || info.Limits.TxnMaxReadChunks != 2 {
					t.Fatal(info)
				}
				spec := chunkdb.TableSpec{ChunkWidth: 1, ChunkHeight: 1, Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkColumns: []chunkdb.ColumnDef{{Name: "tag", Type: chunkdb.TypeUint(8), Default: 7}}}
				if dims == 3 {
					spec.ChunkDepth = 1
				}
				createTable(t, client, "space", spec)
				if dims == 2 {
					if _, err := client.SetBlock(t.Context(), "", 5, 0, chunkdb.Record{"n": 9}); err != nil {
						t.Fatal(err)
					}
					first, err := client.GetAreaPage(t.Context(), "", 0, 0, 5, 0, chunkdb.AreaPageOptions{Limit: 2})
					if err != nil || len(first.Chunks) != 0 || !first.More || first.After == nil || *first.After != (chunkdb.ChunkCoord{CX: 1, CY: 0}) {
						t.Fatal(first, err)
					}
					last, err := client.GetAreaPage(t.Context(), "", 0, 0, 5, 0, chunkdb.AreaPageOptions{Limit: 2, After: &chunkdb.ChunkCoord{CX: 3, CY: 0}}, "n")
					if err != nil || last.More || len(last.Chunks) != 1 || last.Chunks[0].CX != 5 || last.Chunks[0].Chunk.Metadata["tag"] != uint64(7) || last.After != nil {
						t.Fatal(last, err)
					}
					if raw, err := client.Do(t.Context(), `GET AREA 0 0TO 5 0FROM space COLUMNS n LIMIT 1AFTER 4 0WITH SCHEMA`); err != nil || raw.Kind != chunkdb.ReplyArray {
						t.Fatal("compressed area tokens", raw, err)
					}
					if raw, err := client.Do(t.Context(), "GET AREA-1-2 TO 0 0 FROM space LIMIT 1"); err != nil || raw.Kind != chunkdb.ReplyMap {
						t.Fatal("compressed area prefix", raw, err)
					}
					done, err := client.GetAreaPage(t.Context(), "", 0, 0, 5, 0, chunkdb.AreaPageOptions{After: &chunkdb.ChunkCoord{CX: 5, CY: 0}})
					if err != nil || done.After != nil || done.More {
						t.Fatal(done, err)
					}
					past, err := client.GetAreaPage(t.Context(), "", 0, 0, 5, 0, chunkdb.AreaPageOptions{After: &chunkdb.ChunkCoord{CX: 6, CY: 0}})
					if info.Supports("area_within") {
						if err != nil || past.More || len(past.Chunks) != 0 {
							t.Fatal(past, err)
						}
					} else if !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
						t.Fatal("cursor outside the area", err)
					}
					if _, err := client.Transaction(t.Context(), func(tx *chunkdb.Tx) error {
						_, err := tx.GetAreaPage(t.Context(), "", 0, 0, 5, 0, chunkdb.AreaPageOptions{Limit: 2})
						return err
					}); err != nil {
						t.Fatal(err)
					}
					for x := range int64(2) {
						if _, err := client.SetBlock(t.Context(), "", x, 0, chunkdb.Record{"n": x + 1}); err != nil {
							t.Fatal(err)
						}
					}
					short, err := client.GetAreaPage(t.Context(), "", 0, 0, 5, 0, chunkdb.AreaPageOptions{Limit: 2})
					if err != nil || len(short.Chunks) != 1 || short.After == nil || short.After.CX != 0 || !short.More {
						t.Fatal(short, err)
					}
					next, err := client.GetAreaPage(t.Context(), "", 0, 0, 5, 0, chunkdb.AreaPageOptions{Limit: 2, After: short.After})
					if err != nil || len(next.Chunks) != 1 || next.Chunks[0].CX != 1 || next.After.CX != 2 {
						t.Fatal(next, err)
					}
					if _, err := client.GetArea(t.Context(), "", 0, 0, 5, 0); !areaInvalidArgument(err) {
						t.Fatal("unpaged requested-count bound", err)
					}
				} else {
					if _, err := client.SetBlock3D(t.Context(), "", 5, 0, 0, chunkdb.Record{"n": 9}); err != nil {
						t.Fatal(err)
					}
					first, err := client.GetAreaPage3D(t.Context(), "", 0, 0, 0, 5, 0, 0, chunkdb.AreaPageOptions3D{Limit: 2})
					if err != nil || len(first.Chunks) != 0 || !first.More || first.After == nil || *first.After != (chunkdb.ChunkCoord3D{CX: 1, CY: 0, CZ: 0}) {
						t.Fatal(first, err)
					}
					last, err := client.GetAreaPage3D(t.Context(), "", 0, 0, 0, 5, 0, 0, chunkdb.AreaPageOptions3D{Limit: 2, After: &chunkdb.ChunkCoord3D{CX: 3, CY: 0, CZ: 0}}, "n")
					if err != nil || last.More || last.After != nil || len(last.Chunks) != 1 || last.Chunks[0].CZ != 0 || last.Chunks[0].Chunk.Metadata["tag"] != uint64(7) {
						t.Fatal(last, err)
					}
					if raw, err := client.Do(t.Context(), `GET AREA 0 0 0TO 5 0 0FROM space COLUMNS n LIMIT 1AFTER 4 0 0WITH SCHEMA`); err != nil || raw.Kind != chunkdb.ReplyArray {
						t.Fatal("compressed area tokens", raw, err)
					}
					if raw, err := client.Do(t.Context(), "GET AREA-1-2-3 TO 0 0 0 FROM space LIMIT 1"); err != nil || raw.Kind != chunkdb.ReplyMap {
						t.Fatal("compressed area prefix", raw, err)
					}
					done, err := client.GetAreaPage3D(t.Context(), "", 0, 0, 0, 5, 0, 0, chunkdb.AreaPageOptions3D{After: &chunkdb.ChunkCoord3D{CX: 5, CY: 0, CZ: 0}})
					if err != nil || done.After != nil {
						t.Fatal(done, err)
					}
					if _, err := client.Transaction(t.Context(), func(tx *chunkdb.Tx) error {
						_, err := tx.GetAreaPage3D(t.Context(), "", 0, 0, 0, 5, 0, 0, chunkdb.AreaPageOptions3D{Limit: 2})
						return err
					}); err != nil {
						t.Fatal(err)
					}
					for x := range int64(2) {
						if _, err := client.SetBlock3D(t.Context(), "", x, 0, 0, chunkdb.Record{"n": x + 1}); err != nil {
							t.Fatal(err)
						}
					}
					short, err := client.GetAreaPage3D(t.Context(), "", 0, 0, 0, 5, 0, 0, chunkdb.AreaPageOptions3D{Limit: 2})
					if err != nil || len(short.Chunks) != 1 || short.After == nil || short.After.CX != 0 || short.After.CZ != 0 || !short.More {
						t.Fatal(short, err)
					}
					next, err := client.GetAreaPage3D(t.Context(), "", 0, 0, 0, 5, 0, 0, chunkdb.AreaPageOptions3D{Limit: 2, After: short.After})
					if err != nil || next.After.CX != 2 {
						t.Fatal(next, err)
					}
					if _, err := client.GetArea3D(t.Context(), "", 0, 0, 0, 5, 0, 0); !areaInvalidArgument(err) {
						t.Fatal("unpaged requested-count bound", err)
					}
				}
			})
		}
	}
}

func areaInvalidArgument(err error) bool {
	var typed *chunkdb.Error
	return errors.As(err, &typed) && typed.ServerCode == chunkdb.CodeInvalidArgument
}

func TestIntegrationDownsampledAreaPages(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	ctx := t.Context()
	createTable(t, client, "terrain", chunkdb.TableSpec{ChunkWidth: 4, ChunkHeight: 4, Columns: []chunkdb.ColumnDef{{Name: "h", Type: chunkdb.TypeUint(8)}, {Name: "kind", Type: chunkdb.TypeUint(8), Null: true}}})
	for _, block := range []struct{ x, y, h int64 }{{0, 0, 3}, {1, 1, 7}, {2, 0, 5}, {5, 0, 1}} {
		if _, err := client.SetBlock(ctx, "terrain", block.x, block.y, chunkdb.Record{"h": block.h}); err != nil {
			t.Fatal(err)
		}
	}
	page, err := client.GetAreaPage(ctx, "terrain", 0, 0, 1, 0, chunkdb.AreaPageOptions{Scale: 2, Reduction: chunkdb.ReduceMax}, "h")
	if err != nil || len(page.Chunks) != 2 {
		t.Fatalf("%+v %v", page, err)
	}
	first := page.Chunks[0].Chunk
	if first.Scale != 2 || first.Reduction != chunkdb.ReduceMax || first.Width != 2 || first.Height != 2 || first.Block(0, 0)["h"] != uint64(7) || first.Block(1, 0)["h"] != uint64(5) || first.Block(0, 1) != nil {
		t.Fatalf("%+v", first)
	}
	if second := page.Chunks[1].Chunk; second.Block(0, 0)["h"] != uint64(1) {
		t.Fatalf("%+v", second)
	}
	minimum, err := client.GetAreaPage(ctx, "terrain", 0, 0, 0, 0, chunkdb.AreaPageOptions{Scale: 4, Reduction: chunkdb.ReduceMin})
	if err != nil || len(minimum.Chunks) != 1 || minimum.Chunks[0].Chunk.Width != 1 || minimum.Chunks[0].Chunk.Block(0, 0)["h"] != uint64(3) {
		t.Fatalf("%+v %v", minimum, err)
	}
	if _, err := client.GetAreaPage(ctx, "terrain", 0, 0, 0, 0, chunkdb.AreaPageOptions{Scale: 3, Reduction: chunkdb.ReduceMax}); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
		t.Fatalf("a factor that does not divide the chunk: %v", err)
	}
	if _, err := client.SetChunk(ctx, "terrain", 0, 0, first); err == nil {
		t.Fatal("wrote a downsampled chunk")
	}
}

type modelReadAPI struct {
	c     *chunkdb.Client
	table string
	dims  int
}

func (a modelReadAPI) get(t *testing.T, p chunkdb.ChunkCoord3D, columns ...string) (*chunkdb.Chunk, error) {
	t.Helper()
	if a.dims == 3 {
		return a.c.GetChunk3D(t.Context(), a.table, p.CX, p.CY, p.CZ, columns...)
	}
	return a.c.GetChunk(t.Context(), a.table, p.CX, p.CY, columns...)
}

func (a modelReadAPI) raw(t *testing.T, p chunkdb.ChunkCoord3D) ([]byte, error) {
	t.Helper()
	if a.dims == 3 {
		return a.c.GetChunkRaw3D(t.Context(), a.table, p.CX, p.CY, p.CZ)
	}
	return a.c.GetChunkRaw(t.Context(), a.table, p.CX, p.CY)
}

func (a modelReadAPI) put(t *testing.T, p chunkdb.ChunkCoord3D, chunk *chunkdb.Chunk) uint64 {
	t.Helper()
	var version uint64
	var err error
	if a.dims == 3 {
		version, err = a.c.SetChunk3D(t.Context(), a.table, p.CX, p.CY, p.CZ, chunk)
	} else {
		version, err = a.c.SetChunk(t.Context(), a.table, p.CX, p.CY, chunk)
	}
	if err != nil {
		t.Fatal(err)
	}
	return version
}

func (a modelReadAPI) area(t *testing.T, withSchema, around bool, columns ...string) (chunkdb.AreaRead3D, error) {
	t.Helper()
	if a.dims == 3 {
		if around {
			chunks, err := a.c.GetAreaAround3D(t.Context(), a.table, 0, 0, 0, 2, columns...)
			return chunkdb.AreaRead3D{Chunks: chunks}, err
		}
		if withSchema {
			return a.c.GetArea3DWithSchema(t.Context(), a.table, -1, 0, -1, 1, 0, 1, columns...)
		}
		chunks, err := a.c.GetArea3D(t.Context(), a.table, -1, 0, -1, 1, 0, 1, columns...)
		return chunkdb.AreaRead3D{Chunks: chunks}, err
	}
	var read chunkdb.AreaRead
	var err error
	if around {
		read.Chunks, err = a.c.GetAreaAround(t.Context(), a.table, 0, 0, 2, columns...)
	} else if withSchema {
		read, err = a.c.GetAreaWithSchema(t.Context(), a.table, -1, 0, 1, 0, columns...)
	} else {
		read.Chunks, err = a.c.GetArea(t.Context(), a.table, -1, 0, 1, 0, columns...)
	}
	result := chunkdb.AreaRead3D{SchemaVersion: read.SchemaVersion}
	for _, item := range read.Chunks {
		result.Chunks = append(result.Chunks, chunkdb.AreaChunk3D{CX: item.CX, CY: item.CY, Chunk: item.Chunk})
	}
	return result, err
}

func (a modelReadAPI) scan(t *testing.T, opts chunkdb.ScanOptions3D) (chunkdb.ChunkScanPage3D, error) {
	t.Helper()
	if a.dims == 3 {
		return a.c.ScanChunks3DWithOptions(t.Context(), a.table, opts)
	}
	options := chunkdb.ScanOptions{Limit: opts.Limit, Since: opts.Since, WithData: opts.WithData, Columns: opts.Columns, Epoch: opts.Epoch}
	if opts.After != nil {
		options.After = &chunkdb.ChunkCoord{CX: opts.After.CX, CY: opts.After.CY}
	}
	page, err := a.c.ScanChunksWithOptions(t.Context(), a.table, options)
	result := chunkdb.ChunkScanPage3D{More: page.More, Epoch: page.Epoch, Position: page.Position, RetainedDeletionFloor: page.RetainedDeletionFloor}
	for _, item := range page.Chunks {
		result.Chunks = append(result.Chunks, chunkdb.ScannedChunk3D{CX: item.CX, CY: item.CY, Version: item.Version, Chunk: item.Chunk, Deleted: item.Deleted})
	}
	return result, err
}

func modelReadSpec(dims int) chunkdb.TableSpec {
	spec := chunkdb.TableSpec{ChunkWidth: 2, ChunkHeight: 2,
		Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(64)}, {Name: "maybe", Type: chunkdb.TypeInt(13), Null: true},
			{Name: "text", Type: chunkdb.TypeText(32), Null: true}, {Name: "raw", Type: chunkdb.TypeBytes(16), Null: true}},
		ChunkColumns: []chunkdb.ColumnDef{{Name: "unsigned", Type: chunkdb.TypeUint(64)}, {Name: "signed", Type: chunkdb.TypeInt(13)},
			{Name: "flag", Type: chunkdb.TypeBool()}, {Name: "single", Type: chunkdb.TypeF32()}, {Name: "double", Type: chunkdb.TypeF64()},
			{Name: "mask", Type: chunkdb.TypeBits(9)}, {Name: "label", Type: chunkdb.TypeText(32), Null: true},
			{Name: "blob", Type: chunkdb.TypeBytes(16)}, {Name: "nullable", Type: chunkdb.TypeUint(17), Null: true}}}
	if dims == 3 {
		spec.ChunkDepth = 2
	}
	return spec
}

func modelReadCases(t *testing.T, run func(*testing.T, bool, int)) {
	t.Helper()
	for _, tlsEnabled := range []bool{false, true} {
		transport := "plain"
		if tlsEnabled {
			transport = "tls"
		}
		for _, dims := range []int{2, 3} {
			t.Run(fmt.Sprintf("%s/%dd", transport, dims), func(t *testing.T) { run(t, tlsEnabled, dims) })
		}
	}
}

// Extend a captured server form independently of the client's serializer.
func appendFutureChunkSection(t *testing.T, raw []byte) []byte {
	t.Helper()
	if len(raw) < 36 || string(raw[:4]) != "CKCF" {
		t.Fatalf("not a chunk form: %x", raw)
	}
	count := int(binary.LittleEndian.Uint16(raw[32:]))
	directoryEnd := 36 + 12*count
	result := make([]byte, len(raw)+12+4)
	copy(result, raw[:directoryEnd])
	binary.LittleEndian.PutUint16(result[32:], uint16(count+1))
	for i := 0; i < count; i++ {
		offset := 36 + 12*i + 4
		binary.LittleEndian.PutUint32(result[offset:], binary.LittleEndian.Uint32(raw[offset:])+12)
	}
	binary.LittleEndian.PutUint16(result[directoryEnd:], 60000)
	binary.LittleEndian.PutUint32(result[directoryEnd+4:], uint32(len(raw)+12))
	binary.LittleEndian.PutUint32(result[directoryEnd+8:], 4)
	copy(result[directoryEnd+12:], raw[directoryEnd:])
	copy(result[len(raw)+12:], []byte{0, '\r', '\n', 255})
	return result
}

func TestIntegrationChunkModelReadForms(t *testing.T) {
	modelReadCases(t, func(t *testing.T, tlsEnabled bool, dims int) {
		server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: tlsEnabled})
		c := testclient.Connect(t, server, func(o *chunkdb.Options) { o.TLSInsecure = tlsEnabled })
		createTable(t, c, "forms", modelReadSpec(dims))
		schema, err := c.Describe(t.Context(), "forms")
		if err != nil {
			t.Fatal(err)
		}
		a := modelReadAPI{c, "forms", dims}
		point := chunkdb.ChunkCoord3D{CX: -1}
		z := 0
		if dims == 3 {
			point.CZ, z = -1, 1
		}
		mask := chunkdb.NewBits(9)
		mask.SetBit(0, true)
		mask.SetBit(8, true)
		metadata := chunkdb.Record{"unsigned": uint64(math.MaxUint64), "signed": int64(-4096), "flag": true,
			"single": float32(-1.5), "double": float64(1.0 / 3.0), "mask": mask, "label": "雪", "blob": []byte{0, 255, 13, 10}, "nullable": nil}
		block := chunkdb.Record{"n": uint64(math.MaxUint64), "maybe": int64(-7), "text": "chunk", "raw": []byte{0, 255}}
		chunk := chunkdb.NewChunk(schema)
		chunk.Metadata = metadata
		chunk.SetBlock3D(1, 0, z, block)
		chunk.SetBlock3D(0, 1, 0, chunkdb.Record{"n": uint64(0), "maybe": nil, "text": "", "raw": []byte{}})
		chunk.Version, chunk.CommitTimeMS = math.MaxUint64, math.MaxUint64
		version := a.put(t, point, chunk)
		full, err := a.get(t, point)
		if err != nil || full == nil || full.Version != version || full.CommitTimeMS == 0 || full.CommitTimeMS == math.MaxUint64 || full.Private ||
			!reflect.DeepEqual(full.Metadata, metadata) || !reflect.DeepEqual(full.Block3D(1, 0, z), block) || full.Block3D(0, 1, 0)["maybe"] != nil {
			t.Fatalf("complete form: %+v, %v", full, err)
		}
		raw, err := a.raw(t, point)
		if err != nil || len(raw) < 36 || binary.LittleEndian.Uint64(raw[8:]) != version || binary.LittleEndian.Uint64(raw[24:]) != full.CommitTimeMS {
			t.Fatalf("raw identity: %x, %v", raw, err)
		}
		var kinds []uint16
		for i := 0; i < int(binary.LittleEndian.Uint16(raw[32:])); i++ {
			kinds = append(kinds, binary.LittleEndian.Uint16(raw[36+12*i:]))
		}
		if !slices.Equal(kinds, []uint16{1, 2, 3, 4, 5, 6}) {
			t.Fatalf("missing real-server sections: %v", kinds)
		}
		decoded, err := chunkdb.DecodeChunk(schema, raw)
		if err != nil || decoded.Projected || !reflect.DeepEqual(decoded.Metadata, full.Metadata) || !reflect.DeepEqual(decoded.Columns, full.Columns) {
			t.Fatalf("raw decode: %+v, %v", decoded, err)
		}
		future := appendFutureChunkSection(t, raw)
		decoded, err = chunkdb.DecodeChunk(schema, future)
		if err != nil || !bytes.Equal(decoded.UnknownSections[60000], []byte{0, 13, 10, 255}) ||
			!reflect.DeepEqual(decoded.Metadata, metadata) || !reflect.DeepEqual(decoded.Columns, full.Columns) || decoded.CommitTimeMS != full.CommitTimeMS {
			t.Fatalf("extended server form: %+v, %v", decoded, err)
		}
		future[len(future)-1] = 0
		if decoded.UnknownSections[60000][3] != 255 {
			t.Fatal("opaque section aliases response bytes")
		}
		metaOnly := chunkdb.NewChunk(schema)
		metaOnly.Metadata = metadata
		a.put(t, chunkdb.ChunkCoord3D{}, metaOnly)
		for _, mode := range []struct{ schema, around bool }{{false, false}, {true, false}, {false, true}} {
			area, err := a.area(t, mode.schema, mode.around, "text", "n")
			if err != nil || len(area.Chunks) != 2 || (mode.schema && area.SchemaVersion != schema.Version) {
				t.Fatalf("area envelope: %+v, %v", area, err)
			}
			if got := area.Chunks[0]; got.CX != point.CX || got.CY != point.CY || got.CZ != point.CZ || got.Chunk.Version != version ||
				got.Chunk.CommitTimeMS != full.CommitTimeMS || !got.Chunk.Projected || len(got.Chunk.Columns) != 2 ||
				!reflect.DeepEqual(got.Chunk.Metadata, metadata) || got.Chunk.Block3D(1, 0, z)["text"] != "chunk" {
				t.Fatalf("projected area chunk: %+v", got)
			}
			if got := area.Chunks[1]; got.CX != 0 || got.CY != 0 || got.CZ != 0 || slices.Contains(got.Chunk.Present, true) || !reflect.DeepEqual(got.Chunk.Metadata, metadata) {
				t.Fatalf("metadata-only area chunk: %+v", got)
			}
		}
		page, err := a.scan(t, chunkdb.ScanOptions3D{WithData: true, Columns: []string{"text", "n"}})
		if err != nil || len(page.Chunks) != 2 || page.Chunks[0].Chunk.CommitTimeMS != full.CommitTimeMS ||
			!reflect.DeepEqual(page.Chunks[0].Chunk.Metadata, metadata) || !page.Chunks[0].Chunk.Projected {
			t.Fatalf("projected scan: %+v, %v", page, err)
		}
		var emptySchema uint64
		var emptyCount int
		if dims == 3 {
			read, readErr := c.GetArea3DWithSchema(t.Context(), "forms", 99, 0, 0, 99, 0, 0)
			emptySchema, emptyCount, err = read.SchemaVersion, len(read.Chunks), readErr
		} else {
			read, readErr := c.GetAreaWithSchema(t.Context(), "forms", 99, 0, 99, 0)
			emptySchema, emptyCount, err = read.SchemaVersion, len(read.Chunks), readErr
		}
		if err != nil || emptyCount != 0 || emptySchema != schema.Version {
			t.Fatalf("empty area lost schema: version=%d chunks=%d err=%v", emptySchema, emptyCount, err)
		}
		rollback := errors.New("rollback private form")
		_, err = c.Transaction(t.Context(), func(tx *chunkdb.Tx) error {
			var committed, private *chunkdb.Chunk
			var privateRaw []byte
			var readErr error
			if dims == 3 {
				committed, readErr = tx.GetChunk3D(t.Context(), "forms", point.CX, point.CY, point.CZ)
			} else {
				committed, readErr = tx.GetChunk(t.Context(), "forms", point.CX, point.CY)
			}
			if readErr != nil || committed == nil || committed.Version != version || committed.CommitTimeMS != full.CommitTimeMS || committed.Private {
				t.Fatalf("committed snapshot form: %+v, %v", committed, readErr)
			}
			if dims == 3 {
				readErr = tx.SetChunkMetadata3D(t.Context(), "forms", point.CX, point.CY, point.CZ, chunkdb.Record{"label": nil})
			} else {
				readErr = tx.SetChunkMetadata(t.Context(), "forms", point.CX, point.CY, chunkdb.Record{"label": nil})
			}
			if readErr != nil {
				return readErr
			}
			if dims == 3 {
				private, readErr = tx.GetChunk3D(t.Context(), "forms", point.CX, point.CY, point.CZ, "text")
				if readErr == nil {
					privateRaw, readErr = tx.GetChunkRaw3D(t.Context(), "forms", point.CX, point.CY, point.CZ, "text")
				}
			} else {
				private, readErr = tx.GetChunk(t.Context(), "forms", point.CX, point.CY, "text")
				if readErr == nil {
					privateRaw, readErr = tx.GetChunkRaw(t.Context(), "forms", point.CX, point.CY, "text")
				}
			}
			if readErr != nil || private == nil || !private.Private || !private.Projected || private.Version != 0 || private.CommitTimeMS != 0 || private.Metadata["label"] != nil || private.Metadata["unsigned"] != uint64(math.MaxUint64) ||
				len(privateRaw) < 36 || binary.LittleEndian.Uint16(privateRaw[6:]) != 3 || binary.LittleEndian.Uint64(privateRaw[8:]) != 0 || binary.LittleEndian.Uint64(privateRaw[24:]) != 0 {
				t.Fatalf("private projected form: %+v, %x, %v", private, privateRaw, readErr)
			}
			var areaChunks []*chunkdb.Chunk
			var areaSchema uint64
			if dims == 3 {
				area, areaErr := tx.GetArea3DWithSchema(t.Context(), "forms", -1, 0, -1, 0, 0, 0, "text")
				areaSchema, readErr = area.SchemaVersion, areaErr
				for _, item := range area.Chunks {
					areaChunks = append(areaChunks, item.Chunk)
				}
			} else {
				area, areaErr := tx.GetAreaWithSchema(t.Context(), "forms", -1, 0, 0, 0, "text")
				areaSchema, readErr = area.SchemaVersion, areaErr
				for _, item := range area.Chunks {
					areaChunks = append(areaChunks, item.Chunk)
				}
			}
			if readErr != nil || areaSchema != schema.Version || len(areaChunks) != 2 || !areaChunks[0].Private || !areaChunks[0].Projected ||
				areaChunks[0].Version != 0 || areaChunks[0].CommitTimeMS != 0 || areaChunks[0].Metadata["label"] != nil ||
				areaChunks[1].Private || areaChunks[1].Version == 0 || areaChunks[1].CommitTimeMS == 0 {
				t.Fatalf("mixed private/committed area: %+v, %v", areaChunks, readErr)
			}
			return rollback
		}, chunkdb.TxRetries(0))
		if !errors.Is(err, rollback) {
			t.Fatal(err)
		}
		after, err := a.raw(t, point)
		if err != nil || !bytes.Equal(after, raw) {
			t.Fatal("rolled-back form changed committed state", err)
		}
	})
}

func TestIntegrationChunkModelIdentityHistory(t *testing.T) {
	modelReadCases(t, func(t *testing.T, tlsEnabled bool, dims int) {
		backups, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: tlsEnabled, Args: []string{"--backup-dir", backups, "--checkpoint-updates", "1", "--foreground-relaxed-checkpoints"}})
		c := testclient.Connect(t, server, func(o *chunkdb.Options) { o.TLSInsecure = tlsEnabled })
		spec := chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2}
		if dims == 3 {
			spec.ChunkDepth = 2
		}
		createTable(t, c, "identities", spec)
		schema, err := c.Describe(t.Context(), "identities")
		if err != nil {
			t.Fatal(err)
		}
		a := modelReadAPI{c, "identities", dims}
		points := []chunkdb.ChunkCoord3D{{CX: -1}, {}, {CX: 1}}
		if dims == 3 {
			points[0].CZ, points[2].CZ = -1, 1
		}
		chunk := chunkdb.NewChunk(schema)
		chunk.SetBlock(0, 0, chunkdb.Record{"n": 7})
		versions := make(map[chunkdb.ChunkCoord3D]uint64)
		for _, point := range points {
			versions[point] = a.put(t, point, chunk)
		}
		deleted := a.put(t, points[1], chunkdb.NewChunk(schema))
		versions[points[1]] = deleted
		stats, err := c.Do(t.Context(), "SHOW TABLE STATS identities")
		count, found := stats.Lookup("tombstones")
		tombstones, valid := count.Uint64()
		if err != nil || !found || !valid || tombstones != 1 {
			t.Fatalf("checkpoint did not retain the deletion: %+v, %v", stats, err)
		}
		empty, err := a.get(t, points[1])
		if err != nil || empty == nil || empty.Version != deleted || empty.CommitTimeMS == 0 || slices.Contains(empty.Present, true) {
			t.Fatalf("retained empty chunk: %+v, %v", empty, err)
		}
		raw, err := a.raw(t, points[1])
		if err != nil || binary.LittleEndian.Uint64(raw[24:]) != empty.CommitTimeMS {
			t.Fatalf("retained commit time: %x, %v", raw, err)
		}
		blockRead := func() (chunkdb.BlockRead, error) {
			if dims == 3 {
				return c.GetBlock3DWithMetadata(t.Context(), "identities", 0, 0, 0)
			}
			return c.GetBlockWithMetadata(t.Context(), "identities", 0, 0)
		}
		if read, err := blockRead(); err != nil || read.Record != nil || read.Version == nil || *read.Version != deleted || read.SchemaVersion != schema.Version {
			t.Fatalf("absent block in a retained deletion: %+v, %v", read, err)
		}
		if absent, err := a.get(t, chunkdb.ChunkCoord3D{CX: 99}); err != nil || absent != nil {
			t.Fatalf("unwritten chunk: %+v, %v", absent, err)
		}
		for _, withData := range []bool{false, true} {
			zero := uint64(0)
			opts := chunkdb.ScanOptions3D{Since: &zero, Limit: 1, WithData: withData, Epoch: schema.Epoch}
			for i, point := range points {
				page, err := a.scan(t, opts)
				if err != nil || len(page.Chunks) != 1 || page.More != (i < len(points)-1) || page.Position == nil || *page.Position != deleted || page.Epoch != schema.Epoch || page.RetainedDeletionFloor != 0 {
					t.Fatalf("identity page %d: %+v, %v", i, page, err)
				}
				got := page.Chunks[0]
				if (chunkdb.ChunkCoord3D{CX: got.CX, CY: got.CY, CZ: got.CZ}) != point || got.Version != versions[point] || (!withData && (got.Deleted != nil || got.Chunk != nil)) {
					t.Fatalf("identity row: %+v", got)
				}
				if withData && (got.Deleted == nil || *got.Deleted != (i == 1) || (got.Chunk == nil) != (i == 1)) {
					t.Fatalf("deletion row: %+v", got)
				}
				opts.After = &point
			}
			page, err := a.scan(t, opts)
			if err != nil || len(page.Chunks) != 0 || page.More {
				t.Fatalf("page after last coordinate: %+v, %v", page, err)
			}
		}
		ordinary, err := a.scan(t, chunkdb.ScanOptions3D{WithData: true})
		if err != nil || len(ordinary.Chunks) != 2 || ordinary.Chunks[0].CX != -1 || ordinary.Chunks[1].CX != 1 {
			t.Fatalf("ordinary scan retained deletion: %+v, %v", ordinary, err)
		}
		area, err := a.area(t, true, false)
		if err != nil || len(area.Chunks) != 2 || area.Chunks[0].CX != -1 || area.Chunks[1].CX != 1 {
			t.Fatalf("area retained deletion: %+v, %v", area, err)
		}
		quiet, err := a.scan(t, chunkdb.ScanOptions3D{Since: &deleted})
		if err != nil || len(quiet.Chunks) != 0 || quiet.Position == nil || *quiet.Position != deleted {
			t.Fatalf("completed frontier: %+v, %v", quiet, err)
		}
		if _, err := c.Do(t.Context(), "BACKUP TO 'snapshot'"); err != nil {
			t.Fatal(err)
		}
		readServer := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: tlsEnabled, DataDir: filepath.Join(backups, "snapshot"), Args: []string{"--read-only"}})
		reader := testclient.Connect(t, readServer, func(o *chunkdb.Options) { o.TLSInsecure = tlsEnabled })
		readAPI := modelReadAPI{reader, "identities", dims}
		zero := uint64(0)
		readPage, err := readAPI.scan(t, chunkdb.ScanOptions3D{Since: &zero, WithData: true})
		if err != nil || readPage.Position != nil || len(readPage.Chunks) != 3 || readPage.Chunks[1].Deleted == nil || !*readPage.Chunks[1].Deleted {
			t.Fatalf("read-only frontier and deletion: %+v, %v", readPage, err)
		}
		retained, err := readAPI.get(t, points[1])
		if err != nil || retained == nil || retained.Version != deleted || retained.CommitTimeMS != empty.CommitTimeMS || slices.Contains(retained.Present, true) {
			t.Fatalf("retained backup identity: %+v, %v", retained, err)
		}
		reply, err := c.Do(t.Context(), fmt.Sprintf("COMPACT TOMBSTONES identities BEFORE %d", deleted+1))
		floor, valid := reply.Uint64()
		if err != nil || !valid || floor != deleted {
			t.Fatalf("compaction floor: %+v, %v", reply, err)
		}
		if forgotten, err := a.get(t, points[1]); err != nil || forgotten != nil {
			t.Fatalf("forgotten identity: %+v, %v", forgotten, err)
		}
		if read, err := blockRead(); err != nil || read.Record != nil || read.Version != nil || read.SchemaVersion != schema.Version {
			t.Fatalf("absent block after compaction: %+v, %v", read, err)
		}
		_, err = a.scan(t, chunkdb.ScanOptions3D{Since: &zero})
		var lost *chunkdb.Error
		if !errors.As(err, &lost) || lost.ServerCode != chunkdb.CodeResyncRequired || lost.Metadata.Reason != "history_lost" || lost.Metadata.Floor == nil || *lost.Metadata.Floor != floor || lost.Metadata.Epoch != schema.Epoch {
			t.Fatalf("lost-history metadata: %v", err)
		}
		page, err := a.scan(t, chunkdb.ScanOptions3D{Since: &floor, WithData: true})
		if err != nil || page.RetainedDeletionFloor != floor || len(page.Chunks) != 0 {
			t.Fatalf("retained floor page: %+v, %v", page, err)
		}
		if err := c.Ping(t.Context()); err != nil {
			t.Fatal("resync reply consumed another response", err)
		}
	})
}

// A downsampled 3D area read with a projection keeps the chunk columns and
// numbers samples like blocks with each side divided by the factor. Area
// pages always name their columns, so every form is projected.
func TestIntegrationDownsampledThreeDimensionalArea(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	ctx := t.Context()
	createTable(t, client, "volume", chunkdb.TableSpec{ChunkWidth: 4, ChunkHeight: 4, ChunkDepth: 4,
		Columns:      []chunkdb.ColumnDef{{Name: "h", Type: chunkdb.TypeUint(8)}, {Name: "kind", Type: chunkdb.TypeUint(8), Null: true}},
		ChunkColumns: []chunkdb.ColumnDef{{Name: "biome", Type: chunkdb.TypeUint(8), Default: 0}}})
	if _, err := client.SetChunkMetadata3D(ctx, "volume", 0, 0, 0, chunkdb.Record{"biome": 6}); err != nil {
		t.Fatal(err)
	}
	for _, block := range []struct{ x, y, z, h int64 }{{0, 0, 0, 3}, {1, 1, 1, 7}, {2, 0, 2, 5}, {3, 3, 3, 1}} {
		if _, err := client.SetBlock3D(ctx, "volume", block.x, block.y, block.z, chunkdb.Record{"h": block.h, "kind": 1}); err != nil {
			t.Fatal(err)
		}
	}
	page, err := client.GetAreaPage3D(ctx, "volume", 0, 0, 0, 0, 0, 0, chunkdb.AreaPageOptions3D{Scale: 2, Reduction: chunkdb.ReduceMax}, "h")
	if err != nil || len(page.Chunks) != 1 {
		t.Fatalf("%+v %v", page, err)
	}
	chunk := page.Chunks[0].Chunk
	if chunk.Scale != 2 || chunk.Reduction != chunkdb.ReduceMax || chunk.Width != 2 || chunk.Height != 2 || chunk.Depth != 2 || !chunk.Projected {
		t.Fatalf("%+v", chunk)
	}
	// Samples (0,0,0), (1,0,1) and (1,1,1) hold the largest h of their groups.
	for _, sample := range []struct{ x, y, z, h int }{{0, 0, 0, 7}, {1, 0, 1, 5}, {1, 1, 1, 1}} {
		if block := chunk.Block3D(sample.x, sample.y, sample.z); len(block) != 1 || block["h"] != uint64(sample.h) {
			t.Fatalf("sample %d %d %d: %+v", sample.x, sample.y, sample.z, block)
		}
	}
	if chunk.Block3D(1, 1, 0) != nil {
		t.Fatal("an empty group has a sample")
	}
	if chunk.Metadata["biome"] != uint64(6) {
		t.Fatalf("metadata %+v", chunk.Metadata)
	}
	first, err := client.GetAreaPage3D(ctx, "volume", 0, 0, 0, 0, 0, 0, chunkdb.AreaPageOptions3D{Scale: 4, Reduction: chunkdb.ReduceFirst})
	if err != nil || len(first.Chunks) != 1 {
		t.Fatalf("%+v %v", first, err)
	}
	if whole := first.Chunks[0].Chunk; whole.Width != 1 || whole.Depth != 1 || whole.UnknownSections != nil || whole.Block3D(0, 0, 0)["h"] != uint64(3) || whole.Block3D(0, 0, 0)["kind"] != uint64(1) {
		t.Fatalf("%+v", whole)
	}
}
