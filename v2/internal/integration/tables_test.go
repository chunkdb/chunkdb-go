package integration_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationPoolSwapRefreshesSameWidthValues(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	ctx := t.Context()
	setup := testclient.Connect(t, server, nil)
	for table, typ := range map[string]chunkdb.ColumnType{"a": chunkdb.TypeUint(64), "b": chunkdb.TypeF64()} {
		createTable(t, setup, table, chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: typ}}, ChunkWidth: 2, ChunkHeight: 2})
	}
	pool, err := chunkdb.ConnectPool(ctx, chunkdb.PoolOptions{Options: chunkdb.Options{URI: server.URI}, MaxConnections: 2, MinConnections: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	err = pool.WithClient(ctx, func(ctx context.Context, held *chunkdb.Client) error {
		if _, err := held.Schema(ctx, "a"); err != nil {
			return err
		}
		if _, err := pool.Describe(ctx, "a"); err != nil {
			return err
		}
		if err := pool.SwapTables(ctx, "a", "b"); err != nil {
			return err
		}
		if _, err := held.SetBlock(ctx, "a", 0, 0, chunkdb.Record{"v": uint64(1)}); !errors.Is(err, chunkdb.ErrProtocol) {
			t.Fatalf("stale integer write: %v", err)
		}
		_, err := held.SetBlock(ctx, "a", 1, 0, chunkdb.Record{"v": 1.5})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	fresh := testclient.Connect(t, server, nil)
	if got, err := fresh.GetBlock(ctx, "a", 0, 0); err != nil || got != nil {
		t.Fatalf("rejected write reached the table: %v, %v", got, err)
	}
	if got, err := fresh.GetBlock(ctx, "a", 1, 0); err != nil || got["v"] != 1.5 {
		t.Fatal(got, err)
	}
}

// A table with a shared durability log cannot change to relaxed.
func TestIntegrationTables(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Args: []string{"--no-shared-durability-log"}})
	client := testclient.Connect(t, server, nil)
	ctx := t.Context()

	spec := typesSpec
	spec.LargeWidth, spec.LargeHeight = 2, 2
	spec.Options = chunkdb.TableOptions{DurabilityMode: "fsync-wal", VarMaxChunkBytes: 4096, FeedBufferBytes: 2 << 20, SlotMaxBytes: 4 << 20}
	createTable(t, client, "land", spec)
	if err := client.CreateTable(ctx, "land", spec); !chunkdb.IsCode(err, chunkdb.CodeTableExists) {
		t.Fatalf("got %v, want TABLE_EXISTS", err)
	}

	tables, err := client.Tables(ctx)
	if err != nil || !slices.Equal(tables, []string{"land"}) {
		t.Fatalf("Tables: %v, %v", tables, err)
	}

	schema, err := client.Describe(ctx, "land")
	if err != nil {
		t.Fatalf("Describe: %v", err)
	}
	if schema.Table != "land" || schema.Version != 1 || len(schema.Columns) != len(spec.Columns) ||
		schema.ChunkWidth != 4 || schema.ChunkHeight != 4 || schema.LargeWidth != 2 || schema.LargeHeight != 2 ||
		schema.Options.DurabilityMode != "fsync-wal" || schema.Options.VarMaxChunkBytes != 4096 ||
		schema.Options.FeedBufferBytes != 2<<20 || schema.Options.SlotMaxBytes != 4<<20 {
		t.Fatalf("got %+v", schema)
	}
	for i, column := range schema.Columns {
		def := spec.Columns[i]
		if column.Name != def.Name || column.Type != def.Type || column.Null != def.Null || column.Required != def.Required {
			t.Fatalf("column %d: got %+v, want %+v", i, column, def)
		}
	}
	if small, _ := schema.Column("small"); small.Default != uint64(5) {
		t.Fatalf("got default %v", small.Default)
	}
	if h, _ := schema.Column("h"); h.Default != float32(1.5) {
		t.Fatalf("got default %v", h.Default)
	}

	if err := client.SetTableOption(ctx, "land", "durability_mode", "relaxed"); err != nil {
		t.Fatalf("SetTableOption: %v", err)
	}
	if err := client.SetTableOption(ctx, "land", "feed_buffer_bytes", 3<<20); err != nil {
		t.Fatalf("Set feed limit: %v", err)
	}
	if err := client.SetTableOption(ctx, "land", "slot_max_bytes", 5<<20); err != nil {
		t.Fatalf("Set slot limit: %v", err)
	}
	if err := client.SetTableOption(ctx, "land", "checkpoint_updates", 64); err != nil {
		t.Fatalf("SetTableOption: %v", err)
	}
	if err := client.SetTableOption(ctx, "land", "nope", 1); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
		t.Fatalf("got %v, want INVALID_ARGUMENT", err)
	}
	schema, err = client.Schema(ctx, "land")
	if err != nil || schema.Options.DurabilityMode != "relaxed" || schema.Options.CheckpointUpdates != 64 ||
		schema.Options.FeedBufferBytes != 3<<20 || schema.Options.SlotMaxBytes != 5<<20 {
		t.Fatalf("got options %+v, %v", schema.Options, err)
	}

	if err := client.RenameColumn(ctx, "land", "name", "label"); err != nil {
		t.Fatalf("RenameColumn: %v", err)
	}
	if err := client.AlterColumnType(ctx, "land", "small", chunkdb.TypeUint(8), chunkdb.ConvertNone); err != nil {
		t.Fatalf("AlterColumnType: %v", err)
	}
	if _, err := client.SetBlock(ctx, "land", 0, 0, chunkdb.Record{"id": 1, "small": 200, "label": "x"}); err != nil {
		t.Fatalf("SetBlock after ALTER: %v", err)
	}
	if err := client.AlterColumnType(ctx, "land", "small", chunkdb.TypeUint(4), chunkdb.ConvertNone); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
		t.Fatalf("got %v, want INVALID_ARGUMENT for a value that does not fit", err)
	}
	if err := client.AlterColumnType(ctx, "land", "small", chunkdb.TypeUint(4), chunkdb.ConvertClamp); err != nil {
		t.Fatalf("AlterColumnType USING CLAMP: %v", err)
	}
	if got, err := client.GetBlock(ctx, "land", 0, 0, "small", "label"); err != nil || !sameRecord(got, chunkdb.Record{"small": uint64(15), "label": "x"}) {
		t.Fatalf("got %v, %v", got, err)
	}
	if err := client.AlterColumnType(ctx, "land", "label", chunkdb.TypeText(4), chunkdb.ConvertTruncate); err != nil {
		t.Fatalf("AlterColumnType USING TRUNCATE: %v", err)
	}
	schema, _ = client.Schema(ctx, "land")
	if schema.Version != 5 {
		t.Fatalf("got schema version %d, want 5", schema.Version)
	}

	if err := client.DropTable(ctx, "land"); err != nil {
		t.Fatalf("DropTable: %v", err)
	}
	if _, err := client.GetBlock(ctx, "land", 0, 0); !chunkdb.IsCode(err, chunkdb.CodeNoTable) {
		t.Fatalf("got %v, want NO_TABLE", err)
	}
	if err := client.DropTable(ctx, "land"); !chunkdb.IsCode(err, chunkdb.CodeNoTable) {
		t.Fatalf("got %v, want NO_TABLE", err)
	}
}

// Another client changes the table's columns; this client's cached schema
// catches up.
func TestIntegrationSchemaChanges(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	other := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	ctx := t.Context()
	createTable(t, client, "things", chunkdb.TableSpec{
		Columns: []chunkdb.ColumnDef{
			{Name: "id", Type: chunkdb.TypeUint(16)},
			{Name: "h", Type: chunkdb.TypeF32()},
			{Name: "first", Type: chunkdb.TypeText(8), Null: true},
			{Name: "old", Type: chunkdb.TypeBytes(8), Null: true},
		},
		ChunkWidth: 4, ChunkHeight: 4,
	})
	if _, err := client.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 1, "h": 0.5, "first": "a", "old": []byte("o")}); err != nil {
		t.Fatalf("SetBlock: %v", err)
	}

	// A column added by another client: unknown to the cached schema, which
	// is fetched again.
	if err := other.AddColumn(ctx, "", chunkdb.ColumnDef{Name: "note", Type: chunkdb.TypeText(16), Null: true}); err != nil {
		t.Fatalf("AddColumn: %v", err)
	}
	if _, err := client.SetBlock(ctx, "", 1, 0, chunkdb.Record{"id": 2, "note": "added"}); err != nil {
		t.Fatalf("SetBlock of an added column: %v", err)
	}

	// A column dropped by another client: the cached schema still names it.
	if err := other.DropColumn(ctx, "", "old"); err != nil {
		t.Fatalf("DropColumn: %v", err)
	}
	record, err := client.GetBlock(ctx, "", 0, 0)
	if err != nil || !sameRecord(record, chunkdb.Record{"id": uint64(1), "h": float32(0.5), "first": "a", "note": nil}) {
		t.Fatalf("GetBlock after DROP COLUMN: %v, %v", record, err)
	}

	// The text columns now have ids 3 and 5: chunk forms map them by id.
	chunk, err := client.GetChunk(ctx, "", 0, 0)
	if err != nil {
		t.Fatalf("GetChunk: %v", err)
	}
	if chunk.Columns["first"][0] != "a" || chunk.Columns["note"][1] != "added" || chunk.Columns["note"][0] != nil {
		t.Fatalf("got %v", chunk.Columns)
	}
	schema, _ := client.Schema(ctx, "")
	if first, _ := schema.Column("first"); first.ID != 3 {
		t.Fatalf("got id %d for first", first.ID)
	}
	if note, _ := schema.Column("note"); note.ID != 5 {
		t.Fatalf("got id %d for note", note.ID)
	}
	chunk.SetBlock(2, 2, chunkdb.Record{"id": 3, "note": "copied"})
	if _, err := client.SetChunk(ctx, "", 1, 1, chunk); err != nil {
		t.Fatalf("SetChunk: %v", err)
	}
	if got, err := client.GetBlock(ctx, "", 6, 6, "note"); err != nil || got["note"] != "copied" {
		t.Fatalf("got %v, %v", got, err)
	}

	// A type changed by another client: the f32 parameter has the wrong size
	// for the f64 column, so the client refreshes and writes once more.
	if err := other.AlterColumnType(ctx, "", "h", chunkdb.TypeF64(), chunkdb.ConvertNone); err != nil {
		t.Fatalf("AlterColumnType: %v", err)
	}
	if _, err := client.SetBlock(ctx, "", 0, 0, chunkdb.Record{"h": 0.25}); err != nil {
		t.Fatalf("SetBlock after a type change: %v", err)
	}
	if got, err := other.GetBlock(ctx, "", 0, 0, "h"); err != nil || got["h"] != 0.25 {
		t.Fatalf("got %v, %v", got, err)
	}

	// Chunk forms carry the schema version: after another client's change,
	// a raw form of the old version is refused, and SetChunk encodes the
	// chunk again with the new schema.
	chunk, err = client.GetChunk(ctx, "", 0, 0)
	if err != nil {
		t.Fatalf("GetChunk: %v", err)
	}
	raw, err := client.GetChunkRaw(ctx, "", 0, 0)
	if err != nil {
		t.Fatalf("GetChunkRaw: %v", err)
	}
	if err := other.AlterColumnType(ctx, "", "id", chunkdb.TypeUint(32), chunkdb.ConvertNone); err != nil {
		t.Fatalf("AlterColumnType: %v", err)
	}
	newSchema, _ := other.Describe(ctx, "")
	_, err = client.SetChunkRaw(ctx, "", 3, 3, raw)
	var mismatch *chunkdb.SchemaMismatchError
	if !errors.As(err, &mismatch) || mismatch.Current != newSchema.Version || chunk.SchemaVersion == newSchema.Version {
		t.Fatalf("got %v, want a SchemaMismatchError at version %d", err, newSchema.Version)
	}
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping after SCHEMA_MISMATCH: %v", err)
	}
	chunk.SetBlock(1, 1, chunkdb.Record{"id": 7})
	if _, err := client.SetChunk(ctx, "", 3, 3, chunk); err != nil {
		t.Fatalf("SetChunk after a schema change: %v", err)
	}
	if got, err := other.GetBlock(ctx, "", 13, 13, "id"); err != nil || got["id"] != uint64(7) {
		t.Fatalf("got %v, %v", got, err)
	}

	// A statement with parameters naming a column the table does not have
	// makes the server close the connection; the client reconnects.
	if _, err := client.Do(ctx, "SET BLOCK 0 0 IN things nope = $1", []byte{1}); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
		t.Fatalf("got %v, want INVALID_ARGUMENT", err)
	}
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping after the server closed the connection: %v", err)
	}
}

func TestIntegrationDoGuardedTableStatementsForgetSchema(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	ctx := t.Context()

	do := func(statement string) {
		t.Helper()
		if _, err := client.Do(ctx, statement); err != nil {
			t.Fatalf("Do %q: %v", statement, err)
		}
	}
	read := func() any {
		t.Helper()
		record, err := client.GetBlock(ctx, "guarded", 0, 0)
		if err != nil {
			t.Fatalf("GetBlock: %v", err)
		}
		return record["v"]
	}

	do("CREATE TABLE IF NOT EXISTS guarded (v u8) CHUNK 2 x 2")
	do("SET BLOCK 0 0 IN guarded v = 7")
	if got := read(); got != uint64(7) {
		t.Fatalf("got %#v, want uint64(7)", got)
	}
	do("DROP TABLE IF EXISTS guarded")
	do("CREATE TABLE IF NOT EXISTS guarded (v i8) CHUNK 2 x 2")
	do("SET BLOCK 0 0 IN guarded v = 7")
	if got := read(); got != int64(7) {
		t.Fatalf("got %#v, want int64(7) from the recreated table", got)
	}

	// Another client drops the table, so only the guarded CREATE on this
	// client can clear its cached schema.
	other := testclient.Connect(t, server, nil)
	if _, err := other.Do(ctx, "DROP TABLE guarded"); err != nil {
		t.Fatalf("Do DROP TABLE on the other client: %v", err)
	}
	do("CREATE TABLE IF NOT EXISTS guarded (v u8) CHUNK 2 x 2")
	do("SET BLOCK 0 0 IN guarded v = 9")
	if got := read(); got != uint64(9) {
		t.Fatalf("got %#v, want uint64(9) after the guarded CREATE", got)
	}
}

func TestIntegrationGuardClauses(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	ctx := t.Context()
	spec := chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2}
	column := chunkdb.ColumnDef{Name: "c", Type: chunkdb.TypeUint(8)}
	for range 2 {
		if err := client.CreateTable(ctx, "guarded", spec, chunkdb.IfNotExists); err != nil {
			t.Fatal(err)
		}
		if err := client.AddColumn(ctx, "guarded", column, chunkdb.IfNotExists); err != nil {
			t.Fatal(err)
		}
		if err := client.AddChunkColumn(ctx, "guarded", column, chunkdb.IfNotExists); err != nil {
			t.Fatal(err)
		}
		if err := client.CreateUser(ctx, "guard_user", "secret-password", chunkdb.CreateUserOptions{}, chunkdb.IfNotExists); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.CreateTable(ctx, "guarded", spec); !chunkdb.IsCode(err, chunkdb.CodeTableExists) {
		t.Fatalf("an unguarded create of an existing table: %v", err)
	}
	schema, err := client.Describe(ctx, "guarded")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := schema.Column("c"); !ok || len(schema.ChunkColumns) != 1 {
		t.Fatalf("%+v", schema)
	}
	for range 2 {
		if err := client.DropSlot(ctx, "guarded", "absent", chunkdb.IfExists); err != nil {
			t.Fatal(err)
		}
		if err := client.DropColumn(ctx, "guarded", "c", chunkdb.IfExists); err != nil {
			t.Fatal(err)
		}
		if err := client.DropChunkColumn(ctx, "guarded", "c", chunkdb.IfExists); err != nil {
			t.Fatal(err)
		}
		if err := client.DropUser(ctx, "guard_user", chunkdb.IfExists); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := client.DropTable(ctx, "guarded", chunkdb.IfExists); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.DropTable(ctx, "guarded"); !chunkdb.IsCode(err, chunkdb.CodeNoTable) {
		t.Fatalf("an unguarded drop of an absent table: %v", err)
	}
}
