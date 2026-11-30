package integration_test

import (
	"errors"
	"reflect"
	"testing"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationConditionsAndComputedValues(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	c := testclient.Connect(t, server, nil)
	ctx := t.Context()
	if _, err := c.Do(ctx, "CREATE TABLE wallet (coins u16, kind u8) CHUNK 2 x 2"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetBlock(ctx, "wallet", 0, 0, chunkdb.Record{"coins": 5, "kind": 1}); err != nil {
		t.Fatal(err)
	}
	version, err := c.SetBlock(ctx, "wallet", 0, 0, chunkdb.Record{"coins": chunkdb.Expr("coins + $1")}, chunkdb.WithArgs(chunkdb.Arg{Column: "coins", Value: 3}))
	if err != nil {
		t.Fatal(err)
	}
	if block, err := c.GetBlock(ctx, "wallet", 0, 0); err != nil || block["coins"] != uint64(8) {
		t.Fatalf("%v %v", block, err)
	}
	_, err = c.SetBlock(ctx, "wallet", 0, 0, chunkdb.Record{"coins": chunkdb.Expr("coins - $1")}, chunkdb.If("coins >= $2"), chunkdb.WithArgs(chunkdb.Arg{Column: "coins", Value: 10}, chunkdb.Arg{Column: "coins", Value: 10}))
	var refused *chunkdb.Error
	if !errors.As(err, &refused) || refused.ServerCode != chunkdb.CodeConditionFailed || refused.Metadata.Current == nil || *refused.Metadata.Current != version {
		t.Fatalf("condition not refused: %v", err)
	}
	if _, err := c.SetBlock(ctx, "wallet", 0, 0, chunkdb.Record{"kind": 2}, chunkdb.If("coins = $1"), chunkdb.WithArgs(chunkdb.Arg{Column: "coins", Value: 8})); err != nil {
		t.Fatal(err)
	}
	if block, err := c.GetBlock(ctx, "wallet", 0, 0); err != nil || block["kind"] != uint64(2) || block["coins"] != uint64(8) {
		t.Fatalf("%v %v", block, err)
	}
	if _, err := c.SetBlock(ctx, "wallet", 6, 0, chunkdb.Record{"coins": 1, "kind": 4}); err != nil {
		t.Fatal(err)
	}

	where := chunkdb.Where("kind > $1", chunkdb.Arg{Column: "kind", Value: 2})
	all := chunkdb.ChunkSelector{Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 3, CY1: 0}}
	result, err := c.AggregateWhere(ctx, "wallet", all, where, chunkdb.CountAll(), chunkdb.SumOf("coins"))
	if err != nil || !reflect.DeepEqual(result.Values, []any{int64(1), int64(1)}) {
		t.Fatalf("%+v %v", result, err)
	}
	rows, err := c.AggregateByChunkWhere(ctx, "wallet", all, where, chunkdb.CountAll())
	if err != nil || !reflect.DeepEqual(rows, []chunkdb.AggregateRow{{CX: 3, CY: 0, Values: []any{int64(1)}}}) {
		t.Fatalf("%+v %v", rows, err)
	}

	first, err := c.ScanChunksWithOptions(ctx, "wallet", chunkdb.ScanOptions{Limit: 1, Where: where})
	if err != nil || len(first.Chunks) != 0 || !first.More || !reflect.DeepEqual(first.After, &chunkdb.ChunkCoord{CX: 0, CY: 0}) {
		t.Fatalf("%+v %v", first, err)
	}
	next, err := c.ScanChunksWithOptions(ctx, "wallet", chunkdb.ScanOptions{After: first.After, Where: where, WithData: true})
	if err != nil || len(next.Chunks) != 1 || next.More || next.After != nil || next.Chunks[0].CX != 3 || next.Chunks[0].Chunk.Block(0, 0)["kind"] != uint64(4) {
		t.Fatalf("%+v %v", next, err)
	}

	if _, err := c.DeleteBlock(ctx, "wallet", 6, 0, chunkdb.If("kind = $1"), chunkdb.WithArgs(chunkdb.Arg{Column: "kind", Value: 9})); !chunkdb.IsCode(err, chunkdb.CodeConditionFailed) {
		t.Fatal(err)
	}
	if _, err := c.DeleteBlock(ctx, "wallet", 6, 0, chunkdb.If("kind = $1"), chunkdb.WithArgs(chunkdb.Arg{Column: "kind", Value: 4})); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetBlock(ctx, "wallet", 0, 0, chunkdb.Record{"coins": chunkdb.Expr("coins - $1")}, chunkdb.WithArgs(chunkdb.Arg{Column: "coins", Value: 9})); !chunkdb.IsCode(err, chunkdb.CodeOutOfRange) {
		t.Fatal(err)
	}
}

func TestIntegrationConditionsInTransactionsPoolsAndChunkColumns(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	c := testclient.Connect(t, server, nil)
	ctx := t.Context()
	if _, err := c.Do(ctx, "CREATE TABLE land (coins u16, kind u8) CHUNK 2 x 2 CHUNK COLUMNS (biome u8)"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetBlock(ctx, "land", 0, 0, chunkdb.Record{"coins": 5, "kind": 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetChunkMetadata(ctx, "land", 0, 0, chunkdb.Record{"biome": 7}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetBlock(ctx, "land", 2, 0, chunkdb.Record{"coins": 1, "kind": 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetChunkMetadata(ctx, "land", 0, 0, chunkdb.Record{"biome": chunkdb.Expr("biome")}); !errors.Is(err, chunkdb.ErrProtocol) {
		t.Fatalf("SetChunkMetadata took an Expr: %v", err)
	}
	if _, err := c.SetBlock(ctx, "land", 0, 0, chunkdb.Record{"coins": chunkdb.Expr(" ")}); !errors.Is(err, chunkdb.ErrProtocol) {
		t.Fatalf("an empty Expr was sent: %v", err)
	}

	biome := chunkdb.Where("chunk.biome = $1", chunkdb.Arg{Column: "chunk.biome", Value: 7})
	all := chunkdb.ChunkSelector{Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 1, CY1: 0}}
	pool, err := chunkdb.NewPool(chunkdb.PoolOptions{Options: chunkdb.Options{URI: server.URI}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pool.Close() }()
	result, err := pool.AggregateWhere(ctx, "land", all, biome, chunkdb.CountAll())
	if err != nil || result.Values[0] != int64(1) {
		t.Fatalf("%+v %v", result, err)
	}
	rows, err := pool.AggregateByChunkWhere(ctx, "land", all, biome, chunkdb.SumOf("coins"))
	if err != nil || !reflect.DeepEqual(rows, []chunkdb.AggregateRow{{CX: 0, CY: 0, Values: []any{int64(5)}}}) {
		t.Fatalf("%+v %v", rows, err)
	}

	if _, err := c.Transaction(ctx, func(tx *chunkdb.Tx) error {
		if err := tx.SetBlock(ctx, "land", 0, 0, chunkdb.Record{"coins": chunkdb.Expr("coins + $1")}, chunkdb.If("kind = $2"), chunkdb.WithArgs(chunkdb.Arg{Column: "coins", Value: 1}, chunkdb.Arg{Column: "kind", Value: 2})); err != nil {
			return err
		}
		return tx.DeleteBlock(ctx, "land", 2, 0, chunkdb.If("coins = $1"), chunkdb.WithArgs(chunkdb.Arg{Column: "coins", Value: 1}))
	}); err != nil {
		t.Fatal(err)
	}
	if block, err := c.GetBlock(ctx, "land", 0, 0); err != nil || block["coins"] != uint64(6) {
		t.Fatalf("%v %v", block, err)
	}
	if block, err := c.GetBlock(ctx, "land", 2, 0); err != nil || block != nil {
		t.Fatalf("%v %v", block, err)
	}
	_, err = c.Transaction(ctx, func(tx *chunkdb.Tx) error {
		return tx.SetBlock(ctx, "land", 0, 0, chunkdb.Record{"kind": 3}, chunkdb.If("coins > $1"), chunkdb.WithArgs(chunkdb.Arg{Column: "coins", Value: 100}))
	})
	if !chunkdb.IsCode(err, chunkdb.CodeConditionFailed) {
		t.Fatalf("transaction condition not refused: %v", err)
	}
	if _, err := c.Transaction(ctx, func(tx *chunkdb.Tx) error {
		return tx.SetBlock(ctx, "land", 0, 0, chunkdb.Record{"kind": 3}, chunkdb.IfVersion(1))
	}); !errors.Is(err, chunkdb.ErrProtocol) {
		t.Fatal(err)
	}
}

func TestIntegrationReturningReadOnlyChecksAndAlter(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	c := testclient.Connect(t, server, nil)
	ctx := t.Context()
	createTable(t, c, "wallet", chunkdb.TableSpec{ChunkWidth: 2, ChunkHeight: 2, Columns: []chunkdb.ColumnDef{{Name: "coins", Type: chunkdb.TypeUint(16)}, {Name: "note", Type: chunkdb.TypeText(8), Null: true}}})
	if _, err := c.SetBlock(ctx, "wallet", 0, 0, chunkdb.Record{"coins": 5}); err != nil {
		t.Fatal(err)
	}

	result, err := c.SetBlockReturning(ctx, "wallet", 0, 0, chunkdb.Record{"coins": chunkdb.Expr("coins + $1")}, chunkdb.Returning{Old: true, Columns: []string{"coins"}}, chunkdb.WithArgs(chunkdb.Arg{Column: "coins", Value: 2}))
	if err != nil || !result.Applied || result.Version == nil || !reflect.DeepEqual(result.Rows, []chunkdb.ReturnedRow{{X: 0, Y: 0, Values: chunkdb.Record{"coins": uint64(5)}}}) {
		t.Fatalf("%+v %v", result, err)
	}
	refused, err := c.SetBlockReturning(ctx, "wallet", 0, 0, chunkdb.Record{"coins": 0}, chunkdb.Returning{}, chunkdb.If("coins > $1"), chunkdb.WithArgs(chunkdb.Arg{Column: "coins", Value: 100}))
	if err != nil || refused.Applied || len(refused.Rows) != 0 || *refused.Version != *result.Version {
		t.Fatalf("%+v %v", refused, err)
	}
	fresh, err := c.SetBlockReturning(ctx, "wallet", 3, 3, chunkdb.Record{"coins": 1}, chunkdb.Returning{})
	if err != nil || !reflect.DeepEqual(fresh.Rows, []chunkdb.ReturnedRow{{X: 3, Y: 3, Values: chunkdb.Record{"coins": uint64(1), "note": nil}}}) {
		t.Fatalf("%+v %v", fresh, err)
	}
	deleted, err := c.DeleteBlockReturning(ctx, "wallet", 3, 3, chunkdb.Returning{Old: true, Columns: []string{"coins"}})
	if err != nil || !deleted.Applied || deleted.Rows[0].Values["coins"] != uint64(1) {
		t.Fatalf("%+v %v", deleted, err)
	}
	if _, err := c.DeleteBlockReturning(ctx, "wallet", 3, 3, chunkdb.Returning{}); !errors.Is(err, chunkdb.ErrProtocol) {
		t.Fatalf("DELETE without OLD: %v", err)
	}

	rollback := errors.New("discard the staged block")
	if _, err := c.Transaction(ctx, func(tx *chunkdb.Tx) error {
		result, err := tx.SetBlockReturning(ctx, "wallet", 0, 0, chunkdb.Record{"coins": 8}, chunkdb.Returning{Columns: []string{"coins"}})
		if err != nil {
			return err
		}
		if !result.Applied || result.Version != nil || len(result.Rows) != 1 || result.Rows[0].Values["coins"] != uint64(8) {
			t.Error(result)
		}
		summary, err := tx.Aggregate(ctx, "wallet", chunkdb.ChunkSelector{Chunk: &chunkdb.ChunkCoord{}}, chunkdb.SumOf("coins"))
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(summary.Values, []any{int64(8)}) {
			t.Error(summary)
		}
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatal(err)
	}

	if _, err := c.Transaction(ctx, func(tx *chunkdb.Tx) error {
		block, err := tx.GetBlock(ctx, "wallet", 0, 0)
		if err != nil || block["coins"] != uint64(7) {
			t.Fatalf("%v %v", block, err)
		}
		page, err := tx.ScanChunksWithOptions(ctx, "wallet", chunkdb.ScanOptions{Where: chunkdb.Where("coins > $1", chunkdb.Arg{Column: "coins", Value: 3}), WithData: true, Columns: []string{"coins"}})
		if err != nil {
			return err
		}
		if page.More || page.After != nil || page.Position == nil || len(page.Chunks) != 1 || page.Chunks[0].Chunk == nil ||
			page.Chunks[0].Chunk.Block(0, 0)["coins"] != uint64(7) {
			t.Error(page)
		}
		return nil
	}, chunkdb.TxReadOnly()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Transaction(ctx, func(tx *chunkdb.Tx) error {
		return tx.SetBlock(ctx, "wallet", 0, 0, chunkdb.Record{"coins": 1})
	}, chunkdb.TxReadOnly()); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
		t.Fatalf("a read-only transaction wrote: %v", err)
	}

	if err := c.AddCheck(ctx, "wallet", "coins_cap", "coins <= 100"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetBlock(ctx, "wallet", 0, 0, chunkdb.Record{"coins": 101}); !chunkdb.IsCode(err, chunkdb.CodeCheckFailed) {
		t.Fatalf("CHECK did not refuse: %v", err)
	}
	if err := c.SetColumnDefault(ctx, "wallet", "note", "none"); err != nil {
		t.Fatal(err)
	}
	if err := c.SetColumnRequired(ctx, "wallet", "coins", true); err != nil {
		t.Fatal(err)
	}
	schema, err := c.Describe(ctx, "wallet")
	if err != nil || !reflect.DeepEqual(schema.Checks, []chunkdb.Check{{Name: "coins_cap", Expression: schema.Checks[0].Expression}}) || schema.Columns[1].Default != "none" || !schema.Columns[0].Required {
		t.Fatalf("%+v %v", schema, err)
	}
	if err := c.DropColumnDefault(ctx, "wallet", "note"); err != nil {
		t.Fatal(err)
	}
	if err := c.SetColumnRequired(ctx, "wallet", "coins", false); err != nil {
		t.Fatal(err)
	}
	if err := c.SetColumnNull(ctx, "wallet", "coins", true); err != nil {
		t.Fatal(err)
	}
	if err := c.DropCheck(ctx, "wallet", "coins_cap", false); err != nil {
		t.Fatal(err)
	}
	if err := c.DropCheck(ctx, "wallet", "coins_cap", true); err != nil {
		t.Fatal(err)
	}
	if err := c.RenameTable(ctx, "wallet", "purse"); err != nil {
		t.Fatal(err)
	}
	if block, err := c.GetBlock(ctx, "purse", 0, 0, "coins"); err != nil || block["coins"] != uint64(7) {
		t.Fatalf("%v %v", block, err)
	}
	if _, err := c.GetBlock(ctx, "wallet", 0, 0); !chunkdb.IsCode(err, chunkdb.CodeNoTable) {
		t.Fatalf("the old name still serves: %v", err)
	}
}
