package integration_test

import (
	"errors"
	"testing"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationRequestIDsAndAreaWrites(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	if info := client.ServerInfo(); !info.Supports("request_ids") || !info.Supports("area_writes") {
		t.Skip("the server has no request IDs or area writes")
	}
	ctx := t.Context()
	spec := chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2}
	createTable(t, client, "a", spec)
	createTable(t, client, "b", spec)

	id := chunkdb.NewRequestID()
	set := func(n int) (chunkdb.WriteResult, error) {
		return client.SetBlockReturning(ctx, "a", 0, 0, chunkdb.Record{"n": n}, chunkdb.Returning{}, chunkdb.WithID(id))
	}
	first, err := set(1)
	if err != nil || first.Repeated || len(first.Rows) != 1 {
		t.Fatalf("%+v %v", first, err)
	}
	if again, err := set(1); err != nil || !again.Repeated || *again.Version != *first.Version {
		t.Fatalf("%+v %v", again, err)
	}
	if _, err := set(2); !chunkdb.IsReason(err, chunkdb.ReasonIDReused) {
		t.Fatal(err)
	}

	area := chunkdb.ChunkSelector{Blocks: &chunkdb.BlockRange{X1: 3}}
	result, err := client.SetArea(ctx, "a", area, chunkdb.Record{"n": chunkdb.Expr("n + $2")}, chunkdb.AreaWriteOptions{
		Where: chunkdb.Where("n < $1", chunkdb.Arg{Column: "n", Value: 9}), Args: []chunkdb.Arg{{Column: "n", Value: 4}},
		Returning: &chunkdb.Returning{}})
	if err != nil || result.Chunks != 1 || len(result.Rows) != 1 || result.Rows[0].Values["n"] != uint64(5) {
		t.Fatalf("%+v %v", result, err)
	}
	if client.ServerInfo().Supports("area_copy") {
		checkAreaCopy(t, client)
	}

	schema, err := client.Schema(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	stale := result.Versions[0].Version - 1
	var mismatch *chunkdb.VersionMismatchError
	_, err = client.SetChunks(ctx, "a", []chunkdb.ChunkWrite{
		{Chunk: chunkdb.NewChunk(schema), IfVersion: &stale}, {CX: 1, Chunk: chunkdb.NewChunk(schema), IfAbsent: true}})
	if !errors.As(err, &mismatch) || mismatch.Current != result.Versions[0].Version || mismatch.Err.Metadata.Chunk != "0,0" {
		t.Fatal(err)
	}

	txID := chunkdb.NewRequestID()
	run := func() (chunkdb.CommitResult, error) {
		return client.TransactionWithResult(ctx, func(tx *chunkdb.Tx) error {
			if _, err := tx.SetArea(ctx, "a", area, chunkdb.Record{"n": 7}, chunkdb.AreaWriteOptions{}); err != nil {
				return err
			}
			return tx.SetBlock(ctx, "b", 0, 0, chunkdb.Record{"n": 8})
		}, chunkdb.TxID(txID))
	}
	commit, err := run()
	if err != nil || commit.Txn == 0 || commit.Versions["a"] == nil || commit.Versions["b"] == nil {
		t.Fatalf("%+v %v", commit, err)
	}
	if again, err := run(); err != nil || again.Txn != commit.Txn {
		t.Fatalf("%+v %v", again, err)
	}
	if status, err := client.ShowCommit(ctx, txID); err != nil || status == nil || status.Txn != commit.Txn {
		t.Fatalf("%+v %v", status, err)
	}
}

func checkAreaCopy(t *testing.T, client *chunkdb.Client) {
	t.Helper()
	ctx := t.Context()
	createTable(t, client, "plans", chunkdb.TableSpec{ChunkWidth: 2, ChunkHeight: 2, Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(16)}}})
	createTable(t, client, "built", chunkdb.TableSpec{ChunkWidth: 4, ChunkHeight: 4, Columns: []chunkdb.ColumnDef{
		{Name: "owner", Type: chunkdb.TypeUint(8), Default: 3}, {Name: "n", Type: chunkdb.TypeUint(16)}}})
	for x, n := range []int{1, 500} {
		if _, err := client.SetBlock(ctx, "plans", int64(x), 0, chunkdb.Record{"n": n}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := client.CopyArea(ctx, "plans", "built", chunkdb.ChunkSelector{Blocks: &chunkdb.BlockRange{X1: 2}}, chunkdb.BlockPoint3D{X: -5, Y: 6}, chunkdb.AreaCopyOptions{
		ClearAbsent: true, Where: chunkdb.Where("n > $1", chunkdb.Arg{Column: "n", Value: 300}), Returning: &chunkdb.Returning{}, Tag: []byte("plan")})
	if err != nil || got.Chunks != 1 || got.Blocks != 1 || len(got.Rows) != 1 || got.Rows[0].X != -4 || got.Rows[0].Y != 6 ||
		got.Rows[0].Values["n"] != uint64(500) || got.Rows[0].Values["owner"] != uint64(3) {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := client.CopyArea(ctx, "built", "plans", chunkdb.ChunkSelector{Around: &chunkdb.Around{}}, chunkdb.BlockPoint3D{}, chunkdb.AreaCopyOptions{}); !chunkdb.IsReason(err, chunkdb.ReasonIncompatibleColumns) {
		t.Fatal(err)
	}
	if _, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		got, err := tx.MoveArea(ctx, "plans", chunkdb.ChunkSelector{Area: &chunkdb.Area{}}, chunkdb.BlockPoint3D{X: 1}, chunkdb.AreaCopyOptions{})
		if err == nil && (got.Blocks != 3 || got.Versions != nil) {
			t.Errorf("%+v", got)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if block, err := client.GetBlock(ctx, "plans", 2, 0); err != nil || block["n"] != uint64(500) {
		t.Fatal(block, err)
	}
}
