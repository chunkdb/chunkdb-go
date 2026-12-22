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
