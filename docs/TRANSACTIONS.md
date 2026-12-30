# Write blocks together

A transaction reads several tables at one snapshot cut and publishes its writes together.

Use `ctx` and a connected `client` from [Connections](CONNECTIONS.md).
Run the [world example](../v2/examples/world/main.go) first to create `world_go`.
Imports are in the [checked examples](../v2/example_test.go).

## Commit a transaction

Read the increment from `tile_settings` and use it to update two blocks in `world_go`.

<!-- go-example: ExampleClient_Transaction -->
```go
settings := chunkdb.TableSpec{
	Columns:    []chunkdb.ColumnDef{{Name: "increment", Type: chunkdb.TypeUint(8)}},
	ChunkWidth: 2, ChunkHeight: 2,
}
if err := client.CreateTable(ctx, "tile_settings", settings, chunkdb.IfNotExists); err != nil {
	log.Fatal(err)
}
if _, err := client.SetBlock(ctx, "tile_settings", 0, 0, chunkdb.Record{"increment": 1}); err != nil {
	log.Fatal(err)
}
version, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
	rule, err := tx.GetBlock(ctx, "tile_settings", 0, 0, "increment")
	if err != nil {
		return err
	}
	if rule == nil {
		return fmt.Errorf("missing tile settings")
	}
	increment := rule["increment"].(uint64)
	for _, x := range []int64{0, 2} {
		block, err := tx.GetBlock(ctx, "world_go", x, 0)
		if err != nil {
			return err
		}
		if block == nil {
			return fmt.Errorf("missing block at %d", x)
		}
		if err := tx.SetBlock(ctx, "world_go", x, 0,
			chunkdb.Record{"tile": block["tile"].(uint64) + increment}); err != nil {
			return err
		}
	}
	return nil
})
if err != nil {
	log.Fatal(err)
}
fmt.Println("committed:", version > 0)
```

```output
committed: true
```

- The first executable statement captures the cut. Each readable table has its own revision in that snapshot. Reads include your transaction's staged writes.
- `Transaction` returns the shared version of written chunks, or zero when nothing changes. See [several tables](#write-several-tables).
- A conflict applies no writes and retries the callback up to five times after the first attempt.
- `TxRetries(n)` changes that retry limit.
- `TxReadOnly()` sends BEGIN READ ONLY. It keeps no chunk read set, so `--txn-max-read-chunks` does not apply. The server refuses writes and still checks the tables used.
- Keep external effects outside the callback because it can run again.
- Return statement errors; other callback errors roll back without retrying.
- A refused COMMIT such as `RATE_LIMITED` returns the original error. The client confirms ROLLBACK on the same connection or drops the connection. It never resends COMMIT. If the reply was lost, check the outcome before trying the transaction again, or use [an ID](REQUEST_IDS.md#transactions).
- In [sharded tables](SHARDED_TABLES.md) a transaction uses one range. Another one gives a `*CrossRangeError`.

## Write several tables

A transaction can write several tables when the server's data directory has the `commit_groups` feature. All of them change together or none does. Otherwise the server returns `CodeInvalidArgument` and writes nothing. An older server refuses the first write to a second table and leaves the earlier writes staged.

`TransactionWithResult` returns the whole result: `Versions` has the revision of each written table, nil for a table whose writes changed nothing, and `Txn` identifies the commit. `Transaction` returns only the highest revision.

```go
result, err := client.TransactionWithResult(ctx, func(tx *chunkdb.Tx) error {
	if err := tx.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 5}); err != nil {
		return err
	}
	return tx.SetBlock(ctx, "tile_settings", 0, 0, chunkdb.Record{"increment": 2})
})
if err != nil {
	log.Fatal(err)
}
for table, revision := range result.Versions {
	fmt.Println(table, revision != nil)
}
```

## Write tags

Pass `chunkdb.TxTag([]byte("import-42"))` to `Transaction` to tag the commit. This sends `BEGIN TAG $1` on each attempt and overrides the session's `default_tag`. Pass `TxTag(nil)` for an explicit empty tag. Inside the transaction, omit `WithTag` to inherit the selected tag. If you pass `WithTag`, it must match the transaction's tag. `TxReadOnly` cannot be combined with `TxTag`. See [Write tags](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/write-tags.md).

## If it fails

| Error | What you do |
|---|---|
| `ErrConflict` | Inspect `ConflictError.Reason`; retry later if automatic attempts run out. |
| `ErrConnection`, `ErrTimeout` | Check application state before retrying; a completed commit can have lost its reply. [An ID](REQUEST_IDS.md#transactions) makes the retry safe. |
| Another callback error | Correct the cause; the callback's writes roll back. |

Conflict reasons include `snapshot_busy` if a table could not join the common cut, `table_changed` if a table was absent at capture or changed, and `duration` and `history_limit` when server bounds are reached.
A COMMIT with writes checks dependencies on every table the transaction used. For a block dependency it compares the block's presence and exact values with the snapshot, so disjoint block edits in a chunk can both commit. Whole-chunk reads and writes, area reads, aggregates and expressions that read chunk columns depend on chunk revisions. A changed dependency returns `chunk_changed`.
A dropped connection rolls back an open transaction; it cannot undo a completed commit.

## Connection use

Use only `tx` methods inside the callback; the originating client's other requests wait for the transaction.
`Pool.Transaction` leases one connection while other pool connections remain available.
Stop using `Tx` when its callback returns.

`Tx` supports block, chunk and area reads. The `Tx.Aggregate` and `Tx.AggregateByChunk` families summarize the snapshot and staged writes.
`Tx.GetBlocksWhere` and `Tx.GetBlocksWhereRaw` read the snapshot and staged writes and can use a secondary index. Set `BlockLookupOptions.AllowScan` when the page requires a scan. Supply encoded parameters to `Tx.GetBlocksWhereRaw`. See [Find blocks by value](DATA.md#find-blocks-by-value).
`Tx.Explain` reports how a read of the transaction would find its blocks. As the first statement it takes the snapshot. It adds nothing to what COMMIT checks. See [Check how a read runs](DATA.md#check-how-a-read-runs).
`Tx` supports 2D and 3D block writes with `RETURNING`. A staged chunk's `WriteResult.Version` is nil. Read the committed version from the return value of `Transaction`.
`Pool` also provides the 2D and 3D `RETURNING` methods.
`Tx.ScanChunksWithOptions` and `Tx.ScanChunks3DWithOptions` page through a `TxReadOnly()` snapshot. Leave `Since` unset. For a filtered scan, pass the returned `After` while `More` is true, including when the page is empty.
`Tx.SetArea`, `Tx.DeleteArea` and `Tx.SetChunks` stage [writes over many chunks](DATA.md#write-an-area). Their counts and rows describe the staged change.
`Tx.CopyArea` and `Tx.MoveArea` stage [copies and moves of areas](DATA.md#copy-or-move-an-area). COMMIT depends on every chunk that they read or could write.
`Tx` omits `IfVersion`. COMMIT performs the dependency checks.
Server limits bound duration, write size, and retained history.
See [Transactions](https://github.com/chunkdb/chunkdb/blob/main/docs/TRANSACTIONS.md) for those limits and guarantees.
