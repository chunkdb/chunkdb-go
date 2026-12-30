# Read and write blocks

A block holds typed column values at one grid coordinate.
A chunk groups a fixed rectangle or three-dimensional box of blocks.
An area selects a rectangle, box, or radius of chunk coordinates.

Use `ctx` and a connected `client` from [Connections](CONNECTIONS.md).
Run the [world example](../v2/examples/world/main.go) first to create `world_go`.

<!-- go-example: ExampleClient_SetBlock -->
```go
version, err := client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 3, "label": "road"})
if err != nil {
	log.Fatal(err)
}
block, err := client.GetBlock(ctx, "world_go", 0, 0)
if err != nil {
	log.Fatal(err)
}
fmt.Println(block["tile"], block["label"])
_, err = client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 4}, chunkdb.IfVersion(version))
if err != nil {
	log.Fatal(err)
}
fmt.Println("conditional write: applied")
```

```output
3 road
conditional write: applied
```

- `GetBlock` returns a nil record for an absent block; a nil field means NULL.
- `SetBlock` changes supplied columns; new blocks use schema defaults, NULL, or zero values.
- A version identifies a chunk's state for conditional writes; compare it for equality.
- `IfVersion` checks the whole chunk, including other blocks; rejection returns `VersionMismatchError`.
- Re-read the chunk before retrying a conditional write after RESTORE TABLE, SWAP TABLES, RENAME TO or PROMOTE TABLE. These operations can invalidate versions read under the affected names, even when the catalog statement reports an error.
- `DeleteBlock` removes a block and returns the new chunk version.

## Read or edit several blocks at once

`GetBlockPoints` reads up to 1024 absolute block coordinates in one request.
Use `GetBlockPoints3D` with `BlockPoint3D` for three-dimensional tables.
Results follow the input order, including duplicate points. An absent block has a nil record and can still have a retained chunk version.

```go
batch, err := client.GetBlockPoints(ctx, "world_go",
	[]chunkdb.BlockPoint{{X: 0, Y: 0}, {X: 8, Y: 9}},
	chunkdb.ReadOptions{WithVersion: true, WithSchema: true}, "tile")
if err != nil {
	log.Fatal(err)
}
fmt.Println(batch.Blocks[0].Record, batch.SchemaVersion)
```

`SetChunkBlocks` and `SetChunkBlocks3D` apply up to 1024 edits atomically to one chunk.
Each edit takes absolute block coordinates. It either sets named values or deletes the block with `Delete: true`. Points must be distinct and belong to the destination chunk.
The batch returns one producing version. In a transaction it stages one chunk write. Use `IfVersion` or `IfAbsent` for a standalone conditional batch.

Batch assignments and typed lookup arguments use the client's cached schema for parameter encoding. The server interprets those frames under its current schema. Keep the table identity and column types stable while using these helpers. A schema change or name swap can otherwise reinterpret same-width binary values.

## Conditions and computed values

<!-- go-example: ExampleClient_SetBlock_condition -->
```go
if _, err := client.SetBlock(ctx, "world_go", 9, 9, chunkdb.Record{"tile": 9}); err != nil {
	log.Fatal(err)
}
for range 2 {
	_, err := client.SetBlock(ctx, "world_go", 9, 9,
		chunkdb.Record{"tile": chunkdb.Expr("tile + $1")},
		chunkdb.If("tile < $2"),
		chunkdb.WithArgs(chunkdb.Arg{Column: "tile", Value: 1}, chunkdb.Arg{Column: "tile", Value: 10}))
	if chunkdb.IsCode(err, chunkdb.CodeConditionFailed) {
		fmt.Println("tile is already at the limit")
	} else if err != nil {
		log.Fatal(err)
	} else {
		fmt.Println("tile raised")
	}
}
```

```output
tile raised
tile is already at the limit
```

- `Expr` values and `If` conditions are evaluated by the server against the block as it is when the write applies. See the server's [Expressions reference](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/expressions/expressions.md).
- `WithArgs` gives the `$n` parameters: the first `Arg` is `$1`; plain record values are numbered after them.
- Each `$n` appears once in the statement; to use a value twice, pass it as two arguments.
- Each `Arg` is encoded with the type of its `Column`, the column it meets on the server; name a chunk column as `chunk.name`.
- An argument compared with a position or `NOW()` only, as in `POS_X > $1`, has no column to take its type from; compare a column instead, or write the value into the condition.
- A false or NULL condition writes nothing and returns server code `CONDITION_FAILED`, with the chunk's version in `Metadata.Current`.
- A computed value outside its column returns `OUT_OF_RANGE`; `If` excludes `IfVersion`.
- Use `If("NOT EXISTS")` to test that a block is absent. `IfVersionParameter` sends an unsigned binary version guard on a standalone block write over a direct connection.
- `DeleteBlock`, the 3D writes and `Tx` block writes take `If` and `WithArgs` too; a transaction refuses `IfVersion`.
- `Expr` is taken only as a `SetBlock` value; chunk forms, chunk columns and arguments refuse it.
- `SetBlockReturning` and `DeleteBlockReturning` add RETURNING: a `WriteResult` with `Applied`, the chunk `Version` and the returned rows; a refused condition or version returns `Applied` false instead of an error. `Returning{Old: true}` returns the block before the write, which DELETE requires.

## Write tags

Pass `chunkdb.WithTag([]byte("import-42"))` to a block or chunk write to attach up to 256 bytes to its change event. It overrides the connection's `default_tag`. Use `WithTag(nil)` for an explicit empty tag. An administrator activates `write_tags` before using it. See [Write tags](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/write-tags.md).

Use [TxTag](TRANSACTIONS.md#write-tags) to tag a transaction.

## Find blocks by value

Before creating the first index, enable `secondary_indexes` with `EnableFeature` as a server administrator. Enable `feature_activation` first if needed. Creating or dropping an index requires ADMIN on the table. Use `CreateIndex(ctx, "world_go", "by_tile", "tile", chunkdb.IfNotExists)` to index one fixed-width block column. For text or bytes, use `CreateIndexWithOptions` with `IndexOptions{Prefix: n}`, where `n` is 1 to 256 bytes. A prefix index can serve equality and bytewise range lookups. The server checks the full values against the condition, including when several values share the same prefix.

`Schema.Indexes` lists definitions. Use `Describe` to read current build progress through `IndexDef.ChunksDone` and `ChunksTotal`. Use `DropIndex(ctx, "world_go", "by_tile", chunkdb.IfExists)` to remove the index. See [Secondary indexes](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/tables/secondary-indexes.md).

Run this example as an administrator with `lookup_demo` unused. It creates a table with a text prefix index and leaves `AllowScan` at its zero value. The lookup pages through the `road` blocks and skips `roof`, which shares the same prefix.

<!-- go-example: ExampleClient_GetBlocksWhere -->
```go
if err := client.EnableFeature(ctx, "feature_activation"); err != nil {
	log.Fatal(err)
}
if err := client.EnableFeature(ctx, "secondary_indexes"); err != nil {
	log.Fatal(err)
}
const table = "lookup_demo"
spec := chunkdb.TableSpec{
	Columns:    []chunkdb.ColumnDef{{Name: "tile", Type: chunkdb.TypeUint(8)}, {Name: "label", Type: chunkdb.TypeText(16)}},
	ChunkWidth: 2, ChunkHeight: 2,
}
if err := client.CreateTable(ctx, table, spec); err != nil {
	log.Fatal(err)
}
for x, label := range []string{"road", "roof", "road"} {
	if _, err := client.SetBlock(ctx, table, int64(x), 0, chunkdb.Record{"tile": 3, "label": label}); err != nil {
		log.Fatal(err)
	}
}
if err := client.CreateIndexWithOptions(ctx, table, "by_label", "label", chunkdb.IndexOptions{Prefix: 2}); err != nil {
	log.Fatal(err)
}
where := chunkdb.Where("label = $1", chunkdb.Arg{Column: "label", Value: "road"})
opts := chunkdb.BlockLookupOptions{Limit: 1, Dims: 2}
for {
	page, err := client.GetBlocksWhere(ctx, table, where, opts, "label")
	if err != nil {
		log.Fatal(err)
	}
	for _, row := range page.Rows {
		x, _ := row[0].Int64()
		y, _ := row[1].Int64()
		fmt.Println(x, y, string(row[2].Bulk))
	}
	if !page.More {
		break
	}
	opts.After = page.After
}
```

```output
0 0 road
2 0 road
```

`GetBlocksWhere` and `GetBlocksWhereRaw` send `GET BLOCKS FROM table WHERE ...` without a spatial selector and require the `block_value_lookup` capability. Each row contains absolute coordinates followed by the projected values as RESP replies. The server's page carries no schema identity, so interpret the values according to your application's schema. Set `Dims: 3` to validate all three coordinate fields. Use `GetBlocksWhereRaw` when you already have encoded parameter frames.

The first eligible top-level `AND` term selects an index. A bare indexed block column can qualify with `=`, `<`, `<=`, `>` or `>=` against a literal or parameter on either side, or with `BETWEEN`, `IN` or `IS NOT NULL`. Both `BETWEEN` bounds and every `IN` item must be literals or parameters. A row-dependent bound such as `tile BETWEEN min_tile AND 10` needs another eligible term or a scan. `bool` and `bits` support equality, `IN` and `IS NOT NULL`. `IS NOT NULL` on a float column needs another eligible term or a scan. A top-level `OR` or `NOT`, `IS NULL`, `<>` and computed indexed operands do not select an index. Potentially failing integer arithmetic anywhere in the condition requires a scan so evaluation errors can be reported. The server checks the entire condition on candidates.

On the first page, set `BlockLookupOptions.AllowScan` to send `ALLOW SCAN` when the condition selects no index (`INVALID_ARGUMENT reason=no_index`) or the selected index is unavailable (`reason=index_unavailable`). The server tries only the selected index and uses it when possible, even with `AllowScan` set. If another `AND` term can use an available index, move that term before the one that selects the unavailable index and start a new lookup.

Both read-write and read-only transactions can use an index. A lookup sees its transaction's snapshot and any staged changes. A read-only server can use an index when it loaded the definition at table open and the persisted runs cover the visible chunk state. Restart the read-only server to load an index added after it opened the table. A writer checkpoint can refresh coverage for a definition the reader already loaded.

Continue while `More` is true, even on an empty page. Pass `After` from the previous page and keep the filter, arguments and projection the same. Keep transactional cursors within their transaction. Both scan and indexed cursors are tied to the table identity and schema version. After either changes, clear `After` and start a new lookup.

- A scan cursor requires `AllowScan: true` on every continuation, even if an index becomes usable.
- An indexed cursor needs a usable plan on the same index slot and column with the same prefix length. If the server returns `reason=index_unavailable`, clear `After` and restart with `AllowScan: true` to permit a scan.
- If a transactional page returns `reason=index_candidate_limit`, set `AllowScan: true` and retry that page with the same `After`. The fallback continues in coordinate order and returns a scan cursor when `More` is true. Outside a transaction, an indexed page can return an indexed cursor when it reaches its candidate limit.

An index publication race or exhausted index resources can return `BUSY` even with scan permission. See [Find blocks by value](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/blocks/block-value-lookups.md).

## Check how a read runs

`Explain` reports how the server would find the blocks of a read, without reading a chunk. It runs on `Client`, `Pool` and `Tx` and requires the `explain` capability. Describe the read with the function named after its method. It takes the same arguments.

```go
where := chunkdb.Where("label = $1 AND tile = $2",
	chunkdb.Arg{Column: "label", Value: "road"}, chunkdb.Arg{Column: "tile", Value: 3})
plan, err := client.Explain(ctx, chunkdb.ReadBlocksWhere("lookup_demo", where, chunkdb.BlockLookupOptions{}))
if err != nil {
	log.Fatal(err)
}
if plan.Refused {
	fmt.Println("refused:", plan.Reason, plan.Detail)
} else if plan.Access == chunkdb.AccessIndex {
	fmt.Println(plan.Index.Name, plan.Index.Ranges, plan.Residual)
}
```

| Read | Description |
| --- | --- |
| `GetBlocksWhere`, `GetBlocksWhereRaw` | `ReadBlocksWhere`, `ReadBlocksWhereRaw` |
| `GetBlocksPage`, `GetBlocksPage3D` | `ReadBlocksPage`, `ReadBlocksPage3D` |
| `GetAreaPage`, `GetAreaAroundPage` and their 3D variants | `ReadAreaPage`, `ReadAreaAroundPage` and their 3D variants |
| `GetArea` and the other unpaged area reads | The same, with `Unpaged: true` |
| `ScanChunksWithOptions`, `ScanChunks3DWithOptions` | `ReadChunkScan`, `ReadChunkScan3D` |
| `AggregateWhere`, `AggregateByChunkWhere` | `ReadAggregate`, `ReadAggregateByChunk` |

- `Reason` and `Detail` say why a read is a scan.
- `Index.Ranges` holds the key bounds. A nil bound is open. Bounds of text, bytes and bits columns are `[]byte`, because a prefix index can cut a text bound inside a character.
- `Residual` is the part of the condition that the ranges do not decide.
- `AllowScan` is `ScanNeeded`, `ScanNotNeeded` or `ScanOnIndexLimit`. The last value means that the read needs `AllowScan` only if the index has too many candidates.
- `Refused` is true if the read as written fails with `INVALID_ARGUMENT` and this `Reason`.

The plan describes the moment of the call. An index can appear, disappear or lag behind before the read runs. See [Explain a read](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/blocks/explain.md) for every field and reason.

## Chunks and areas

Set `Unpaged: true` in `AreaPageOptions` or `AreaPageOptions3D` to request one complete area, radius or rectangular block selection within the server's limits. It accepts projection, WHERE and SCALE options. Omit `Limit` and `After` for this form.

<!-- go-example: ExampleClient_GetChunk -->
```go
schema, err := client.Schema(ctx, "world_go")
if err != nil {
	log.Fatal(err)
}
chunk := chunkdb.NewChunk(schema)
chunk.SetBlock(0, 0, chunkdb.Record{"tile": 5, "label": "lake"})
if _, err := client.SetChunk(ctx, "world_go", 2, 0, chunk, chunkdb.IfAbsent()); err != nil {
	log.Fatal(err)
}
read, err := client.GetChunk(ctx, "world_go", 2, 0)
if err != nil {
	log.Fatal(err)
}
fmt.Println(read.Block(0, 0)["label"])
area, err := client.GetArea(ctx, "world_go", 2, 0, 2, 0)
if err != nil {
	log.Fatal(err)
}
fmt.Println("chunks:", len(area))
```

```output
lake
chunks: 1
```

- `SetChunk` replaces the whole chunk; `Chunk.Present` identifies present blocks.
- `GetChunk` and `GetChunkRaw` return `nil, nil` for a never-written chunk.
- Use `IfAbsent()` for the first write. To edit an existing chunk, read it with `GetChunk`, merge your changes and pass `IfVersion(chunk.Version)`. On `ErrVersionMismatch`, read again and merge with the other writer's changes before retrying.
- Collection keeps an empty written chunk's version and commit time in a retained tombstone.
- Typed chunk decoding and raw writes require the checked CKCF form for both table dimensions.
- `Schema.Locate` maps block coordinates to chunk and local coordinates, including negative addresses.
- `GetArea` uses inclusive chunk bounds and returns chunks with present blocks or nonbaseline chunk metadata.
- `GetAreaAround` selects chunks within a radius.

`GetAreaPage` accepts the same rectangle followed by `AreaPageOptions{Limit, After}` and optional column names.
`GetAreaAroundPage` selects a disc; `GetAreaPage3D` and `GetAreaAroundPage3D` use `AreaPageOptions3D` for boxes and balls.
`Scale` and `Reduction` in the page options read each chunk downsampled, as `GET AREA ... SCALE k USING`: every `Scale` blocks on each axis become one sample, and `ReduceMax`, `ReduceMin`, `ReduceMode`, `ReduceFirst` or `ReduceAny` picks its values from the group's present blocks.
A downsampled `Chunk` has `Scale` and `Reduction` set and `Width`, `Height` and `Depth` counted in samples; `Scale` must divide every chunk side, the server must offer `area_scale`, and `SetChunk` refuses such a chunk.
For a raw GET AREA SCALE reply from `Do`, pass each form's bytes, the source schema and any projected column names to `DecodeScaledChunk(schema, form, columns...)`.
See the server's [downsampled areas](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/chunks/downsampled-areas.md) for the reductions' column types and NULL handling.
Client, Pool and Tx expose these methods and require the advertised `area_paging` feature.
Each page contains `Chunks`, `SchemaVersion`, `More` and `After`; pass its cursor with the same selector and projection to continue.
Limit zero uses the negotiated maximum.
On a server with the `area_within` capability, `After` can lie outside the selection. The page starts at the first selected chunk after it. An older server refuses such a cursor.
The cursor advances across requested empty cells, so an unfinished page may contain no populated chunks.
A completed page always has a nil cursor, including when its final page contains populated chunks.
The server can shorten pages at its response-byte limit.
Page calls return only one page and do not accumulate earlier pages or provide a snapshot across calls.
The original command and context deadlines also cover typed area validation and decoding; expiry closes that response's connection and ends an active transaction.

All GET AREA replies enforce negotiated encoded-response bytes while parsing, before allocating declared bulk bodies.
Known raw and typed area shapes also check the chunk-array count before allocating its initial storage.
Aggregate reply storage is bounded to 64 MiB of reply slots; server errors and unsolicited pushes keep their separate framing.
An oversized or malformed response closes the connection; a later independent call may reconnect.
Typed area methods admit at most 4194304 combined block-column and chunk-metadata values across the complete area before allocating chunk value arrays.
Select fewer columns or request smaller pages when this limit is exceeded.
Use `Do` with a bounded GET AREA page to retain checked raw forms without dense typed decoding.

## Divide a round area

Set `Within` to keep only the chunks of a round area inside a box, corners included.

<!-- go-example: ExampleClient_GetAreaAroundPage -->
```go
for _, box := range []chunkdb.Area{{CX0: 0, CY0: -1, CX1: 0, CY1: 1}, {CX0: 1, CY0: -1, CX1: 1, CY1: 1}} {
	page, err := client.GetAreaAroundPage(ctx, "world_go", 0, 0, 1, chunkdb.AreaPageOptions{Unpaged: true, Within: &box})
	if err != nil {
		log.Fatal(err)
	}
	for _, entry := range page.Chunks {
		fmt.Println("chunk", entry.CX, entry.CY)
	}
}
```

```output
chunk 0 0
chunk 1 0
```

- `AreaPageOptions.Within` applies to `GetAreaAroundPage` and `ReadAreaAroundPage`. `Around.Within` applies to every call that takes a `ChunkSelector`: scans, aggregates, area writes, copies and `CheckTable`. Use the 3D forms on a 3D table.
- The server must report the `area_within` capability. Otherwise the client sends no statement with the box.
- Limits and transaction reads count only the chunks inside the box. If it leaves no chunk, the call selects nothing.
- The position of `CopyArea` and `MoveArea` belongs to the corner of the whole ball, so all parts take the same position.
- To read the parts together, ask for a page of each part with the same `After`. Of the parts with `More` take the lowest `After`, keep the chunks up to it, and use it as the next cursor for every part.

## Write an area

`SetArea` updates and `DeleteArea` deletes the blocks of an area, a ball of chunks or a block range in one commit. A failure leaves every block unchanged.

```go
result, err := client.SetArea(ctx, "world_go",
	chunkdb.ChunkSelector{Blocks: &chunkdb.BlockRange{X0: 0, Y0: 0, X1: 3, Y1: 0}},
	chunkdb.Record{"tile": chunkdb.Expr("tile + $2")},
	chunkdb.AreaWriteOptions{
		Where:     chunkdb.Where("tile < $1", chunkdb.Arg{Column: "tile", Value: 10}),
		Args:      []chunkdb.Arg{{Column: "tile", Value: 1}},
		Returning: &chunkdb.Returning{Columns: []string{"tile"}},
	})
if err != nil {
	log.Fatal(err)
}
fmt.Println(result.Chunks, result.Blocks, len(result.Rows))
```

- Without `Where`, SET updates the blocks that are present. With it, SET also creates a block at each absent position where the condition is true. Start the condition with `EXISTS AND` to keep to present blocks.
- The parameters of `Where` come first, and `Args` continues their numbering for `Expr` values.
- `Versions` lists each changed chunk with its new version. It is nil inside a transaction.
- `SetChunks(ctx, table, []chunkdb.ChunkWrite{...})` replaces whole chunks together. Each `ChunkWrite` takes its own `IfVersion` or `IfAbsent`. If one condition fails, nothing is written and `Metadata.Chunk` names the chunk.
- These writes need the `area_writes` capability and are always synced. The selection must fit `Limits.MaxAreaChunks` and `Limits.TxnMaxWrittenChunks`.
- To repeat such a write after a lost reply, run it in a transaction with [an ID](REQUEST_IDS.md#transactions).

See the server's [area writes](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/chunks/area-writes.md) for expressions and limits.

## Copy or move an area

`CopyArea` places the blocks of a selection at another position, in the same table or in another one. `MoveArea` does the same inside one table and removes the blocks from their old place. Each call is one commit.

```go
result, err := client.CopyArea(ctx, "plans", "world_go",
	chunkdb.ChunkSelector{Blocks: &chunkdb.BlockRange{X0: 0, Y0: 0, X1: 9, Y1: 4}},
	chunkdb.BlockPoint3D{X: -5, Y: 30},
	chunkdb.AreaCopyOptions{Where: chunkdb.Where("tile > $1", chunkdb.Arg{Column: "tile", Value: 0})})
if err != nil {
	log.Fatal(err)
}
fmt.Println(result.Chunks, result.Blocks)
```

- The position is the block that receives the lowest corner of the selection. Leave `Z` zero with a two-dimensional selection.
- An absent block of the selection leaves its target position alone. Set `ClearAbsent` to delete the block there.
- `Where` reads the source table, and its parameters take the types of the source columns. A block that it refuses is not copied, and `MoveArea` leaves it in place.
- Columns pair by name. If the target lacks a column of the source or has it with another type, `chunkdb.IsReason(err, chunkdb.ReasonIncompatibleColumns)` is true.
- The counts, `Versions` and `Rows` describe the target table.
- These calls need the `area_copy` capability. The selection must fit `Limits.MaxAreaChunks`, and the changed chunks of the target `Limits.TxnMaxWrittenChunks`.
- If a table is dropped or replaced meanwhile, you get a `ConflictError` and nothing changes. Run the call again.

See the server's [copy and move areas](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/chunks/copy-area.md) for the rules and limits.

## Aggregates

```go
selector := chunkdb.ChunkSelector{Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 1, CY1: 1}}
result, err := client.Aggregate(ctx, "world_go", selector, chunkdb.CountAll(), chunkdb.MaxOf("tile"))
if err != nil {
	log.Fatal(err)
}
count, _ := result.Value("count(*)")
fmt.Println("blocks:", count)
```

- `Aggregate` runs AGGREGATE over one `ChunkSelector` field: `Chunk`, `Area`, `Around` or their 3D forms.
- Functions are `CountAll()`, `SumOf`, `MinOf`, `MaxOf` and `AvgOf`; each appears at most once.
- `AggregateResult.Values` follow the function order; `Value` looks a result up by its server name, such as `sum(height)`.
- A value is `nil` when no block has one, `int64`, `*big.Int` for integers outside the int64 range, or `float64`.
- `AggregateByChunk` returns one `AggregateRow` per chunk with a present block, in coordinate order; `CZ` is zero for 2D tables.
- A selector covers at most `max_area_chunks` chunk cells; split larger areas and combine COUNT, SUM, MIN and MAX in your code.
- `AggregateWhere` and `AggregateByChunkWhere` count only the present blocks for which a `Condition` is true, such as `chunkdb.Where("tile > $1", chunkdb.Arg{Column: "tile", Value: 2})`; a chunk without a matching block has no row.

## Three-dimensional tables

Set `TableSpec.ChunkDepth` to a positive side length when creating a three-dimensional table.
When specifying large-chunk geometry, supply `LargeWidth`, `LargeHeight`, and `LargeDepth` together.
`Schema.Dims` is fixed at table creation, and `ChunkDepth` is one for a two-dimensional table.

Client, Pool, and Tx provide `GetBlock3D`, `SetBlock3D`, `DeleteBlock3D`, `GetChunk3D`, `GetChunkRaw3D`, `SetChunk3D`, and `SetChunkRaw3D` with explicit x, y, and z coordinates.
`GetBlock3DWithOptions` and `GetBlock3DWithMetadata` select read metadata.
`GetArea3D` and `GetArea3DWithSchema` take inclusive lower and upper corners; `GetAreaAround3D` selects a ball in chunk coordinates.
Their results use `AreaChunk3D`, preserving all three coordinates, including an explicit zero z.
The existing two-axis methods and coordinate types retain their signatures.

`Schema.Locate3D` applies floor division to negative block coordinates.
`Chunk.Index3D`, `Block3D`, `SetBlock3D`, and `DeleteBlock3D` address local blocks with x varying fastest, then y, then z.

## Chunk columns and partial writes

`TableSpec.ChunkColumns` declares a separate column namespace for one metadata row per chunk.
`Schema.ChunkColumns` describes that row, and `Chunk.Metadata` contains its values.
Block-column projections retain the complete metadata row.
Typed chunk reads admit at most 4194304 block-column cells before allocating dense value arrays.
Select fewer columns or read the raw form when a chunk exceeds that limit.
`AddChunkColumn`, `DropChunkColumn`, and `RenameChunkColumn` change that namespace.

`SetChunk` and `SetChunk3D` replace both the block values and the metadata row.
Omitted metadata uses DEFAULT, otherwise NULL for nullable columns, otherwise zero or empty.
An explicit nil metadata value remains NULL and is refused for a nonnullable column.
A REQUIRED chunk column without DEFAULT must be supplied when first initializing a chunk.

`SetChunkMetadata` and `SetChunkMetadata3D` update the supplied chunk columns while retaining block values.
`SetChunkColumns` and `SetChunkColumns3D` replace selected block columns while preserving metadata, even when every block column is selected.
The incoming presence removes absent blocks, retains unnamed values on continuing blocks, and initializes unnamed values of newly present blocks from defaults.
Tx stages these updates for COMMIT; Pool exposes the same helpers through leased clients.

`IfAbsent()` permits a chunk write only when the chunk is not populated; retained tombstones count as absent and metadata-only populated chunks do not.
An occupied chunk returns `VersionMismatchError` with its current version and leaves the chunk unchanged.
It cannot be combined with `IfVersion` or used for block writes.
These conditions report `VersionMismatchError` when refused.
Stored variable data stays readable after lowering its table write quota.
Chunk write requests enforce the hard format limit and leave growth-aware quota admission to the server, which can accept non-growing replacements of older data above that quota.
Standalone encoding uses the supplied schema's configured budget.

## Scans and schemas

A typed scan adds one DESCRIBE round trip for a table with no cached schema. An unpinned scan refreshes stale schema metadata once if the table has been replaced. An iterator binds to the epoch of its first page.

| Method | Result or behavior |
|---|---|
| `ScanChunks` | One two-dimensional page of populated chunks, including metadata-only chunks, ordered by CX, then CY. Pass the last coordinate as `after`. |
| `AllChunks` | Iterates two-dimensional pages within one table epoch and stops if the table is recreated. Zero uses the server's maximum page size. |
| `ScanChunks3D`, `AllChunks3D` | Preserve all three coordinates and reject a nonadvancing page. |
| `ScanChunksWithOptions`, `ScanChunks3DWithOptions` | Retained versions, optional data, and table lifetime/frontier metadata. |
| `GetChunkRaw`, `SetChunkRaw` | Retain encoded forms and write forms whose column types the client knows. |
| `Tables`, `Describe`, `Schema` | List tables, refresh a schema, or use the cached schema. |
| `CreateTable`, `DropTable` | Create an explicit table or remove it. |
| `AddColumn`, `DropColumn`, `RenameColumn`, `AlterColumnType` | Change columns; narrowing conversions require a supported `Conversion`. |
| `SetColumnDefault`, `DropColumnDefault`, `SetColumnNull`, `SetColumnRequired` | Change a column's default, NULL and REQUIRED attributes. |
| `AddCheck`, `DropCheck` | Add or drop a CHECK constraint; `Schema.Checks` lists them, and a write that breaks one fails with `CodeCheckFailed`. The condition is CQL text: never build it from untrusted input. |
| `RenameTable` | Rename a table; its specific grants move to the new name. |
| `SetTableOption` | Change runtime options; chunk geometry stays fixed. |

Pass `chunkdb.IfNotExists` to `CreateTable`, `AddColumn` and `AddChunkColumn`, or `chunkdb.IfExists` to `DropTable`, `DropColumn` and `DropChunkColumn`, to skip an object that already exists or is absent; the server does not compare definitions.

Scans across several requests do not share a snapshot.
The option-based scan helpers return Epoch, nullable Position, and RetainedDeletionFloor with each page.
Pass a saved Epoch to bind subsequent pages to the same table lifetime.
Since selects versions strictly greater than that revision and includes retained deletions.
History below RetainedDeletionFloor returns RESYNC_REQUIRED with reason=history_lost and Metadata.Floor; rebuild the snapshot before resuming.
WithData supplies decoded forms, and Deleted distinguishes a tombstone from a live form.
Deleted is nil without WithData, because version-only entries do not report whether they were deleted.
Columns requires WithData and preserves complete chunk metadata.
Set `Selector` to an `Area` or `Around` to narrow a scan in chunk coordinates, or to `Blocks` to clip it in block coordinates. Use the corresponding three-dimensional selector on a 3D table.
Where and Blocks keep only matching blocks. Continue from the returned After while More is true, including when the page is empty.
With Since, these filters need WithData, and a changed chunk inside the selection without a matching block reports Deleted.

Use `GetBlocksPage` or `GetBlocksPage3D` to clip the returned forms to an inclusive range of block coordinates. Their limits count chunks and their cursors use chunk coordinates. Set `AreaPageOptions.Where` or `AreaPageOptions3D.Where` to filter blocks in any GET AREA or GET BLOCKS page. For aggregates over a block range, use `ChunkSelector.Blocks` or `Blocks3D`.
For rectangular GET BLOCKS with `Where`, set `AllowScan` to permit a coordinate scan when an index cannot serve the page. Use the HELLO option `block_value_lookup=true` to require explicit scan permission for filtered rectangles over 16 chunks. See [Chunk and area statements](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/chunks/chunk-statements.md#arguments).
Ordinary scans omit tombstones, while GET CHUNK still returns their retained empty form and version.
The client refreshes schemas after its own table changes and when a typed write detects stale column sizes.
`SetChunk` re-encodes once after a schema mismatch; `SetChunkRaw` returns `SchemaMismatchError`.
Raw reads retain forms with unknown column types.
Raw writes need known column widths for the size check and refuse unknown types, unsupported mutation sections, or oversized forms before sending.
Use a client that knows every column type to write those forms.

Coordinates use `int64`; block methods count blocks, while chunk, area, and scan methods count chunks.
Read request limits through `client.ServerInfo()`.
`TableOptions.FeedBufferBytes` and `SlotMaxBytes` set positive per-table byte budgets.
Zero uses server defaults, normally 64 MiB and 1 GiB. `Describe` reports effective values.
Use `TableOptions.MaxDiskBytes` on creation and `SetMaxDiskBytes` to change it. A zero limit removes the table cap.
Use `ColumnDef.DefaultCommitTime` on a non-null `u64` block column, or set it with `SetColumnDefaultCommitTime`. Commits stamp the column when they create a block or change another value and the write leaves the timestamp unchanged or omitted.
Set `TableOptions.ExpireColumn` on creation or call `SetExpiryColumn` to select the `u64` block column with expiry timestamps in Unix milliseconds. NULL and zero timestamps never expire. An empty column disables expiry.

Use [Migrations](OPERATIONS.md) for repeatable schema setup.
See the [package reference](https://pkg.go.dev/github.com/chunkdb/chunkdb-go/v2) for method arguments.

## Read metadata

`GetBlockWithMetadata` returns a BlockRead with Record, nullable Version and SchemaVersion.
`GetBlockWithOptions` selects individual metadata fields with ReadOptions.WithVersion and WithSchema.
An absent block with a retained commit retains its version.
A never-written chunk or transaction-private modified chunk has a nil Version.
Collected empty chunks retain their producing version until explicit tombstone compaction forgets them.
The schema version remains available for absent rows.

`GetAreaWithSchema` returns AreaRead.Chunks and SchemaVersion, including for an empty area.
Client, Tx and Pool expose these helpers.
Rows and requested metadata share the server's read boundary; area reads retain their existing consistency across chunks.
DESCRIBE supplies Schema.Epoch, Revision, Dims and ChunkColumns independently of Schema.Version.
Revision is a nullable completed frontier; nil means the server could not establish it.
`Schema.Fenced` is the reason of a fenced table, out of service until `RecoverTable`; its Revision is then nil.
A numeric zero is a known frontier; never substitute zero for nil.

Unknown column types retain their type name and decode row/default values as raw bytes.
Known neighboring columns remain typed.
Checked chunk descriptors preserve opaque unknown fixed values without changing known neighboring columns.
Mutations refuse unknown types and sections instead of republishing data they cannot validate.
