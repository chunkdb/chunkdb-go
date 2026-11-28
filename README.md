# chunkdb-go

[![CI](https://github.com/chunkdb/chunkdb-go/actions/workflows/ci.yml/badge.svg)](https://github.com/chunkdb/chunkdb-go/actions/workflows/ci.yml)
[![Go reference](https://pkg.go.dev/badge/github.com/chunkdb/chunkdb-go/v2.svg)](https://pkg.go.dev/github.com/chunkdb/chunkdb-go/v2)

Go client for [chunkdb](https://github.com/chunkdb/chunkdb), a storage engine for typed grid data.
You need Go 1.25 or newer; the client uses only the standard library.

## Install

```bash
go get github.com/chunkdb/chunkdb-go/v2
```

## Store and watch blocks

Start a server with [Quick start](https://github.com/chunkdb/chunkdb/blob/main/docs/QUICK_START.md), then run:

```bash
export CHUNKDB_URI="chunk://admin:$CHUNKDB_PASSWORD@127.0.0.1:4242/"
go run github.com/chunkdb/chunkdb-go/v2/examples/world@latest
```

```output
schema: applied
area: 4 chunks, 16 blocks written
block (0,0): tile=1 label=grass
change (0,0): tile=2 label=water
```

A URI path such as `/world` selects the table for calls that pass an empty table; `Options.Table` overrides it.
`CHUNKDB_PASSWORD` holds the administrator password from Quick start; URI-escape reserved characters in other passwords.
The [example](examples/world/main.go) creates its table with a named migration, writes 16 blocks, reads them back and watches one change:

```go
results, err := client.Migrate(ctx, []chunkdb.Migration{{
	Name: "world_go_schema", Statement: "CREATE TABLE world_go (tile u8, label text(16)) CHUNK 2 x 2",
}})
```

A rerun skips the applied migration and prints `schema: skipped`.
See [Operations](docs/OPERATIONS.md) for migration rules.

## Data layout

A block holds typed column values at a grid coordinate.
A chunk groups a fixed rectangle or box of blocks; an area selects chunk coordinates.
A version identifies chunk state for conditional writes; compare it for equality.
A revision orders committed changes within a table's change feed.

## Transactions and scaled reads

Inside `Client.Transaction`, use the `Tx.Aggregate` and `Tx.AggregateByChunk` families to summarize the snapshot and staged writes. `Tx` also supports 2D and 3D block writes with `RETURNING`. A staged chunk's `WriteResult.Version` is nil until commit. The 3D `RETURNING` helpers are also available on `Pool`.

Use `TxReadOnly()` with `Tx.ScanChunksWithOptions` or `Tx.ScanChunks3DWithOptions` to page through a single snapshot. For a filtered scan, pass the page's `After` to the next request while `More` is true, even if the page contains zero rows.

`GetAreaPage` and `GetAreaPage3D` decode downsampled chunks when you set `Scale` and `Reduction`. If you read a `GET AREA ... SCALE` response through `Do`, pass each form's bytes, the source schema and any projected column names to `DecodeScaledChunk`.

## Spatial selection

Use `ScanOptions.Selector` with `ChunkSelector.Area`, `Around` or `Blocks` to restrict a scan. `GetBlocksPage` clips returned forms to an inclusive range of block coordinates. Its continuation cursor uses chunk coordinates. Set `AreaPageOptions.Where` to filter blocks in a GET AREA or GET BLOCKS page. Aggregate helpers accept the same block range through `ChunkSelector.Blocks`. Each API has a three-dimensional form.

## Live feeds and messages

Use `SlotOptions.Areas` or `Areas3D` to persist several areas and inspect them in `Slot.Filters.Areas`. Pass the same areas on a slot watch or let it inherit them. On a table watch without a slot, `ReplaceAreas` and `ReplaceAreas3D` switch the subscription at a returned position. Keep calling `Next` concurrently so the old-area pushes can drain.

Add `WithPublish("world.updated", payload)` to a write to publish bytes in its commit. Both `ChangeEvent` and `ChunksEvent` expose `Messages`. Resume catalog watches with `WatchCatalogAfter` and the position of your last processed event.

## Migrations, followers and backups

Use `MigrateUnit` to apply several schema or rights changes atomically under one name. Use `TableSpec.FollowerEpoch` when creating a follower and `Apply` to send a replication push to it. `ApplyProgress` advances an in-memory follower position.

Use `ColumnDef.DefaultCommitTime` for a server-stamped `u64` block column. `SetExpiryColumn` configures automatic expiry and `SetMaxDiskBytes` caps a table's disk usage. `Status` reports frozen slot frontiers and `TableStats` exposes cache, transaction, file and feed counters. For `CodeDiskFull`, see the byte counts in `Error.Metadata`.

`BackupStream(ctx, dst)` downloads a full backup through a dedicated connection. It writes to `dst` only after the file checksums, inventory trailer and stream terminator validate. See [Operations](docs/OPERATIONS.md#online-backup) for staging and publication details.

## User and slot administration

`CreateUserWithVerifier` and `SetVerifier` accept an existing SCRAM verifier. `GrantRights` and `RevokeRights` apply several `Right` values in one statement. `Users` lists each user's table and prefix grants in `Grants` and server-wide rights in `ServerRights`.

`Slots` and `SlotsWithPrefix` expose the attached watch's visible endpoint in `Slot.Peer` and the elapsed milliseconds since its last accepted ACK in `Slot.LastAckMS`. These fields are nil when the server reports null or omits them.

## Guides

- [Data](docs/DATA.md): blocks, chunks, areas, aggregates, scans, and schemas.
- [Values](docs/VALUES.md): column types, NULL, and parameters.
- [Transactions](docs/TRANSACTIONS.md): publish several writes together.
- [Users](docs/USERS.md): grant table access.
- [Change feed](docs/CHANGE_FEED.md) and [Slots](docs/SLOTS.md): live changes and durable consumers.
- [Catalog](docs/CATALOG.md): follow table, user and slot changes.
- [Journal example](examples/journal/main.go): store every slot change and schema description in a file before acknowledging it; see [Event journal](https://github.com/chunkdb/chunkdb/blob/main/docs/EVENT_JOURNAL.md) for rebuilds and retention.
- [Operations](docs/OPERATIONS.md): migrations, backup and restore, table maintenance, durability, and metrics.
- [Connections](docs/CONNECTIONS.md): authentication, TLS, channel binding, pooling, timeouts, and errors.

The [package reference](https://pkg.go.dev/github.com/chunkdb/chunkdb-go/v2) lists exported methods and types.
See [CQL](https://github.com/chunkdb/chunkdb/blob/main/docs/CQL.md) for statements sent through `Do`.
See [Compatibility](https://github.com/chunkdb/chunkdb/blob/main/docs/COMPATIBILITY.md) for supported server and data formats.
