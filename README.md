# chunkdb-go

[![CI](https://github.com/chunkdb/chunkdb-go/actions/workflows/ci.yml/badge.svg)](https://github.com/chunkdb/chunkdb-go/actions/workflows/ci.yml)
[![Go reference](https://pkg.go.dev/badge/github.com/chunkdb/chunkdb-go/v2.svg)](https://pkg.go.dev/github.com/chunkdb/chunkdb-go/v2)

Go client for [chunkdb](https://github.com/chunkdb/chunkdb), a storage engine for typed grid data.
It requires Go 1.25 or newer and uses only the standard library.

## Install

```bash
go get github.com/chunkdb/chunkdb-go/v2@latest
```

Version 2 has no tagged release yet. Go can resolve `@latest` to a v2 pseudo-version from the default branch. To pin the install or example to a specific revision, replace `@latest` with a v2 commit or pseudo-version.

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
The [example](v2/examples/world/main.go) creates its table with a named migration, writes 16 blocks, reads them back and watches one change:

```go
results, err := client.Migrate(ctx, []chunkdb.Migration{{
	Name: "world_go_schema", Statement: "CREATE TABLE world_go (tile u8, label text(16)) CHUNK 2 x 2",
}})
```

A rerun skips the applied migration and prints `schema: skipped`.
From a local checkout, use `go run ./examples/world` in `v2/`.
See [Operations](docs/OPERATIONS.md) for migration rules.

## Connect to a managed replication group

Set `Group` and supply one or more seeds. Use a login valid on every member and a trusted TLS certificate.

```go
client, err := chunkdb.Connect(ctx, chunkdb.Options{
	Addresses: []string{"a.example:4242", "b.example:4242"},
	TLS:       true,
	User:      os.Getenv("CHUNKDB_USER"),
	Password:  os.Getenv("CHUNKDB_PASSWORD"),
	Group:     &chunkdb.GroupOptions{ReadPreference: chunkdb.ReadPreferFollower},
})
if err != nil {
	log.Fatal(err)
}
defer client.Close()
```

Writes go to the serving leader. Reads default to the leader. `ReadPreferFollower` allows potentially stale reads from a follower or learner and falls back to the leader. Add `ReadOwnWrites: true` to [see your own writes there](docs/CONNECTIONS.md#read-your-own-writes). Servers with elections disabled can serve `ReadAny` reads. A server can still fence application writes.

The client repeats a write once if the server refused it because the leader changed. It repeats a write with an unknown outcome only if the write has [an ID](docs/REQUEST_IDS.md) and you allow it. Otherwise check the data before retrying. See [ExampleConnect_managedGroup](v2/example_test.go) and [discovery and reconnect rules](docs/CONNECTIONS.md#managed-replication-groups).

## Data layout

A block holds typed column values at a grid coordinate.
A chunk groups a fixed rectangle or box of blocks; an area selects chunk coordinates.
A version identifies chunk state for conditional writes; compare it for equality.
A revision orders committed changes within a table's change feed.

`GetBlocksWhere` and `GetBlocksWhereRaw` look up blocks by value without a spatial selector. They can use a secondary index in a transaction. A read-only server needs the index definition it loaded at table open and persisted index runs that cover the visible chunk state.

Set `BlockLookupOptions.AllowScan` to send `ALLOW SCAN` when starting with no eligible index or an unavailable selected index, falling back after a transactional page exceeds the index candidate limit, or continuing a scan. If an indexed continuation returns `index_unavailable`, start again with an empty cursor and `AllowScan: true`. Clear the cursor after a table identity or schema version change. See [Find blocks by value](docs/DATA.md#find-blocks-by-value).

## Guides

- [Data](docs/DATA.md): blocks, chunks, areas, area writes, aggregates, scans, and schemas.
- [Values](docs/VALUES.md): column types, NULL, and parameters.
- [Transactions](docs/TRANSACTIONS.md): publish several writes together, in one table or several.
- [Request IDs](docs/REQUEST_IDS.md): repeat a write safely after a lost reply.
- [Sharded tables](docs/SHARDED_TABLES.md): tables whose chunks are divided between several replication groups.
- [Users](docs/USERS.md): grant table access.
- [Area subscriptions](docs/AREA_SUBSCRIPTIONS.md): load an area and follow its changes, also while it [moves with a player](v2/examples/player/main.go).
- [Change feed](docs/CHANGE_FEED.md) and [Slots](docs/SLOTS.md): live changes and durable consumers.
- [Catalog](docs/CATALOG.md): follow table, user and slot changes.
- The [journal example](v2/examples/journal/main.go) syncs schema descriptions, block and chunk-column changes, tags and published messages before acknowledging changes. Use a dedicated unfiltered slot without `CHUNKS` and a local file supporting exclusive `flock` locks on Linux, macOS or BSD. See [Event journal](https://github.com/chunkdb/chunkdb/blob/main/docs/EVENT_JOURNAL.md) for rebuilds and retention.
- [Operations](docs/OPERATIONS.md): migrations, backup and restore, table maintenance, durability, and metrics.
- [Connections](docs/CONNECTIONS.md): authentication, TLS, channel binding, pooling, timeouts, and errors.

The [package reference](https://pkg.go.dev/github.com/chunkdb/chunkdb-go/v2) lists exported methods and types.
See [CQL statement families](https://github.com/chunkdb/chunkdb/blob/main/docs/cql/statement-families.md) for statements sent through `Do`.
See [Compatibility](https://github.com/chunkdb/chunkdb/blob/main/docs/COMPATIBILITY.md) for supported server and data formats.
