# Set up and back up application data

Use named migrations to repeat schema setup safely.

Use `ctx` and an administrator `client` from [Connections](CONNECTIONS.md).

<!-- go-example: ExampleClient_Migrate -->
```go
steps := []chunkdb.Migration{
	{Name: "notes_create", Statement: "CREATE TABLE notes (v u8) CHUNK 2 x 2"},
	{Name: "notes_label", Statement: "ALTER TABLE notes ADD COLUMN label text(16) NULL"},
}
for range 2 {
	results, err := client.Migrate(ctx, steps)
	if err != nil {
		log.Fatal(err)
	}
	for _, result := range results {
		fmt.Println(result.Name, result.Status)
	}
}
```

```output
notes_create applied
notes_label applied
notes_create skipped
notes_label skipped
```

- Repeating a recorded name with identical text skips that step.
- Different text returns `CodeMigrationMismatch`, a fatal error; case and interior spacing matter.
- The client trims leading and trailing spaces and tabs.
- Each named entry of `Migrate` is independently durable. Earlier successes remain after a later failure.
- `MigrationError` identifies the failed Name and zero-based Index, and wraps its cause.
- Completed results accompany the error; retry the same names and text after an uncertain connection failure.
- A recovery-required error needs a server restart before retrying.
- `Pool.Migrate` leases one connection for the list; concurrent starts can share it.

| Limit or requirement | Value |
|---|---|
| Name | `[a-z_][a-z0-9_]*`, at most 63 bytes. |
| Statement | CREATE/ALTER/DROP TABLE, GRANT/REVOKE, or CREATE/DROP SLOT. |
| Input | No parameters, CR, LF, or NUL; the inner statement's rights apply. |
| Server | One process, read-write mode; no enclosing transaction. |
| `SHOW MIGRATIONS` | Lists the records within your rights; the applying user shows only with MANAGES USERS. |

`MigrateUnit(ctx, name, statements...)` applies up to 64 changes on one table or grant target atomically under one migration name. Each step sees the changes of earlier steps in the unit. A refusal before the decision discards the whole unit. Retry with the same name and statements in the same order. See [MIGRATE](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/migrations/migrate.md#steps) for allowed schema, slot and rights changes.

Use `TableSpec.Checks` to declare table-level CHECK constraints and `ColumnDef.Checks` for inline constraints at creation. Each `chunkdb.Check` takes a trusted CQL expression and an optional name. When you omit an inline CHECK's name, the server uses the column's name. Use `AddCheck` on an existing table.

## Online backup

BACKUP TO requires the server to start with `--backup-dir <path>`.
Use a client with BACKUP or MANAGES USERS, or a server with authentication disabled.

<!-- go-example: ExampleClient_Do_backup -->
```go
backupName := "go-docs-" + time.Now().UTC().Format("20060102T150405.000000000Z")
backup, err := client.Do(ctx, fmt.Sprintf("BACKUP TO '%s'", backupName))
if err != nil {
	log.Fatal(err)
}
fmt.Println("backup complete:", backup.Kind == chunkdb.ReplyMap)
```

```output
backup complete: true
```

The backup destination must be absent or empty.
Only one backup runs at a time; another receives `CodeBusy`.

After connection failure, inspect the server-side result before assuming completion.
See [Backup](https://github.com/chunkdb/chunkdb/blob/main/docs/BACKUP.md) for verification and restore.

`Backup(ctx, destination)` runs BACKUP TO and returns `BackupResult` with counts and one `BackupCut` per table. The server captures table data at a common cut, with a separate epoch and revision per table. On a member of a replication group, `BackupResult.Replication` names the group, the member and the last log entry that the backup holds. Compare it with `ShowReplicationGroup` on the leader to see how old the copy is.

`BackupWithOptions(ctx, destination, chunkdb.BackupOptions{SkipDamaged: true})` lets the server leave out chunks whose files fail verification. `BackupResult.Skipped` lists each omitted chunk's table, coordinates, file, code and detail. Restoring the backup leaves those chunks absent.

`BackupStream(ctx, dst)` downloads all tables over a dedicated connection and returns the same counts, cuts and `Replication`. It stages the stream in a private file, which needs space for the whole backup. The file is in the system temporary directory, or in the directory that you name:

```go
result, err := client.BackupStreamWithOptions(ctx, dst, chunkdb.BackupStreamOptions{StagingDir: "/srv/backup-staging"})
if err != nil {
	log.Fatal(err)
}
if origin := result.Replication; origin != nil {
	fmt.Println("group", origin.GroupID, "up to entry", origin.Position.Index)
}
```

The destination `io.Writer` receives bytes only after the client validates the file checksums and inventory trailer and reads the RESP terminator. The caller closes the writer and handles publication if it needs an atomic rename. `CommandTimeout` covers the transfer from the server. If the final local copy fails, the destination can contain a partial copy.

`RestoreTable(ctx, backup, table, RestoreOptions{As: name})` restores a table under a new name and returns its epoch and parent position.
A missing backup under the server's `--backup-dir` returns `CodeInvalidArgument` with the backup name in the diagnostic.
A backup can hold transactions that changed this table together with others. The restore then fails with `ReasonSplitTransactions`. Restore the whole backup, or set `AllowSplit: true` to restore this table's part. `RestoreResult.SplitTransactions` lists the affected transactions.
Restore never replaces a table; `SwapTables(ctx, a, b)` then exchanges the two names atomically.

## Table maintenance

- `Migrations` lists applied migration units within your rights. Each record has the full `Statement`, the `Outcome` and the ordered `Steps`, including for a one-step unit. `Steps` is nil if the server omits it or cannot parse an older record. `User` is empty without MANAGES USERS.
- `Status` reports `frozen` when a fenced table’s surviving slots cannot advance their durable frontier until recovery. The table’s `Reason` describes the fence.
- `TableStats` returns the table’s position, geometry, retained tombstones and counters. `PresentBlocks` counts present positions, including blocks containing zero or NULL values. Check for `present_blocks` in `Fields` to distinguish an omitted count from zero. `CacheBytes` estimates loaded chunk memory. `HistoryBytes` counts retained transaction state, `OpenTransactions` counts snapshots registered for the table, and `FeedBytes` counts buffered feed changes. The local file counters include `ImageBytes`, `WALBytes`, `ArchiveBytes` and `IndexBytes`. `WALArchiveState` reports continuous archive availability. `WALArchiveBytes` is nil when the count is unavailable and can point to zero for an empty archive. See [Table stats](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/chunks/table-stats.md).
- `CompactTombstones(ctx, table, before)` forgets retained tombstones below revision `before` and returns the new floor; a scan whose `Since` lies below it receives `RESYNC_REQUIRED`.
- `RecoverTable` returns a fenced table to service.
- `CheckTable(ctx, table)` verifies the table's chunk images and WAL files while it serves. An optional `ChunkSelector` checks one chunk, box or radius in chunk coordinates. The result counts checked chunks and lists the damaged chunks with their coordinates, file, code and detail. The server requires ADMIN on the table or MONITOR. `SHOW CONNECTIONS` reports its progress in the file counters.
- While `CreateIndex` builds an index, `ShowConnections` reports `Progress.ChunksDone` and `Progress.ChunksTotal`.
- `ReloadTLS` makes new connections use the certificate and key files read again; open connections keep theirs.

## Followers

Use the [catalog replay guide](CATALOG.md#replay-a-catalog-on-a-receiver) to forward table topology before starting the separate table data streams.

Create an empty follower with the primary’s schema and `TableSpec.FollowerEpoch` set to the primary’s epoch. `Schema.Follower` reports this state. The primary and its follower live on different servers. The follower rejects local data writes. Authenticated clients need REPLICATION to create a follower table or send APPLY.

`Apply(ctx, push)` sends the RESP3 bytes of one push and returns `ApplyApplied` or `ApplySkipped`. Use `ApplyBytes()` to encode an event received from a [replication watch](CHANGE_FEED.md#replication-watch). An applied replication commit preserves the primary’s revision, versions and commit time and is durable when APPLY replies. Use `ApplyProgress` with a `Position` to advance the in-memory frontier. After restart, it resumes at the last durable commit. See [APPLY](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/feed/apply.md) for the wire payload and required rights.

Send the pushes of a table in stream order. A server with the `replication_apply_maintenance` capability also takes `schema`, `collect` and `compact` pushes. Without it `Apply` returns an error before sending them, and you must stop there. `ReplicationSchemaEvent.ApplyBytes()` is nil when the primary does not send its schema history. Stop at a stream gap or any push you cannot apply. Forwarding a later commit or progress can advance the receiver past a change it never applied. Re-establish a consistent table state before continuing.

A transaction over several tables sends one push per table. Collect the push of each table in `ReplicationEvent.TxnTables` and send them together, in any order:

```go
outcome, err := follower.ApplyGroup(ctx, terrain.ApplyBytes(), entities.ApplyBytes())
```

All the followers take their revisions together or none does. `ReasonGroupIncomplete` means that you left out a table the receiver holds. `ApplyGroup` needs the `replication_apply_group` capability, and `replication_apply_tables` for several tables. Catalog replay only maintains topology and cannot repair missing table changes.

Fence the former primary and stop incoming replication before calling `PromoteTable(ctx, table)` on a direct connection to the follower. The result gives the writable table's new `Epoch` and the previously applied `Parent` position. Refresh any saved version tokens before issuing a conditional write. If promotion reports `OUTCOME_UNKNOWN`, recover the table and inspect its role and epoch before attempting promotion again. See [Manual promotion](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/tables/manual-promotion.md).

## Durability and metrics

<!-- go-example: ExampleClient_FlushWAL -->
```go
if err := client.FlushWAL(ctx); err != nil {
	log.Fatal(err)
}
if err := client.Ping(ctx); err != nil {
	log.Fatal(err)
}
metrics, err := client.Metrics(ctx)
if err != nil {
	log.Fatal(err)
}
fmt.Println("metrics available:", len(metrics) > 0)
```

```output
metrics available: true
```

`FlushWAL` makes previously acknowledged writes durable.
Ordinary write durability depends on server and table settings.
`Metrics` returns Prometheus text; `ServerInfo()` reports server version and request limits.
Use `Do` for other CQL statements, with parameters from `EncodeValue`.

See [Write acknowledgements](https://github.com/chunkdb/chunkdb/blob/main/docs/durability/write-acknowledgements.md) for the durability of completed statements.

Storage features require explicit activation on existing server directories.
`EnableFeature(ctx, name)` sends that request and requires ADMIN on `*`.
Activation is idempotent and monotonic; it cannot disable a feature.
Unknown names return `INVALID_ARGUMENT reason=unknown_feature`.

`Status(ctx)` reports enabled directory and table storage features and raw Compat, ReadOnlyCompat and Incompat masks.
It also reports the server `Version`, `UptimeMS` and `ReadOnly`, each table's `State` (`ok`, `fenced` or `frozen`) and fence `Reason`, and in `Fenced` the fenced tables whose features cannot be read.
It requires MONITOR or ADMIN on `*` and exposes ActivationPending from the protected activation state.
Unknown names and fields remain available; these storage features are separate from HELLO capabilities.
A recovery error is returned when an unhealthy server cannot provide a truthful snapshot.

With `--archive-dir` or `--archive-command` on the server, `ServerStatus.Archive` reports the archive mode, last seal time in Unix milliseconds, pending staged bytes, the last pass error if any, and the revisions of the tables sealed by the last published seal. `LastTxn` is the last transaction ID at that seal, or 0 before the first transaction. Every listed table has all commits through it. Request IDs and transactions over several tables work while archiving is on. It is nil when the server omits archive status.

To restore to a WAL archive seal, take a server-side `Backup` after the first successful seal. The backup directory records the chain anchor needed by the offline `chunkdb_restore` command. It can restore to a seal, revision or commit time with an archive that covers the cutoff. See [Offline restore with a WAL archive](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/server/archive-restore.md).
