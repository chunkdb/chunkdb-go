# Changelog

All notable changes to this project will be documented in this file.

This client follows [Semantic Versioning](https://semver.org/). Version 2.x
uses protocol 3 (CQL); see the engine's
[compatibility policy](https://github.com/chunkdb/chunkdb/blob/main/docs/COMPATIBILITY.md).

## 2.0.0 - 2026-12-23

Version 2 works with chunkdb 2.x servers only. The "Breaking" section lists what to change in an application that used 1.x, and [Upgrade to chunkdb 2.0](https://github.com/chunkdb/chunkdb/blob/main/docs/UPGRADING.md) describes the server side.

### Security
- Errors of a connection URI no longer repeat any part of it. An unescaped `/`, `?` or `#` in the password is now always refused.

### Added
- Use tables that are divided between several replication groups. A client with `Options.Group` reads the range map, sends each statement to the group of its chunks, and follows a range that is split or moved, also when it repeats a write with an ID. Areas, balls, pages, scans, lookups, point lists and aggregates go over all ranges without a missing or a repeated chunk. A transaction uses one range. A write over several ranges returns a `CrossRangeError`, or makes one commit for each of them with `AllowSplit`. The server must report `range_maps` (chunkdb/chunkdb#490).
- Read the ranges of a table with `RangeMap`, send statements to one group with `GroupClient`, and read one range with `ScanOptions.Range` and `BlockLookupOptions.Range`. `Schema` has `Map`, `ID`, `Definition` and `DefinitionKey`, `ServerInfo` has `Cluster`, and the refusals have `Reason` constants (chunkdb/chunkdb#490).
- Count the blocks whose value in a column is not NULL with `CountOf` (chunkdb/chunkdb#490).
- `ReadPositions` returns a position for each replication group, and `AfterPosition` takes several (chunkdb/chunkdb#490).
- `SubscribeArea` on clients and pools loads the chunks of an area and returns the later changes, without a gap or a repeated change. The area can move, the cache has a memory bound, and the subscription loads the area again after a resync, a new epoch or schema, or a connection to another server (chunkdb/chunkdb#491).
- See your own writes on any member of a replication group with `Options.ReadOwnWrites`, also after a change of the leader. `ReadPosition` returns the position to hand to another client, `AfterPosition` and `AfterLatest` require a state for single reads and transactions, and `Options.PositionWait` bounds the wait. A read that a follower cannot serve in time runs on the leader if the read preference allows it. The server must report `read_positions` (chunkdb/chunkdb#486).
- Keep only the chunks of a round area inside a box with `Within` in `Around`, `Around3D`, `AreaPageOptions` and `AreaPageOptions3D`. It works in area pages, scans, aggregates, area writes, copies, `CheckTable` and `Explain`. The server must report `area_within` (chunkdb/chunkdb#490).
- Continue an area page or a block page after a cursor outside the selection, so that one cursor can continue several areas. The client refused such a cursor before. The server must report `area_within` (chunkdb/chunkdb#490).
- Report how a read by value, range or area, a scan or an aggregate will find its blocks with `Explain` on Client, Pool and Tx. It returns a typed `ReadPlan` and needs a server with `explain` (chunkdb/chunkdb#493).
- Update and delete blocks over an area, a ball of chunks or a block range with `SetArea` and `DeleteArea`, and replace several chunks together with `SetChunks`, each with its own version guard. All three also run in transactions.
- Copy the blocks of an area to another position or table with `CopyArea`, and move them inside a table with `MoveArea`, on clients, pools and transactions. The server must report `area_copy`. `ReasonIncompatibleColumns` names a copy between tables whose columns do not pair (chunkdb/chunkdb#492).
- Give a write or a transaction an ID with `WithID` and `TxID`, look up its result with `ShowCommit`, and let the client settle an unknown outcome with `WithIDRetries` and `TxIDRetries`. The client never repeats such a write by default.
- Write several tables in one transaction. `TransactionWithResult` returns the revision of each table.
- Report the tables of such a transaction in `TxnTables` of change, chunks and replication events, and apply it on a follower with `ApplyGroup`.
- Send schema, collect and compact pushes to a follower with `Apply`. `ReplicationPush` covers every event that has `ApplyBytes`.
- Restore one table's part of a transaction over several tables with `RestoreOptions.AllowSplit`.
- Change the members of a group with `AddReplicationGroupMember`, `RemoveReplicationGroupMember` and `ReplaceReplicationGroupMember`, and move the leadership with `TransferReplicationLeadership`. `AtConfiguration` makes a change only for the members that you have read, so it can be repeated after an unknown outcome. A transfer that names no member is never repeated on another leader. The refusals have `Reason` constants (chunkdb/chunkdb#485).
- Read the leader's view of a group with `LeaderReplicationGroup`: `Progress`, `FailuresTolerated` and the servers in `Joining`. `ShowReplicationGroup` reports a server that still looks for its group with `State`, `Reason` and `Detail`, discovery skips such a server, and unknown states, roles and fields are accepted (chunkdb/chunkdb#485).
- Report the changes of a group that are not complete in `PendingChanges`, what the program, the log and the directory of each member need in `EntryVersion`, `KnownFeatures`, `LogEntryVersion` and `LogFeatures`, and the accepted peer secrets in `PeerSecretDigests`. `WantsVote` of a learner tells whether it gets a vote by itself. A field that the server does not send is nil. Kinds and states of later servers are accepted (chunkdb/chunkdb#489).
- Report how far a member is with its copy of the leader's directory in `Copy` of `ReplicationGroup` and of each entry of `Progress`: the state, the bytes and files that are here and in all, the failed tries and the time without movement. `CopyReported` tells a server without this report from a member that takes no copy (chunkdb/chunkdb#489).
- Keep a client on one connection with `Options.SingleConnection`. After the end of that connection every call fails with `ErrNotSent` instead of reaching a server that you have not checked (chunkdb/chunkdb#489).
- Let a slot watch follow the leader of a managed group. It goes on from the saved position after a failover, a transfer or a lost connection, returns a `ResumedEvent` because changes can come again, and sends an ACK again that was on its way. A member of a slot group gets a `RebalanceEvent`, and `Rejoin` connects to the next leader (chunkdb/chunkdb#483).
- Follow the members of a managed group while they change. The client replaces the members it knows when `ConfigurationIndex` rises, stops using a member that has left, and tells members apart by `Identity`. Only the group ID and genesis must stay the same (chunkdb/chunkdb#485).
- Report the group, member and log position of a backup from a replication group member in `BackupResult.Replication`, also for `BackupStream`. `BackupStreamWithOptions` stages the backup in the directory that you choose (chunkdb/chunkdb#485).
- Match structured error reasons with `IsReason` and the `Reason` constants, including `ReasonSlotDropped` for a slot dropped during its watch.
- Discover managed replication groups with `Options.Group`, route reads by preference and writes to the leader, and reconnect after leadership changes while preserving unknown write outcomes (chunkdb/chunkdb#155).
- Read optional group membership at login and inspect voters, learners, election state and log positions with `ShowReplicationGroup`. Use `OpenReplicationPeer` for dedicated replication sessions. It logs in as `chunkdb.peer` with the group secret in `ReplicationPeerOptions.Secret`, sends the member record of the sender, and `ReplicationPeer.Do` runs the peer statements.
- Read the last transaction that a WAL archive seal covers from `ArchiveStatus.LastTxn`. Request IDs and transactions over several tables work while archiving is on, so the client no longer knows the reason `archive_enabled` (chunkdb/chunkdb#488).
- Report the leader named by a `not_leader` refusal in `ErrorMetadata.LeaderID` and `LeaderEndpoint` (chunkdb/chunkdb#155).
- Read point lists with `GetBlockPoints` and edit one chunk atomically with `SetChunkBlocks`, including 3D and transaction forms. Add typed lookup parameters, unpaged filtered or scaled selections, and binary block version guards (chunkdb/chunkdb#151).
- Replay catalog events and progress with `ApplyCatalog` and `ApplyCatalogProgress`, and read the receiver's saved position with `AppliedCatalog` or `Status` (chunkdb/chunkdb#151).
- Support slot epoch guards, CREATE TABLE checks and default geometry, and prefix indexes. Decode DESCRIBE index progress, archive time bounds and additional structured error keys (chunkdb/chunkdb#151).
- Add `CreateIndex`, `DropIndex` and `Schema.Indexes` for secondary indexes, including catalog changes and index build progress in `ShowConnections` (chunkdb/chunkdb#151).
- Add paged `GetBlocksWhereRaw` value lookups with bounded RESP rows and explicit `AllowScan` for filtered block pages. Expose the rectangular lookup opt-in through HELLO session options (chunkdb/chunkdb#151).
- Join durable slot member groups with `WatchOptions.Member`, report assigned partitions, qualify acknowledgements by generation, and rejoin on the original socket with `Watch.Rejoin` after a rebalance (chunkdb/chunkdb#151).
- Add `WithTag` for block and chunk writes and `TxTag` for transactions, including explicit empty tags (chunkdb/chunkdb#151).
- Add `PromoteTable` for direct follower promotion and expose continuous WAL archive counters in `TableStats` (chunkdb/chunkdb#151).
- Accept ordered address lists in connection URIs or `Options.Addresses`. Discover a serving primary for the selected table, preserve definitive write errors and unknown outcomes, and resume watches from delivered positions after checking projection identity and slot progress. Numeric `IF VERSION` and connection controls use a direct endpoint (chunkdb/chunkdb#155).
- Preserve the acknowledged `Applied` and `Version` of a block write with `RETURNING` when its rows fail to decode (chunkdb/chunkdb#155).
- Filter ordinary watches and durable slots with `WatchOptions.Channels` and `SlotOptions.Channels`. Show the persisted channels through `Slots` and catalog feeds, and expose `TableStats.PresentBlocks` and `ConflictSnapshotBusy` (chunkdb/chunkdb#151).
- Add replication watches with typed commit, schema and tombstone events, including commit framing for APPLY. Decode the catalog snapshot completeness flag and support creating, watching and inspecting slot partitions (chunkdb/chunkdb#151).
- Report migration units with their ordered steps and outcome, and expose continuous WAL archive status in `Status` (chunkdb/chunkdb#151).
- Add `CheckTable` and `BackupWithOptions` for online chunk verification and backups that report skipped damaged chunks (chunkdb/chunkdb#151).
- Decode frozen table status, extended table stats, multi-area slot filters, commit-time defaults, follower and expiry options, and structured disk-budget errors (chunkdb/chunkdb#151).
- Add multi-area slot creation, watch area replacement, catalog resume, spatial scan and aggregate selectors, and filtered area and block pages (chunkdb/chunkdb#151).
- Add atomic migration units, write publication and message events, follower APPLY helpers, and validated streaming backups (chunkdb/chunkdb#151).
- `Slot.Peer` and `Slot.LastAckMS` decode the nullable watch endpoint and time since its last accepted ACK in SHOW SLOTS (chunkdb/chunkdb#151).
- `CreateUserWithVerifier` and `SetVerifier` send an existing SCRAM verifier, and `GrantRights` and `RevokeRights` apply several rights in one statement (chunkdb/chunkdb#151).
- Transactions expose `Aggregate` and `AggregateByChunk` with their WHERE variants, read-only scans, and 2D and 3D RETURNING writes. `Pool` also exposes the 3D RETURNING helpers (chunkdb/chunkdb#151).
- `DecodeScaledChunk` decodes a downsampled form returned by a raw GET AREA SCALE request (chunkdb/chunkdb#151).
- `IfNotExists` and `IfExists` guards: `CreateTable`, `AddColumn`, `AddChunkColumn` and `CreateUser` take `IfNotExists`, and `DropTable`, `DropColumn`, `DropChunkColumn`, `DropUser` and `DropSlot` take `IfExists`, as an optional last argument; the pool forms pass them on (chunkdb/chunkdb#151).
- `Schema.Fenced` reports the reason DESCRIBE gives for a fenced table, and `ConnectionInfo.Progress` the files and bytes a running RESTORE TABLE copied; a downsampled chunk no longer lists its scale section in `UnknownSections` (chunkdb/chunkdb#151).
- `WatchCatalog` on the client and the pool runs WATCH CATALOG when the server reports `watch_catalog`; `CatalogEvent` entries decode their data with `TableSchema`, `UserData` and `SlotData`, and a `ResyncEvent` on that stream means rebuilding the catalog from the next event; `RotatePassword` adds a second password for the logged-in user with the salt and iterations its login received; `SetUserLimits` runs ALTER USER ... LIMIT; the `AddCheck` documentation notes that its condition is CQL text that must not be built from untrusted input (chunkdb/chunkdb#151).
- `SetBlockReturning` and `DeleteBlockReturning` (and 3D forms) send RETURNING and decode `{applied, version, rows}`; `TxReadOnly` runs BEGIN READ ONLY; `SetColumnDefault`, `DropColumnDefault`, `SetColumnNull`, `SetColumnRequired`, `AddCheck`, `DropCheck` and `RenameTable` run the ALTER TABLE forms, and `Schema.Checks` lists CHECK constraints (chunkdb/chunkdb#151).
- `ComputeVerifierWithSalt`, `ParseVerifier`, `AddVerifier` and `DropOldVerifier` rotate a password with two verifiers; `User` reports `Verifiers` and `ServerRights`; `RightMonitor`, `RightBackup` and `RightReplication` are server rights; `Grant` and `Revoke` take prefixes such as `tenant1_*`; `PermissionDeniedError.Rights` lists alternatives such as MONITOR or ADMIN (chunkdb/chunkdb#151).
- `ServerStatus` reports `Version`, `UptimeMS`, `ReadOnly`, table `State` and `Reason`, and `Fenced`; `TableStats` reports `Chunks`, `LoadedChunks`, `Files`, `DiskBytes`, `Slots` and `Watches`; `Slot` reports `Revision`, `LagRevisions` and `Attached`, and `SlotsWithPrefix` runs SHOW SLOTS ... PREFIX (chunkdb/chunkdb#151).
- `AreaPageOptions.Scale` and `Reduction` read downsampled areas with `GET AREA ... SCALE k USING`; `Chunk.Scale` and `Chunk.Reduction` describe a form with section 7, which only such reads accept and `SetChunk` refuses (chunkdb/chunkdb#151).
- `If` and `WithArgs` write options and `Expr` values run SET BLOCK and DELETE BLOCK with an IF condition and computed values, on the client, the pool and in transactions; a false condition returns `CONDITION_FAILED` (chunkdb/chunkdb#151).
- `AggregateWhere`, `AggregateByChunkWhere` and `ScanOptions.Where` filter AGGREGATE and SCAN CHUNKS with a `Condition` and typed `$n` parameters; filtered scan pages report `After` (chunkdb/chunkdb#151).
- `Aggregate` and `AggregateByChunk` run AGGREGATE over a `ChunkSelector` (chunk, area or ball, 2D or 3D) with `CountAll`, `SumOf`, `MinOf`, `MaxOf` and `AvgOf`; integers outside the int64 range decode as `*big.Int` (chunkdb/chunkdb#151).
- `WatchOptions.Areas` and `WatchOptions.Areas3D` watch several areas in one WATCH (chunkdb/chunkdb#151).
- `TableStats`, `CompactTombstones`, `SwapTables`, `RecoverTable`, `Migrations`, `Backup`, `RestoreTable` and `ReloadTLS` run SHOW TABLE STATS, COMPACT TOMBSTONES, SWAP TABLES, RECOVER TABLE, SHOW MIGRATIONS, BACKUP TO, RESTORE TABLE and RELOAD TLS with typed replies (chunkdb/chunkdb#151).
- `IsCode(err, code)` reports whether an error is a server error with a given code; a test decodes every server code (chunkdb/chunkdb#151).
- Logins over TLS are bound to their connection (SCRAM-SHA-256-PLUS with `tls-exporter` on TLS 1.3 and `tls-server-end-point` on TLS 1.2), so a login relayed by something that ends TLS fails with `AUTH_FAILED reason=channel_binding`. `Options.ChannelBinding` takes `ChannelBindingAuto` (the default), `ChannelBindingOff` and `ChannelBindingRequire`; `CreateUserOptions.RequiresChannelBinding`, `Client.SetRequiresChannelBinding` and `User.RequiresChannelBinding` manage users who log in only bound. An `AUTH_REQUIRED` reply with a reason, such as from a server started with `--auth-channel-binding require`, is reported as the server's error rather than as an older server (chunkdb/chunkdb#162).
- `SlotOptions.Owner` creates a slot for a named user with `CREATE SLOT ... OWNER`, and `Slot.Owner` reports the owner from SHOW SLOTS when the server shows it.

### Fixed
- Connect to a managed group while a member joins. That member knows no users yet and refused the login, and a write could fail for it. A wrong password now fails after one login per server, before it was sent up to three times. `ReasonNoGroupUsers` names the refusal of a server that knows no users yet (chunkdb/chunkdb#489).
- Accept the files of request IDs in a backup stream. `BackupStream` refused every backup that had them.
- Return the versions of a committed transaction over several tables instead of a protocol error.
- Accept replication events that carry a write tag or a transaction, and keep both in `ReplicationEvent.ApplyBytes`.

### Changed
- Use `Transaction`, watch methods and `OpenReplicationPeer` for connection-bound operations. `Do` rejects raw transaction, subscription and peer controls.
- Catalog watches request a fresh snapshot after reconnect and signal a rebuild. Explicit watch projections require a verifiable epoch and schema version.
- Point-list reads refresh their projection when the server reports a newer schema. Scaled selections count decoded samples against the client limit. Chunk edit batches check their request budgets before encoding parameter bodies (chunkdb/chunkdb#151).
- Catalog replay invalidates cached schemas across a pool, including after a partial failure. A DESCRIBE already in flight cannot repopulate an invalidated cache (chunkdb/chunkdb#151).
- Move the v2 Go module under `v2/` and group client source files by subject. The import path stays `github.com/chunkdb/chunkdb-go/v2` (chunkdb/chunkdb#151).
- Define `Reply`, `ReplyKind`, and `MapEntry` in the internal wire package and expose them as public aliases. The [Connections guide](docs/CONNECTIONS.md) shows how to retain the previous gob registration names (chunkdb/chunkdb#151).
- Preserve terminal replies and known unexecuted outcomes across socket teardown and deadlines. Early handshake refusals retain their server code. Typed requests discard stale schemas after closing PROTOCOL replies, and malformed permission scope leaves the original server error available (chunkdb/chunkdb#353).
- Classify permission scope, conflict reasons, and connection closure from structured replies. Recognize self-KILL and statement parameter limits and expose the underlying login or slot reason when the closing reason wraps it (chunkdb/chunkdb#151).
- Accept unknown trailing fields on replication pushes while validating the current single-table fields (chunkdb/chunkdb#151).
- Refresh stale schema once for an unpinned scan, accept appended scan entry fields, and keep `AllChunks` in one table epoch. In-flight DESCRIBE replies cannot undo cache invalidation after table changes or migrations (chunkdb/chunkdb#353).
- Report slot ACK quota refusals through `Watch.Next` and keep the watch open (chunkdb/chunkdb#353).
- A SET BLOCK RETURNING projection starting with a column named `old` or `new` sends the explicit `NEW` selector (chunkdb/chunkdb#151).
- A request whose connection is lost, or whose deadline or context ends, after it was sent fails with `RetryClass` `unknown_outcome`, since it may have applied; inside a transaction only COMMIT does. (#40)
- An unkeyed PROTOCOL reply at login is reported as an older protocol. A typed request that receives an ordinary INVALID_ARGUMENT refetches the schema and runs again only if the schema changed. (#40)
- Cancelling the context of `Watch.Next` during the schema lookup of an event no longer ends the watch; the lookup runs to its end and the event is returned. (#40)
- A login refuses a SCRAM server-first message whose iteration count is outside 4096 to 1000000, the range a chunkdb server issues, with `ErrProtocol`. (#40)
- An error reply nested inside an array or map is refused with `ErrProtocol` instead of being returned as data. (#40)
- A user without a password returns `ErrConnection` before dialing, with the URI form to use, instead of failing at the server with `AUTH_FAILED`.
- URI errors name the expected form `chunk://user:password@host:4242/` and the `chunk://` and `chunks://` schemes, and an unknown column points to `Describe`.
- `CreateUser` and `SetPassword` refuse an empty password with `ErrProtocol` before sending a request, since a user without a password cannot log in.
- URI errors show the URI with its password replaced by `xxxxx`, and a URI parse error no longer wraps the parse error, which repeated the raw URI.
- An out-of-range integer or `f32` value error names the range of the column type.

### Documentation
- Explain index selection and when table-wide block lookups require `AllowScan`, including read-only index coverage and cursor invalidation. Show a paged prefix-index lookup on a new demo table (chunkdb/chunkdb#147, chunkdb/chunkdb#151).
- Inventory server statements and reply shapes in [Statement and reply coverage](docs/statement-coverage.md) (chunkdb/chunkdb#151).
- Show transactions reading tables at a common snapshot and writing to one table, explain block rebasing, and document immediate slot takeover and server I/O deadlines (chunkdb/chunkdb#151).
- `Status` needs MONITOR or ADMIN on `*`. Backups take BACKUP or MANAGES USERS. SHOW MIGRATIONS lists the records within your rights. MONITOR lists every connection. When authentication is enabled, APPLY and follower table creation require REPLICATION. `RATE_LIMITED` also names `auth_ban`. `RESYNC_REQUIRED` after COMPACT TOMBSTONES answers scans with `Since` (chunkdb/chunkdb#151).
- CONNECTIONS.md: a TLS proxy that opens its own TLS connection to the server gets `AUTH_FAILED` with reason `channel_binding`, and one that forwards plain TCP gets `INVALID_ARGUMENT`. (#40)
- The README runs the world example with `go run github.com/chunkdb/chunkdb-go/v2/examples/world@latest`, without a clone, and shows its `Migrate` call.
- A runnable `examples/journal` stores every slot change and schema description in a synced file before acknowledging it, and resumes after the last stored change without duplicates.
- Shorten user guides and check their Go examples against a real server.
- Use timestamped backup names and link to the server's resync and ACK persistence guidance.
- Rewrite the README and package overview for chunkdb 2.0, with separate data, values, users, transactions, feed/slots, migrations, backup and connection guides.

### Breaking
- Use keyed struct literals for `AreaPageOptions`, `AreaPageOptions3D`, `ColumnDef`, `TableSpec`, `SlotOptions`, `IndexDef`, `CatalogEvent`, `ServerStatus`, `ArchiveTableStatus`, and `ErrorMetadata`. Their layouts grew with the statement and reply additions, so existing positional literals require conversion (chunkdb/chunkdb#151).
- Users replace the token: a connection logs in with SCRAM-SHA-256 (`HELLO 3 USER <name> $1`, then `AUTH $1`), from `chunk://user:password@host:4242/` or `Options.User` and `Options.Password`, and checks the server's signature; a mismatch is an `ErrConnection` error. Without a user the client sends `HELLO 3`, for servers started with `--auth none`. `Options.Token`, `URI.Token` and the token in the URI are removed; `URI` has `User` and `Password`
- The module path is `github.com/chunkdb/chunkdb-go/v2`
- Protocol 3 (CQL). Every connection starts with `HELLO 3`; `ServerInfo()` returns a `ServerInfo` (server version and the limits `max_line_bytes`, `max_parameters`, `max_area_chunks`, `max_response_bytes`, `max_scan_limit`). A server of protocol 2 or 1.x is refused with an `ErrProtocol` error saying it speaks an older protocol
- Every method names its table; `""` is the client's default table (`Options.Table`, else the URI path, else `default`). HELLO no longer carries a table
- Removed the protocol 2 and 1.x API: `Get`, `Set`, `Unset`, `MGet`, `MSet`, `BlockState`, `Block`, `BlockRef`, `ChunkExists`, `GetChunk` / `GetChunkState` / `PutChunk` / `PutChunkState` on bit-packed payloads, `ChunkState`, `ChunkStateInput`, `GetOptions`, `PutOptions`, `MutationResult`, `ChunkScan`, `ChunkRange`, `ChunkRadius`, `RangeEntry`, `CoordPair`, `ScanResult`, `ChunkVersion`, `ChunkBatch`, `ChunkBatchIfVersion`, `BatchOperation`, `SetOp`, `UnsetOp`, `Info`, `WALFlush`, `Use`, `Table`, `CurrentTable`, `TableInfo`, `TableSpec.BlockBits` and the geometry fields, `SetTableOptions`, `HelloInfo`, bit-string block values, ZRLE on the wire and `ZRLECompress` / `ZRLEDecompress`, and the frame helpers `SerializeCommand`, `ReadFrame`, `Frame`, `ParseInfo`
- A version mismatch is an error: `*VersionMismatchError` with the current version, matching `ErrVersionMismatch`
- Chunk forms carry the schema version after the chunk version (`Chunk.SchemaVersion`); `SetChunk` re-encodes once on `SCHEMA_MISMATCH`, which is a `*SchemaMismatchError` matching `ErrSchemaMismatch`

### Added
- Add explicit area pages with schema metadata and exact cursors, negotiated reply budgets during parsing, and aggregate typed-area decode bounds ([chunkdb#136](https://github.com/chunkdb/chunkdb/issues/136)).
- Add three-dimensional helpers, chunk metadata, checked chunk forms, partial block-column writes, and retained-deletion scans ([chunkdb#133](https://github.com/chunkdb/chunkdb/issues/133)).
- Add typed connection listing, cancellation and termination helpers, and checked server statement timeout negotiation. ([chunkdb#137](https://github.com/chunkdb/chunkdb/issues/137)).
- Negotiate protocol capabilities and session options; preserve exact big numbers and structured errors; add read metadata, extensible feed events, persisted slot filters, takeover, ACK deadlines and explicit storage feature activation/status. Require explicit table selection and preserve unknown read-only frontiers as nullable metadata. (#69).
- Set and describe per-table `FeedBufferBytes` and `SlotMaxBytes`; fixtures and examples follow an initially empty server catalog. (#73).
- A runnable `examples/world` creates a typed table, fills and reads an area, and observes an update through WATCH; the integration suite runs it twice to check its repeatable named migration
- Client/Pool `Migrate` apply named schema steps in order with `applied`/`skipped` results, partial results and a wrapping `MigrationError` identifying the first failed step; migration `CONFLICT` preserves the server error without transaction retry semantics
- Durable slots: Client/Pool `CreateSlot`, `DropSlot`, typed `Slots`, `WatchOptions.Slot`, and cancellable write-only `Watch.Ack`; slot ACK rejections are recoverable through `Next`, with `CodeSlotLost` for expired history
- `Client.Watch` and `Pool.Watch` stream typed change, schema and resync events over dedicated logged-in connections, with AREA/AFTER, schema-version decoding, exact overflow coordinates and draining UNWATCH close
- Transactions: `Client.Transaction(ctx, func(tx *Tx) error, opts...)` and `Pool.Transaction` run `BEGIN` ... `COMMIT` on one connection held for the whole transaction and return the commit version (0 when nothing was written); `Tx` has the block, chunk and area methods without `IfVersion`. On a transaction `CONFLICT` the function runs again after a short pause, up to `DefaultTxRetries` (5) times (`TxRetries`); an error from the function rolls back. A transaction `CONFLICT` is a `*ConflictError` with its `Reason`, matching `ErrConflict` and `ErrServer`
- Users: `CreateUser` (`CreateUserOptions`), `SetPassword`, `SetManagesUsers`, `DropUser`, `Grant`, `Revoke` (`Right`, `AllTables`) and `Users` (`User`); the client computes verifiers from passwords (`ComputeVerifier`, `Options.VerifierIterations`, 4096 by default)
- `PERMISSION_DENIED` is a `*PermissionDeniedError` matching `ErrPermissionDenied` and `ErrServer`; `ServerInfo.ServerSignature`
- Typed values by column type (`uN`, `iN`, `bool`, `f32`, `f64`, `bits(N)`, `text(max)`, `bytes(max)`, NULL), sent as parameters and checked before sending; `Record`, `Bits`, `ParseBits`, `EncodeValue`, `ColumnType`, `ParseColumnType`
- Blocks: `GetBlock`, `SetBlock`, `DeleteBlock`; `IfVersion` makes writes conditional
- Chunks: `GetChunk` / `SetChunk` on a decoded `Chunk`, `GetChunkRaw` / `SetChunkRaw` on the chunk form, `NewChunk`, `DecodeChunk`, `EncodeChunk`, `Schema.Locate`
- Areas and scans: `GetArea`, `GetAreaAround`, `ScanChunks` (`ScanPage`), `AllChunks`
- Tables: `CreateTable` with `ColumnDef` columns, `AddColumn`, `DropColumn`, `RenameColumn`, `AlterColumnType` (`Conversion`), `SetTableOption`, `DropTable`, `Tables`, `Describe` and the cached `Schema`, refreshed after the client's own table statements and once when a write's parameter has the wrong size for its column
- `Do(ctx, statement, params...)` sends a one-shot statement and returns the decoded RESP3 `Reply`
- `FlushWAL`, `Metrics` (`SHOW METRICS`), `DefaultTable`; error codes as `Code*` constants
- The client drops the connection after the error replies on which the server closes it; the next plain call reconnects even while socket teardown is still in progress. Transaction statements remain on the connection that began the transaction

### Fixed
- Order typed operations against table changes across pool leases and invalidate pending schema fetches. Clean up refused commits before reusing a connection.
- Refuse `IF VERSION` after a numeric literal on multi-address connections, and accept expressions such as `IF version - 1 = 7` there.
- Detect slot starts ahead of the consumer, keep watches open after recoverable ACK admission failures and bound retained watch schemas.
- Lock journal files through shutdown and persist messages, tags and chunk-column changes before acknowledging. Guard the first chunk write in the example with `IfAbsent`.
- WATCH with `Columns` decodes changes with the requested block columns in their requested order, keeps complete chunk metadata and follows column renames; the first change no longer fails with `row does not match schema columns`. A name the table does not have is refused before WATCH is sent.
- `Do` refreshes the cached schema of the named table after `CREATE TABLE IF NOT EXISTS` and `DROP TABLE IF EXISTS`, including inside MIGRATE; typed reads no longer decode a recreated table with the columns of the dropped one.
- `ParseColumnType`, DESCRIBE replies and table definitions refuse a `text(max)` or `bytes(max)` size or a chunk or large-chunk dimension above 2147483647 on every platform; on 32-bit platforms such a value, a chunk form entry header or a HELLO limit above the largest `int` used to wrap and is now refused.
- Bind WATCH layouts to their described epoch and schema version so table replacement cannot reuse another table's cached columns. (#69).
- Return nil without an error for never-written typed and raw chunk reads, including pools and transactions; retain versioned empty forms. (#73).
- Connection errors identify refused addresses and give server, URI scheme, TLS trust and timeout guidance while preserving error types and wrapped causes
- Typed permission and schema mismatch errors retain server guidance without including it in right or table fields
- Slot ACK validation uses the last returned change or initial position and lets the server validate decreasing revisions, including retries after rejected ACKs
- Closing during an ACK write reports the interrupted write or connection error instead of a timeout caused by Close; recoverable ACK rejections received while closing are discarded
- Cancelling a request or reaching CommandTimeout interrupts a request write blocked on a server that stopped reading, and drops the connection; a call waiting for its turn to write behind it returns when its own context ends

## 1.1.0 - 2026-09-03

### Added
- `SetChunkBin(ctx, cx, cy, payload)` and `SetChunkBinState(ctx, cx, cy, state)`:
  binary chunk writes over the new `CHUNKSETBIN` command (chunkdb server
  1.3+), taking exactly the byte layouts `ChunkBin` / `ChunkBinState` return.
  Lengths are validated against the server geometry before sending; `Pool`
  mirrors both

## 1.0.0

First release of `github.com/chunkdb/chunkdb-go`, covering the same protocol
surface as `@chunkdb/client` 1.1.0.

### Added
- `Client`: one long-lived connection with lazy connect, automatic `AUTH`, and
  reconnect on the request after a transport failure
- point commands: `Get`, `ReadBlock`, `Exists`, `Set`, `Unset`, `MSet`, `MGet`
- chunk commands: `ChunkExists`, `Chunk`, `ReadChunk`, `SetChunk`,
  `SetChunkState`, `ChunkBin`, `ChunkBinState`
- world reads: `ChunkScan`, `ChunkRange`, `ChunkRadius`
- chunk concurrency: `ChunkVersion`, `ChunkCompareAndSet`, `ChunkBatch`,
  `ChunkBatchIfVersion`; a version mismatch is reported as a `MutationResult`
  with `OK` false rather than an error
- `WALFlush` durability barrier and `Metrics` Prometheus text output
- `ChunkBinCompressed` / `ChunkBinStateCompressed` using the server's `zrle`
  codec, plus exported `ZRLECompress` / `ZRLEDecompress`
- `Pool`: fixed-size connection pool with warm connections, acquire timeout,
  `WithClient`, and mirrors of every high-level `Client` operation
- `context.Context` on every request, for per-call deadlines and cancellation
- typed `*Error` with `errors.Is` sentinels (`ErrConnection`, `ErrTimeout`,
  `ErrProtocol`, `ErrServer`, `ErrAuth`, `ErrTLS`, `ErrClosed`) and the server's
  protocol error code
- TLS transport with custom trust roots, client certificates, SNI override, and
  an insecure mode for local testing
- request pipelining via `PipelineDepth` (default 1)
- `int64` block and chunk coordinates across the full signed 64-bit domain, and
  `uint64` chunk versions
- exported protocol helpers: `ParseURI`, `SerializeCommand`, `ReadFrame`,
  `ParseInfo`
