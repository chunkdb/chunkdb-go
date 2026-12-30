# Watch block changes

A watch delivers committed changes while your ordinary requests continue on another connection.
Close each watch yourself; closing its Client or Pool leaves it open.

Use `ctx` and a connected `client` from [Connections](CONNECTIONS.md).
Run the [world example](../v2/examples/world/main.go) first to create `world_go`.
Imports are in the [checked examples](../v2/example_test.go).

To keep a copy of an area, use [`SubscribeArea`](AREA_SUBSCRIPTIONS.md): it loads the present chunks and follows them.

## Live changes

<!-- go-example: ExampleClient_Watch -->
```go
watch, err := client.Watch(ctx, "world_go", chunkdb.WatchOptions{
	Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 1, CY1: 1},
})
if err != nil {
	log.Fatal(err)
}
defer watch.Close()
version, err := client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 6})
if err != nil {
	log.Fatal(err)
}
for {
	event, err := watch.Next(ctx)
	if err != nil {
		log.Fatal(err)
	}
	switch event.(type) {
	case *chunkdb.ProgressEvent, *chunkdb.SchemaEvent:
		continue
	}
	change, ok := event.(*chunkdb.ChangeEvent)
	if !ok || change.Position.Epoch != watch.Start().Epoch || change.Position.Revision != version || len(change.Blocks) != 1 {
		log.Fatalf("expected the written block change, got %#v", event)
	}
	fmt.Println("tile:", change.Blocks[0].After["tile"])
	break
}
if err := watch.Close(); err != nil {
	log.Fatal(err)
}
```

```output
tile: 6
```

- Watch returns when the subscription is ready; later writes are observable.
- Area bounds are inclusive chunk coordinates; you need READ on the table.
- Area3D supplies all six bounds for a three-dimensional table and cannot be combined with Area.
- `Areas` and `Areas3D` add more areas, up to 64 in all; a change inside any of them is delivered. A slot watch can inherit the stored areas or specify the same set in any order, including repeats.
- `ChangeEvent.Blocks` has Before and After records; nil means absence, while a nil field means NULL.
- Columns selects block fields in its declared order; chunk metadata remains complete. A name the table does not have is refused before WATCH is sent.
- Projections follow column IDs within an epoch. The client checks the epoch and schema version before and after WATCH, including on a single endpoint. A missing epoch or a layout change during setup returns `ErrProtocol` before any rows are delivered. Reopen the watch after checking the current column names. Resuming with a position from a replaced table delivers a `ResyncEvent` first.
- A revision orders committed changes within a table; timestamps can move backwards.
- An epoch identifies the table's lifetime and changes when you drop and recreate it.
- Save `event.GetPosition()` after applying the event; resume with `WatchOptions.After`.
- `ResyncEvent` requests rebuilding local state; ParentEpoch and ForkRevision identify available lineage.
- `SchemaEvent` supplies Dims, Columns and ChunkColumns for its schema version.

Use [Slots](SLOTS.md) to resume a durable consumer, and [Catalog](CATALOG.md) to follow table, user and slot changes.

Idle Next waits use the context without a command timeout; cancelling that wait keeps the watch open.
A schema lookup for a received event runs to its end, bounded by CommandTimeout and Close, even when the context of Next ends, so the event is not lost.
Lookup or decoding failures end the stream, including unavailable schemas with `ErrProtocol`.
The client retains a bounded history of layouts by epoch and schema version. A missing layout triggers a fresh DESCRIBE.
A mismatched fallback description ends decoding with `ErrProtocol`; resume or rebuild state.
User is nil for anonymous writes; `ChunkOffset` represents coordinates outside int64.
`ChangeEvent.Tag` and `ChunksEvent.Tag` contain the commit's tag bytes. A nil slice means there was no tag. An explicit empty tag is a non-nil, zero-length slice. See [Write tags](DATA.md#write-tags).
Close drains within CommandTimeout, using five seconds when that timeout is disabled.

See [Change feed](https://github.com/chunkdb/chunkdb/blob/main/docs/CHANGE_FEED.md) for resynchronization and slot recovery.

ProgressEvent reports a completed position when filters omit changes or while idle.
It may arrive before a mutation or between schema and mutation events.
Use one bounded context for the whole expected-event wait; handle resync explicitly.
The example waits for its own write.
Persist that position before acknowledging it.
Unknown push kinds are fully decoded and ignored without consuming an ordinary reply or advancing acknowledgements.
Known event prefixes accept trailing extensions while validating their known fields.

For an ordinary table watch without a slot, call `ReplaceAreas` or `ReplaceAreas3D` to switch filters. Keep a goroutine calling `Next` while replacing areas. Pushes for the old areas drain before the replacement reply. The returned position marks the transition.

`WithPublish("world.updated", payload)` attaches a byte payload to SET BLOCK, DELETE BLOCK or SET CHUNK and publishes it with the commit. It requires the table’s `messages` feature. The write takes a revision even if its data are unchanged. For transaction chunk writes, use the `Tx.SetChunkWithOptions` family. COMMIT publishes the staged message, and each transaction may publish one message.

Set `WatchOptions.Channels` to receive mutations whose commits publish to any listed channel. Use up to 64 names matching `[a-z_][a-z0-9_.]*`, each 1 to 63 bytes. Check `ServerInfo().Supports("watch_channel")` when connecting to older servers.

A matching mutation keeps its message and the data selected by the other watch filters. An area filter drops the message when the change has no data in its areas. Without an area, a matching message can arrive from an unchanged write. Skipped mutations can still advance progress. Replacing areas keeps the channel filter.

`ChangeEvent` exposes `Tag`, `Txn`, and `ChunkChanges` for chunk-column rows. `ChunksEvent` carries raw forms or nil deletion forms. Both expose published channel and payload pairs in `Messages`. `Txn` is set for a transaction that wrote several tables, and `TxnTables` lists every table it changed with its epoch. Each table's push arrives on that table's own watch with the same `Txn`, so you hold the whole transaction once you have the push of each listed epoch. A filtered watch can skip one. A tag can be null, empty, or nonempty binary data.

On the wire, a commit that publishes a message appends `messages` as an array of `[channel, payload]` pairs. A transaction over several tables appends `messages`, possibly empty, and `txn_tables`. The two mutation pushes then have these fields.

```text
[change, epoch, revision, commit_time_ms, user, schema_version, blocks, tag, txn, chunk_changes, messages, txn_tables]
[chunks, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, messages, txn_tables]
```

A fully written ChunksEvent returned by Next is ACK-eligible like a ChangeEvent.
Queued events are not yet application-delivered and cannot raise the ACK ceiling.
Change and chunks mutations start the oldest unacknowledged mutation deadline; progress never starts or refreshes it.
Schema, resync and unknown events never raise that ceiling.

## Replication watch

`client.WatchReplication(ctx, table, after)` opens a dedicated stream for one table. Pass a saved `*Position` to resume or `nil` to start at the server's current capture position. The server must advertise `replication_watch`. Authenticated callers need REPLICATION on `*`. Table-primary discovery also requires READ on the table, MONITOR on `*`, or ADMIN on `*`. In a [managed group](CONNECTIONS.md#managed-replication-groups), watches open on the leader and can resume automatically only on that member.

- `ReplicationEvent` carries one commit. Each chunk has either a whole form or block and chunk-column rows. Values are CQL parameter bytes in schema order. A nil row is absent and a nil value within a row is NULL. Empty bytes remain distinct from NULL. `Tag` is the commit's write tag. `Txn` and `TxnTables` are set for a transaction that wrote several tables.
- `ReplicationSchemaEvent` includes the columns, checks and ordered steps that produced the schema version. `ReplicationCollectEvent` reports collected chunk versions. `ReplicationCompactEvent.Before` is the exclusive bound for compacted tombstones.
- `ProgressEvent` advances the stream position. On `ResyncEvent`, rebuild the mirror from a fresh copy because the requested position is outside retained history.

A replication commit has the wire shape below. `tag`, `txn` and `txn_tables` are null when the commit has none.

```text
[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]
```

Start capture before taking your initial backup so the server can retain changes around its cut. Every event except `ResyncEvent` implements `ReplicationPush`: send its `ApplyBytes()` to a follower as described in [Followers](OPERATIONS.md#followers). See the [server replication reference](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/feed/watch-replication.md).
