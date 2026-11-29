# Watch block changes

A watch delivers committed changes while your ordinary requests continue on another connection.
Close each watch yourself; closing its Client or Pool leaves it open.

Use `ctx` and a connected `client` from [Connections](CONNECTIONS.md).
Run the [world example](../examples/world/main.go) first to create `world_go`.
Imports are in the [checked examples](../example_test.go).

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
- Projections follow column IDs within an epoch; a replacement table resolves the requested names again unless a schema event supplies its projection.
- A revision orders committed changes within a table; timestamps can move backwards.
- An epoch identifies the table's lifetime and changes when you drop and recreate it.
- Save `event.GetPosition()` after applying the event; resume with `WatchOptions.After`.
- `ResyncEvent` requests rebuilding local state; ParentEpoch and ForkRevision identify available lineage.
- `SchemaEvent` supplies Dims, Columns and ChunkColumns for its schema version.

Use [Slots](SLOTS.md) to resume a durable consumer, and [Catalog](CATALOG.md) to follow table, user and slot changes.

Idle Next waits use the context without a command timeout; cancelling that wait keeps the watch open.
A schema lookup for a received event runs to its end, bounded by CommandTimeout and Close, even when the context of Next ends, so the event is not lost.
Lookup or decoding failures end the stream, including unavailable schemas with `ErrProtocol`.
When DESCRIBE provides an epoch, cached layouts are bound to that epoch and schema version.
A mismatched fallback description ends decoding with `ErrProtocol`; resume or rebuild state.
User is nil for anonymous writes; `ChunkOffset` represents coordinates outside int64.
Close drains within CommandTimeout, using five seconds when that timeout is disabled.

See [Change feed](https://github.com/chunkdb/chunkdb/blob/main/docs/CHANGE_FEED.md) for resynchronization and slot recovery.

ProgressEvent reports a completed position when filters omit changes or while idle.
It may arrive before a mutation or between schema and mutation events.
Use one bounded context for the whole expected-event wait; handle resync explicitly.
The example waits for its own write.
Persist that position before acknowledging it.
Unknown push kinds are fully decoded and ignored without consuming an ordinary reply or advancing acknowledgements.
Known event prefixes accept trailing extensions while validating their known fields.

For a table watch without a slot, call `ReplaceAreas` or `ReplaceAreas3D` to switch filters. Keep a goroutine calling `Next` while replacing areas. Pushes for the old areas drain before the replacement reply. The returned position marks the transition.

`WithPublish("world.updated", payload)` attaches a byte payload to SET BLOCK, DELETE BLOCK or SET CHUNK and publishes it with the commit. It requires the table’s `messages` feature. The write takes a revision even if its data are unchanged. For transaction chunk writes, use the `Tx.SetChunkWithOptions` family. COMMIT publishes the staged message, and each transaction may publish one message.

ChangeEvent exposes nullable Tag and Txn, plus ChunkChanges for chunk-column rows.
ChunksEvent carries raw forms or nil deletion forms. Both event types expose published channel and payload pairs in `Messages`.
Txn is a nullable exact uint64; empty tags remain distinct from nil tags.

A fully written ChunksEvent returned by Next is ACK-eligible like a ChangeEvent.
Queued events are not yet application-delivered and cannot raise the ACK ceiling.
Change and chunks mutations start the oldest unacknowledged mutation deadline; progress never starts or refreshes it.
Schema, resync and unknown events never raise that ceiling.
