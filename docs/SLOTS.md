# Resume a durable consumer

A slot retains changes for a named consumer across disconnections.
Use `ctx` and an administrator `client` from [Connections](CONNECTIONS.md).
Run the [world example](../examples/world/main.go) first; imports are in the [checked examples](../example_test.go).

<!-- go-example: ExampleClient_CreateSlot -->
```go
if err := client.CreateSlot(ctx, "world_go", "consumer"); err != nil {
	log.Fatal(err)
}
watch, err := client.Watch(ctx, "world_go", chunkdb.WatchOptions{Slot: "consumer"})
if err != nil {
	log.Fatal(err)
}
defer watch.Close()
version, err := client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 7})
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
		log.Fatalf("expected the written change; rebuild after resync: %#v", event)
	}
	fmt.Println("apply:", change.Blocks[0].After["tile"])
	if err := watch.Ack(ctx, change.Position.Revision); err != nil {
		log.Fatal(err)
	}
	break
}
if err := watch.Close(); err != nil {
	log.Fatal(err)
}
if err := client.DropSlot(ctx, "world_go", "consumer"); err != nil {
	log.Fatal(err)
}
```

```output
apply: 7
```

Apply changes and save their Position atomically in your destination before acknowledging them.
After a crash, skip already applied revisions; an ACK alone cannot prevent duplicate external effects.
`Ack` sends the request without waiting for a success reply; `Close` waits for persistence unless an interrupted write closes the connection.
`Next` reports recoverable ACK rejections without ending the stream. If an ACK reaches the user’s statement quota, `Next` returns `CodeRateLimited` with reason `statements_per_sec` and the server’s retry delay.
If the quota refuses UNWATCH, `Close` returns that refusal and closes the connection.

| Limit or requirement | Value |
|---|---|
| Slot names | `[a-z_][a-z0-9_]*`, at most 63 bytes. |
| Create or drop | ADMIN on the table. |
| Guards | `SlotOptions.IfNotExists` for creation, `DropSlot(ctx, table, name, chunkdb.IfExists)` to skip an absent slot of an existing table. |
| Watch | READ for the slot's owner; another user also needs ADMIN on `*`. |
| Active watches | One per partition. A watch requesting a held partition receives `CodeSlotBusy` unless it can take over. |
| Retention | Table's `slot_max_bytes`; exceeded history makes the slot lost. |
| ACK bound | Last delivered change/chunks/progress event or initial position. |

AFTER selects a later starting point without acknowledging it.
Slots replay durable archived changes, including in relaxed durability mode.
`Slots(ctx, "")` lists visible tables; empty table arguments elsewhere require Options.Table or a URI table path.
`SlotsWithPrefix` lists only slots whose names start with a prefix.
Each slot reports `Revision`, the durable revision recorded for its table, `LagRevisions`, how far `Acked` is below it, and `Attached`, true while a watch holds it.
A lost slot returns `CodeSlotLost`.
Rebuild your consumer state, drop the lost slot, and create it again before resuming.

See [Change feed](CHANGE_FEED.md) for events and [server recovery](https://github.com/chunkdb/chunkdb/blob/main/docs/FEED_RESUME.md) for lost slots.

`CreateSlotWithOptions` persists Area, Areas, Area3D or Areas3D along with Columns, NoBefore, Chunks and Channels filters. Use up to 64 areas with the same dimensionality.
Area3D uses explicit three-axis lower and upper corners; supplying both area forms is refused before sending.
Omitted watch filters inherit the slot's filters; explicitly supplied filters must match.
For Channels, the server compares distinct names and ignores order and repeats. This also applies to partitioned slots.
Changing filters requires a different slot, and IfNotExists also checks the existing filters.
SlotOptions.Owner sets the user the slot belongs to; that user need not exist yet.
An empty Owner makes the creating user the owner, or records no owner on a server started with `--auth none`.
A slot without an owner saves the first authenticated watcher's user as its owner before that watch starts.
IfNotExists with a different Owner returns `CodeInvalidArgument` with reason `slot_filters`.
Dropping a projected column makes the slot lost instead of broadening its projection.

WatchOptions.Takeover requires a slot and can replace its holder as soon as WATCH succeeds, before the first push. The old connection closes and can receive `KILLED reason=slot_takeover` if its output is at a frame boundary.
Taking over another user's connection additionally requires ADMIN on `*`.
If a handoff is pending, the request can return `CodeSlotBusy` with `Error.Metadata.Reason` set to `takeover_pending`.
WatchOptions.AckTimeout takes positive whole milliseconds; zero disables that watch deadline.
The deadline starts with the first unacknowledged change or chunks mutation and is not refreshed by later mutations or progress.

The example tolerates periodic progress and schema events while waiting for its exact write revision.
It uses the same bounded ctx for the whole wait and treats resync events as unexpected.
Next must return a progress event before Ack can cover its revision.
Schema, resync and unknown events never raise that bound.
Takeover resumes from the persisted ACK, so unacknowledged events remain replayable.

Slots reports typed Filters, LostReason and Owner metadata.
Owner is shown to that user, to users who manage users and to everyone on a server started with `--auth none`; it is nil otherwise and for unowned slots.
`Slots` and `SlotsWithPrefix` report a sole holder's endpoint in `Slot.Peer` when visible to the caller. `Slot.LastAckMS` measures the milliseconds since the latest accepted ACK from any holder. Either field is nil when the server returns NULL or omits it.
Filters.Columns aligns current display names with stable ColumnIDs; a dropped column keeps its ID and has a nil name.
A rename changes the display name without changing that persisted identity.
`Filters.Areas` contains distinct areas in coordinate order. Each stores lower coordinates followed by upper coordinates. `Filters.Area` holds the bounds only when the slot has one area.
`Filters.Channels` lists distinct persisted channels in lexical order. It is nil for an unfiltered slot or an older server. Catalog slot entries expose the same filters through `CatalogChange.SlotData`.

Unknown loss reasons remain diagnostic strings.
A nil Filters value identifies a legacy response without the added metadata; nil projection lists within Filters mean all columns.
Fields preserves raw map fields for additional diagnostics.

## Share a slot between watches

Set `SlotOptions.Partitions` to a count from 1 to 256 when creating the slot. Omit it for a single partition. Set `WatchOptions.Partitions` to the zero-based partition numbers this watch holds, or leave the list empty to hold every partition. For example, a four-partition slot can serve one watch with `[]int{0, 1}` and another with `[]int{2, 3}`.

The server assigns chunks to partitions. A commit touching several partitions reaches each holder under the same revision with that holder's subset of chunks. ACK advances the partitions held by the watch. A watch starts at the lowest saved position among its partitions and skips each partition's acknowledged changes. The lowest acknowledgement across the slot controls its retention.

`Slot.Partitions` reports each partition's acknowledgement, attachment, visible peer and time since its current holder's last accepted ACK. Servers that omit partition status leave this field nil.

At the wire level, `slot_members` advertises server-assigned partitions. The first member of a fresh two-partition slot receives both assignments. This transcript uses field notation and substitutes a received revision and generation in the ACK.

```text
WATCH world SLOT 'consumer' MEMBER 'alpha' ACK TIMEOUT 5000
{epoch, revision, generation, partitions: [0, 1]}
ACK <revision> GENERATION '<generation>'
```

A valid ACK has no success frame. A stale generation receives `INVALID_ARGUMENT reason=slot_generation`. A change in assignment can end the stream with `[rebalance, epoch, revision]`. After that push, the socket accepts ordinary statements. The Go `WatchOptions.Partitions` API is for manual assignment. If a member group already holds the slot, a manual watch receives `SLOT_BUSY reason=group_active`, including when it requests TAKEOVER. See [member groups](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/FEED.md#member-groups).
