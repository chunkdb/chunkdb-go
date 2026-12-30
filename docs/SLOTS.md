# Resume a durable consumer

A slot retains changes for a named consumer across disconnections.
Use `ctx` and an administrator `client` from [Connections](CONNECTIONS.md).
Run the [world example](../v2/examples/world/main.go) first; imports are in the [checked examples](../v2/example_test.go).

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
`CodeBusy` with reason `user_admission_memory` also leaves the watch open. In both cases the ACK was refused. Retry it after backing off. If admission fails for UNWATCH, `Close` returns that refusal and closes the connection.

The [journal example](../v2/examples/journal/main.go) uses a dedicated unfiltered slot without `CHUNKS`. It saves schemas, block and chunk-column changes, tags and published messages before acknowledging changes. JSON Lines records preserve channel names and encode payloads and tags in base64. A missing tag is `null` and an empty tag is `""`. Use a local file with exclusive `flock` support on Linux, macOS or BSD. Only one collector can open that journal at a time, even with takeover.

| Limit or requirement | Value |
|---|---|
| Slot names | `[a-z_][a-z0-9_]*`, at most 63 bytes. |
| Create or drop | ADMIN on the table. |
| Guards | `SlotOptions.IfNotExists` for creation, `DropSlot(ctx, table, name, chunkdb.IfExists)` to skip an absent slot of an existing table. |
| Watch | READ for the slot's owner; another user also needs ADMIN on `*`. |
| Active watches | One per partition. A watch requesting a held partition receives `CodeSlotBusy` unless it can take over. |
| Retention | Table's `slot_max_bytes`; exceeded history makes the slot lost. |
| ACK bound | Last delivered change/chunks/progress event or initial position. |

Set `WatchOptions.After` to the last position you durably applied. AFTER selects a later starting point without acknowledging it. If the slot now starts ahead of that position, even within the same epoch, the client returns `ErrProtocol`. Rebuild before resuming.
Slots replay durable archived changes, including in relaxed durability mode.
`Slots(ctx, "")` lists visible tables; empty table arguments elsewhere require Options.Table or a URI table path.
`SlotsWithPrefix` lists only slots whose names start with a prefix.
Each slot reports `Revision`, the durable revision recorded for its table, `LagRevisions`, how far `Acked` is below it, and `Attached`, true while a watch holds it.
A lost slot returns `CodeSlotLost`. `IsReason(err, ReasonSlotDropped)` tells that the slot was dropped.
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

## Follow the leader of a group

In a [managed replication group](CONNECTIONS.md#managed-replication-groups) every member keeps the slot, and the leader delivers it. A slot watch moves to the next leader by itself after a failover, a transfer of the leadership or a lost connection. It goes on after the last ACK that the group has saved, so changes can come again. No change is left out.

```go
event, err := watch.Next(ctx)
if err != nil {
	log.Fatal(err)
}
switch event := event.(type) {
case *chunkdb.ResumedEvent:
	log.Println("changes after revision", event.Position.Revision, "can come again")
case *chunkdb.ChangeEvent:
	// Apply the change so that a repeat has no second effect, then acknowledge it.
}
```

- `Next` returns a `ResumedEvent` with the saved position and the new leader. It does not return a change again that you have acknowledged on this watch.
- If the leader answers `TIMEOUT` with the reason `ack_timeout`, your consumer was too slow. The watch ends with that error and does not move.
- An ACK on its way to the old leader can be lost. `Ack` does not wait for the next leader. It keeps the ACK and sends it to the new leader once that leader has sent the changes up to it again. If the watch closes before that, `Close` returns an error.
- Each call of `Next` looks for a leader for up to 30 seconds. After an error, call it again to go on. A watch whose connections keep failing without a new change also returns the error.
- The new watch keeps its filters and partitions. It never takes the slot over from another consumer. If another consumer moved the slot ahead, or the table is another one now, `Next` returns `ErrProtocol`. Rebuild your state then.
- `CreateSlot` and `DropSlot` go to the leader. After `OUTCOME_UNKNOWN`, look at `Slots` or repeat them with `IfNotExists` or `IfExists`.

A member of a slot group gets a `RebalanceEvent` instead, because the new leader assigns the partitions again. Call `Rejoin` as after any rebalance. It connects to the leader and waits for up to 30 seconds and one `AckTimeout`, because a leader keeps the place of a lost member for that long.

## Guard slot changes by table epoch

Pass the epoch you read from `Describe` in `SlotOptions.IfEpoch` when creating a slot. Use `DropSlotWithOptions` with `DropSlotOptions{IfEpoch: epoch, IfExists: true}` when removing it. `IF EPOCH` prevents changes to a replacement table with the same name. An epoch mismatch returns `INVALID_ARGUMENT`.

## Share a slot between watches

Set `SlotOptions.Partitions` to a count from 1 to 256 when creating the slot. Omit it for a single partition. Set `WatchOptions.Partitions` to the zero-based partition numbers this watch holds, or leave the list empty to hold every partition. For example, a four-partition slot can serve one watch with `[]int{0, 1}` and another with `[]int{2, 3}`.

The server assigns chunks to partitions. A commit touching several partitions reaches each holder under the same revision with that holder's subset of chunks. ACK advances the partitions held by the watch. A watch starts at the lowest saved position among its partitions and skips each partition's acknowledged changes. The lowest acknowledgement across the slot controls its retention.

`Slot.Partitions` reports each partition's acknowledgement, attachment, visible peer and time since its current holder's last accepted ACK. Servers that omit partition status leave this field nil.

For a manual watch holding several partitions, `After` must be safe for every held partition. The client checks individual acknowledgements with SHOW SLOTS on a second connection when attaching with `After` or tracking automatic reconnect. Use separate watches when your partitions have different saved positions.

## Join a member group

For server-assigned partitions, create a slot with at least two partitions and open one watch per worker with a distinct `Member` name. The server must advertise `slot_members`.

```go
opts := chunkdb.WatchOptions{Slot: "consumer", Member: "alpha", AckTimeout: 5 * time.Second}
watch, err := client.Watch(ctx, "world", opts)
if err != nil {
	log.Fatal(err)
}
defer watch.Close()
assignment, _ := watch.MemberAssignment()
fmt.Println(assignment.Partitions)
```

Membership excludes `Partitions`, `After` and `Takeover`. Set `AckTimeout` to a whole number of milliseconds between 1 and 2147483647. `Ack` sends the generation from the current assignment automatically. `Next` surfaces stale ACK rejections as `INVALID_ARGUMENT reason=slot_generation`.

When `Next` returns a `*chunkdb.RebalanceEvent`, call `watch.Rejoin(ctx)` before closing it. Rejoin uses the same socket, so the server processes it after releasing the old claim. Use the returned watch for its new generation and assignment, and close it when finished. Changes after each partition's saved ACK can replay, including on partitions the worker keeps.

In a managed group a lost connection also ends with a `RebalanceEvent`. See [Follow the leader of a group](#follow-the-leader-of-a-group). On a direct connection, open a fresh member watch with the same name and timeout after a transport disconnect. The server can reserve the member's assignment for one `AckTimeout` from when it detects the disconnect. During that interval a new connection can get `SLOT_BUSY reason=member_busy`. Check that another worker is not using the name, then retry after the reservation expires. The client reports the refusal to the caller.

When a member group holds the slot, a manual watch receives `SLOT_BUSY reason=group_active`, including when it requests TAKEOVER. See [Member groups](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/feed/member-groups.md).
