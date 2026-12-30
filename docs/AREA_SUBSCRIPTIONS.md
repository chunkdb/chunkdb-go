# Subscribe to an area

`SubscribeArea` loads the chunks of an area and then reports the changes to them.
The subscription keeps the chunks in a cache that follows the server. The area can move.
You need READ on the table. `Pool` has the same method.

Use `ctx` and a connected `client` from [Connections](CONNECTIONS.md).
Run the [world example](../v2/examples/world/main.go) first to create `world_go`.
Imports are in the [checked examples](../v2/example_test.go).

<!-- go-example: ExampleClient_SubscribeArea -->
```go
world, err := client.SubscribeArea(ctx, "world_go", chunkdb.AreaOptions{
	Area: &chunkdb.Area{CX0: 0, CY0: 0, CX1: 1, CY1: 1},
})
if err != nil {
	log.Fatal(err)
}
defer world.Close()
fmt.Println("chunks:", world.Len())
if _, err := client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 6}); err != nil {
	log.Fatal(err)
}
for {
	event, err := world.Next(ctx)
	if err != nil {
		log.Fatal(err)
	}
	change, ok := event.(*chunkdb.AreaChangeEvent)
	if !ok {
		continue
	}
	chunk, err := change.Chunks[0].Chunk.Decode()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("tile:", chunk.Columns["tile"][0])
	break
}
```

```output
chunks: 2
tile: 6
```

The call returns when the area is loaded. `Chunks` then returns the present chunks, and `Chunk` or `Chunk3D` returns one of them. No change is missing or repeated between the loaded chunks and the first event. Changes that happen during a load are part of the loaded chunks: a chunk that changes several times has its newest state.

Give the area as `Area` or `Areas` for two axes, and as `Area3D` or `Areas3D` for three. Bounds are inclusive chunk coordinates, with up to 64 areas. `Columns` limits the block columns. The context ends the call while the area is loading and has no effect later.

## Read the events

Call `Next` in a loop. The cache has the state after the last event that `Next` returned. The subscription works while `Next` waits, so keep calling it. Cancelling its context ends the wait and leaves the subscription open. The other methods can run in other goroutines.

| Event | Meaning |
| --- | --- |
| `*AreaChangeEvent` | Commits changed the listed chunks. `Chunk` is nil when the chunk has no data any more. `CommitTimeMs`, `User`, `Tag` and `Txn` describe the commit. |
| `*AreaMoveEvent` | The subscription covers `Areas` or `Areas3D` now. The `Released` chunks left the cache. |
| `*AreaLoadEvent` | These chunks came into the area. `Complete` is true when no chunk remains to be loaded. |
| `*AreaResetEvent` | The cache is empty and loads again, for the given `Reason`. Load events follow. |
| `*ProgressEvent` | The feed passed this position without a change to a cached chunk. |

A `CachedChunk` has its `Version`, its encoded `Form` and `Decode`, which returns a `Chunk` with the blocks and chunk columns. It keeps its version after a later change.
A reader that falls behind can receive several commits as one change event with the newest state of each chunk. A commit with a tag, and one that wrote several tables, has its own event.
Messages from `WithPublish` are not part of a subscription. Use a [watch](CHANGE_FEED.md) for them.

`Position` is the table epoch and the last revision that the feed passed. `Consistent` is true when the cached chunks equal the area on the server at `Position`. After a load it can be false until the feed passes the loaded chunks, about a second at the default server settings.

## Move the area

`Move` and `Move3D` return at once. `Next` then returns an `*AreaMoveEvent` with the chunks that left, and `*AreaLoadEvent` values with the new ones. Chunks inside both areas stay and are not read again. Only the last of several quick calls counts. You can move at any time, also while chunks are loading. A move to the current areas changes nothing.

The last move always gives an `*AreaMoveEvent`. The events come in the order in which the cache changes. If a reconnect applies the move and has to load the area again, the move comes first and the `*AreaResetEvent` second. A reset for `AreaResetResync` or `AreaResetSchema` that the server sent before it switched the areas comes before the move.

The [player example](../v2/examples/player/main.go) follows a moving player. Set `CHUNKDB_URI` and run `go run ./examples/player` in `v2/`.

```output
player at 24 0 sees 3 chunks
chunk 2 0 changed: tile 9
chunk 0 0 left
chunk 3 0 loaded
player at 40 0 sees 3 chunks
```

## Resets and lost connections

After a lost connection the subscription continues from its last position if the server still has the changes. Otherwise it loads the area again and returns an `*AreaResetEvent`.

| `Reason` | Cause |
| --- | --- |
| `AreaResetResync` | The server cannot send the missed changes: its history expired, or this reader was too slow. |
| `AreaResetEpoch` | The name now belongs to another table, for example after a restore or a swap. |
| `AreaResetSchema` | The columns of the table changed. |
| `AreaResetServer` | The connection reached another server or another member of a group. |

`ReconnectAttempts` (8 for zero, none for a negative value), `ReconnectDelay` (50 ms) and `MaxReconnectDelay` (2 s) bound the attempts between two events. An error from `Next` is final, except for the end of its context. DROP TABLE and the loss of READ end the subscription this way.

## Memory

`MaxCacheBytes` (256 MiB for zero) bounds the encoded chunks in the cache, counted with 256 bytes more for each chunk. `CacheBytes` returns the current use. If the area does not fit, `SubscribeArea` or `Next` fails with an `*AreaCacheError` that matches `ErrAreaCacheLimit`. Choose the limit for the largest area that you move to. Changes that arrive during a load count too. If only they exceed the limit, the page is read again.

The limit does not count the page that is being read, one push that waits until you call `Next`, and what `Decode` returns.

`PageSize` (256 for zero, at most 1024) is the number of chunks for each request while loading.

## Connections

A subscription holds one connection for the watch and opens a second one while it loads. Both must reach the same server, because positions of two servers do not compare. Connect to the server directly and not through a balancer that spreads connections. If the pages and the watch come from different servers, the subscription starts again and then fails with `ErrProtocol`.

In a [managed group](CONNECTIONS.md#managed-replication-groups) the subscription opens on the leader and reads its pages from that member only. After a change of the leader it loads the area from the new one and returns a reset with `AreaResetServer`.
The server must run with write access and advertise `scan_area`, `watch_area_replace` and `feed_progress`.
