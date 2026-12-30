# Use sharded tables

A [sharded table](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/tables/range-statements.md) is divided into ranges. A range is a box of chunks that belongs to one replication group, and a range map says which one. The client reads the map, sends each statement to the group that has its chunks, and follows a range that is split or moved.

Connect to any group of the cluster with [`Options.Group`](CONNECTIONS.md#managed-replication-groups). Each group needs the same users and a TLS certificate that this client accepts. Nothing changes for tables that are not sharded, or for a server that is in no cluster. A client without `Group` sends every statement to its own server and returns the refusals of that server.

```go
// The client divides the area between the groups and merges their replies.
chunks, err := client.GetArea(ctx, "world_go", -8, -8, 7, 7)
if err != nil {
	log.Fatal(err)
}
fmt.Println("chunks:", len(chunks))

// One write over several ranges is one commit for each of them.
selector := chunkdb.ChunkSelector{Area: &chunkdb.Area{CX0: -8, CY0: -8, CX1: 7, CY1: 7}}
result, err := client.DeleteArea(ctx, "world_go", selector, chunkdb.AreaWriteOptions{AllowSplit: true})
if err != nil {
	log.Fatal(err)
}
fmt.Println("deleted blocks:", result.Blocks)
```

## What each call does

| Call | Over several ranges |
|---|---|
| Areas, balls, point lists, aggregates | The client asks the owners and merges the answers. Each chunk is read exactly once. |
| Area pages, block pages, scans | One cursor for all ranges, in coordinate order. It stays valid if a range is split or moved between two pages. |
| `GetBlocksWhere` | One range after another. If the range of the cursor was split or moved, the page fails with `ErrRangeEnded`: start again. |
| `SetArea`, `DeleteArea`, `CopyArea`, `MoveArea`, `SetChunks` | Refused with `*CrossRangeError` before anything is sent. `AllowSplit` permits one commit for each range. |
| `Transaction` | One range, or only tables that are not sharded. The first statement on a chunk decides. Another range gives a `*CrossRangeError`. |
| `ShowCommit` | Asks each group in the maps that the client has read. |
| `Schema`, `Describe` | One definition for all groups. `Epoch` and `Revision` are empty, because each range has its own. |
| `Explain` | Describes the read of the first range. |

- There is no common snapshot and no order of commits between ranges. A read over several of them can show one write and miss an earlier one elsewhere.
- A split write that fails later returns a `*SplitWriteError` with the number of committed parts, and the result describes these parts. A copy can only be split if each block stays in its range.
- `GetBlockPoints`, areas and scans return the lowest schema version of the groups while a change of the table goes through them.

## Ranges that move

A server refuses a statement for a range that it does not serve, before it reads or writes. The client then takes the new owner from the refusal or reads the map again, and sends only the refused part again. While a range is handed over it waits up to four seconds. After that the call returns the refusal: `ReasonRangeMoved`, `ReasonRangeNotHere` or `ReasonRangeFrozen`. Nothing was applied then.

A lost reply stays an unknown outcome. With [an ID and `WithIDRetries`](REQUEST_IDS.md) the client asks the group that got the write, and goes on in the next one if the range has moved. The results of a range move with it, so the write applies once.

A transaction whose range moves before COMMIT writes nothing. `Transaction` runs the function again at the new place, like after another conflict, with the reasons `ConflictRangeMoved` and `ConflictRangeFrozen`.

If the group that has the maps is down, a client with a map goes on. Only the first use of a map needs that group.

## Work on each range

`RangeMap` returns the ranges with their boxes and groups, or nil for a table that is not sharded. Set `ScanOptions.Range` or `BlockLookupOptions.Range` to read one range. `Since` and `Epoch` belong to one range, so a scan of a sharded table takes them only with `Range`. `ChunkScanPage.Ranges` has the epoch and position of each range that a page read. A range never changes its box, and a split or a move gives new IDs. The page of a range that ended fails with `ErrRangeEnded`.

`GroupClient` returns a client for one group. Use it for statements that belong to a range or a group, such as `CHECK TABLE world_go RANGE 7`, with `Do`. `Do` on the client itself sends to its own group.

```go
ranges, err := client.RangeMap(ctx, "world_go")
if err != nil || ranges == nil {
	log.Fatal("not sharded: ", err)
}
for _, r := range ranges.Ranges {
	page, err := client.ScanChunksWithOptions(ctx, "world_go", chunkdb.ScanOptions{Range: r.ID, Limit: 100})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("range", r.ID, "epoch", page.Epoch, "chunks", len(page.Chunks))
}
```

## Connections and positions

A client opens a connection to a group when it first needs one of its ranges, so a pool can hold `MaxConnections` connections to each group. A read asks up to eight owners at the same time. `Pool.WithClient` keeps one session with each group.

`ReadOwnWrites` works for each group by itself. `ReadPositions` returns one position for each group. Pass all of them to `AfterPosition(ctx, first, others...)`. A group without a position there is read as with `AfterLatest`, because a chunk can have moved there since.

Watches, area subscriptions and slots do not go over several ranges. Changes of a table go to the client's own group only, and a cluster needs them in every group.
