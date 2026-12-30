# Repeat a write safely

Give a write an ID when you must not apply it twice after a lost reply.

Use `ctx` and a connected `client` from [Connections](CONNECTIONS.md).
Run the [world example](../v2/examples/world/main.go) first to create `world_go`.
Imports are in the [checked examples](../v2/example_test.go).

<!-- go-example: ExampleClient_SetBlock_requestID -->
```go
id := chunkdb.NewRequestID()
write := func() (uint64, error) {
	return client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 3},
		chunkdb.WithID(id), chunkdb.WithIDRetries(5))
}
first, err := write()
if err != nil {
	log.Fatal(err)
}
// The same request with the same ID writes nothing more.
again, err := write()
if err != nil {
	log.Fatal(err)
}
fmt.Println("same version:", again == first)
status, err := client.ShowCommit(ctx, id)
if err != nil {
	log.Fatal(err)
}
fmt.Println("durability:", status.Durability)
```

```output
same version: true
durability: synced
```

- `WithID` works on block writes and on every `SetChunk` form. It needs the `request_ids` capability. The client refuses the write before sending it when the server lacks it.
- An ID has 1 to 64 bytes and belongs to one request of one user. Keep it until you know the outcome.
- `ShowCommit` returns nil for an ID without a known commit.
- A repeat of a write with RETURNING has `WriteResult.Repeated` set and no rows.
- The server forgets results after `ServerInfo().Limits.RequestIDWindowMS`, or earlier when they exceed `RequestIDMaxBytes`. After that the same ID is a new request.

## Automatic repeats

The client never repeats a write with an unknown outcome unless you ask for it.
`WithIDRetries(n)` allows up to `n` repeats after a lost reply or `OUTCOME_UNKNOWN`, with growing pauses and on a new connection when needed. Each repeat sends the same bytes.
An error that still has `RetryClass` `unknown_outcome` means that the repeats did not settle it. Call `ShowCommit` later, or repeat the write with the same ID.
Repeats need a direct address or a [managed group](CONNECTIONS.md#managed-replication-groups). With an address list the next server can be a promoted follower, which does not know the ID.

## Transactions

Pass `TxID` to `Transaction` to give the whole transaction one ID. Writes inside it take none. To repeat it, call `Transaction` again with the same ID and a function that sends the same statements in the same order.
With `TxIDRetries(n)` the client looks up a COMMIT with an unknown outcome. If the transaction applied, you get its result. Otherwise the function runs again under the same ID and reads current data, so keep external effects outside it.
`SetArea`, `DeleteArea`, `CopyArea`, `MoveArea` and `SetChunks` take no ID of their own. Run them in a transaction with `TxID`.

## If it fails

| Reason, for `chunkdb.IsReason` | What you do |
|---|---|
| `ReasonIDReused` | The ID belongs to another request. Use a new ID for a new request. |
| `ReasonIDTranscript` | A statement of the transaction was refused before it ran. Run the whole transaction again with the same ID. |
| `ReasonIDResultTooLarge` | Write fewer tables, or raise the server's bound. |
| `ReasonTransactionRecovery` | Nothing was written. An earlier commit waits for a restart of the writer. |

See the server's [request ID rules](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/request-ids.md).
