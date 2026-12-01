# Watch the catalog

A catalog watch delivers changes to tables, users and slots, so a tool can keep its own copy of the catalog.

Use `ctx` and a connected `client` from [Connections](CONNECTIONS.md).

`WatchCatalog` streams changes to tables, columns, CHECK constraints, indexes, users, grants and slots (WATCH CATALOG).
It needs MONITOR or ADMIN on `*`, and a server that reports `info.Supports("watch_catalog")`; otherwise it returns `ErrProtocol` before sending WATCH.

```go
catalog, err := client.WatchCatalog(ctx)
if err != nil {
	log.Fatal(err)
}
defer catalog.Close()
tables := map[string]*chunkdb.Schema{}
for {
	event, err := catalog.Next(ctx)
	if err != nil {
		log.Fatal(err)
	}
	switch event := event.(type) {
	case *chunkdb.ResyncEvent:
		tables = map[string]*chunkdb.Schema{} // rebuild from the next snapshot
	case *chunkdb.CatalogEvent:
		for _, change := range event.Events {
			if *change.Kind != "table" {
				continue
			}
			schema, err := change.TableSchema()
			if err != nil {
				log.Fatal(err)
			}
			if schema == nil {
				delete(tables, *change.Name)
			} else {
				tables[*change.Name] = schema
			}
		}
	}
}
```

- A watch started with `WatchCatalog` gets a snapshot in its first `CatalogEvent`, with one `create` per available visible table, user and slot. `CatalogEvent.Whole` is true when the server confirms the snapshot includes every table identity. It is false for incremental events, incomplete snapshots and older servers that omit the flag.
- Each entry has `Kind` (`table`, `user` or `slot`), `Action` (`create`, `alter` or `drop`), `Name`, `Table` for a slot, and `Data`; `TableSchema`, `UserData` and `SlotData` decode `Data`, and return nil for a drop.
- On `ResyncEvent`, discard your catalog and rebuild it from the next snapshot.
- Users, grants and slot owners appear only with MANAGES USERS. `CatalogEvent.User` is nil in snapshots.
- `RenameTable` arrives as a drop and a create. `SwapTables` arrives as an alter of both names. Dropping or renaming a table also produces user updates for visible grants that were removed or moved.
- `CreateIndex` and `DropIndex` arrive as a table `alter` with the current `Schema.Indexes` list.
- Save the position of the last event or progress you processed and pass it to `WatchCatalogAfter`. With the directory’s `catalog_revision` feature, the current position survives restart. If the epoch changed or the server lost the requested history, it sends a resync and a fresh catalog. This also applies to positions saved before the server added slot channel filters.
- A catalog watch has no slot, so `Ack` is refused.

See [WATCH CATALOG](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/feed/watch-catalog.md) for the event contents.

## Replay a catalog on a receiver

Connect directly to the receiver with REPLICATION rights. The receiver needs an exclusive writer with the `catalog_revision` and `catalog_apply` directory features.
Read its last saved position with `AppliedCatalog`. A nil position calls for a fresh `WatchCatalog`. Otherwise resume the source with `WatchCatalogAfter` at that position. `Status` also exposes the receiver's position in `AppliedCatalog`.

- For a `CatalogEvent` marked `snapshot` or `delta`, send `event.ApplyBytes()` to `receiver.ApplyCatalog(ctx, push)`.
- For a `ProgressEvent`, call `receiver.ApplyCatalogProgress(ctx, event.Position)`.
- After `ResyncEvent`, wait for a complete snapshot before sending more events. If the next snapshot is `incomplete`, open a fresh watch for a complete one. Older catalog pushes without a marker cannot be replayed.

Forward pushes in stream order. If apply fails, stop sending later pushes and resume from the receiver's saved position. Table data uses a separate `WatchReplication` and `Apply` stream. See [APPLY CATALOG](https://github.com/chunkdb/chunkdb/blob/main/docs/reference/feed/apply.md#apply-catalog).

`APPLY GROUP` is reserved for commit-group replication. The current server rejects it even when sent as raw CQL with `Do(ctx, "APPLY GROUP $1", push)`.
