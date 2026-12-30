# Connect to a server

Connect with the URI printed or configured for your server.
Set `CHUNKDB_URI`, then use a `ctx` from `context.WithTimeout` in these snippets.
Imports are in the [checked examples](../v2/example_test.go).

<!-- go-example: ExampleConnect -->
```go
client, err := chunkdb.Connect(ctx, chunkdb.Options{
	URI:            os.Getenv("CHUNKDB_URI"),
	ConnectTimeout: 2 * time.Second,
	CommandTimeout: 3 * time.Second,
	PipelineDepth:  4,
})
if err != nil {
	log.Fatal(err)
}
defer client.Close()
if err := client.Ping(ctx); err != nil {
	log.Fatal(err)
}
fmt.Println("connected")
```

```output
connected
```

## Addresses and authentication

| Setting | Behavior |
|---|---|
| `chunk://`, `chunks://` | Plain TCP or TLS; port defaults to 4242. |
| URI path | Selects a table for empty table arguments; `Options.Table` overrides it. |
| Empty table argument | Uses `Options.Table` or the URI path; requires an explicit argument if neither selects a table. |
| Explicit Host, Port, User, Password | Nonempty values override URI values. |
| No credentials | Requires a server started with `--auth none`. |

A user needs a password: a user without one returns `ErrConnection` before dialing.
Selecting a table does not create it; a fresh server has no tables.
Without a selected table, table methods return a local error before sending a data request.
URI-escape reserved password characters, or supply unescaped credentials through `Options`.
Every connection authenticates separately with SCRAM-SHA-256.
Use TLS over an untrusted network because authentication does not encrypt subsequent data.

Use `Options.SessionOptions` to request HELLO options. Set `"default_tag": []byte("import-42")` to give writes a default tag, or `"block_value_lookup": true` to require explicit scan permission for large filtered GET BLOCKS rectangles. Inspect `ServerInfo().Options` for applied values and `ServerInfo().NotApplied` for declined options. See [Write tags](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/write-tags.md) and [Secondary indexes](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/secondary-indexes.md).

## Managed replication groups

Set `Options.Group` to `&chunkdb.GroupOptions{}` to discover a managed group from one or more `Addresses` or a comma-separated `chunks://` URI. A default table is optional. The same client can access multiple tables. Use verified TLS and a SCRAM login valid on all members. Set `GroupOptions.ID` to the expected group ID to check the first seed as well.

The client checks `quorum_failover` and the nested `replication.group` in each authenticated HELLO. It pins the group ID and genesis across reconnects, pool leases and watches, and every member must report the same two. With MONITOR or ADMIN on `*`, it learns endpoints from the voters, incoming voters and learners in `SHOW REPLICATION GROUP`. Without that grant it can use the seeds and the leader hint. `ServerInfo().ReplicationGroup` shows the selected member, election role, term and fences at login. The outer `ReplicationRole` and `ReadOnly` describe local table access.

The members of a group can change while a client is open. Each login reports a `ConfigurationIndex`, which rises with every committed change of the members. The client replaces the members it knows when the index rises and ignores a list with a lower one. It then no longer dials a member that has left, and ends open sessions there before their next statement. The seeds always stay, so list several.

`Connect` opens the read route. Set `GroupOptions.ReadPreference` for reads, including `GetBlock`, `Describe`, `SHOW` and `TxReadOnly()`. Replica reads can lag acknowledged writes.

| Preference | Read route |
|---|---|
| `ReadLeader` (default) | Serving leader |
| `ReadFollower` | Follower or learner only |
| `ReadPreferFollower` | Follower or learner, then the serving leader |
| `ReadAny` | First eligible member: leader, follower or learner |

Writes, read-write transactions and watches require a leader in the highest observed term that takes writes now, which is `writes_fenced` false. So do all changes of tables, indexes, slots, users, features and members, and `MIGRATE`. See the [group protocol](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/replication-group.md).

After a disconnect the next operation rediscovers the route. Reconnect waits 50 ms after a dropped connection or leadership refusal. Discovery makes up to three passes with 50 ms and 100 ms between them. While a member that can take part in an election still answers, it makes up to eight passes with doubling waits of at most 800 ms, about three seconds of waiting. Use a context deadline to bound the entire operation.

A member that joins with an empty directory knows no users yet and refuses the login with the reason `ReasonNoGroupUsers`. Discovery asks the other members, and remembers the refusal for ten seconds, for all connections of a pool. It asks the server before that if the server leads the group meanwhile. If every server that it can reach refuses the login, the call fails at once with `ErrAuth`, and each server was asked once. A member that took the login before and refuses it now also ends the call with `ErrAuth`, because the password has changed. If such a member is only away, discovery goes on looking for it. If every server bans the address, the call fails with `CodeRateLimited`. If the only servers that answer know no users yet, the error has their answer.

| Reply to a write or a change | Client |
|---|---|
| `INVALID_ARGUMENT` with `not_leader`, `stale_term` or `no_quorum` | The write was not applied. The client finds the leader again and repeats a standalone statement once. A second refusal is returned. |
| Other `INVALID_ARGUMENT` reasons, including `replication_fenced` and `membership_pending` | Returned without another attempt. |
| `OUTCOME_UNKNOWN`, or a lost connection or deadline after sending | Returned with `RetryClass` `unknown_outcome` and never repeated, unless the write has [an ID and allows repeats](REQUEST_IDS.md). The write may have applied or may still apply. |

To see your own writes on a follower, [require their position](#read-your-own-writes).

For `not_leader`, `Error.Metadata.LeaderID` and `LeaderEndpoint` hold the leader named by the server, or are empty. After an unknown outcome, check the data on the leader with a read-write `Transaction` or a client using `ReadLeader`. A follower can lag. `Metadata.Stage` and `Metadata.Reason` tell which step was not confirmed. While the outcome is pending, an absent write can still appear later, so repeat only a write that is safe to apply twice.

`Pool.WithClient` pins reads and writes to one leader session for the callback. Transactions stay on their original socket. There a leadership refusal ends the session and returns the error to the caller. Use the transaction and watch methods for connection-bound operations. Numeric version guards, connection controls and manual promotion require a direct client.

A slot watch follows the leader by itself. See [Slots in a replication group](SLOTS.md#follow-the-leader-of-a-group).

Any other managed watch can reconnect to the same member, recognized by its identity, using the resume rules below. If discovery selects another member, or the same name with a new disk, `Next` returns `ErrConnection` before subscribing there. Close the old watch and reopen from the last processed position. Handle a resync by rebuilding the baseline.

## Stay on one connection

A client opens a new connection by itself after a disconnect, and another server can answer there. Set `Options.SingleConnection` for a statement that must run on the server that you have checked, for example a change of the members on the leader that `ServerInfo().ReplicationGroup` named. The option needs a single address and no `Group`, and a `Pool` refuses it.

| Error after the connection has ended | Meaning |
|---|---|
| `errors.Is(err, chunkdb.ErrNotSent)` | The request was not sent. Every later call gets this error. Open another client and check again. |
| `RetryClass` `unknown_outcome` | The request was sent and its reply is lost. It may have applied. |

`WithIDRetries` is refused, because a repeat needs a new connection. Watches, area subscriptions, backup streams and replication peers still open connections of their own.

## Read your own writes

A read on a follower can be older than a write that the client has just confirmed. Set `Options.ReadOwnWrites` to exclude that. Each reply then carries a position in the log of the group. The client keeps the highest one and requires it for every read, on any member and after a change of the leader. The server must report `read_positions`.

<!-- go-example: ExampleConnect_readOwnWrites -->
```go
client, err := chunkdb.Connect(ctx, chunkdb.Options{URI: os.Getenv("CHUNKDB_URI"), ReadOwnWrites: true})
if err != nil {
	log.Fatal(err)
}
defer client.Close()
if _, err := client.SetBlock(ctx, "world_go", 0, 0, chunkdb.Record{"tile": 3}); err != nil {
	log.Fatal(err)
}
block, err := client.GetBlock(ctx, "world_go", 0, 0)
if err != nil {
	log.Fatal(err)
}
fmt.Println("own write:", block["tile"])

// Give the position to another client or process.
position := client.ReadPosition().Text
other, err := chunkdb.ConnectURI(ctx, os.Getenv("CHUNKDB_URI"))
if err != nil {
	log.Fatal(err)
}
defer other.Close()
block, err = other.GetBlock(chunkdb.AfterPosition(ctx, position), "world_go", 0, 0)
if err != nil {
	log.Fatal(err)
}
fmt.Println("other client:", block["tile"])

// Ask the leader for everything acknowledged so far.
block, err = other.GetBlock(chunkdb.AfterLatest(ctx), "world_go", 0, 0)
if err != nil {
	log.Fatal(err)
}
fmt.Println("latest:", block["tile"])
```

```output
own write: 3
other client: 3
latest: 3
```

`AfterPosition` and `AfterLatest` work with every read and transaction of a `Client` or `Pool`, also without `ReadOwnWrites`. An explicit position replaces the one that the client keeps. To take over a position for all later reads, call `client.Ping(chunkdb.AfterPosition(ctx, position))` once on a client with `ReadOwnWrites`. To report positions without requiring them, set the session option `"positions": true` instead. With a pool for many users this lets you keep one position for each user. `Do` also takes an `AFTER` clause before the statement. Give it a `WITHIN` below `CommandTimeout`.

The member waits for up to `Options.PositionWait`, one second by default. A change of a whole table, such as `ALTER TABLE`, holds up the reads of all tables on that member until it ends.

| Case | What the client does |
|---|---|
| Another member is behind (`ReasonPositionTimeout`), has too many waiting reads (`ReasonReadWaitBudget`), is older or fenced | With `ReadPreferFollower` and `ReadAny` it runs the read once more on the leader. After a timeout, reads stay on the leader for five seconds. With `ReadFollower` you get the error. |
| The leader itself is behind | You get the error. The read did not run and the connection stays open. |
| `AfterLatest` | Always goes to the leader, whatever the read preference. If that member no longer leads, the client finds the leader and tries once more. |
| Pool | All clients of a pool share one position. A read sees the confirmed writes of every one of them. `WithClient` stays on its session and returns the errors of that member. |
| Transaction | The requirement goes before `BEGIN`. Statements inside read the snapshot. A `BEGIN` that a follower refuses moves to the leader before the function runs. |
| Scan of several pages | With `ReadOwnWrites` a page is never older than the one before it. With only `AfterPosition` each page has at least that position, but a page from another member can be older than the page before. |
| Watch, slot, area subscription, backup | They carry no position. A watch delivers every later change in order, so a write appears when that member applies it. |
| `Ping`, `Status`, `ShowReplicationGroup` and `Metrics` | They ask about one server and wait only for an explicit requirement. |
| Lost reply or `OUTCOME_UNKNOWN` of a write | The position of that write is unknown. The next read goes to the leader and asks for the latest state. It shows the write if it was applied by then. A pending write can still appear later. |
| Standalone server | It reports no position, and each read sees every write before it. An explicit position gets `ReasonPositionGroup`. |
| Server without `read_positions` | `Connect` with `ReadOwnWrites` refuses it. Discovery skips such a member. |
| [Sharded table](SHARDED_TABLES.md#connections-and-positions) | Each group has its own position. `ReadPositions` returns all of them, and `AfterPosition` takes several. |
| Another group, for example after a restore | Reads fail with `ReasonPositionGroup` or an identity error, because the restored data can lack your writes. Open a new client to go on with that group. |

Positions are for [members of a replication group](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/read-positions.md). They give no guarantee for the follower tables of a table-primary address list.

### Inspect the group

With MONITOR or ADMIN on `*`, call `client.ShowReplicationGroup(ctx)` or its pool equivalent. It works on any server:

<!-- go-example: ExampleClient_ShowReplicationGroup -->
```go
group, err := client.ShowReplicationGroup(ctx)
if err != nil {
	log.Fatal(err)
}
switch group.State {
case "bootstrapped":
	fmt.Println(group.MemberID, group.Role, "of", len(group.Voters), "voters, leader", group.LeaderID)
case "standalone":
	fmt.Println("this server is in no group")
default:
	fmt.Println("waiting for a group:", group.Reason, group.Detail)
}
```

```output
this server is in no group
```

| `State` | Server |
|---|---|
| `standalone` | It is in no group. The other fields are empty. |
| `waiting`, `joining` | It looks for its group, or a group admits it. `Reason` and `Detail` say what it waits for. It refuses other statements, and discovery skips it. |
| `bootstrapped` | It is a member. |

In a managed group the read preference selects the server. `LeaderReplicationGroup(ctx)` always asks the leader, which alone reports `Progress`, `Joining`, `FailuresTolerated` and `PendingChanges`.

```go
group, err := client.LeaderReplicationGroup(ctx)
if err != nil {
	log.Fatal(err)
}
for _, change := range group.PendingChanges {
	fmt.Println(change.Kind, change.MemberID, change.State)
}
```

- `PendingChanges` lists the changes of the members that are not complete. Stop no member while one of them has another state than `waiting`. The list is empty if there is none, and nil on another member or an earlier server. Later servers can report other kinds and states. `FromConfiguration` is the `ConfigurationIndex` before the change, so you can recognize your own `AtConfiguration`.
- `EntryVersion` and `KnownFeatures` say what the program of a member knows, `LogEntryVersion` and `LogFeatures` what its log and directory need. Compare them on every member before you go back to an old program. `Progress` has the first two of each other member, nil if it has not told this leader. All four are nil on an earlier server. [Meaning of the numbers](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/replication-group.md#versions-of-the-members)
- `Copy` is how far this member is with a copy of the leader's directory, and each entry of `Progress` has it for that member. `State` is `waiting`, `preparing`, `copying` or `installing`, or another one on a later server. `Bytes` and `Files` are here already, and `TotalBytes` and `TotalFiles` are nil until the leader has told them. `Idle` is the time since the copy last got further than any try before, and `FailedTries` counts the tries that failed. `Copy` is nil if the member takes no copy. In `Progress` it is also nil while the member has not told this leader. `CopyReported` is false on an earlier server. [Meaning of the numbers](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/replication-group.md#progress-of-a-copy)
- `PeerSecretDigests` has a digest of each peer secret that this member accepts, first the one that it sends. Members with the same secret show the same digest. Only a user with ADMIN on `*` gets it, otherwise it is nil. An empty list means that the member cannot read its file.
- `Voters`, `IncomingVoters` and `Learners` are the committed members. A removed member leaves all three lists. `WantsVote` of a learner tells whether it gets a vote by itself once it has caught up. It is nil on an earlier server.
- `Role` is `leader`, `follower`, `candidate`, `learner`, `joining`, `removed` or `fenced`. A `joining` member still copies its first directory and serves no data.
- `Joining` lists the servers that wait to replace the member with the same ID.
- `FailuresTolerated` is the number of voters that can fail now before writes stop.
- `Committed` and `Last` are nil when the server omits them. A term and index of zero denote genesis.
- `MemberID` is the name of a member. `Identity` belongs to its data directory for good, so a member with a new disk has a new identity, also under the old name. During a replacement two entries can share one name and endpoint. Use `Identity` as the key. `Replaces` holds the identity of the voter whose vote the new member takes.

Later servers can report other states and roles. The client returns them as they are and sends no statement there.

### Change the members

These calls need ADMIN on `*` and run on the leader.

```go
group, err := client.LeaderReplicationGroup(ctx)
if err != nil {
	log.Fatal(err)
}
if _, err := client.TransferReplicationLeadership(ctx, "b"); err != nil {
	log.Fatal(err)
}
// d is a learner that has caught up. It takes the vote of a.
err = client.ReplaceReplicationGroupMember(ctx, "a", "d", chunkdb.AtConfiguration(group.ConfigurationIndex))
if err != nil {
	log.Fatal(err)
}
```

| Call | Effect |
|---|---|
| `AddReplicationGroupMember(ctx, id)` | Gives a learner a vote. |
| `RemoveReplicationGroupMember(ctx, id)` | Takes a voter or a learner out for good. |
| `ReplaceReplicationGroupMember(ctx, id, successor)` | Moves the vote to a learner. With an empty successor the leader admits the server that waits under the same ID. |
| `TransferReplicationLeadership(ctx, id)` | Lets the named voter lead and returns the new leader and its term. An empty ID lets the leader choose. |

`AtConfiguration(index)` makes a change only while the members are the ones that you have read. Otherwise the leader refuses it with `ReasonConfigurationChanged`.

| Reply | What to do |
|---|---|
| `ReasonLeaderRemoval` | Transfer the leadership, then repeat the change. |
| `ReasonWouldLoseQuorum`, `ReasonLearnerBehind`, `ReasonMembershipPending` | Wait until the voters are connected, the learner has caught up or the present change is complete. |
| `ReasonMemberAlive`, `ReasonNoReplacement`, `ReasonAmbiguousReplacement` | For a replacement under the same ID, stop the old server, start the new one, and stop a wrong one. |
| `ReasonTransferFailed` | The members did not change, and the member that answered leads. The message says why. If the old leader had to win an election again, leases and transactions from before can end with `stale_term`. Start them again. |
| `OUTCOME_UNKNOWN` with `StageReplicationMembership` | Look at `LeaderReplicationGroup`. A change with `AtConfiguration` can also be repeated: it does nothing twice. If the repeat answers `ReasonConfigurationChanged`, the first try or another change came through. Compare the `Identity` of the members with the ones that you read before, because a voter and its replacement share a `MemberID`. |
| `OUTCOME_UNKNOWN` with `StageReplicationTransfer`, or a lost reply | Repeat a transfer to a named member. It answers with the same result if that member leads already. Without a name each repeat moves the leadership again, so look first. |

A removed member cannot return. All [errors of the server](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/replication-group.md#membership-writes)

### Open a peer session

For peer access, configure a direct client with verified TLS and channel binding. `client.OpenReplicationPeer` opens a separate session that you must close. It does not use the user of the client: the members of a group log in as `chunkdb.peer`, a reserved name that is no user, with one secret for the whole group. Set `Secret` in `ReplicationPeerOptions` to the first line of the file that `--replication-peer-secret-file` names on the server. The secret gives access to all data of the group, so keep it as safe as the data.

Also set the group ID, the genesis, the member ID, identity and endpoint of the sender, and the identity of the receiver, all as `ShowReplicationGroup` reports them. Set `AdmittedIndex` for a sender that joined a running group, and `Learner` for one without a vote. The client verifies the receiver. A sender that the group has removed gets `AUTH_FAILED` with the reason `member_removed`.

`peer.Do(ctx, statement, params...)` sends one [peer statement](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/replication-group.md#peer-sessions) on that session and returns the raw reply. The session has no rights and runs only these statements and `PING`. Read all fragments of a snapshot on one session. After a disconnect, open a new peer.

## Connect to several addresses

For manual promotion, leave `Options.Group` nil. Use a comma-separated authority and select the table whose primary the client should find.

```text
chunks://app:password@db-a.example:4242,db-b.example,[2001:db8::1]:5151/terrain
```

Set endpoints directly with `Options{Addresses: []string{"db-a.example:4242", "db-b.example"}, Table: "terrain"}`.
`Addresses` replaces the URI's endpoints and is mutually exclusive with `Host` and `Port`. The URI still supplies credentials, the TLS scheme and the table unless the corresponding options override them. Each address defaults to port 4242. Put brackets around IPv6 addresses.
A single address uses the ordinary direct connection behavior, including when supplied through `Addresses`.

A client or pool with several addresses resolves one table. Set it in the URI path or through `Options.Table`. Typed reads and writes use that table, including when given an explicit name. Table and replication watches resolve their own table when named. Catalog watches use the configured table to choose the source directory. Raw `Do` statements and server-wide commands run on the selected server. Use a client for each independently promoted write target. Connect directly to a specific server for work such as creating the table or running `PROMOTE TABLE`.

Each discovery pass tries the addresses in list order. Every candidate uses the same TLS and login settings. TLS verifies the individual dial hostname unless `TLSServerName` overrides it. The client requires the `failover` capability and its HELLO replication map. It skips read-only servers and servers reporting only followers, then checks the named table with `DESCRIBE`, which requires READ on the table. When DESCRIBE reports a missing table or denies access, the client can use `SHOW STATUS` with MONITOR or ADMIN on `*`. The table must be a serving primary. A multi-address `WatchReplication` requires one of those discovery grants in addition to REPLICATION on `*`. A direct replication watch uses REPLICATION alone.

The client keeps a confirmed primary while it checks the remaining addresses. Two live, confirmed writable copies in one pass cause an error. If the first pass finds no stable primary, including when one confirmed candidate disconnects before another is confirmed, the client waits 50 ms and makes one fresh pass. Each socket and TLS handshake uses `ConnectTimeout`. Each login or discovery statement uses `CommandTimeout`, and the caller's context bounds the full discovery. Fence the former primary before promotion. HELLO and the table probes report local state, so an unreachable old primary must be fenced by the operator.

`Client.URI().Addresses()` gives the configured order. `ServerInfo().Address` gives the most recently selected endpoint. `ServerInfo().ReplicationRole` and `ReadOnly` report its HELLO values. `Status` exposes each inspected table's `Role` and `Epoch`.

After a lost connection or a write rejected with `INVALID_ARGUMENT reason=follower`, the next request rediscovers the primary and refreshes the schema cache. The rejected request returns the server's error. A sent write with a lost reply still reports `unknown_outcome`, including a pending pipelined write whose reply is lost when the client retires the follower connection. Neither error triggers a write replay.

Use a direct, single-address client for `IfVersion`, `Cancel`, and `KillConnection`, including the equivalent statements through `Do`. Obtain the version from the same table epoch or the connection ID from the same server process. The server compares these numbers without their source identity. For a write with `RETURNING`, a row-decoding error can accompany a confirmed `Applied` and `Version` in the result.

For a multi-address watch, `Next` can rediscover once per call after the connection is lost or the server ends a failed feed. Table watches resume with `AFTER` at the last completed position returned by `Next`. Process each event before calling `Next` again. Before the first event, a table watch uses your requested `After` position or, for a non-slot watch, the original start position. The server decides whether the old position is continuous across promotion. A [catalog watch](CATALOG.md) reconnects without `AFTER` and delivers a `ResyncEvent` before the new snapshot, even within the same epoch.

After a table `ResyncEvent`, keep consuming and buffering while you rebuild if your baseline needs it. Then close the watch and reopen it with `After` set to the rebuilt, applied position to restore automatic reconnect. Automatic reconnect stays disabled on the original watch. For a catalog watch, rebuild from the next snapshot on that stream. See [Rebuild after resync](https://github.com/chunkdb/chunkdb/blob/main/docs/FEED_RESUME.md#rebuild-after-resync).

A projected watch reattaches by matching the original column IDs to their current names in the same epoch. On every attachment, including a direct connection, the client checks the epoch and schema version with another DESCRIBE on the same endpoint. Allow a second connection for this check. A missing epoch or concurrent schema change stops attachment before delivery. After promotion, open a new projected watch with the desired columns as part of rebuilding.

Before any event arrives on a watch opened without `AFTER`, a slot watch uses the slot's saved position and a catalog watch requests its initial snapshot. Slot watches keep their slot and filters and reattach without takeover. A slot schema push can share a revision with a change and leaves the resume position at the previous completed event. Promotion carries no slots. An absent slot returns the server's error, and a slot that starts ahead of the consumer returns a rebuild error before delivering later events. After a successful `ReplaceAreas`, automatic resume uses the replacement areas once delivery reaches the transition position. An earlier disconnect returns an error because part of the old-area stream may be missing.

Use `Watch.Rejoin` on the original socket after a rebalance. After a disconnect outside a managed group, open a fresh [slot member watch](SLOTS.md#join-a-member-group) and account for the server's reservation window. Each watch receives its own assignment and generation.

## Timeouts and retries

- `NewClient` connects on its first request; `Connect` and `ConnectURI` connect immediately.
- ConnectTimeout bounds dialing and TLS; CommandTimeout bounds authentication, sending each statement and its reply.
- Both default to five seconds; negative values leave deadlines to the context.
- The server applies its own `--client-io-timeout-ms` limits. An incomplete parameter frame can receive `CodeProtocol` with reason `parameter_timeout` before closure. A stalled reply can close the connection partway through a response, including during a backup stream.
- A Client supports concurrent use; PipelineDepth defaults to one request at a time.
- After a transport failure the next ordinary request reconnects. The failed request is never replayed, except a write with [an ID](REQUEST_IDS.md) that allows it.
- Cancelling an in-flight request with no committed reply closes the connection. A reply the reader has committed takes precedence over a write failure or deadline.
- A request whose connection is lost, or whose deadline or context ends, after it was sent fails with `ErrConnection`, `ErrTLS` or `ErrTimeout` and `Error.RetryClass` `unknown_outcome`: it may have applied, so check before repeating it.
- Inside a transaction only COMMIT fails that way; the server rolls back the statements before it when the connection closes.
- Requests pipelined behind a recognized connection-closing reply fail with `ErrConnection` and no retry class because the server did not execute them. The client uses the reply code and structured reason, such as `INVALID_ARGUMENT reason=statement_parameter_limit` for an aggregate parameter limit. A successful self-KILL map carries `reason: "self_kill"`. An older self-KILL reply can be identified from its requested connection ID. If the server closes without a recognized terminal reply, sent requests whose replies are lost can report `unknown_outcome`. See [connection-closing replies](https://github.com/chunkdb/chunkdb/blob/main/docs/protocol/connection-closing-replies.md).

## TLS

`Options.TLS` also enables TLS; certificate verification is on, with TLS 1.2 as the minimum.
`CA`, `Cert`, and `Key` hold PEM bytes; `TLSServerName` sets the verified hostname and SNI.
Use `TLSInsecure` only for local testing.

Over TLS the client binds each login to its connection: `Options.ChannelBinding` is `ChannelBindingAuto` by default, which uses `tls-exporter` on TLS 1.3 and `tls-server-end-point` on TLS 1.2.
A bound login fails when something between the client and the server ends TLS, even when the client trusts that party's certificate.
A proxy that opens its own TLS connection to the server gets an error that matches `ErrAuth`, with `CodeAuthFailed` and `Metadata.Reason` `channel_binding`; a proxy that forwards plain TCP to the server gets `CodeInvalidArgument`.
Set `ChannelBindingOff` when TLS ends at a load balancer or proxy in front of the server.
Set `ChannelBindingRequire` to refuse, before connecting, a client without TLS or without a user.
On TLS 1.2 a server certificate signed with Ed25519 cannot be bound and the client fails with `ErrTLS`; use TLS 1.3 or turn channel binding off.
A server started with `--auth-channel-binding require` refuses an unbound login with `CodeAuthRequired` and reason `channel_binding`.

## Pooling

<!-- go-example: ExampleConnectPool -->
```go
pool, err := chunkdb.ConnectPool(ctx, chunkdb.PoolOptions{
	Options:        chunkdb.Options{URI: os.Getenv("CHUNKDB_URI")},
	MaxConnections: 2, MinConnections: 1,
})
if err != nil {
	log.Fatal(err)
}
defer pool.Close()
if err := pool.Ping(ctx); err != nil {
	log.Fatal(err)
}
fmt.Println("pool connected")
```

```output
pool connected
```

Pool mirrors statement methods and Transaction. `WithClient` holds one lease for several calls. Finish using the client before the callback returns.
Table changes through a pool wait for typed operations using a schema and invalidate affected cached schemas on every lease, including pending lookups. Coordinate changes made outside that pool with writers and refresh affected schemas with `Describe`.
AcquireTimeout bounds waiting for a lease; zero follows CommandTimeout, and a negative value leaves deadlines to the context.
Idle connections do not reserve server workers.

## Errors

| Sentinel | Meaning |
|---|---|
| `ErrConnection`, `ErrTimeout`, `ErrTLS` | Transport, deadline, or TLS failure. |
| `ErrAuth`, `ErrPermissionDenied` | Login or required rights failed; these also match `ErrServer`. |
| `ErrVersionMismatch`, `ErrSchemaMismatch`, `ErrConflict` | Conditional write, encoded schema, or transaction conflict. |
| `ErrAreaCacheLimit` | The chunks of an [area subscription](AREA_SUBSCRIPTIONS.md#memory) exceed `MaxCacheBytes`. |
| `ErrProtocol` | Invalid client input or malformed server reply. |
| `ErrServer`, `ErrClosed` | Server rejection or a closed client. |

Use `errors.Is` for classification and `errors.As` for typed details.
`IsCode(err, code)` tests a server code, such as `CodeNoTable`; every server code has a `Code...` constant and a retry class.
`Error` carries Phase, Command, ServerCode, and ServerMessage; specialized errors add structured fields.
`MigrationError` wraps the failed step's cause.
Common first-run errors end with a next step: the URI form, `chunk://` versus `chunks://`, `Describe` for an unknown column, or the range of a column type.
A table hidden by permissions returns `CodeNoTable`.
`PermissionDeniedError` reports the server's `right` and `table` fields when supplied and valid. A missing or malformed scope leaves the typed fields empty. The original diagnostic and structured keys remain available on `Error`.

## Session negotiation

Set `Options.SessionOptions` to a map of HELLO options.
Names are case-insensitive; duplicate normalized names are rejected.
`client_name` takes UTF-8 text, `statement_timeout_ms` takes an integer from 0 through 86400000, and `default_tag` takes at most 256 bytes.
Omit the timeout to inherit the server default; explicit zero disables the server statement deadline.
The statement deadline is separate from the client's transport deadline.
The client copies the map and byte values before connecting.

`ServerInfo` exposes ConnectionID, Features, Options, NotApplied, IdleTimeoutMS and Limits.
Use `info.Supports("read_metadata")` to check a capability.
New capability names remain visible through `Features` and `Supports`.
A reported limit does not imply that its feature is available.
The `statement_timeout` feature advertises server deadline support, and effective milliseconds appear in Options.
With `write_tags` enabled in the data directory, `Options["default_tag"]` reports the applied bulk value, including an explicitly empty tag. Before activation, that option appears in `NotApplied` with reason `feature_disabled`. Reconnect after activation to apply it. Unknown options use `unknown_option`.

`Client.ShowConnections` returns IDs, nullable user and statement text, peer addresses and state for visible live connections.
`ConnectionInfo.Progress` counts the files and bytes copied by `RestoreTable` or sent by `BackupStream`. It is nil when the server reports no progress.
`Client.Cancel(ctx, id)` cancels a target's current statement; false includes idle statements and work past its decision boundary.
`Client.KillConnection(ctx, id)` closes the target safely; killing the calling connection is acknowledged before it closes.
IDs are exact uint64 values and are not reused during a server run.
The current user can control connections belonging to the same live user identity; ADMIN on `*` also permits other connections, and MONITOR lists every connection.
Check `info.Supports("connection_controls")` before using these methods against a server without the capability.
The pool exposes all three methods; use `WithClient` when actions must originate from one specific connection.
Control an in-flight request from a separate client connection; pooled controls require an available lease and follow the leased client's request ordering.
`CANCELLED` and `TIMEOUT` with `applied=false` report that the statement did not apply.
`RATE_LIMITED` names `max_connections`, `statements_per_sec` or `auth_ban` (repeated failed logins from the address) in its reason and includes `retry_after_ms`.

`Error.ServerKeys` preserves structured keys, including unknown keys and opaque malformed escapes.
`Error.Metadata.LoginReason` gives the underlying diagnosis for `auth_failure_limit`. `SlotReason` gives the known loss cause for `slot_watch_failed`, such as `ReasonSlotDropped` for a slot dropped during its watch. `IsReason(err, reason)` checks both fields.
`Error.Metadata` exposes checked numeric fields; `Error.RetryClass` depends only on ServerCode, except `unknown_outcome` on a lost reply.
The classes are `reread`, `rerun`, `backoff`, `unknown_outcome`, and `fatal`.
`CodeDiskFull` has class `backoff`. For `min_free_disk`, metadata reports `Available` and `Limit`. For `max_disk_bytes`, it reports `Table`, `Used` and `Limit`. Both limits refuse the request before changes. A filesystem refusal has reason `disk_full`. For a catalog change, this can follow publication, so check the catalog before retrying. A failed durability barrier can return `CodeOutcomeUnknown` with `Metadata.Stage` set to `barrier_sync` and the affected `Metadata.Table` when supplied.
Unknown codes are fatal; never replay a write without [an ID](REQUEST_IDS.md) blindly after `OUTCOME_UNKNOWN`.

`Client.Do` and `Pool.Do` reject transaction controls, WATCH, ACK, UNWATCH and replication peer commands, including inside `WithClient`. Use `Transaction`, the watch methods or `OpenReplicationPeer` for these sessions.
`Do` requires one parameter frame per lexical `$digits` occurrence outside quoted text.
Valid unique contiguous parameters still bind by numeric index, including when `$2` precedes `$1`.
`Reply.BigInt` preserves RESP3 big numbers exactly; Int64 and Uint64 report whether the value fits.

`Reply`, `ReplyKind`, and `MapEntry` are aliases for types defined in the internal wire package. Their defining package changes in reflection and in the default `encoding/gob` registration name. To read interface values written with the old value-type registration, register the old name in place of `gob.Register` before encoding or decoding.

```go
gob.RegisterName("github.com/chunkdb/chunkdb-go/v2.Reply", chunkdb.Reply{})
```

For `ReplyKind` or `MapEntry` values stored in interfaces, use the same import path with the corresponding type name.
