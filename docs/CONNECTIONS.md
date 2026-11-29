# Connect to a server

Connect with the URI printed or configured for your server.
Set `CHUNKDB_URI`, then use a `ctx` from `context.WithTimeout` in these snippets.
Imports are in the [checked examples](../example_test.go).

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

## Timeouts and retries

- `NewClient` connects on its first request; `Connect` and `ConnectURI` connect immediately.
- ConnectTimeout bounds dialing and TLS; CommandTimeout bounds authentication, sending each statement and its reply.
- Both default to five seconds; negative values leave deadlines to the context.
- The server applies its own `--client-io-timeout-ms` limits. An incomplete parameter frame can receive `CodeProtocol` with reason `protocol` before closure. A stalled reply can close the connection partway through a response, including during a backup stream.
- A Client supports concurrent use; PipelineDepth defaults to one request at a time.
- Failed requests are never replayed; the next ordinary request reconnects after transport failure.
- Cancelling an in-flight request with no committed reply closes the connection. A reply the reader has committed takes precedence over a write failure or deadline.
- A request whose connection is lost, or whose deadline or context ends, after it was sent fails with `ErrConnection`, `ErrTLS` or `ErrTimeout` and `Error.RetryClass` `unknown_outcome`: it may have applied, so check before repeating it.
- Inside a transaction only COMMIT fails that way; the server rolls back the statements before it when the connection closes.
- Requests pipelined behind a recognized connection-closing reply fail with `ErrConnection` and no retry class because the server did not execute them. The client recognizes the server's connection-closing codes and reason keys. A successful KILL CONNECTION targeting the negotiated connection ID also retires the socket. For older protocol 3 servers, the client recognizes framing errors and the aggregate parameter limit diagnostic with a missing or generic reason. If a server closes without a recognized terminal reply, sent requests whose replies are lost can report `unknown_outcome`. See [connection-closing replies](https://github.com/chunkdb/chunkdb/blob/main/docs/PROTOCOL.md#connection-closing-replies).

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

Pool mirrors statement methods and Transaction; `WithClient` holds one lease for several calls.
AcquireTimeout bounds waiting for a lease; zero follows CommandTimeout, and a negative value leaves deadlines to the context.
Idle connections do not reserve server workers.

## Errors

| Sentinel | Meaning |
|---|---|
| `ErrConnection`, `ErrTimeout`, `ErrTLS` | Transport, deadline, or TLS failure. |
| `ErrAuth`, `ErrPermissionDenied` | Login or required rights failed; these also match `ErrServer`. |
| `ErrVersionMismatch`, `ErrSchemaMismatch`, `ErrConflict` | Conditional write, encoded schema, or transaction conflict. |
| `ErrProtocol` | Invalid client input or malformed server reply. |
| `ErrServer`, `ErrClosed` | Server rejection or a closed client. |

Use `errors.Is` for classification and `errors.As` for typed details.
`IsCode(err, code)` tests a server code, such as `CodeNoTable`; every server code has a `Code...` constant and a retry class.
`Error` carries Phase, Command, ServerCode, and ServerMessage; specialized errors add structured fields.
`MigrationError` wraps the failed step's cause.
Common first-run errors end with a next step: the URI form, `chunk://` versus `chunks://`, `Describe` for an unknown column, or the range of a column type.
A table hidden by permissions returns `CodeNoTable`.
`PermissionDeniedError` reports the server's `right` and `table` fields when supplied. For older servers it recognizes simple grant diagnostics. Malformed scope and more complex legacy diagnostics leave the scope fields empty. The original diagnostic and structured keys remain available on `Error`.

## Session negotiation

Set `Options.SessionOptions` to a map of HELLO options.
Names are case-insensitive; duplicate normalized names are rejected.
`client_name` takes UTF-8 text, `statement_timeout_ms` takes an integer from 0 through 86400000, and `default_tag` takes at most 256 bytes.
Omit the timeout to inherit the server default; explicit zero disables the server statement deadline.
The statement deadline is separate from the client's transport deadline.
The client copies the map and byte values before connecting.

`ServerInfo` exposes ConnectionID, Features, Options, NotApplied, IdleTimeoutMS and Limits.
Use `info.Supports("read_metadata")` to check a capability.
A reported limit does not imply that its feature is available.
The `statement_timeout` feature advertises server deadline support, and effective milliseconds appear in Options.
Options not implemented by the server appear in NotApplied with `implementation_pending`; unknown options use `unknown_option`.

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
`Error.Metadata` exposes checked numeric fields; `Error.RetryClass` depends only on ServerCode, except `unknown_outcome` on a lost reply.
The classes are `reread`, `rerun`, `backoff`, `unknown_outcome`, and `fatal`.
`CodeDiskFull` has class `backoff`. For `min_free_disk`, metadata reports `Available` and `Limit`. For `max_disk_bytes`, it reports `Table`, `Used` and `Limit`. Both limits refuse the request before changes. A filesystem refusal has reason `disk_full`. For a catalog change, this can follow publication, so check the catalog before retrying. A failed durability barrier can return `CodeOutcomeUnknown` with `Metadata.Stage` set to `barrier_sync` and the affected `Metadata.Table` when supplied.
Unknown codes are fatal; never replay a write blindly after `OUTCOME_UNKNOWN`.

`Do` requires one parameter frame per lexical `$digits` occurrence outside quoted text.
Valid unique contiguous parameters still bind by numeric index, including when `$2` precedes `$1`.
`Reply.BigInt` preserves RESP3 big numbers exactly; Int64 and Uint64 report whether the value fits.
