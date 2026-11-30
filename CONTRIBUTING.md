# Contributing

Use the [organization contribution guide](https://github.com/chunkdb/.github/blob/main/CONTRIBUTING.md) for reporting issues and proposing changes.

## Package layout

- Extend the subject file a feature belongs to.
- Add a file in the package directory only for a new subject.
- Add nothing to the repository root.

## Release tags

Tag the repository commit containing `v2/go.mod` with a tag such as `v2.0.0`. Go uses that repository-level tag for `github.com/chunkdb/chunkdb-go/v2`.

## Local checks

Use the Go toolchain declared in `v2/go.mod`.
Run these checks from the module directory:

```bash
cd v2
gofmt -l .
go vet ./...
go test -race ./...
go build ./...
```

`gofmt -l .` must print no paths.
Public API tests live in `v2/tests`, and the real-server suite lives in `v2/internal/integration`.
Reference examples stay in `v2/example_test.go` so Go associates them with the documented package.
The module package also runs real-server cases that exercise private TLS and watch state.
Server-backed cases skip when no server binary is found.
To include them, build the server with TLS support and set `CHUNKDB_SERVER_BIN` to its absolute path:

```bash
CHUNKDB_SERVER_BIN=/path/to/chunkdb/build/chunkdb_server go test -race -count=1 . ./internal/integration
```

Update exported doc comments and the relevant guide in `docs/` when public behavior changes.
