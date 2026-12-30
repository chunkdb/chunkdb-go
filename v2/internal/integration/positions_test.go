package integration_test

import (
	"testing"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

// A standalone server accepts the session mode and AFTER LATEST, reports no
// position and belongs to no group.
func TestIntegrationReadPositions(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	if !testclient.Connect(t, server, nil).ServerInfo().Supports("read_positions") {
		t.Skip("the server has no read positions")
	}
	client := testclient.Connect(t, server, func(opts *chunkdb.Options) { opts.ReadOwnWrites = true })
	ctx := t.Context()
	createTable(t, client, "a", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	if _, err := client.SetBlock(ctx, "a", 0, 0, chunkdb.Record{"n": 5}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		read func() (chunkdb.Record, error)
	}{
		{"own writes", func() (chunkdb.Record, error) { return client.GetBlock(ctx, "a", 0, 0) }},
		{"latest", func() (chunkdb.Record, error) { return client.GetBlock(chunkdb.AfterLatest(ctx), "a", 0, 0) }},
		{"transaction", func() (record chunkdb.Record, err error) {
			_, err = client.Transaction(chunkdb.AfterLatest(ctx), func(tx *chunkdb.Tx) error {
				record, err = tx.GetBlock(ctx, "a", 0, 0)
				return err
			}, chunkdb.TxReadOnly())
			return record, err
		}},
	} {
		if record, err := tc.read(); err != nil || record["n"] != uint64(5) {
			t.Fatal(tc.name, record, err)
		}
	}
	if position := client.ReadPosition(); position != (chunkdb.ReadPosition{}) {
		t.Fatal(position)
	}
	foreign := chunkdb.AfterPosition(ctx, "1:0123456789abcdef0123456789abcdef:1:7")
	if _, err := client.GetBlock(foreign, "a", 0, 0); !chunkdb.IsReason(err, chunkdb.ReasonPositionGroup) {
		t.Fatal(err)
	}
	// The refusals leave the connection open, as does a text of another form.
	if err := client.Ping(chunkdb.AfterPosition(ctx, "2:later")); !chunkdb.IsReason(err, chunkdb.ReasonPositionVersion) {
		t.Fatal(err)
	}
	if _, err := client.Do(ctx, "AFTER LATEST WITHIN 0 GET CHUNK 0 0 FROM a"); err != nil {
		t.Fatal(err)
	}
}
