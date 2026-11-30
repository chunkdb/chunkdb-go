package integration_test

import (
	"errors"
	"math"
	"testing"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationTypedBlocks(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)

	full := chunkdb.Record{
		"id": uint64(math.MaxUint64), "small": uint64(7), "temp": int64(math.MinInt64), "solid": true,
		"h": float32(-0.1), "d": math.Inf(-1), "mask": mustBits(t, "1000000001"),
		"name": "it's\r\nünïcode", "blob": []byte{0, '\r', '\n', 0, 0xff},
	}
	version, err := client.SetBlock(ctx, "", -5, 9, full)
	if err != nil || version == 0 {
		t.Fatalf("SetBlock: %d, %v", version, err)
	}
	got, err := client.GetBlock(ctx, "", -5, 9)
	if err != nil || !sameRecord(got, full) {
		t.Fatalf("GetBlock: got %v, %v; want %v", got, err, full)
	}

	// A new block takes defaults, NULL, or zero for the columns not given.
	if _, err := client.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 1, "d": math.NaN()}); err != nil {
		t.Fatalf("SetBlock: %v", err)
	}
	got, err = client.GetBlock(ctx, "", 0, 0)
	want := chunkdb.Record{
		"id": uint64(1), "small": uint64(5), "temp": nil, "solid": false, "h": float32(1.5), "d": math.NaN(),
		"mask": nil, "name": nil, "blob": []byte{},
	}
	if err != nil || !sameRecord(got, want) {
		t.Fatalf("GetBlock: got %v, %v; want %v", got, err, want)
	}

	// NULL and empty values travel as parameters.
	if _, err := client.SetBlock(ctx, "", 0, 0, chunkdb.Record{"temp": nil, "name": "", "blob": []byte{}, "mask": nil}); err != nil {
		t.Fatalf("SetBlock: %v", err)
	}
	got, err = client.GetBlock(ctx, "", 0, 0, "name", "temp", "blob")
	if err != nil || !sameRecord(got, chunkdb.Record{"name": "", "temp": nil, "blob": []byte{}}) {
		t.Fatalf("GetBlock: got %v, %v", got, err)
	}

	// A REQUIRED column must be given for a new block.
	if _, err := client.SetBlock(ctx, "", 1, 0, chunkdb.Record{"small": 1}); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
		t.Fatalf("got %v, want INVALID_ARGUMENT", err)
	}
	// A value the column cannot take fails before it is sent.
	if _, err := client.SetBlock(ctx, "", 1, 0, chunkdb.Record{"id": 1, "small": 8}); !errors.Is(err, chunkdb.ErrProtocol) {
		t.Fatalf("got %v, want a request error", err)
	}

	deleted, err := client.DeleteBlock(ctx, "", 0, 0)
	if err != nil || deleted == version {
		t.Fatalf("DeleteBlock: %d, %v", deleted, err)
	}
	if got, err := client.GetBlock(ctx, "", 0, 0); err != nil || got != nil {
		t.Fatalf("got %v, %v; want an absent block", got, err)
	}
	if got, err := client.GetBlock(ctx, "", 1000, -1000); err != nil || got != nil {
		t.Fatalf("got %v, %v; want an absent block", got, err)
	}
}
