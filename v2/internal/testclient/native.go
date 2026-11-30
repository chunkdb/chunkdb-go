package testclient

import (
	"context"
	"testing"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
)

func NativeFeed(t *testing.T, ctx context.Context, repoRoot string, tls bool, args ...string) *chunkdb.Client {
	t.Helper()
	s := integration.StartServer(t, repoRoot, integration.ServerConfig{TLS: tls, Workers: 4, Args: args})
	c := Connect(t, s, func(o *chunkdb.Options) {
		if tls {
			o.CA = s.CAPEM
		}
	})
	for _, feature := range []string{"protocol_foundation", "feed_progress", "slot_filters"} {
		if !c.ServerInfo().Supports(feature) {
			t.Fatalf("native feed requires negotiated feature %s", feature)
		}
	}
	if err := c.CreateTable(ctx, "feed", chunkdb.TableSpec{
		Columns:    []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeUint(9)}, {Name: "label", Type: chunkdb.TypeText(16), Null: true}},
		ChunkWidth: 2, ChunkHeight: 2,
	}); err != nil {
		t.Fatal("create native feed table", err)
	}
	return c
}

func NativeSlotPosition(t *testing.T, ctx context.Context, c *chunkdb.Client) chunkdb.Position {
	t.Helper()
	slots, err := c.Slots(ctx, "feed")
	if err != nil || len(slots) != 1 || slots[0].Name != "consumer" || slots[0].Lost {
		t.Fatal("native consumer slot position", slots, err)
	}
	return chunkdb.Position{Epoch: slots[0].Epoch, Revision: slots[0].Acked}
}

func NativeMutation(t *testing.T, ctx context.Context, w *chunkdb.Watch, kind string, revision uint64, from chunkdb.Position) chunkdb.Event {
	t.Helper()
	event, err := WaitEvent(ctx, w.Next, from, kind, revision, 1)
	if err != nil {
		t.Fatal("native mutation delivery", err)
	}
	return event
}
