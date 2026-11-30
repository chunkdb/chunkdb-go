package chunkdb_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationFoundationChunksDeliveryAck(t *testing.T) {
	for _, tls := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "tls"}[tls], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			// Keep periodic progress outside this bounded delivery-gate test.
			c := testclient.NativeFeed(t, ctx, "..", tls, "--feed-progress-ms", "60000")
			if err := c.CreateSlotWithOptions(ctx, "feed", "consumer", chunkdb.SlotOptions{Chunks: true}); err != nil {
				t.Fatal(err)
			}
			w, err := c.Watch(ctx, "feed", chunkdb.WatchOptions{Slot: "consumer"})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			schema, err := c.Describe(ctx, "feed")
			if err != nil {
				t.Fatal(err)
			}
			chunk := chunkdb.NewChunk(schema)
			for y := 0; y < 2; y++ {
				for x := 0; x < 2; x++ {
					chunk.SetBlock(x, y, chunkdb.Record{"v": uint64(300 + y*2 + x), "label": "complete"})
				}
			}
			revision, err := c.SetChunk(ctx, "feed", 0, 0, chunk)
			if err != nil {
				t.Fatal(err)
			}
			relayDone := chunkdb.RelayPendingChunksForTest(t, ctx, w, revision)
			defer func() { cancel(); <-relayDone }()
			event := testclient.NativeMutation(t, ctx, w, "chunks", revision, w.Start()).(*chunkdb.ChunksEvent)
			<-relayDone // The original complete reply crossed Next's input gate.
			if len(event.Chunks) != 1 || event.Txn != nil || event.Tag != nil || event.User == nil || *event.User != integration.Admin {
				t.Fatal("native CHUNKS envelope", event)
			}
			frame := event.Chunks[0]
			if frame.CX != 0 || frame.CY != 0 || frame.CZ != nil || frame.Version != revision || frame.Form == nil {
				t.Fatal("native CHUNKS frame", frame)
			}
			decoded, err := chunkdb.DecodeChunk(schema, frame.Form)
			if err != nil || decoded.Version != revision || decoded.SchemaVersion != schema.Version {
				t.Fatal("native CHUNKS complete form", decoded, err)
			}
			for y := 0; y < 2; y++ {
				for x := 0; x < 2; x++ {
					if !reflect.DeepEqual(decoded.Block(x, y), chunk.Block(x, y)) {
						t.Fatalf("native CHUNKS block (%d,%d): %v", x, y, decoded.Block(x, y))
					}
				}
			}
			if err := w.Ack(ctx, revision); err != nil {
				t.Fatal("application-delivered native CHUNKS ACK", err)
			}
			if err := w.Close(); err != nil {
				t.Fatal("persist native CHUNKS ACK through Close", err)
			}
			if got := testclient.NativeSlotPosition(t, ctx, c); got != event.Position {
				t.Fatal("native CHUNKS ACK persistence", got, event.Position)
			}
		})
	}
}
