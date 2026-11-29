package chunkdb_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestWatchWaitInterleavedProgress(t *testing.T) {
	columns := []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}
	progress := testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(10))
	schema := testfixture.WatchSchemaPush(testfixture.WatchEpoch, 11, 1, columns...)
	for _, frames := range []string{progress + schema + progress, schema + progress} {
		_, w := chunkdb.FakeWatchForTest(t, frames+testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(7))), columns)
		event := testclient.NextExpected(t, w, "change", 11, 1)
		change := event.(*chunkdb.ChangeEvent)
		if len(change.Blocks) != 1 || change.Blocks[0].After["v"] != uint64(7) {
			t.Fatal(change)
		}
	}
}

func TestWatchWaitRejectsUnexpectedEvents(t *testing.T) {
	for _, event := range []chunkdb.Event{
		&chunkdb.ProgressEvent{Position: chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 9}},
		&chunkdb.ProgressEvent{Position: chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 11}},
		&chunkdb.ProgressEvent{Position: chunkdb.Position{Epoch: strings.Repeat("f", 32), Revision: 10}},
		&chunkdb.SchemaEvent{Position: chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 11}, Version: 2},
		&chunkdb.ResyncEvent{Position: chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 11}},
		&chunkdb.CatalogEvent{Position: chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 11}},
		&chunkdb.ChangeEvent{Position: chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 12}, SchemaVersion: 1},
	} {
		t.Run(fmt.Sprintf("%T/%v", event, event.GetPosition()), func(t *testing.T) {
			_, err := testclient.WaitEvent(t.Context(), func(context.Context) (chunkdb.Event, error) { return event, nil }, chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 10}, "change", 11, 1)
			if err == nil {
				t.Fatal("unexpected event was accepted", event)
			}
		})
	}
}

func TestWatchWaitContextBoundsProgress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	deadline, _ := ctx.Deadline()
	calls := 0
	_, err := testclient.WaitEvent(ctx, func(supplied context.Context) (chunkdb.Event, error) {
		calls++
		got, ok := supplied.Deadline()
		if supplied != ctx || !ok || got != deadline {
			t.Fatal("progress renewed the supplied context/deadline")
		}
		if calls == 2 {
			cancel() // An explicit signal, rather than waiting on a timer or sleeping.
		}
		return &chunkdb.ProgressEvent{Position: chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 10}}, nil
	}, chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 10}, "change", 11, 1)
	if calls != 2 || !errors.Is(err, chunkdb.ErrTimeout) || !errors.Is(err, context.Canceled) {
		t.Fatal(calls, err)
	}
	expired, stop := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer stop()
	_, err = testclient.WaitEvent(expired, func(context.Context) (chunkdb.Event, error) {
		t.Fatal("expired wait attempted another read")
		return nil, nil
	}, chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 10}, "change", 11, 1)
	if !errors.Is(err, chunkdb.ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("expired wait lost the deadline error", err)
	}
	_, w := chunkdb.FakeWatchForTest(t, "", []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)})
	if _, err := testclient.WaitEvent(ctx, w.Next, w.Start(), "change", 11, 1); !errors.Is(err, chunkdb.ErrTimeout) {
		t.Fatal("cancelled wait did not stop", err)
	}
}

func TestWatchWaitSchemaAndResync(t *testing.T) {
	columns := []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}
	progress := testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(10))
	schema := testfixture.WatchSchemaPush(testfixture.WatchEpoch, 11, 1, columns...)
	_, w := chunkdb.FakeWatchForTest(t, progress+schema+progress+testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(7))), columns)
	if e := testclient.NextExpected(t, w, "schema", 11, 1).(*chunkdb.SchemaEvent); e.Version != 1 {
		t.Fatal(e)
	}
	// Schema at 11 did not deliver a mutation: progress 10 is still valid.
	if e := testclient.NextExpected(t, w, "change", 11, 1).(*chunkdb.ChangeEvent); e.Blocks[0].After["v"] != uint64(7) {
		t.Fatal(e)
	}
	_, resumed := chunkdb.FakeWatchForTest(t, progress+testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespNull, testfixture.RespNull), columns)
	if e := testclient.NextExpected(t, resumed, "resync", 12, 1).(*chunkdb.ResyncEvent); e.Position.Revision != 12 {
		t.Fatal(e)
	}
}

func TestWatchWaitMalformedProgress(t *testing.T) {
	columns := []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}
	for _, revision := range []string{testfixture.RespBulk("10"), "(18446744073709551616\r\n"} {
		_, w := chunkdb.FakeWatchForTest(t, testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), revision), columns)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		_, err := testclient.WaitEvent(ctx, w.Next, w.Start(), "change", 11, 1)
		cancel()
		if !errors.Is(err, chunkdb.ErrProtocol) {
			t.Fatal("malformed progress did not fail decoding", err)
		}
	}
}

func TestIntegrationFoundationChunksDeliveryAck(t *testing.T) {
	for _, tls := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "tls"}[tls], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			// Keep periodic progress outside this bounded delivery-gate test.
			c := testclient.NativeFeed(t, ctx, ".", tls, "--feed-progress-ms", "60000")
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
