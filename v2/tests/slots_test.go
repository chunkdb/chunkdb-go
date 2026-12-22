package chunkdb_test

import (
	"errors"
	"net"
	"slices"
	"strings"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestSlotPartitionsWire(t *testing.T) {
	partition := func(id, acked int64, attached bool, peer, age string) string {
		return testfixture.RespMap("partition", testfixture.RespInt(id), "acked", testfixture.RespInt(acked),
			"attached", testfixture.RespBool(attached), "peer", peer, "last_ack_ms", age)
	}
	filters := testfixture.RespMap("area", testfixture.RespNull, "areas", testfixture.RespNull,
		"column_ids", testfixture.RespNull, "columns", testfixture.RespNull, "no_before", testfixture.RespBool(false), "chunks", testfixture.RespBool(false),
		"channels", testfixture.RespArray(testfixture.RespBulk("_alerts"), testfixture.RespBulk("world.changes")))
	slot := testfixture.RespMap("table", testfixture.RespBulk("world"), "name", testfixture.RespBulk("workers"),
		"epoch", testfixture.RespBulk(testfixture.WatchEpoch), "acked", testfixture.RespInt(9), "revision", testfixture.RespInt(14),
		"lag_revisions", testfixture.RespInt(5), "retained_bytes", testfixture.RespInt(120), "attached", testfixture.RespBool(true),
		"peer", testfixture.RespBulk("127.0.0.1:51234"), "last_ack_ms", testfixture.RespInt(0),
		"lost", testfixture.RespBool(false), "lost_reason", testfixture.RespNull, "filters", filters, "owner", testfixture.RespNull,
		"partitions", testfixture.RespArray(
			partition(0, 11, true, testfixture.RespBulk("127.0.0.1:51234"), testfixture.RespInt(0)),
			partition(1, 9, false, testfixture.RespNull, testfixture.RespNull),
		))
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch routing.Command(line) {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "slot_partitions", "watch_channel"))
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		case "SHOW SLOTS":
			fakeserver.WriteRaw(conn, testfixture.RespArray(slot))
		case "WATCH":
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(9))+
				testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(14)))
		case "CREATE SLOT", "UNWATCH":
			fakeserver.WriteSimple(conn, "OK")
		}
	})
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	channels := []string{"world.changes", "_alerts", "world.changes"}
	if err := c.CreateSlotWithOptions(ctx, "world", "workers", SlotOptions{IfNotExists: true, Partitions: 2, Channels: channels}); err != nil ||
		server.LastCommand(t) != "CREATE SLOT IF NOT EXISTS 'workers' ON world CHANNEL 'world.changes', '_alerts', 'world.changes' PARTITIONS 2" {
		t.Fatal(err, server.Commands())
	}
	slots, err := c.Slots(ctx, "world")
	if err != nil || len(slots) != 1 || slots[0].Acked != 9 || len(slots[0].Partitions) != 2 ||
		slots[0].Filters == nil || !slices.Equal(slots[0].Filters.Channels, []string{"_alerts", "world.changes"}) {
		t.Fatal(slots, err)
	}
	p0, p1 := slots[0].Partitions[0], slots[0].Partitions[1]
	if p0.Partition != 0 || p0.Acked != 11 || !p0.Attached || p0.Peer == nil || *p0.Peer != "127.0.0.1:51234" ||
		p0.LastAckMS == nil || *p0.LastAckMS != 0 || p1 != (SlotPartition{Partition: 1, Acked: 9}) {
		t.Fatal(p0, p1)
	}
	w, err := c.Watch(ctx, "world", WatchOptions{Slot: "workers", Partitions: []int{1, 0}, Takeover: true, Channels: channels})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if server.LastCommand(t) != "WATCH world SLOT 'workers' PARTITION 1, 0 CHANNEL 'world.changes', '_alerts', 'world.changes' TAKEOVER" || w.Start().Revision != 9 {
		t.Fatal(server.Commands(), w.Start())
	}
	if e := nextWatch(t, w).(*ProgressEvent); e.Position.Revision != 14 {
		t.Fatal(e)
	}
	if err := w.Ack(ctx, 14); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(server.Commands(), "ACK 14") {
		t.Fatal(server.Commands())
	}
	for _, test := range []struct {
		revision uint64
		want     string
	}{{8, "slot starts"}, {9, "slot partition 0 starts"}} {
		after := &Position{Epoch: testfixture.WatchEpoch, Revision: test.revision}
		w, err := c.Watch(ctx, "world", WatchOptions{Slot: "workers", Partitions: []int{0, 1}, Channels: channels, After: after})
		if w != nil || !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), test.want) {
			t.Fatalf("slot start after %v: %v, %v", after, w, err)
		}
	}
}

func TestSlotEpochGuardsWire(t *testing.T) {
	epoch := " IF EPOCH '" + testfixture.WatchEpoch + "'"
	create := "CREATE SLOT IF NOT EXISTS 'consumer' ON world" + epoch + " NO BEFORE"
	drop := "DROP SLOT IF EXISTS 'consumer' ON world" + epoch
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, c net.Conn, line string) {
		switch line {
		case create:
			fakeserver.WriteSimple(c, "OK")
		case drop:
			fakeserver.WriteRaw(c, "-ERR INVALID_ARGUMENT reason=invalid_argument slot table epoch does not match IF EPOCH\r\n")
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(c, "unexpected")
		}
	}))
	c := newTestClient(t, s, nil)
	if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", SlotOptions{IfNotExists: true, IfEpoch: testfixture.WatchEpoch, NoBefore: true}); err != nil {
		t.Fatal(err)
	}
	if err := c.DropSlotWithOptions(t.Context(), "world", "consumer", DropSlotOptions{IfExists: true, IfEpoch: testfixture.WatchEpoch}); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	}
}
