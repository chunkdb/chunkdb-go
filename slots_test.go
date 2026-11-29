package chunkdb

import (
	"errors"
	"net"
	"slices"
	"strings"
	"testing"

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
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch commandOf(line) {
		case "HELLO":
			writeRaw(conn, helloReplyWith(testfixture.RespNull, "slot_partitions", "watch_channel"))
		case "DESCRIBE":
			writeRaw(conn, describeReply("world", 1, worldColumns))
		case "SHOW SLOTS":
			writeRaw(conn, testfixture.RespArray(slot))
		case "WATCH":
			writeRaw(conn, watchStartReply(testfixture.WatchEpoch, testfixture.RespInt(9))+
				testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(14)))
		case "CREATE SLOT", "UNWATCH":
			writeSimple(conn, "OK")
		}
	})
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	channels := []string{"world.changes", "_alerts", "world.changes"}
	if err := c.CreateSlotWithOptions(ctx, "world", "workers", SlotOptions{IfNotExists: true, Partitions: 2, Channels: channels}); err != nil ||
		server.lastCommand(t) != "CREATE SLOT IF NOT EXISTS 'workers' ON world CHANNEL 'world.changes', '_alerts', 'world.changes' PARTITIONS 2" {
		t.Fatal(err, server.commands())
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
	if server.lastCommand(t) != "WATCH world SLOT 'workers' PARTITION 1, 0 CHANNEL 'world.changes', '_alerts', 'world.changes' TAKEOVER" || w.Start().Revision != 9 {
		t.Fatal(server.commands(), w.Start())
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
	if !slices.Contains(server.commands(), "ACK 14") {
		t.Fatal(server.commands())
	}
}

func TestSlotPartitionValidation(t *testing.T) {
	server := newFakeServer(t, respondWith("+OK\r\n"))
	c := newTestClient(t, server, nil)
	for _, opts := range []WatchOptions{
		{Partitions: []int{0}},
		{Slot: "workers", Partitions: []int{-1}},
		{Slot: "workers", Partitions: []int{256}},
		{Slot: "workers", Partitions: []int{0, 0}},
	} {
		if _, err := c.Watch(t.Context(), "world", opts); !errors.Is(err, ErrProtocol) {
			t.Fatal(opts, err)
		}
	}
	for _, count := range []int{-1, 257} {
		if err := c.CreateSlotWithOptions(t.Context(), "world", "workers", SlotOptions{Partitions: count}); !errors.Is(err, ErrProtocol) {
			t.Fatal(count, err)
		}
	}
	if !slices.Equal(server.commands(), []string{"HELLO 3"}) {
		t.Fatal(server.commands())
	}
	bad := testfixture.RespArray(testfixture.RespMap("partition", testfixture.RespInt(0), "acked", testfixture.RespInt(7),
		"attached", testfixture.RespBool(false), "peer", testfixture.RespNull, "last_ack_ms", testfixture.RespBulk("invalid")))
	if _, err := parseSlotPartitions(readOne(t, bad)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestWatchAndSlotChannelValidation(t *testing.T) {
	server := newFakeServer(t, respondWith("+OK\r\n"))
	c := newTestClient(t, server, nil)
	many := make([]string, 65)
	for i := range many {
		many[i] = "events"
	}
	for _, channels := range [][]string{{""}, {"9events"}, {"Events"}, {"bad'channel"}, {strings.Repeat("a", 64)}, many} {
		if _, err := c.Watch(t.Context(), "world", WatchOptions{Channels: channels}); !errors.Is(err, ErrProtocol) {
			t.Fatal(channels, err)
		}
		if err := c.CreateSlotWithOptions(t.Context(), "world", "workers", SlotOptions{Channels: channels}); !errors.Is(err, ErrProtocol) {
			t.Fatal(channels, err)
		}
	}
	if got := server.commands(); !slices.Equal(got, []string{"HELLO 3"}) {
		t.Fatal(got)
	}

	fields := []string{"area", testfixture.RespNull, "areas", testfixture.RespNull, "column_ids", testfixture.RespNull, "columns", testfixture.RespNull,
		"no_before", testfixture.RespBool(false), "chunks", testfixture.RespBool(false)}
	filtersWire := func(channels string) string {
		return testfixture.RespMap(append(fields, "channels", channels)...)
	}
	for _, wire := range []string{testfixture.RespMap(fields...), filtersWire(testfixture.RespNull)} {
		filters, err := parseSlotFilters(readOne(t, wire))
		if err != nil || filters.Channels != nil {
			t.Fatal(filters, err)
		}
	}
	for _, value := range []string{
		testfixture.RespBulk("events"),
		testfixture.RespArray(),
		testfixture.RespArray(testfixture.RespNull),
		testfixture.RespArray(testfixture.RespBulk("not valid")),
		testfixture.RespArray(testfixture.RespBulk("b"), testfixture.RespBulk("a")),
		testfixture.RespArray(testfixture.RespBulk("a"), testfixture.RespBulk("a")),
	} {
		if _, err := parseSlotFilters(readOne(t, filtersWire(value))); !errors.Is(err, ErrProtocol) {
			t.Fatalf("invalid channels %q: %v", value, err)
		}
	}
}
