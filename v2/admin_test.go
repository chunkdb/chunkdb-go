package chunkdb

import (
	"context"
	"errors"
	"math"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

const promotedEpoch = "fedcba9876543210fedcba9876543210"

func connectFailover(t *testing.T, first, second *fakeserver.Server, depth int) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, err := Connect(ctx, Options{Addresses: []string{first.Addr(), second.Addr()}, Table: "world", PipelineDepth: depth})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

const failoverWrite = "SET BLOCK 0 0 IN world id = 1"

func TestPinnedOperationOnRetiredSocketDoesNotSend(t *testing.T) {
	var primary atomic.Bool
	primary.Store(true)
	first := fakeserver.FailoverPeer(t, &primary, testfixture.WatchEpoch, "u8", fakeserver.GenericHandler)
	second := fakeserver.FailoverPeer(t, &atomic.Bool{}, promotedEpoch, "u8", fakeserver.GenericHandler)
	client := connectFailover(t, first, second, 1)
	ctx, err := client.pinSchemaConnection(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_ = schemaConnection(ctx, client).shutdown(connectionErrorf("", nil, "retired before send"))
	_, err = client.Do(ctx, failoverWrite)
	var outcome *Error
	if !errors.As(err, &outcome) || !errors.Is(err, ErrConnection) || outcome.RetryClass == RetryUnknownOutcome ||
		slices.Contains(first.Commands(), failoverWrite) || !slices.Equal(second.Commands(), []string{"HELLO 3"}) {
		t.Fatal(err, first.Commands(), second.Commands())
	}
}

func TestParseTableAdminReplies(t *testing.T) {
	epoch := "7675c5a0be0425d049073e695f8f7614"
	stats, err := parseTableStats(fakeserver.ReadOne(t, testfixture.RespMap("epoch", testfixture.RespBulk(epoch), "revision", testfixture.RespInt(3), "dims", testfixture.RespInt(2),
		"chunks", testfixture.RespInt(4), "tombstones", testfixture.RespInt(1), "retained_deletion_floor", testfixture.RespInt(0),
		"loaded_chunks", testfixture.RespInt(5), "files", testfixture.RespInt(6), "disk_bytes", "(18446744073709551615\r\n", "slots", testfixture.RespInt(7), "watches", testfixture.RespInt(8))))
	if err != nil || stats.Epoch != epoch || stats.Revision == nil || *stats.Revision != 3 || stats.Dims != 2 || stats.Tombstones != 1 ||
		stats.Chunks != 4 || stats.LoadedChunks != 5 || stats.Files != 6 || stats.DiskBytes != 1<<64-1 || stats.Slots != 7 || stats.Watches != 8 {
		t.Fatalf("%+v %v", stats, err)
	}
	stats, err = parseTableStats(fakeserver.ReadOne(t, testfixture.RespMap("epoch", testfixture.RespBulk(epoch), "revision", testfixture.RespNull, "dims", testfixture.RespInt(3),
		"tombstones", testfixture.RespInt(0), "retained_deletion_floor", testfixture.RespInt(2))))
	if err != nil || stats.Revision != nil || stats.RetainedDeletionFloor != 2 {
		t.Fatalf("%+v %v", stats, err)
	}
	if _, err := parseTableStats(mapReply("epoch", bulkReply(epoch), "dims", intReply(4))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}

	migrations, err := parseMigrations(fakeserver.ReadOne(t, testfixture.RespArray(
		testfixture.RespMap("name", testfixture.RespBulk("m1"), "applied_ms", testfixture.RespInt(5), "user", testfixture.RespNull, "statement", testfixture.RespBulk("DROP TABLE t")),
		testfixture.RespMap("name", testfixture.RespBulk("m2"), "applied_ms", testfixture.RespInt(6), "user", testfixture.RespBulk("admin"), "statement", testfixture.RespBulk("GRANT READ ON t TO bot")))))
	if err != nil || !reflect.DeepEqual(migrations, []MigrationRecord{
		{Name: "m1", AppliedMS: 5, Statement: "DROP TABLE t"},
		{Name: "m2", AppliedMS: 6, User: "admin", Statement: "GRANT READ ON t TO bot"},
	}) {
		t.Fatalf("%+v %v", migrations, err)
	}
	if _, err := parseMigrations(Reply{Kind: ReplyArray, Array: []Reply{mapReply("name", intReply(1))}}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}

	backup, err := parseBackup(fakeserver.ReadOne(t, testfixture.RespMap("tables", testfixture.RespInt(1), "files", testfixture.RespInt(2), "bytes", testfixture.RespInt(3), "cuts",
		testfixture.RespArray(testfixture.RespMap("table", testfixture.RespBulk("a"), "epoch", testfixture.RespBulk(epoch), "revision", testfixture.RespInt(7))))))
	if err != nil || backup.Tables != 1 || backup.Bytes != 3 || backup.Replication != nil || !reflect.DeepEqual(backup.Cuts, []BackupCut{{"a", Position{epoch, 7}}}) {
		t.Fatalf("%+v %v", backup, err)
	}
	if _, err := parseBackup(mapReply("tables", intReply(1), "files", intReply(2), "bytes", intReply(3))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}

	member := []string{"group_id", testfixture.RespBulk(epoch), "member_id", testfixture.RespBulk("db-1"), "term", testfixture.RespInt(4), "index", testfixture.RespInt(12)}
	for i := -2; i < len(member); i += 2 {
		fields := slices.Clone(member)
		if i >= 0 {
			fields = slices.Delete(fields, i, i+2)
		}
		backup, err := parseBackup(fakeserver.ReadOne(t, testfixture.RespMap("tables", testfixture.RespInt(0), "files", testfixture.RespInt(2), "bytes", testfixture.RespInt(3),
			"cuts", testfixture.RespArray(), "replication", testfixture.RespMap(fields...))))
		if i >= 0 {
			if !errors.Is(err, ErrProtocol) {
				t.Fatal("accepted a backup position without", member[i], err)
			}
		} else if err != nil || !reflect.DeepEqual(backup.Replication, &BackupReplication{epoch, "db-1", ReplicationPosition{4, 12}}) {
			t.Fatalf("%+v %v", backup, err)
		}
	}

	restore, err := parseRestore(fakeserver.ReadOne(t, testfixture.RespMap("table", testfixture.RespBulk("a2"), "epoch", testfixture.RespBulk(epoch), "parent_epoch", testfixture.RespBulk(epoch),
		"fork_revision", testfixture.RespInt(9), "files", testfixture.RespInt(4), "bytes", testfixture.RespInt(8))))
	if err != nil || restore.Table != "a2" || restore.Parent != (Position{epoch, 9}) || restore.Files != 4 {
		t.Fatalf("%+v %v", restore, err)
	}
	if _, err := quoteName("BACKUP", "destination", "a\nb"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if quoted, _ := quoteName("BACKUP", "destination", "it's"); quoted != "'it''s'" {
		t.Fatal(quoted)
	}
}

func TestFrozenStatusAndExtendedStatsReplies(t *testing.T) {
	features := []string{"enabled", testfixture.RespArray(), "compat", testfixture.RespInt(0), "ro_compat", testfixture.RespInt(0), "incompat", testfixture.RespInt(0)}
	reason := "its slots' durable frontier stopped because durability failure"
	table := testfixture.RespMap(append([]string{"name", testfixture.RespBulk("world"), "state", testfixture.RespBulk("frozen"), "reason", testfixture.RespBulk(reason)}, features...)...)
	statusWire := testfixture.RespMap("directory", testfixture.RespMap(features...), "activation_pending", testfixture.RespBool(false), "tables", testfixture.RespArray(table))
	status, err := parseStatus(fakeserver.ReadOne(t, statusWire))
	if err != nil || len(status.Tables) != 1 || status.Tables[0].State != "frozen" || status.Tables[0].Reason == nil || *status.Tables[0].Reason != reason {
		t.Fatalf("%+v, %v", status, err)
	}
	if _, err := parseStatus(fakeserver.ReadOne(t, strings.Replace(statusWire, testfixture.RespBulk(reason), testfixture.RespNull, 1))); !errors.Is(err, ErrProtocol) {
		t.Fatal("accepted a frozen table without its reason", err)
	}

	statsWire := testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespNull, "dims", testfixture.RespInt(3),
		"tombstones", testfixture.RespInt(2), "retained_deletion_floor", testfixture.RespInt(9), "cache_bytes", "(18446744073709551615\r\n",
		"history_bytes", testfixture.RespInt(200), "open_transactions", testfixture.RespInt(1), "feed_bytes", testfixture.RespInt(300),
		"image_bytes", testfixture.RespInt(400), "wal_bytes", testfixture.RespInt(500), "archive_bytes", testfixture.RespInt(600), "index_bytes", testfixture.RespInt(700))
	stats, err := parseTableStats(fakeserver.ReadOne(t, statsWire))
	if err != nil || stats.Revision != nil || stats.CacheBytes != math.MaxUint64 || stats.HistoryBytes != 200 ||
		stats.OpenTransactions != 1 || stats.FeedBytes != 300 || stats.ImageBytes != 400 || stats.WALBytes != 500 ||
		stats.ArchiveBytes != 600 || stats.IndexBytes != 700 {
		t.Fatalf("%+v, %v", stats, err)
	}
	if _, err := parseTableStats(fakeserver.ReadOne(t, strings.Replace(statsWire, testfixture.RespInt(700), testfixture.RespInt(-1), 1))); !errors.Is(err, ErrProtocol) {
		t.Fatal("accepted a negative byte count", err)
	}
}

func TestTableStatsPresentBlocks(t *testing.T) {
	// Older SHOW TABLE STATS replies omitted the two continuous archive fields.
	fields := []string{
		"epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(9), "dims", testfixture.RespInt(2),
		"chunks", testfixture.RespInt(2), "present_blocks", "(9223372036854775808\r\n",
		"tombstones", testfixture.RespInt(0), "retained_deletion_floor", testfixture.RespInt(0), "loaded_chunks", testfixture.RespInt(1),
		"cache_bytes", testfixture.RespInt(200), "history_bytes", testfixture.RespInt(0), "open_transactions", testfixture.RespInt(0),
		"files", testfixture.RespInt(3), "disk_bytes", testfixture.RespInt(1000), "image_bytes", testfixture.RespInt(700),
		"wal_bytes", testfixture.RespInt(200), "archive_bytes", testfixture.RespInt(0), "index_bytes", testfixture.RespInt(100),
		"slots", testfixture.RespInt(0), "watches", testfixture.RespInt(0), "feed_bytes", testfixture.RespInt(0),
	}
	stats, err := parseTableStats(fakeserver.ReadOne(t, testfixture.RespMap(fields...)))
	if err != nil || stats.Chunks != 2 || stats.PresentBlocks != uint64(1)<<63 ||
		stats.WALArchiveBytes != nil || stats.WALArchiveState != "" {
		t.Fatalf("%+v, %v", stats, err)
	}
	for _, tc := range []struct {
		state, bytes string
		available    bool
		want         uint64
	}{
		{"disabled", testfixture.RespNull, false, 0},
		{"unavailable", testfixture.RespNull, false, 0},
		{"available", testfixture.RespInt(0), true, 0},
		{"available", "(18446744073709551615\r\n", true, math.MaxUint64},
	} {
		full := testfixture.RespMap(append(fields, "wal_archive_bytes", tc.bytes, "wal_archive_state", testfixture.RespBulk(tc.state))...)
		stats, err := parseTableStats(fakeserver.ReadOne(t, full))
		if err != nil || stats.WALArchiveState != tc.state || (stats.WALArchiveBytes != nil) != tc.available ||
			(tc.available && *stats.WALArchiveBytes != tc.want) || stats.ArchiveBytes != 0 || stats.IndexBytes != 100 {
			t.Fatal(stats, err)
		}
	}
	for _, bad := range [][]string{
		{"wal_archive_bytes", testfixture.RespInt(-1), "wal_archive_state", testfixture.RespBulk("available")},
		{"wal_archive_bytes", testfixture.RespNull, "wal_archive_state", testfixture.RespBulk("available")},
		{"wal_archive_bytes", testfixture.RespInt(0), "wal_archive_state", testfixture.RespBulk("unavailable")},
	} {
		if _, err := parseTableStats(fakeserver.ReadOne(t, testfixture.RespMap(append(fields, bad...)...))); !errors.Is(err, ErrProtocol) {
			t.Fatal(bad, err)
		}
	}
	for _, invalid := range []string{testfixture.RespInt(-1), testfixture.RespBulk("12"), testfixture.RespNull} {
		fields[9] = invalid
		if _, err := parseTableStats(fakeserver.ReadOne(t, testfixture.RespMap(fields...))); !errors.Is(err, ErrProtocol) {
			t.Fatalf("invalid present_blocks %q: %v", invalid, err)
		}
	}
	legacy := slices.Concat(fields[:8], fields[10:])
	stats, err = parseTableStats(fakeserver.ReadOne(t, testfixture.RespMap(legacy...)))
	if err != nil || stats.Chunks != 2 || stats.PresentBlocks != 0 {
		t.Fatalf("legacy stats: %+v, %v", stats, err)
	}
}

func TestPromoteTableWireAndEpochCache(t *testing.T) {
	result := func(table, parent string) string {
		return testfixture.RespMap("table", testfixture.RespBulk(table), "epoch", testfixture.RespBulk(replacementWatchEpoch),
			"parent_epoch", testfixture.RespBulk(parent), "fork_revision", "(18446744073709551615\r\n", "future", testfixture.RespNull)
	}
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "DESCRIBE world":
			fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		case "PROMOTE TABLE world":
			fakeserver.WriteRaw(conn, result("world", testfixture.WatchEpoch))
		case "PROMOTE TABLE malformed":
			fakeserver.WriteRaw(conn, result("malformed", "not-an-epoch"))
		case "PROMOTE TABLE fenced":
			fakeserver.WriteServerError(conn, "ERR OUTCOME_UNKNOWN stage=table_promotion table=fenced publication unconfirmed")
		default:
			t.Error("unexpected statement", line)
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	c := newTestClient(t, server, func(o *Options) { o.Table = "world" })
	ctx := t.Context()
	if _, err := c.Schema(ctx, ""); err != nil || c.cachedSchema("world") == nil {
		t.Fatal(err)
	}
	promoted, err := c.PromoteTable(ctx, "")
	want := PromotionResult{Table: "world", Epoch: replacementWatchEpoch, Parent: Position{testfixture.WatchEpoch, ^uint64(0)}}
	if err != nil || promoted != want || c.cachedSchema("world") != nil {
		t.Fatal(promoted, err)
	}
	if _, err := c.PromoteTable(ctx, "malformed"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := c.PromoteTable(ctx, "fenced"); !IsCode(err, CodeOutcomeUnknown) {
		t.Fatal(err)
	}
	if _, err := c.Schema(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Do(ctx, "PROMOTE TABLE world"); err != nil || c.cachedSchema("world") != nil {
		t.Fatal(err)
	}
}

func TestReplicationDeleteRowWire(t *testing.T) {
	for _, tc := range []struct {
		name, revisionFrame string
		revision            uint64
	}{
		{"signed maximum", ":9223372036854775807\r\n", math.MaxInt64},
		{"first big number", "(9223372036854775808\r\n", 1 << 63},
		{"unsigned maximum", "(18446744073709551615\r\n", math.MaxUint64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := testfixture.Push(testfixture.RespBulk("replication"), testfixture.RespBulk(testfixture.WatchEpoch),
				tc.revisionFrame, testfixture.RespInt(124), testfixture.RespNull, testfixture.RespInt(1),
				testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(-2), testfixture.RespInt(-1), tc.revisionFrame,
					testfixture.RespBulk("rows"), testfixture.RespArray(
						testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(-4), testfixture.RespInt(-2), testfixture.RespNull)),
						testfixture.RespNull,
					))),
				testfixture.RespNull, testfixture.RespNull, testfixture.RespNull)
			w := &Watch{replication: true}
			event, err := w.decode(t.Context(), fakeserver.ReadOne(t, frame))
			if err != nil {
				t.Fatal(err)
			}
			e, ok := event.(*ReplicationEvent)
			if !ok || e.Position.Revision != tc.revision || len(e.Chunks) != 1 {
				t.Fatalf("commit: %+v", event)
			}
			change := e.Chunks[0]
			if change.CX != -2 || change.CY != -1 || change.CZ != nil || change.Version != tc.revision ||
				change.Kind != "rows" || change.ChunkRow != nil || len(change.Blocks) != 1 {
				t.Fatalf("chunk: %+v", change)
			}
			block := change.Blocks[0]
			if block.X != -4 || block.Y != -2 || block.Z != nil || block.After != nil {
				t.Fatalf("delete: %+v", block)
			}
			if got := string(e.ApplyBytes()); got != frame {
				t.Fatalf("APPLY frame = %q, want %q", got, frame)
			}
		})
	}
}

func TestWatchReplicationRejectsOrdinaryAndMalformedPushes(t *testing.T) {
	w := &Watch{replication: true}
	epoch := testfixture.RespBulk(testfixture.WatchEpoch)
	wires := []string{
		testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespNull),
		testfixture.WatchSchemaPush(testfixture.WatchEpoch, 11, 1, fakeserver.WorldColumns...),
		testfixture.Push(testfixture.RespBulk("collect"), epoch, testfixture.RespInt(11), testfixture.RespNull),
		testfixture.Push(testfixture.RespBulk("replication"), epoch, testfixture.RespInt(11), testfixture.RespInt(123),
			testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray(testfixture.RespArray(
				testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(11), testfixture.RespBulk("rows"),
				testfixture.RespArray(testfixture.RespArray(), testfixture.RespArray(testfixture.RespInt(1))),
			)), testfixture.RespNull, testfixture.RespNull, testfixture.RespNull),
	}
	for _, wire := range wires {
		if event, err := w.decode(t.Context(), fakeserver.ReadOne(t, wire)); event != nil || !errors.Is(err, ErrProtocol) {
			t.Fatal(event, err)
		}
	}
}

func TestWatchReplicationIgnoresUnknownTrailingFields(t *testing.T) {
	w := &Watch{replication: true}
	epoch := testfixture.RespBulk(testfixture.WatchEpoch)
	revision := testfixture.RespInt(11)
	extra := testfixture.RespMap("future", testfixture.RespArray(testfixture.RespBool(true)))
	for _, fields := range [][]string{
		{testfixture.RespBulk("replication"), epoch, revision, testfixture.RespInt(123), testfixture.RespNull,
			testfixture.RespInt(1), testfixture.RespArray(), testfixture.RespNull, testfixture.RespNull, testfixture.RespNull},
		{testfixture.RespBulk("collect"), epoch, revision, testfixture.RespArray()},
		{testfixture.RespBulk("compact"), epoch, revision, testfixture.RespInt(9)},
	} {
		want, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.Push(fields...)))
		if err != nil {
			t.Fatal(err)
		}
		got, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.Push(append(fields, extra)...)))
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatal(got, want, err)
		}
	}
}

func TestFoundationStatusMetadata(t *testing.T) {
	wire := testfixture.RespMap("directory", featureStatusReply(""), "tables", testfixture.RespArray(featureStatusReply("world")), "activation_pending", testfixture.RespBool(true), "future_root", testfixture.RespArray(testfixture.RespNull))
	server := fakeserver.New(t, fakeserver.RespondWith(wire))
	c := newTestClient(t, server, nil)
	got, err := c.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !got.ActivationPending || got.Directory.Compat != math.MaxUint64 || got.Directory.Enabled[1] != "future_storage" || got.Tables[0].Name != "world" || got.Tables[0].ReadOnlyCompat != 2 || got.Fields["future_root"].Kind != ReplyArray || got.Directory.Fields["future"].Kind != ReplyMap {
		t.Fatal(got)
	}
	pool, err := NewPool(PoolOptions{Options: Options{URI: server.URI("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Status(t.Context()); err != nil {
		t.Fatal(err)
	}
	r := fakeserver.ReadOne(t, wire)
	for _, key := range []string{"directory", "tables", "activation_pending"} {
		if _, err := parseStatus(replaceMapValue(r, key, Reply{Kind: ReplyNull})); !errors.Is(err, ErrProtocol) {
			t.Fatal(key, err)
		}
	}
	directory, _ := r.Lookup("directory")
	for _, key := range []string{"compat", "ro_compat", "incompat"} {
		for _, invalid := range []string{testfixture.RespInt(-1), "(18446744073709551616\r\n", testfixture.RespBulk("1")} {
			if _, err := parseStatus(replaceMapValue(r, "directory", replaceMapValue(directory, key, fakeserver.ReadOne(t, invalid)))); !errors.Is(err, ErrProtocol) {
				t.Fatal(key, invalid, err)
			}
		}
	}
	if _, err := parseFeatureStatus(replaceMapValue(directory, "enabled", fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespInt(1))))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}
