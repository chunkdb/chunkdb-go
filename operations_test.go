package chunkdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"net"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func backupStreamFixture() ([]byte, int) {
	// One table and two files, encoded as the CKST v1 wire container.
	le := binary.LittleEndian
	container := append([]byte("CKST\x01\x00\x00\x00"), make([]byte, 8)...)
	container = le.AppendUint32(container, 1)
	container = le.AppendUint32(container, 2)
	table := le.AppendUint32(nil, 5)
	table = append(table, "world"...)
	table = append(table, []byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2}...)
	table = le.AppendUint64(table, 27)
	container = append(container, table...)
	digest := crc32.ChecksumIEEE(container)
	firstData := 0
	for _, file := range []struct{ name, contents string }{
		{"chunkdb.manifest", "root\x00\r\n"},
		{"tables/world/table.manifest", "table"},
	} {
		descriptor := le.AppendUint32(nil, uint32(len(file.name)))
		descriptor = append(descriptor, file.name...)
		descriptor = le.AppendUint64(descriptor, uint64(len(file.contents)))
		descriptor = le.AppendUint32(descriptor, crc32.ChecksumIEEE([]byte(file.contents)))
		container = append(container, descriptor...)
		if firstData == 0 {
			firstData = len(container)
		}
		container = append(container, file.contents...)
		digest = crc32.Update(digest, crc32.IEEETable, descriptor)
	}
	container = append(container, "CKBE"...)
	return le.AppendUint32(container, digest), firstData
}

func TestBackupStreamValidatesBeforeWriting(t *testing.T) {
	container, fileStart := backupStreamFixture()
	badFile, badTrailer := bytes.Clone(container), bytes.Clone(container)
	badFile[fileStart] ^= 1
	badTrailer[len(badTrailer)-1] ^= 1
	frames := func(data []byte) string {
		// Split headers, descriptors and file data across RESP bulks.
		return testfixture.RespBulk(string(data[:7])) + testfixture.RespBulk(string(data[7:25])) + testfixture.RespBulk(string(data[25:]))
	}
	for _, test := range []struct {
		name    string
		wire    string
		success bool
	}{
		{"valid", "+BACKUP STREAM\r\n" + frames(container) + testfixture.RespBulk(""), true},
		{"file checksum", "+BACKUP STREAM\r\n" + frames(badFile) + testfixture.RespBulk(""), false},
		{"trailer checksum", "+BACKUP STREAM\r\n" + frames(badTrailer) + testfixture.RespBulk(""), false},
		{"truncated trailer", "+BACKUP STREAM\r\n" + frames(container[:len(container)-1]) + testfixture.RespBulk(""), false},
		{"trailing payload", "+BACKUP STREAM\r\n" + frames(container) + testfixture.RespBulk("extra") + testfixture.RespBulk(""), false},
		{"missing terminator", "+BACKUP STREAM\r\n" + frames(container), false},
		{"bad terminator", "+BACKUP STREAM\r\n" + frames(container) + "$0\r\nxx", false},
		{"bad trailer frame end", "+BACKUP STREAM\r\n" + frames(container[:len(container)-8]) + "$8\r\n" + string(container[len(container)-8:]) + "xx" + testfixture.RespBulk(""), false},
		{"oversized frame", "+BACKUP STREAM\r\n$65409\r\n", false},
		{"start line", "+BACKUP STREAM\n" + frames(container) + testfixture.RespBulk(""), false},
		{"server refusal", "-ERR PERMISSION_DENIED reason=permission denied\r\n", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
				switch line {
				case backupStreamCommand:
					writeRaw(conn, test.wire)
					_ = conn.Close()
				case "PING":
					writeSimple(conn, "PONG")
				}
			}))
			c := newTestClient(t, server, nil)
			var dst bytes.Buffer
			backup, err := c.BackupStream(t.Context(), &dst)
			if test.success {
				if err != nil || !bytes.Equal(dst.Bytes(), container) || backup.Tables != 1 || backup.Files != 2 || backup.Bytes != 12 ||
					len(backup.Cuts) != 1 || backup.Cuts[0] != (BackupCut{"world", Position{"01000000000000000000000000000002", 27}}) {
					t.Fatal(backup, dst.Len(), err)
				}
			} else if err == nil || dst.Len() != 0 {
				t.Fatal("invalid stream published", dst.Len(), err)
			}
			if test.name == "server refusal" && !IsCode(err, CodePermissionDenied) {
				t.Fatal(err)
			}
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRawBackupStreamRequiresTypedAPI(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)
	for _, statement := range []string{"BACKUP STREAM", " backup\tstream;", "BACKUP STREAM TABLES world"} {
		if _, err := client.Do(t.Context(), statement); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%q: %v", statement, err)
		}
	}
	if err := client.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := server.commands(); len(got) != 2 || got[1] != "PING" || server.acceptedConns() != 1 {
		t.Fatalf("raw backup reached the server or retired the connection: %v", got)
	}
}

func TestBackupStreamCancellationBeforeTerminator(t *testing.T) {
	container, _ := backupStreamFixture()
	sent := make(chan struct{})
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		if line == backupStreamCommand {
			writeRaw(conn, "+BACKUP STREAM\r\n"+testfixture.RespBulk(string(container)))
			close(sent)
		}
	}))
	c := newTestClient(t, server, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	var dst bytes.Buffer
	go func() {
		_, err := c.BackupStream(ctx, &dst)
		finished <- err
	}()
	select {
	case <-sent:
	case <-time.After(2 * time.Second):
		t.Fatal("backup never started")
	}
	cancel()
	if err := <-finished; !errors.Is(err, ErrTimeout) || dst.Len() != 0 {
		t.Fatal(err, dst.Len())
	}
}

func TestMigrateStatementsAndPool(t *testing.T) {
	s := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, command string) {
		if strings.Contains(command, "'second'") {
			writeSimple(conn, "skipped")
		} else {
			writeSimple(conn, "applied")
		}
	}))
	c := newTestClient(t, s, nil)
	steps := []Migration{{"first", " \tCREATE TABLE world (v u8) CHUNK 2 x 2\t "}, {"second", "ALTER  TABLE world ADD COLUMN label text(16) NULL"}}
	want := []MigrationResult{{"first", "applied"}, {"second", "skipped"}}
	got, err := c.Migrate(t.Context(), steps)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	commands := s.commands()
	if !reflect.DeepEqual(commands[1:], []string{"MIGRATE 'first' CREATE TABLE world (v u8) CHUNK 2 x 2", "MIGRATE 'second' ALTER  TABLE world ADD COLUMN label text(16) NULL"}) {
		t.Fatal(commands)
	}
	p, err := NewPool(PoolOptions{Options: Options{URI: s.uri("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if got, err := p.Migrate(t.Context(), steps); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	if s.acceptedConns() != 2 {
		t.Fatal("pool did not reuse its leased connection", s.acceptedConns())
	}
}

func TestMigrateStopsAndPreservesMismatch(t *testing.T) {
	s := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, command string) {
		if strings.Contains(command, "'changed'") {
			writeServerError(conn, "ERR MIGRATION_MISMATCH migration 'changed' has a different statement")
		} else {
			writeSimple(conn, "applied")
		}
	}))
	c := newTestClient(t, s, nil)
	got, err := c.Migrate(t.Context(), []Migration{{"first", "DROP TABLE old"}, {"changed", "DROP TABLE world"}, {"later", "DROP TABLE later"}})
	var step *MigrationError
	var underlying *Error
	var transaction *ConflictError
	if !reflect.DeepEqual(got, []MigrationResult{{"first", "applied"}}) || !errors.As(err, &step) || step.Index != 1 || step.Name != "changed" || errors.Is(err, ErrConflict) || !errors.Is(err, ErrServer) || !errors.As(err, &underlying) || underlying.ServerCode != CodeMigrationMismatch || underlying.RetryClass != RetryFatal || errors.As(err, &transaction) {
		t.Fatal(got, err)
	}
	if len(s.commands()) != 3 || strings.Contains(s.lastCommand(t), "later") {
		t.Fatal(s.commands())
	}
}

func TestMigrateStopsAfterTransportOrValidationFailure(t *testing.T) {
	for _, transport := range []bool{false, true} {
		s := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, command string) {
			if strings.Contains(command, "'failed'") {
				conn.Close()
				return
			}
			writeSimple(conn, "applied")
		}))
		c := newTestClient(t, s, nil)
		second := Migration{"failed", "DROP TABLE other"}
		wantErr := ErrConnection
		wantCommands := 3
		if !transport {
			second.Statement = "DROP TABLE other\n"
			wantErr = ErrProtocol
			wantCommands = 2
		}
		got, err := c.Migrate(t.Context(), []Migration{{"first", "DROP TABLE world"}, second, {"later", "DROP TABLE later"}})
		var failed *MigrationError
		if !reflect.DeepEqual(got, []MigrationResult{{"first", "applied"}}) || !errors.Is(err, wantErr) || !errors.As(err, &failed) || failed.Index != 1 || failed.Name != "failed" || len(s.commands()) != wantCommands {
			t.Fatal(got, err, s.commands())
		}
	}
}

func TestMigrateRejectsInvalidStepBeforeSending(t *testing.T) {
	invalid := []Migration{{"", "DROP TABLE world"}, {"Upper", "DROP TABLE world"}, {"bad'name", "DROP TABLE world"}, {strings.Repeat("a", 64), "DROP TABLE world"}, {"valid", " \t"}, {"valid", "\nDROP TABLE world"}, {"valid", "DROP TABLE world\r"}, {"valid", "DROP TABLE world\x00"}}
	for _, step := range invalid {
		c, err := NewClient(Options{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Migrate(t.Context(), []Migration{step, {"later", "DROP TABLE later"}})
		var named *MigrationError
		if len(got) != 0 || !errors.Is(err, ErrProtocol) || !errors.As(err, &named) || named.Index != 0 || named.Name != step.Name {
			t.Fatal(step, got, err)
		}
		c.Close()
	}
}

func TestMigrateMalformedRepliesAndEmptyList(t *testing.T) {
	for _, frame := range []string{"+OK\r\n", "+APPLIED\r\n", testfixture.RespBulk("applied"), testfixture.RespNull} {
		s := newFakeServer(t, respondWith(frame))
		c := newTestClient(t, s, nil)
		got, err := c.Migrate(t.Context(), []Migration{{"first", "DROP TABLE world"}, {"later", "DROP TABLE later"}})
		if len(got) != 0 || !errors.Is(err, ErrProtocol) || len(s.commands()) != 2 {
			t.Fatal(got, err, s.commands())
		}
	}
	c, _ := NewClient(Options{})
	defer c.Close()
	if got, err := c.Migrate(t.Context(), nil); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	p, _ := NewPool(PoolOptions{MaxConnections: 1})
	defer p.Close()
	if got, err := p.Migrate(t.Context(), nil); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	p.Close()
	got, err := p.Migrate(t.Context(), []Migration{{"first", "DROP TABLE world"}})
	var named *MigrationError
	if len(got) != 0 || !errors.Is(err, ErrClosed) || !errors.As(err, &named) || named.Name != "first" || named.Index != 0 {
		t.Fatal(got, err)
	}
}

func TestMigrateInvalidatesSchemaIncludingSkippedAndRaw(t *testing.T) {
	s := newFakeServer(t, respondWith("+skipped\r\n"))
	c := newTestClient(t, s, nil)
	for _, statement := range []string{"ALTER TABLE world ADD COLUMN v u8", "DROP TABLE world", "CREATE TABLE world (v u8) CHUNK 2 x 2"} {
		c.schemas["world"] = &Schema{}
		if _, err := c.Migrate(t.Context(), []Migration{{"first", statement}}); err != nil || c.cachedSchema("world") != nil {
			t.Fatal(statement, err)
		}
	}
	c.schemas["world"] = &Schema{}
	if _, err := c.Do(t.Context(), "MIGRATE 'raw' ALTER TABLE world ADD COLUMN v u8"); err != nil || c.cachedSchema("world") != nil {
		t.Fatal(err)
	}
}

func TestShowStatusWire(t *testing.T) {
	wire := testfixture.RespMap("version", testfixture.RespBulk("2.0.0"), "uptime_ms", "(18446744073709551615\r\n", "read_only", testfixture.RespBool(true),
		"directory", testfixture.RespMap("enabled", testfixture.RespArray(testfixture.RespBulk("commit_groups")), "compat", testfixture.RespInt(0), "ro_compat", testfixture.RespInt(0), "incompat", testfixture.RespInt(64)),
		"tables", testfixture.RespArray(
			testfixture.RespMap("name", testfixture.RespBulk("world"), "state", testfixture.RespBulk("ok"), "reason", testfixture.RespNull,
				"enabled", testfixture.RespArray(), "compat", testfixture.RespInt(0), "ro_compat", testfixture.RespInt(0), "incompat", testfixture.RespInt(0)),
			testfixture.RespMap("name", testfixture.RespBulk("space"), "state", testfixture.RespBulk("fenced"), "reason", testfixture.RespBulk("recovery_failed"),
				"enabled", testfixture.RespArray(), "compat", testfixture.RespInt(0), "ro_compat", testfixture.RespInt(0), "incompat", testfixture.RespInt(0))),
		"fenced", testfixture.RespArray(testfixture.RespMap("name", testfixture.RespBulk("map"), "reason", testfixture.RespBulk("recovery_failed"))),
		"activation_pending", testfixture.RespBool(true))
	c := newTestClient(t, newFakeServer(t, respondWith(wire)), nil)
	status, err := c.Status(t.Context())
	if err != nil || status.Version != "2.0.0" || status.UptimeMS != math.MaxUint64 || !status.ReadOnly ||
		!status.ActivationPending || status.Directory.Incompat != 64 || !reflect.DeepEqual(status.Directory.Enabled, []string{"commit_groups"}) ||
		!reflect.DeepEqual(status.Fenced, []FencedTable{{Name: "map", Reason: "recovery_failed"}}) || len(status.Tables) != 2 || status.Archive != nil {
		t.Fatal(status, err)
	}
	if status.Tables[0].State != "ok" || status.Tables[0].Reason != nil || status.Tables[1].State != "fenced" ||
		status.Tables[1].Reason == nil || *status.Tables[1].Reason != "recovery_failed" {
		t.Fatal(status.Tables)
	}
}

func TestParseTableAdminReplies(t *testing.T) {
	epoch := "7675c5a0be0425d049073e695f8f7614"
	stats, err := parseTableStats(readOne(t, testfixture.RespMap("epoch", testfixture.RespBulk(epoch), "revision", testfixture.RespInt(3), "dims", testfixture.RespInt(2),
		"chunks", testfixture.RespInt(4), "tombstones", testfixture.RespInt(1), "retained_deletion_floor", testfixture.RespInt(0),
		"loaded_chunks", testfixture.RespInt(5), "files", testfixture.RespInt(6), "disk_bytes", "(18446744073709551615\r\n", "slots", testfixture.RespInt(7), "watches", testfixture.RespInt(8))))
	if err != nil || stats.Epoch != epoch || stats.Revision == nil || *stats.Revision != 3 || stats.Dims != 2 || stats.Tombstones != 1 ||
		stats.Chunks != 4 || stats.LoadedChunks != 5 || stats.Files != 6 || stats.DiskBytes != 1<<64-1 || stats.Slots != 7 || stats.Watches != 8 {
		t.Fatalf("%+v %v", stats, err)
	}
	stats, err = parseTableStats(readOne(t, testfixture.RespMap("epoch", testfixture.RespBulk(epoch), "revision", testfixture.RespNull, "dims", testfixture.RespInt(3),
		"tombstones", testfixture.RespInt(0), "retained_deletion_floor", testfixture.RespInt(2))))
	if err != nil || stats.Revision != nil || stats.RetainedDeletionFloor != 2 {
		t.Fatalf("%+v %v", stats, err)
	}
	if _, err := parseTableStats(mapReply("epoch", bulkReply(epoch), "dims", intReply(4))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}

	migrations, err := parseMigrations(readOne(t, testfixture.RespArray(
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

	backup, err := parseBackup(readOne(t, testfixture.RespMap("tables", testfixture.RespInt(1), "files", testfixture.RespInt(2), "bytes", testfixture.RespInt(3), "cuts",
		testfixture.RespArray(testfixture.RespMap("table", testfixture.RespBulk("a"), "epoch", testfixture.RespBulk(epoch), "revision", testfixture.RespInt(7))))))
	if err != nil || backup.Tables != 1 || backup.Bytes != 3 || !reflect.DeepEqual(backup.Cuts, []BackupCut{{"a", Position{epoch, 7}}}) {
		t.Fatalf("%+v %v", backup, err)
	}
	if _, err := parseBackup(mapReply("tables", intReply(1), "files", intReply(2), "bytes", intReply(3))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}

	restore, err := parseRestore(readOne(t, testfixture.RespMap("table", testfixture.RespBulk("a2"), "epoch", testfixture.RespBulk(epoch), "parent_epoch", testfixture.RespBulk(epoch),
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
	status, err := parseStatus(readOne(t, statusWire))
	if err != nil || len(status.Tables) != 1 || status.Tables[0].State != "frozen" || status.Tables[0].Reason == nil || *status.Tables[0].Reason != reason {
		t.Fatalf("%+v, %v", status, err)
	}
	if _, err := parseStatus(readOne(t, strings.Replace(statusWire, testfixture.RespBulk(reason), testfixture.RespNull, 1))); !errors.Is(err, ErrProtocol) {
		t.Fatal("accepted a frozen table without its reason", err)
	}

	statsWire := testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespNull, "dims", testfixture.RespInt(3),
		"tombstones", testfixture.RespInt(2), "retained_deletion_floor", testfixture.RespInt(9), "cache_bytes", "(18446744073709551615\r\n",
		"history_bytes", testfixture.RespInt(200), "open_transactions", testfixture.RespInt(1), "feed_bytes", testfixture.RespInt(300),
		"image_bytes", testfixture.RespInt(400), "wal_bytes", testfixture.RespInt(500), "archive_bytes", testfixture.RespInt(600), "index_bytes", testfixture.RespInt(700))
	stats, err := parseTableStats(readOne(t, statsWire))
	if err != nil || stats.Revision != nil || stats.CacheBytes != math.MaxUint64 || stats.HistoryBytes != 200 ||
		stats.OpenTransactions != 1 || stats.FeedBytes != 300 || stats.ImageBytes != 400 || stats.WALBytes != 500 ||
		stats.ArchiveBytes != 600 || stats.IndexBytes != 700 {
		t.Fatalf("%+v, %v", stats, err)
	}
	if _, err := parseTableStats(readOne(t, strings.Replace(statsWire, testfixture.RespInt(700), testfixture.RespInt(-1), 1))); !errors.Is(err, ErrProtocol) {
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
	stats, err := parseTableStats(readOne(t, testfixture.RespMap(fields...)))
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
		stats, err := parseTableStats(readOne(t, full))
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
		if _, err := parseTableStats(readOne(t, testfixture.RespMap(append(fields, bad...)...))); !errors.Is(err, ErrProtocol) {
			t.Fatal(bad, err)
		}
	}
	for _, invalid := range []string{testfixture.RespInt(-1), testfixture.RespBulk("12"), testfixture.RespNull} {
		fields[9] = invalid
		if _, err := parseTableStats(readOne(t, testfixture.RespMap(fields...))); !errors.Is(err, ErrProtocol) {
			t.Fatalf("invalid present_blocks %q: %v", invalid, err)
		}
	}
	legacy := slices.Concat(fields[:8], fields[10:])
	stats, err = parseTableStats(readOne(t, testfixture.RespMap(legacy...)))
	if err != nil || stats.Chunks != 2 || stats.PresentBlocks != 0 {
		t.Fatalf("legacy stats: %+v, %v", stats, err)
	}
}

func TestMigrationUnitAndApplyReplies(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, statement string) {
		if strings.HasPrefix(statement, "MIGRATE") {
			writeSimple(conn, "applied")
		} else {
			writeSimple(conn, "skipped")
		}
	}))
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	result, err := c.MigrateUnit(ctx, "upgrade", " ALTER TABLE world ADD COLUMN title text(12) DEFAULT 'a;b' ", "ALTER TABLE world ADD COLUMN v u8")
	if err != nil || result != (MigrationResult{"upgrade", "applied"}) || server.lastCommand(t) != "MIGRATE 'upgrade' ALTER TABLE world ADD COLUMN title text(12) DEFAULT 'a;b'; ALTER TABLE world ADD COLUMN v u8" {
		t.Fatal(result, err, server.lastCommand(t))
	}
	applied, err := c.ApplyProgress(ctx, Position{testfixture.WatchEpoch, math.MaxUint64})
	params := server.lastParams(t)
	if err != nil || applied != ApplySkipped || server.lastCommand(t) != "APPLY $1" || len(params) != 1 ||
		string(params[0]) != testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), "(18446744073709551615\r\n") {
		t.Fatal(applied, err, params)
	}
}

func TestShowMigrationUnitWire(t *testing.T) {
	first := "ALTER TABLE world ADD COLUMN title text(12) DEFAULT 'a;b'"
	second := "ALTER TABLE world ADD COLUMN n u8"
	unit := first + "; " + second
	record := func(name, stmt, steps string) string {
		return testfixture.RespMap("name", testfixture.RespBulk(name), "applied_ms", testfixture.RespInt(123),
			"user", testfixture.RespNull, "statement", testfixture.RespBulk(stmt), "outcome", testfixture.RespBulk("applied"), "steps", steps)
	}
	server := newFakeServer(t, respondWith(testfixture.RespArray(
		record("upgrade", unit, testfixture.RespArray(testfixture.RespBulk(first), testfixture.RespBulk(second))),
		record("single", "DROP TABLE old", testfixture.RespArray(testfixture.RespBulk("DROP TABLE old"))),
		record("legacy", "old syntax", testfixture.RespNull),
	)))
	p, err := NewPool(PoolOptions{Options: Options{URI: server.uri("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	got, err := p.Migrations(t.Context())
	want := []MigrationRecord{
		{Name: "upgrade", AppliedMS: 123, Statement: unit, Outcome: "applied", Steps: []string{first, second}},
		{Name: "single", AppliedMS: 123, Statement: "DROP TABLE old", Outcome: "applied", Steps: []string{"DROP TABLE old"}},
		{Name: "legacy", AppliedMS: 123, Statement: "old syntax", Outcome: "applied"},
	}
	if err != nil || !reflect.DeepEqual(got, want) || server.lastCommand(t) != "SHOW MIGRATIONS" {
		t.Fatal(got, err, server.commands())
	}
	malformed := record("upgrade", unit, testfixture.RespArray(testfixture.RespInt(1)))
	if _, err := parseMigrations(readOne(t, testfixture.RespArray(malformed))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestShowStatusArchiveWire(t *testing.T) {
	for _, tc := range []struct {
		mode, passError, errorWire string
	}{
		{mode: "dir", errorWire: testfixture.RespNull},
		{mode: "command", passError: "archive command stopped or timed out", errorWire: testfixture.RespBulk("archive command stopped or timed out")},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			archive := testfixture.RespMap("mode", testfixture.RespBulk(tc.mode),
				"last_seal_ms", testfixture.RespInt(123), "error", tc.errorWire,
				"staged_bytes", "(18446744073709551615\r\n",
				"tables", testfixture.RespArray(testfixture.RespMap("name", testfixture.RespBulk("world"), "revision", testfixture.RespInt(9))))
			status := testfixture.RespMap("version", testfixture.RespBulk("2.0.0"), "uptime_ms", testfixture.RespInt(200),
				"read_only", testfixture.RespBool(false),
				"directory", testfixture.RespMap("enabled", testfixture.RespArray(testfixture.RespBulk("wal_archive")),
					"compat", testfixture.RespInt(0), "ro_compat", testfixture.RespInt(0), "incompat", testfixture.RespInt(0x800)),
				"tables", testfixture.RespArray(), "fenced", testfixture.RespArray(), "activation_pending", testfixture.RespBool(false),
				"archive", archive)
			c := newTestClient(t, newFakeServer(t, respondWith(status)), nil)
			got, err := c.Status(t.Context())
			var passError *string
			if tc.passError != "" {
				passError = &tc.passError
			}
			want := &ArchiveStatus{Mode: tc.mode, LastSealMS: 123, Error: passError, StagedBytes: math.MaxUint64,
				Tables: []ArchiveTableStatus{{Name: "world", Revision: 9}}}
			if err != nil || !reflect.DeepEqual(got.Archive, want) {
				t.Fatal(got.Archive, err)
			}
		})
	}
}

func TestFlushWALStructuredFailure(t *testing.T) {
	server := newFakeServer(t, respondWith("-ERR OUTCOME_UNKNOWN stage=barrier_sync table=world durability sync failed\r\n"))
	c := newTestClient(t, server, nil)
	err := c.FlushWAL(t.Context())
	var detail *Error
	if !IsCode(err, CodeOutcomeUnknown) || !errors.As(err, &detail) || detail.RetryClass != RetryUnknownOutcome ||
		detail.Metadata.Stage != "barrier_sync" || detail.Metadata.Table != "world" || server.lastCommand(t) != "FLUSH WAL" {
		t.Fatal(err)
	}
}
