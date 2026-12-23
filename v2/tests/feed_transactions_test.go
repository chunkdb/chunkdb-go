package chunkdb_test

import (
	"errors"
	"net"
	"reflect"
	"strings"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func txnTables() string {
	pair := func(name, epoch string) string {
		return testfixture.RespArray(testfixture.RespBulk(name), testfixture.RespBulk(epoch))
	}
	return testfixture.RespArray(pair("entities", promotedEpoch), pair("world", testfixture.WatchEpoch))
}

var wantTxnTables = []TxnTable{{Table: "entities", Epoch: promotedEpoch}, {Table: "world", Epoch: testfixture.WatchEpoch}}

func feedServer(t *testing.T, frames string, features ...string) *fakeserver.Server {
	return fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch fakeserver.VerbOf(line) {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, features...))
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, fakeserver.EpochDescription(testfixture.WatchEpoch, 1, "id"))
		case "WATCH":
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+frames)
		case "APPLY":
			fakeserver.WriteSimple(conn, "applied")
		default:
			fakeserver.WriteSimple(conn, "OK")
		}
	})
}

func TestWatchCarriesTransactionTables(t *testing.T) {
	head := []string{testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(123),
		testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray(), testfixture.RespBulk("t"), testfixture.RespInt(7)}
	change := testfixture.Push(append(append([]string{testfixture.RespBulk("change")}, head...), testfixture.RespArray(), testfixture.RespArray(), txnTables())...)
	chunks := testfixture.Push(append(append([]string{testfixture.RespBulk("chunks")}, head...), testfixture.RespArray(), txnTables())...)
	c := newTestClient(t, feedServer(t, change+chunks, "messages", "feed_transactions"), nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	ce := nextWatch(t, w).(*ChangeEvent)
	if ce.Txn == nil || *ce.Txn != 7 || string(ce.Tag) != "t" || len(ce.Messages) != 0 || !reflect.DeepEqual(ce.TxnTables, wantTxnTables) {
		t.Fatalf("%+v", ce)
	}
	fe := nextWatch(t, w).(*ChunksEvent)
	if fe.Txn == nil || *fe.Txn != 7 || !reflect.DeepEqual(fe.TxnTables, wantTxnTables) {
		t.Fatalf("%+v", fe)
	}
}

func TestReplicationPushesRoundTrip(t *testing.T) {
	epoch := testfixture.RespBulk(testfixture.WatchEpoch)
	commit := func(rev int64, tail ...string) string {
		return testfixture.Push(append([]string{testfixture.RespBulk("replication"), epoch, testfixture.RespInt(rev), testfixture.RespInt(123),
			testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray()}, tail...)...)
	}
	column := testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespNull)
	frames := []string{
		commit(11, testfixture.RespBulk("tag"), testfixture.RespNull, testfixture.RespNull),
		commit(12, testfixture.RespBulk(""), testfixture.RespInt(7), txnTables()),
		testfixture.Push(testfixture.RespBulk("schema"), testfixture.RespMap("epoch", epoch, "revision", testfixture.RespInt(13),
			"schema_version", testfixture.RespInt(2), "dims", testfixture.RespInt(2), "columns", testfixture.RespArray(column),
			"chunk_columns", testfixture.RespArray(), "checks", testfixture.RespArray(), "step", testfixture.RespArray(),
			"block_schema", testfixture.RespBulk("\x00b"), "chunk_schema", testfixture.RespBulk("\x00c"))),
		testfixture.Push(testfixture.RespBulk("collect"), epoch, testfixture.RespInt(14), testfixture.RespArray(ints(-1, 0, 11, 123))),
		testfixture.Push(testfixture.RespBulk("compact"), epoch, testfixture.RespInt(15), testfixture.RespInt(12)),
		testfixture.Push(testfixture.RespBulk("progress"), epoch, testfixture.RespInt(16)),
	}
	s := feedServer(t, strings.Join(frames, ""), "replication_watch", "replication_apply_maintenance", "replication_apply_group", "replication_apply_tables")
	c := newTestClient(t, s, nil)
	ctx := t.Context()
	w, err := c.WatchReplication(ctx, "world", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i, frame := range frames {
		event := nextWatch(t, w)
		push, ok := event.(ReplicationPush)
		if !ok || string(push.ApplyBytes()) != frame {
			t.Fatalf("push %d: %+v", i, event)
		}
		switch e := event.(type) {
		case *ReplicationEvent:
			if e.Tag == nil || (i == 1) != (e.Txn != nil) || (i == 1 && !reflect.DeepEqual(e.TxnTables, wantTxnTables)) {
				t.Fatalf("%+v", e)
			}
		case *ReplicationSchemaEvent:
			if string(e.BlockSchema) != "\x00b" || string(e.ChunkSchema) != "\x00c" {
				t.Fatalf("%+v", e)
			}
		}
		if got, err := c.Apply(ctx, push.ApplyBytes()); err != nil || got != ApplyApplied {
			t.Fatal(got, err)
		}
	}
	other := strings.Replace(frames[1], testfixture.WatchEpoch, promotedEpoch, 1)
	if _, err := c.ApplyGroup(ctx, []byte(frames[1]), []byte(other)); err != nil || s.LastCommand(t) != "APPLY GROUP $1 $2" {
		t.Fatal(err, s.LastCommand(t))
	}
	if _, err := c.ApplyGroup(ctx, []byte(frames[5])); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}

	s = feedServer(t, "", "replication_apply_group")
	c = newTestClient(t, s, nil)
	_, schema := c.Apply(ctx, []byte(frames[2]))
	_, tables := c.ApplyGroup(ctx, []byte(frames[1]), []byte(other))
	for _, err := range []error{schema, tables} {
		if !errors.Is(err, ErrProtocol) {
			t.Error(err)
		}
	}
	if _, err := c.ApplyGroup(ctx, []byte(frames[0]), []byte(frames[0])); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreAllowSplitWire(t *testing.T) {
	epoch := testfixture.RespBulk(testfixture.WatchEpoch)
	s := fakeserver.New(t, fakeserver.RespondWith(testfixture.RespMap("table", testfixture.RespBulk("copy"), "epoch", epoch, "parent_epoch", epoch,
		"fork_revision", testfixture.RespInt(9), "files", testfixture.RespInt(1), "bytes", testfixture.RespInt(2),
		"split_transactions", testfixture.RespArray(testfixture.RespInt(3), testfixture.RespInt(5)))))
	c := newTestClient(t, s, nil)
	got, err := c.RestoreTable(t.Context(), "nightly", "world", RestoreOptions{As: "copy", AllowSplit: true})
	if err != nil || !reflect.DeepEqual(got.SplitTransactions, []uint64{3, 5}) || s.LastCommand(t) != "RESTORE TABLE world FROM 'nightly' AS copy ALLOW SPLIT" {
		t.Fatalf("%+v %v %s", got, err, s.LastCommand(t))
	}
}

func TestReplicationGroupMembersAndMode(t *testing.T) {
	g := &testGroup{monitor: true}
	const add, remove = "ALTER REPLICATION GROUP ADD MEMBER 'b'", "ALTER REPLICATION GROUP REMOVE MEMBER 'b'"
	g.handle = func(id string, conn net.Conn, statement string) bool {
		switch statement {
		case add:
			fakeserver.WriteSimple(conn, "OK")
		case "ALTER REPLICATION GROUP ADD MEMBER 'db-1'":
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=unknown_member membership change refused")
		case remove:
			fakeserver.WriteServerError(conn, "ERR OUTCOME_UNKNOWN stage=replication_membership check the committed group membership")
		default:
			return false
		}
		if id != "a" {
			t.Error("a membership change went to", id)
		}
		return true
	}
	g.start(t)
	c := g.connect(t)
	if err := c.AddReplicationGroupMember(t.Context(), "b"); err != nil {
		t.Fatal(err)
	}
	if err := c.AddReplicationGroupMember(t.Context(), "db-1"); !IsReason(err, "unknown_member") {
		t.Fatal(err)
	}
	if err := c.RemoveReplicationGroupMember(t.Context(), "b"); !IsCode(err, CodeOutcomeUnknown) {
		t.Fatal(err)
	}
	if err := c.AddReplicationGroupMember(t.Context(), "b'"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if n := strings.Count(strings.Join(g.a.Commands(), "\n"), "REMOVE MEMBER"); n != 1 {
		t.Fatal("an unknown outcome was repeated:", n)
	}

	reply := fakeserver.AppendMapFields(g.info("a", true), testfixture.RespMap("mode", testfixture.RespBulk("synchronous"),
		"durable_index", testfixture.RespInt(9), "applied_durable_index", testfixture.RespInt(8),
		"progress", testfixture.RespArray(testfixture.RespMap("member_id", testfixture.RespBulk("b"),
			"identity", testfixture.RespBulk(memberIdentity("b")), "connected", testfixture.RespBool(true),
			"matched_index", testfixture.RespInt(7), "applied_index", testfixture.RespInt(6), "needs_snapshot", testfixture.RespBool(true)))))
	direct := newTestClient(t, fakeserver.New(t, fakeserver.RespondWith(reply)), nil)
	info, err := direct.ShowReplicationGroup(t.Context())
	if err != nil || info.Mode != "synchronous" || info.DurableIndex != 9 || info.AppliedDurableIndex != 8 ||
		!reflect.DeepEqual(info.Progress, []ReplicationProgress{{MemberID: "b", Identity: memberIdentity("b"), Connected: true, MatchedIndex: 7, AppliedIndex: 6, NeedsSnapshot: true}}) {
		t.Fatalf("%+v %v", info, err)
	}
	if err := direct.AddReplicationGroupMember(t.Context(), "b"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}
