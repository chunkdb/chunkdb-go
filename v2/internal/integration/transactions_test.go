package integration_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationTransactionCommit(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)
	observer := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })

	if _, err := client.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 1, "name": "old"}); err != nil {
		t.Fatalf("SetBlock: %v", err)
	}
	// Two chunks, (0, 0) and (5, 5), written together.
	version, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		block, err := tx.GetBlock(ctx, "", 0, 0, "id")
		if err != nil {
			return err
		}
		if err := tx.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": block["id"].(uint64) + 1, "name": "new"}); err != nil {
			return err
		}
		if err := tx.SetBlock(ctx, "", 20, 20, chunkdb.Record{"id": 7}); err != nil {
			return err
		}
		// The transaction reads its own writes.
		own, err := tx.GetBlock(ctx, "", 0, 0, "id", "name")
		if err != nil || !sameRecord(own, chunkdb.Record{"id": uint64(2), "name": "new"}) {
			t.Errorf("own write: got %v, %v", own, err)
		}
		// Nobody else sees them before COMMIT.
		if got, err := observer.GetBlock(ctx, "", 20, 20); err != nil || got != nil {
			t.Errorf("another client sees an uncommitted write: %v, %v", got, err)
		}
		return nil
	})
	if err != nil || version == 0 {
		t.Fatalf("Transaction: %d, %v", version, err)
	}
	for _, at := range []chunkdb.ChunkCoord{{CX: 0, CY: 0}, {CX: 5, CY: 5}} {
		chunk, err := client.GetChunk(ctx, "", at.CX, at.CY)
		if err != nil || chunk.Version != version {
			t.Fatalf("chunk %v: version %v, %v; want %d", at, chunk, err, version)
		}
	}
	if got, err := client.GetBlock(ctx, "", 20, 20, "id"); err != nil || got["id"] != uint64(7) {
		t.Fatalf("got %v, %v", got, err)
	}

	// A transaction that writes nothing commits with no version, and one that
	// sends nothing sends no BEGIN.
	version, err = client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		_, err := tx.GetChunk(ctx, "", 0, 0)
		return err
	})
	if err != nil || version != 0 {
		t.Fatalf("read-only Transaction: %d, %v", version, err)
	}
	if version, err := client.Transaction(ctx, func(*chunkdb.Tx) error { return nil }); err != nil || version != 0 {
		t.Fatalf("empty Transaction: %d, %v", version, err)
	}

	// Chunk writes, deletes and area reads inside a transaction.
	version, err = client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		chunk, err := tx.GetChunk(ctx, "", 5, 5)
		if err != nil {
			return err
		}
		chunk.SetBlock(1, 1, chunkdb.Record{"id": 11})
		if err := tx.SetChunk(ctx, "", 9, 9, chunk); err != nil {
			return err
		}
		if err := tx.DeleteBlock(ctx, "", 20, 20); err != nil {
			return err
		}
		area, err := tx.GetArea(ctx, "", 5, 5, 9, 9, "id")
		if err != nil {
			return err
		}
		if len(area) != 1 || area[0].CX != 9 || area[0].CY != 9 {
			t.Errorf("area: got %+v", area)
		}
		return nil
	})
	if err != nil || version == 0 {
		t.Fatalf("Transaction: %d, %v", version, err)
	}
	if got, err := client.GetBlock(ctx, "", 37, 37, "id"); err != nil || got["id"] != uint64(11) {
		t.Fatalf("got %v, %v", got, err)
	}
	if got, err := client.GetBlock(ctx, "", 20, 20); err != nil || got != nil {
		t.Fatalf("got %v, %v; want the deleted block absent", got, err)
	}
}

func TestIntegrationTransactionSnapshotAndConflict(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	other := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)
	if _, err := client.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 100}); err != nil {
		t.Fatalf("SetBlock: %v", err)
	}
	if _, err := client.SetBlock(ctx, "", 8, 0, chunkdb.Record{"id": 1}); err != nil {
		t.Fatalf("SetBlock: %v", err)
	}

	// The first attempt reads block (0, 0), then another client changes it:
	// the transaction keeps reading its snapshot, and COMMIT answers CONFLICT.
	// The second attempt reads the new value and commits.
	attempts := 0
	var seen []uint64
	version, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		attempts++
		block, err := tx.GetBlock(ctx, "", 0, 0, "id")
		if err != nil {
			return err
		}
		if attempts == 1 {
			if _, err := other.SetBlock(ctx, "", 1, 1, chunkdb.Record{"id": 5}); err != nil {
				t.Errorf("SetBlock: %v", err)
			}
			if _, err := other.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 200}); err != nil {
				t.Errorf("SetBlock: %v", err)
			}
			again, err := tx.GetBlock(ctx, "", 0, 0, "id")
			if err != nil || again["id"] != uint64(100) {
				t.Errorf("the snapshot moved: got %v, %v", again, err)
			}
			if absent, err := tx.GetBlock(ctx, "", 1, 1); err != nil || absent != nil {
				t.Errorf("the snapshot moved: got %v, %v", absent, err)
			}
		}
		seen = append(seen, block["id"].(uint64))
		// Move 10 from block (0, 0) to block (8, 0), another chunk.
		from := block["id"].(uint64)
		to, err := tx.GetBlock(ctx, "", 8, 0, "id")
		if err != nil {
			return err
		}
		if err := tx.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": from - 10}); err != nil {
			return err
		}
		return tx.SetBlock(ctx, "", 8, 0, chunkdb.Record{"id": to["id"].(uint64) + 10})
	})
	if err != nil || version == 0 {
		t.Fatalf("Transaction: %d, %v", version, err)
	}
	if attempts != 2 || !slices.Equal(seen, []uint64{100, 200}) {
		t.Fatalf("got %d attempts that saw %v, want 2 that saw [100 200]", attempts, seen)
	}
	if got, _ := client.GetBlock(ctx, "", 0, 0, "id"); got["id"] != uint64(190) {
		t.Fatalf("got %v, want 190", got)
	}
	if got, _ := client.GetBlock(ctx, "", 8, 0, "id"); got["id"] != uint64(11) {
		t.Fatalf("got %v, want 11", got)
	}

	// Past the retry limit, Transaction returns the conflict.
	attempts = 0
	_, err = client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		attempts++
		if _, err := tx.GetBlock(ctx, "", 0, 0); err != nil {
			return err
		}
		if _, err := other.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": attempts}); err != nil {
			t.Errorf("SetBlock: %v", err)
		}
		return tx.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 0})
	}, chunkdb.TxRetries(1))
	var conflict *chunkdb.ConflictError
	if !errors.As(err, &conflict) || conflict.Reason != chunkdb.ConflictChunkChanged || !errors.Is(err, chunkdb.ErrConflict) ||
		!errors.Is(err, chunkdb.ErrServer) || attempts != 2 {
		t.Fatalf("got %v after %d attempts, want a chunk_changed conflict after 2", err, attempts)
	}
	if got, _ := client.GetBlock(ctx, "", 0, 0, "id"); got["id"] != uint64(2) {
		t.Fatalf("got %v, want the other client's 2", got)
	}
}

func TestIntegrationTransactionCommonCut(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	other := testclient.Connect(t, server, nil)
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)
	createTable(t, client, "inputs", typesSpec)
	for _, table := range []string{"things", "inputs"} {
		if _, err := client.SetBlock(ctx, table, 0, 0, chunkdb.Record{"id": 1}); err != nil {
			t.Fatal(err)
		}
	}

	var seen []uint64
	version, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		if _, err := tx.GetBlock(ctx, "things", 0, 0, "id"); err != nil {
			return err
		}
		// Change inputs before its first read, after the common cut was captured.
		if len(seen) == 0 {
			if _, err := other.SetBlock(ctx, "inputs", 0, 0, chunkdb.Record{"id": 2}); err != nil {
				return err
			}
		}
		input, err := tx.GetBlock(ctx, "inputs", 0, 0, "id")
		if err != nil {
			return err
		}
		id, ok := input["id"].(uint64)
		if !ok {
			return fmt.Errorf("missing input id: %v", input)
		}
		seen = append(seen, id)
		return tx.SetBlock(ctx, "things", 0, 0, chunkdb.Record{"id": id + 10})
	}, chunkdb.TxRetries(1))
	if err != nil || version == 0 || !slices.Equal(seen, []uint64{1, 2}) {
		t.Fatalf("Transaction saw %v and returned %d, %v; want [1 2] and a commit", seen, version, err)
	}
	if got, err := other.GetBlock(ctx, "things", 0, 0, "id"); err != nil || got["id"] != uint64(12) {
		t.Fatalf("got %v, %v; want the retried result 12", got, err)
	}
}

func TestIntegrationTransactionBlockRebase(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	other := testclient.Connect(t, server, nil)
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)
	for _, x := range []int64{0, 1} {
		if _, err := client.SetBlock(ctx, "things", x, 0, chunkdb.Record{"id": 1}); err != nil {
			t.Fatal(err)
		}
	}
	version, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		if err := tx.SetBlock(ctx, "things", 0, 0, chunkdb.Record{"id": 2}); err != nil {
			return err
		}
		_, err := other.SetBlock(ctx, "things", 1, 0, chunkdb.Record{"id": 3})
		return err
	}, chunkdb.TxRetries(0))
	if err != nil || version == 0 {
		t.Fatalf("disjoint edits in the same chunk: %d, %v", version, err)
	}
	for x, want := range []uint64{2, 3} {
		got, err := client.GetBlock(ctx, "things", int64(x), 0, "id")
		if err != nil || got["id"] != want {
			t.Fatalf("after rebase, block %d: got %v, %v; want id %d", x, got, err, want)
		}
	}

	_, err = client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		if _, err := tx.GetChunk(ctx, "things", 0, 0); err != nil {
			return err
		}
		if err := tx.SetBlock(ctx, "things", 0, 0, chunkdb.Record{"id": 4}); err != nil {
			return err
		}
		_, err := other.SetBlock(ctx, "things", 1, 0, chunkdb.Record{"id": 5})
		return err
	}, chunkdb.TxRetries(0))
	var conflict *chunkdb.ConflictError
	if !errors.As(err, &conflict) || conflict.Reason != chunkdb.ConflictChunkChanged {
		t.Fatalf("whole-chunk dependency: got %v, want chunk_changed", err)
	}
	for x, want := range []uint64{2, 5} {
		got, err := client.GetBlock(ctx, "things", int64(x), 0, "id")
		if err != nil || got["id"] != want {
			t.Fatalf("block %d: got %v, %v; want id %d", x, got, err, want)
		}
	}
}

func TestIntegrationTransactionRollback(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)
	createTable(t, client, "others", typesSpec)

	errStop := errors.New("stop")
	attempts := 0
	_, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		attempts++
		if err := tx.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 1}); err != nil {
			return err
		}
		return errStop
	})
	if !errors.Is(err, errStop) || attempts != 1 {
		t.Fatalf("got %v after %d attempts, want errStop after 1", err, attempts)
	}
	if got, err := client.GetBlock(ctx, "", 0, 0); err != nil || got != nil {
		t.Fatalf("a rolled back write applied: %v, %v", got, err)
	}

	// Failed statements leave the transaction open. On an older server they
	// include a write to a second table, whose reads work.
	severalTables := client.ServerInfo().Supports("feed_transactions")
	version, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		if err := tx.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 1, "small": 8}); !errors.Is(err, chunkdb.ErrProtocol) {
			t.Errorf("got %v, want a request error", err)
		}
		if err := tx.SetBlock(ctx, "", 0, 0, chunkdb.Record{"small": 1}); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
			t.Errorf("got %v, want INVALID_ARGUMENT for a missing REQUIRED column", err)
		}
		if err := tx.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 3}); err != nil {
			return err
		}
		if got, err := tx.GetBlock(ctx, "others", 0, 0, "id"); err != nil || got != nil {
			t.Errorf("second-table read: got %v, %v; want an absent block", got, err)
		}
		err := tx.SetBlock(ctx, "others", 0, 0, chunkdb.Record{"id": 4})
		if severalTables {
			return err
		}
		var refusal *chunkdb.Error
		if !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) || !errors.As(err, &refusal) || refusal.Metadata.Reason != "invalid_argument" {
			t.Errorf("second-table write: got %v, want INVALID_ARGUMENT reason=invalid_argument", err)
		}
		return nil
	})
	if err != nil || version == 0 {
		t.Fatalf("Transaction: %d, %v", version, err)
	}
	if got, _ := client.GetBlock(ctx, "", 0, 0, "id"); got["id"] != uint64(3) {
		t.Fatalf("got %v", got)
	}
	if got, err := client.GetBlock(ctx, "others", 0, 0, "id"); err != nil || (got != nil) != severalTables {
		t.Fatalf("second-table write: %v, %v; want it applied: %t", got, err, severalTables)
	}

	// A Tx used after its function returned refuses statements.
	var escaped *chunkdb.Tx
	if _, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error { escaped = tx; return nil }); err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	if err := escaped.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 9}); err == nil || !strings.Contains(err.Error(), "ended") {
		t.Fatalf("got %v, want a refusal", err)
	}
}

func TestIntegrationTransactionRefusedStatements(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{AuthNone: true})
	raw := openProtocolSocket(t, server)
	client := testclient.Connect(t, server, nil)
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)

	// On a dedicated protocol socket, the server refuses all but
	// the block, chunk and area statements, DESCRIBE and PING inside a
	// transaction, and IF VERSION, and keeps the transaction open.
	steps := []struct {
		statement string
		code      string
	}{
		{"BEGIN", ""},
		{"SET BLOCK 0 0 IN things id = 4", ""},
		{"SCAN CHUNKS FROM things", chunkdb.CodeInvalidArgument},
		{"DESCRIBE things", ""},
		{"SHOW TABLES", chunkdb.CodeInvalidArgument},
		{"FLUSH WAL", chunkdb.CodeInvalidArgument},
		{"SET BLOCK 0 0 IN things id = 5 IF VERSION 1", chunkdb.CodeInvalidArgument},
		{"PING", ""},
	}
	for _, step := range steps {
		raw.send(step.statement)
		reply := raw.read()
		if reply.Code != step.code || (reply.Kind == chunkdb.ReplyError) != (step.code != "") {
			t.Fatalf("%s: got %v, want code %q", step.statement, reply, step.code)
		}
	}
	raw.send("COMMIT")
	reply := raw.read()
	if version, ok := reply.Uint64(); !ok || version == 0 {
		t.Fatalf("COMMIT: %v", reply)
	}
	if got, _ := client.GetBlock(ctx, "things", 0, 0, "id"); got["id"] != uint64(4) {
		t.Fatalf("got %v", got)
	}
	raw.send("COMMIT")
	if reply := raw.read(); reply.Code != chunkdb.CodeInvalidArgument {
		t.Fatalf("COMMIT without a transaction: got %v", reply)
	}
	raw.send("ROLLBACK")
	if reply := raw.read(); reply.Text != "OK" {
		t.Fatalf("ROLLBACK without a transaction: %v", reply)
	}
}

func TestIntegrationTransactionDisconnectRollsBack(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)

	// A cancelled statement drops the connection, which rolls the
	// transaction back; the client reconnects outside any transaction.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		if err := tx.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 1}); err != nil {
			return err
		}
		_, err := tx.GetBlock(cancelled, "", 0, 0)
		if !errors.Is(err, chunkdb.ErrTimeout) {
			t.Errorf("got %v, want a timeout", err)
		}
		// Later statements fail with the dropped connection's error and are
		// never sent on a new connection.
		if err := tx.SetBlock(ctx, "", 1, 1, chunkdb.Record{"id": 2}); err == nil {
			t.Error("a statement after the dropped connection succeeded")
		}
		return err
	})
	if !errors.Is(err, chunkdb.ErrTimeout) {
		t.Fatalf("got %v, want a timeout", err)
	}
	for _, at := range [][2]int64{{0, 0}, {1, 1}} {
		if got, err := client.GetBlock(ctx, "", at[0], at[1]); err != nil || got != nil {
			t.Fatalf("block %v: got %v, %v; want it absent", at, got, err)
		}
	}
	// The new connection is not inside a transaction: a write has a version.
	if version, err := client.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 1}); err != nil || version == 0 {
		t.Fatalf("SetBlock: %d, %v", version, err)
	}
}

func TestIntegrationTransactionDuration(t *testing.T) {
	const duration = 200 * time.Millisecond
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{
		AuthNone: true, Args: []string{"--txn-max-duration-ms", fmt.Sprint(duration.Milliseconds())},
	})
	client := testclient.Connect(t, server, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	createTable(t, client, "things", typesSpec)
	if _, err := client.Schema(ctx, "things"); err != nil {
		t.Fatal(err)
	}

	// A pause at any point after BEGIN can expire the transaction. Check
	// the reason on the first affected statement, without timing a retry.
	_, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		err := tx.SetBlock(ctx, "things", 0, 0, chunkdb.Record{"id": 1})
		if err == nil {
			<-time.After(duration)
			_, err = tx.GetBlock(ctx, "things", 0, 0)
		}
		if later := tx.SetBlock(ctx, "things", 20, 20, chunkdb.Record{"id": 9}); !errors.Is(later, chunkdb.ErrConflict) {
			t.Errorf("after expiry: %v", later)
		}
		return err
	}, chunkdb.TxRetries(0))
	var conflict *chunkdb.ConflictError
	if !errors.As(err, &conflict) || conflict.Reason != chunkdb.ConflictDuration {
		t.Fatalf("expected duration conflict, got %v", err)
	}

	// On the wire the conflict persists until ROLLBACK.
	raw := openProtocolSocket(t, server)
	raw.send("BEGIN")
	if reply := raw.read(); reply.Text != "OK" {
		t.Fatal(reply)
	}
	<-time.After(duration)
	for _, statement := range []string{"GET BLOCK 30 30 FROM things", "SET BLOCK 31 31 IN things id = 1", "PING", "BEGIN"} {
		raw.send(statement)
		if reply := raw.read(); reply.Code != chunkdb.CodeConflict || reply.Keys["reason"] != chunkdb.ConflictDuration {
			t.Fatalf("%s: got %v, want duration conflict", statement, reply)
		}
	}
	raw.send("ROLLBACK")
	if reply := raw.read(); reply.Text != "OK" {
		t.Fatalf("ROLLBACK: %v", reply)
	}
	for _, at := range [][2]int64{{0, 0}, {20, 20}, {30, 30}, {31, 31}} {
		if got, err := client.GetBlock(ctx, "things", at[0], at[1]); err != nil || got != nil {
			t.Fatalf("block %v: got %v, %v; want it absent", at, got, err)
		}
	}
}

func TestIntegrationTransactionConflictAtAStatement(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)
	if _, err := client.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 1}); err != nil {
		t.Fatal(err)
	}
	// ALTER TABLE during a transaction ends it with CONFLICT table_changed;
	// the next attempt uses the new schema.
	other := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	attempts := 0
	_, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		attempts++
		if _, err := tx.GetBlock(ctx, "", 0, 0); err != nil {
			return err
		}
		if attempts == 1 {
			if err := other.AddColumn(ctx, "", chunkdb.ColumnDef{Name: "extra", Type: chunkdb.TypeUint(8), Default: 3}); err != nil {
				t.Errorf("AddColumn: %v", err)
			}
		}
		return tx.SetBlock(ctx, "", 0, 0, chunkdb.Record{"extra": 4})
	})
	if err != nil || attempts != 2 {
		t.Fatalf("Transaction: %v after %d attempts", err, attempts)
	}
	if got, _ := client.GetBlock(ctx, "", 0, 0, "extra"); got["extra"] != uint64(4) {
		t.Fatalf("got %v", got)
	}
}

func TestIntegrationCommitQuotaRollsBack(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	ctx := t.Context()
	admin := testclient.Connect(t, server, nil)
	createTable(t, admin, "things", typesSpec)
	const password = "limited-password"
	if err := admin.CreateUser(ctx, "limited", password, chunkdb.CreateUserOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := admin.Grant(ctx, chunkdb.RightWrite, "things", "limited"); err != nil {
		t.Fatal(err)
	}
	writer := testclient.Connect(t, server, func(o *chunkdb.Options) { o.URI = server.URIAs("limited", password) })
	if _, err := writer.Schema(ctx, "things"); err != nil {
		t.Fatal(err)
	}
	limit := func(n uint64) {
		t.Helper()
		if err := admin.SetUserLimits(ctx, "limited", chunkdb.UserLimits{StatementsPerSec: &n}); err != nil {
			t.Fatal(err)
		}
	}
	// COMMIT is refused only while BEGIN is inside the one-second quota
	// window. After a longer pause it may succeed; then undo the write and
	// start a new window.
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		limit(2)
		started := time.Now()
		_, err = writer.Transaction(ctx, func(tx *chunkdb.Tx) error {
			return tx.SetBlock(ctx, "things", 0, 0, chunkdb.Record{"id": 1})
		})
		if err != nil || time.Since(started) < time.Second {
			break
		}
		limit(0)
		if _, err := admin.DeleteBlock(ctx, "things", 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	var refused *chunkdb.Error
	if !errors.As(err, &refused) || refused.Command != "COMMIT" || refused.ServerCode != chunkdb.CodeRateLimited || refused.RetryClass != chunkdb.RetryBackoff {
		t.Fatalf("expected quota refusal at COMMIT, got %v", err)
	}
	limit(0)
	for _, reader := range []*chunkdb.Client{writer, admin} {
		if got, err := reader.GetBlock(ctx, "things", 0, 0); err != nil || got != nil {
			t.Fatalf("staged value visible after refused COMMIT: %v, %v", got, err)
		}
	}
	if version, err := writer.SetBlock(ctx, "things", 1, 1, chunkdb.Record{"id": 2}); err != nil || version == 0 {
		t.Fatalf("expected autocommit after refused COMMIT: %d, %v", version, err)
	}
}

func TestIntegrationPoolTransaction(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	pool, err := chunkdb.ConnectPool(t.Context(), chunkdb.PoolOptions{
		Options:        chunkdb.Options{URI: server.URI + "things", ConnectTimeout: 5 * time.Second, CommandTimeout: 5 * time.Second},
		MaxConnections: 2,
	})
	if err != nil {
		t.Fatalf("ConnectPool: %v", err)
	}
	defer func() { _ = pool.Close() }()
	ctx := t.Context()
	if err := pool.WithClient(ctx, func(ctx context.Context, c *chunkdb.Client) error { return c.CreateTable(ctx, "", typesSpec) }); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	version, err := pool.Transaction(ctx, func(tx *chunkdb.Tx) error {
		if err := tx.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 1}); err != nil {
			return err
		}
		// Another operation of the pool runs on another connection, outside
		// the transaction.
		if got, err := pool.GetBlock(ctx, "", 0, 0); err != nil || got != nil {
			t.Errorf("got %v, %v; want the uncommitted block absent", got, err)
		}
		return nil
	})
	if err != nil || version == 0 {
		t.Fatalf("Transaction: %d, %v", version, err)
	}
	if got, err := pool.GetBlock(ctx, "", 0, 0, "id"); err != nil || got["id"] != uint64(1) {
		t.Fatalf("got %v, %v", got, err)
	}
}
