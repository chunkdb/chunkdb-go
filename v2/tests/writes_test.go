package chunkdb_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestAggregateAndReturningTransactionWire(t *testing.T) {
	const set = "SET BLOCK -1 2 0 IN space n = $1 RETURNING n"
	const del = "DELETE BLOCK -1 2 0 FROM space IF n > $1 RETURNING OLD n"
	const aggregate = "AGGREGATE CHUNK -1 2 0 FROM space COUNT(*), SUM(n)"
	const byChunk = "AGGREGATE CHUNK -1 2 0 FROM space COUNT(*) WHERE n > $1 BY CHUNK"
	returned := testfixture.RespMap("applied", testfixture.RespBool(true), "version", testfixture.RespNull,
		"rows", testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(9))))
	frames := map[string]string{
		"BEGIN":          "+OK\r\n",
		"DESCRIBE space": testfixture.ModelDescription(3, false),
		"ROLLBACK":       "+OK\r\n",
		set:              returned,
		del:              testfixture.RespMap("applied", testfixture.RespBool(false), "version", testfixture.RespNull, "rows", testfixture.RespArray()),
		aggregate:        testfixture.RespMap("count(*)", testfixture.RespInt(1), "sum(n)", testfixture.RespInt(9)),
		byChunk:          testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(1))),
	}
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		if frame, ok := frames[line]; ok {
			fakeserver.WriteRaw(conn, frame)
		} else {
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	c := newTestClient(t, s, nil)
	ctx := t.Context()
	rollback := errors.New("discard staged changes")
	_, err := c.Transaction(ctx, func(tx *Tx) error {
		r := Returning{Columns: []string{"n"}}
		result, err := tx.SetBlock3DReturning(ctx, "space", -1, 2, 0, Record{"n": 9}, r)
		if err != nil {
			return err
		}
		if !result.Applied || result.Version != nil || !reflect.DeepEqual(result.Rows, []ReturnedRow{{X: -1, Y: 2, Values: Record{"n": uint64(9)}}}) {
			t.Error(result)
		}
		r.Old = true
		refused, err := tx.DeleteBlock3DReturning(ctx, "space", -1, 2, 0, r, If("n > $1"), WithArgs(Arg{Column: "n", Value: 20}))
		if err != nil {
			return err
		}
		if refused.Applied || refused.Version != nil || len(refused.Rows) != 0 {
			t.Error(refused)
		}
		selector := ChunkSelector{Chunk3D: &ChunkCoord3D{CX: -1, CY: 2}}
		summary, err := tx.Aggregate(ctx, "space", selector, CountAll(), SumOf("n"))
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(summary.Values, []any{int64(1), int64(9)}) {
			t.Error(summary)
		}
		rows, err := tx.AggregateByChunkWhere(ctx, "space", selector, Where("n > $1", Arg{Column: "n", Value: 4}), CountAll())
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(rows, []AggregateRow{{CX: -1, CY: 2, Values: []any{int64(1)}}}) {
			t.Error(rows)
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	want := []string{"BEGIN", "DESCRIBE space", set, del, aggregate, byChunk, "ROLLBACK"}
	if got := s.Commands(); len(got) == 0 || fakeserver.VerbOf(got[0]) != "HELLO" || !slices.Equal(got[1:], want) {
		t.Fatal(got)
	}
}

// txServer is a fake server with transactions: BEGIN, COMMIT and ROLLBACK
// keep a per-connection state, writes inside a transaction answer _, and
// everything else is answered like genericHandler. After a CONFLICT from a
// statement, every statement answers the same CONFLICT until ROLLBACK (+OK)
// or COMMIT (the CONFLICT again) closes the transaction. It logs every
// statement after HELLO as "<connection>:<statement>".
type txServer struct {
	mu    sync.Mutex
	conns map[net.Conn]int
	inTx  map[net.Conn]bool
	// conflicted holds the CONFLICT a statement got, per connection.
	conflicted map[net.Conn]string
	log        []string
	// commits are the replies to the next COMMITs; :42 once they run out.
	commits []string
	// replies answer the next statements of the given verb ("GET BLOCK")
	// inside a transaction instead of the default.
	replies map[string][]string
}

func newTxServer(t *testing.T) (*fakeserver.Server, *txServer) {
	t.Helper()
	state := &txServer{
		conns: make(map[net.Conn]int), inTx: make(map[net.Conn]bool), conflicted: make(map[net.Conn]string),
		replies: make(map[string][]string),
	}
	return fakeserver.New(t, fakeserver.WithHello(state.handle)), state
}

func (s *txServer) handle(server *fakeserver.Server, conn net.Conn, statement string) {
	s.mu.Lock()
	id, ok := s.conns[conn]
	if !ok {
		id = len(s.conns) + 1
		s.conns[conn] = id
	}
	s.log = append(s.log, strconv.Itoa(id)+":"+statement)
	command := routing.Command(statement)
	inTx := s.inTx[conn]
	var reply string
	switch conflict := s.conflicted[conn]; {
	case conflict != "" && command == "ROLLBACK":
		delete(s.conflicted, conn)
		delete(s.inTx, conn)
		reply = "+OK\r\n"
	case conflict != "":
		if command == "COMMIT" {
			delete(s.conflicted, conn)
			delete(s.inTx, conn)
		}
		reply = conflict
	case command == "BEGIN":
		s.inTx[conn] = true
		reply = "+OK\r\n"
	case command == "ROLLBACK":
		delete(s.inTx, conn)
		reply = "+OK\r\n"
	case command == "COMMIT":
		delete(s.inTx, conn)
		reply = testfixture.RespInt(42)
		if len(s.commits) > 0 {
			reply, s.commits = s.commits[0], s.commits[1:]
		}
	case inTx && len(s.replies[command]) > 0:
		reply, s.replies[command] = s.replies[command][0], s.replies[command][1:]
		if strings.HasPrefix(reply, "-ERR CONFLICT") {
			s.conflicted[conn] = reply
		}
	case inTx && (command == "SET BLOCK" || command == "DELETE BLOCK" || command == "SET CHUNK"):
		reply = testfixture.RespNull
	}
	s.mu.Unlock()

	if reply == "" {
		fakeserver.GenericHandler(server, conn, statement)
		return
	}
	fakeserver.WriteRaw(conn, reply)
}

// statements returns the log without connection numbers.
func (s *txServer) statements() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.log))
	for i, entry := range s.log {
		_, out[i], _ = strings.Cut(entry, ":")
	}
	return out
}

func (s *txServer) entries() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

const conflictReply = "-ERR CONFLICT reason=chunk_changed chunk (0, 0) changed after the snapshot\r\n"

func TestTransactionRetriesAfterAConflict(t *testing.T) {
	server, state := newTxServer(t)
	state.commits = []string{conflictReply, testfixture.RespInt(42)}
	client := newTestClient(t, server, nil)

	attempts := 0
	version, err := client.Transaction(t.Context(), func(tx *Tx) error {
		attempts++
		return tx.SetBlock(t.Context(), "world", 0, 0, Record{"id": 1})
	})
	if err != nil || version != 42 || attempts != 2 {
		t.Fatalf("got %d, %v after %d attempts; want 42 after 2", version, err, attempts)
	}
	// The cold schema is fetched inside the transaction, on its connection.
	want := []string{
		"BEGIN", "DESCRIBE world", "SET BLOCK 0 0 IN world id = $1", "COMMIT",
		"BEGIN", "SET BLOCK 0 0 IN world id = $1", "COMMIT",
	}
	if got := state.statements(); !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if got := server.AcceptedConns(); got != 1 {
		t.Fatalf("got %d connections, want 1", got)
	}
}

func TestTransactionSnapshotBusyWire(t *testing.T) {
	server, state := newTxServer(t)
	state.replies["DESCRIBE"] = []string{"-ERR CONFLICT reason=snapshot_busy table 'world' could not join the completed snapshot cut\r\n"}
	client := newTestClient(t, server, nil)
	_, err := client.Transaction(t.Context(), func(tx *Tx) error {
		_, err := tx.GetBlock(t.Context(), "world", 0, 0, "id")
		return err
	}, TxReadOnly(), TxRetries(0))
	var conflict *ConflictError
	if !errors.As(err, &conflict) || conflict.Reason != ConflictSnapshotBusy ||
		conflict.Err.Metadata.Reason != ConflictSnapshotBusy || conflict.Err.RetryClass != RetryRerun {
		t.Fatalf("got %v, want retryable CONFLICT reason=snapshot_busy", err)
	}
	want := []string{"BEGIN READ ONLY", "DESCRIBE world", "ROLLBACK"}
	if got := state.statements(); !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestTransactionRollsBackOnACallbackError(t *testing.T) {
	server, state := newTxServer(t)
	client := newTestClient(t, server, nil)

	errStop := errors.New("stop")
	attempts := 0
	_, err := client.Transaction(t.Context(), func(tx *Tx) error {
		attempts++
		if err := tx.DeleteBlock(t.Context(), "world", 0, 0); err != nil {
			return err
		}
		return errStop
	})
	if !errors.Is(err, errStop) || attempts != 1 {
		t.Fatalf("got %v after %d attempts, want errStop after 1", err, attempts)
	}
	want := []string{"BEGIN", "DELETE BLOCK 0 0 FROM world", "ROLLBACK"}
	if got := state.statements(); !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	// The client goes on outside a transaction on the same connection.
	if err := client.Ping(t.Context()); err != nil || server.AcceptedConns() != 1 {
		t.Fatalf("Ping: %v on %d connections", err, server.AcceptedConns())
	}
}

func TestTransactionDoesNotRetryMigrationMismatch(t *testing.T) {
	for _, priorTransactionConflict := range []bool{false, true} {
		t.Run(strconv.FormatBool(priorTransactionConflict), func(t *testing.T) {
			server, state := newTxServer(t)
			if priorTransactionConflict {
				state.replies["GET BLOCK"] = []string{conflictReply}
			}
			client := newTestClient(t, server, nil)
			migrationServer := fakeserver.New(t, fakeserver.RespondWith("-ERR MIGRATION_MISMATCH migration 'create_world' has a different statement\r\n"))
			migrator := newTestClient(t, migrationServer, nil)
			attempts := 0
			_, err := client.Transaction(t.Context(), func(tx *Tx) error {
				attempts++
				if priorTransactionConflict {
					if _, err := tx.GetBlock(t.Context(), "world", 0, 0, "id"); !errors.Is(err, ErrConflict) {
						t.Fatal(err)
					}
				}
				_, err := migrator.Migrate(t.Context(), []Migration{{Name: "create_world", Statement: "CREATE TABLE world (v u8) CHUNK 2 x 2"}})
				return fmt.Errorf("application startup: %w", err)
			})
			var migration *MigrationError
			var mismatch *Error
			var transaction *ConflictError
			if attempts != 1 || !IsCode(err, CodeMigrationMismatch) || errors.Is(err, ErrConflict) || !errors.As(err, &mismatch) || mismatch.RetryClass != RetryFatal || !errors.As(err, &migration) || errors.As(err, &transaction) {
				t.Fatal(attempts, err)
			}
			want := []string{"BEGIN", "ROLLBACK"}
			if priorTransactionConflict {
				want = []string{"BEGIN", "DESCRIBE world", "GET BLOCK 0 0 FROM world COLUMNS id", "ROLLBACK"}
			}
			if got := state.statements(); !slices.Equal(got, want) || len(migrationServer.Commands()) != 2 {
				t.Fatal(got, migrationServer.Commands())
			}
		})
	}
}

func TestTransactionRetriesWrappedStatementConflict(t *testing.T) {
	server, state := newTxServer(t)
	state.replies["DELETE BLOCK"] = []string{conflictReply}
	client := newTestClient(t, server, nil)
	attempts := 0
	version, err := client.Transaction(t.Context(), func(tx *Tx) error {
		attempts++
		if err := tx.DeleteBlock(t.Context(), "world", 0, 0); err != nil {
			return fmt.Errorf("delete cell: %w", err)
		}
		return nil
	})
	if err != nil || version != 42 || attempts != 2 {
		t.Fatal(version, err, attempts)
	}
	want := []string{"BEGIN", "DELETE BLOCK 0 0 FROM world", "ROLLBACK", "BEGIN", "DELETE BLOCK 0 0 FROM world", "COMMIT"}
	if got := state.statements(); !slices.Equal(got, want) {
		t.Fatal(got)
	}
}

func TestTransactionRetryLimit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		opts     []TxOption
		attempts int
	}{
		{"explicit", []TxOption{TxRetries(2)}, 3},
		{"disabled", []TxOption{TxRetries(0)}, 1},
		{"default", nil, DefaultTxRetries + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, state := newTxServer(t)
			state.mu.Lock()
			state.commits = slices.Repeat([]string{conflictReply}, tc.attempts)
			state.mu.Unlock()
			client := newTestClient(t, server, nil)

			attempts := 0
			_, err := client.Transaction(t.Context(), func(tx *Tx) error {
				attempts++
				return tx.SetBlock(t.Context(), "world", 0, 0, Record{"id": 1})
			}, tc.opts...)
			var conflict *ConflictError
			if !errors.As(err, &conflict) || conflict.Reason != ConflictChunkChanged || !errors.Is(err, ErrConflict) ||
				!errors.Is(err, ErrServer) || errors.Is(err, ErrVersionMismatch) {
				t.Fatalf("got %v, want a chunk_changed conflict", err)
			}
			if attempts != tc.attempts {
				t.Fatalf("got %d attempts, want %d", attempts, tc.attempts)
			}
			const want = "chunkdb: COMMIT: transaction conflict, chunk (0, 0) changed after the snapshot"
			if got := err.Error(); got != want {
				t.Fatalf("got message %q, want %q", got, want)
			}
		})
	}
}

func TestCommitRefusalCleansUpBeforeNextBorrower(t *testing.T) {
	for _, rejectRollback := range []bool{false, true} {
		t.Run(fmt.Sprintf("rollbackRefused=%t", rejectRollback), func(t *testing.T) {
			var mu sync.Mutex
			var active net.Conn
			server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, line string) {
				mu.Lock()
				defer mu.Unlock()
				if line != "BEGIN" && line != "PING" && cn != active {
					t.Error("changed transaction connection", line)
				}
				switch line {
				case "BEGIN":
					active = cn
					fakeserver.WriteSimple(cn, "OK")
				case "DELETE BLOCK 0 0 FROM world":
					fakeserver.WriteRaw(cn, testfixture.RespNull)
				case "COMMIT":
					fakeserver.WriteServerError(cn, "ERR RATE_LIMITED reason=statements_per_sec retry_after_ms=25 quota")
				case "ROLLBACK":
					if rejectRollback {
						fakeserver.WriteServerError(cn, "ERR RATE_LIMITED reason=statements_per_sec quota")
					} else {
						active = nil
						fakeserver.WriteSimple(cn, "OK")
					}
				case "PING":
					if cn == active {
						t.Error("borrowed an open transaction")
					}
					fakeserver.WriteSimple(cn, "PONG")
				default:
					t.Error(line)
					fakeserver.WriteServerError(cn, "ERR INVALID_ARGUMENT unexpected statement")
				}
			}))
			pool := newTestPool(t, server, func(o *PoolOptions) { o.MaxConnections = 1 })
			ctx := t.Context()
			_, err := pool.Transaction(ctx, func(tx *Tx) error { return tx.DeleteBlock(ctx, "world", 0, 0) })
			var refused *Error
			if !errors.As(err, &refused) || !IsCode(err, CodeRateLimited) || refused.Command != "COMMIT" || refused.RetryClass != RetryBackoff ||
				refused.Metadata.RetryAfterMS == nil || *refused.Metadata.RetryAfterMS != 25 {
				t.Fatal(err)
			}
			if err := pool.Ping(ctx); err != nil {
				t.Fatal(err)
			}
			want := []string{"HELLO 3", "BEGIN", "DELETE BLOCK 0 0 FROM world", "COMMIT", "ROLLBACK"}
			if rejectRollback {
				want = append(want, "HELLO 3")
			}
			if got := server.Commands(); !slices.Equal(got, append(want, "PING")) {
				t.Fatal(got)
			}
		})
	}
}

func TestPoolDiscardsUnfinishedTransactions(t *testing.T) {
	for _, mode := range []string{"returned lease", "Goexit"} {
		t.Run(mode, func(t *testing.T) {
			server, _ := newTxServer(t)
			p := newTestPool(t, server, func(o *PoolOptions) { o.MaxConnections = 1 })
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			started, done := make(chan struct{}), make(chan struct{})
			err := p.WithClient(ctx, func(ctx context.Context, c *Client) error {
				go func() {
					defer close(done)
					_, err := c.Transaction(ctx, func(*Tx) error {
						close(started)
						if mode == "Goexit" {
							runtime.Goexit()
						}
						<-ctx.Done()
						return ctx.Err()
					})
					if err == nil {
						t.Error("unfinished transaction succeeded")
					}
				}()
				select {
				case <-started:
				case <-ctx.Done():
					return ctx.Err()
				}
				if mode == "Goexit" {
					<-done
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			err = p.Ping(ctx)
			cancel()
			<-done
			if err != nil {
				t.Fatal(err)
			}
			if got := server.Commands(); !slices.Equal(got, []string{"HELLO 3", "BEGIN", "HELLO 3", "PING"}) {
				t.Fatal(got)
			}
		})
	}
}

func TestTransactionDisconnectCannotResumeAsAutocommit(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, line string) {
		switch line {
		case "BEGIN":
			fakeserver.WriteSimple(cn, "OK")
		case "DELETE BLOCK 0 0 FROM world":
			fakeserver.WriteRaw(cn, testfixture.RespNull)
			_ = cn.Close()
		case "PING":
			fakeserver.WriteSimple(cn, "PONG")
		default:
			t.Error("statement escaped the original connection", line)
			fakeserver.WriteServerError(cn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	p := newTestPool(t, server, func(o *PoolOptions) { o.MaxConnections = 1 })
	ctx := t.Context()
	_, err := p.Transaction(ctx, func(tx *Tx) error {
		if err := tx.DeleteBlock(ctx, "world", 0, 0); err != nil {
			return err
		}
		return tx.DeleteBlock(ctx, "world", 1, 0)
	})
	if !errors.Is(err, ErrConnection) {
		t.Fatal(err)
	}
	if err := p.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if got := server.Commands(); !slices.Equal(got, []string{"HELLO 3", "BEGIN", "DELETE BLOCK 0 0 FROM world", "HELLO 3", "PING"}) {
		t.Fatal(got)
	}
}

func TestTransactionConflictAtAStatement(t *testing.T) {
	server, state := newTxServer(t)
	state.replies["GET BLOCK"] = []string{"-ERR CONFLICT reason=duration the transaction was open longer than 5000 ms\r\n"}
	client := newTestClient(t, server, nil)

	attempts := 0
	version, err := client.Transaction(t.Context(), func(tx *Tx) error {
		attempts++
		_, err := tx.GetBlock(t.Context(), "world", 0, 0)
		if attempts == 1 {
			var conflict *ConflictError
			if !errors.As(err, &conflict) || conflict.Reason != ConflictDuration {
				t.Errorf("got %v, want a duration conflict", err)
			}
			// Nothing is sent after the conflict: the server would answer the
			// same CONFLICT.
			if err := tx.SetBlock(t.Context(), "world", 0, 0, Record{"id": 1}); !errors.Is(err, ErrConflict) {
				t.Errorf("got %v, want the conflict again", err)
			}
			// A callback that drops the conflict still runs again.
			return nil
		}
		return err
	})
	if err != nil || version != 42 || attempts != 2 {
		t.Fatalf("got %d, %v after %d attempts", version, err, attempts)
	}
	// ROLLBACK closes the ended transaction before the next attempt.
	want := []string{
		"BEGIN", "DESCRIBE world", "GET BLOCK 0 0 FROM world COLUMNS id, temp, solid, h, d, mask, name, blob", "ROLLBACK",
		"BEGIN", "GET BLOCK 0 0 FROM world COLUMNS id, temp, solid, h, d, mask, name, blob", "COMMIT",
	}
	if got := state.statements(); !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestTransactionWithoutWritesHasNoVersion(t *testing.T) {
	server, state := newTxServer(t)
	state.commits = []string{testfixture.RespNull}
	client := newTestClient(t, server, nil)

	version, err := client.Transaction(t.Context(), func(tx *Tx) error {
		_, err := tx.GetChunk(t.Context(), "world", 0, 0)
		return err
	})
	if err != nil || version != 0 {
		t.Fatalf("got %d, %v", version, err)
	}

	// A write inside a transaction must answer _, not a version.
	state.replies["SET BLOCK"] = []string{testfixture.RespInt(7)}
	_, err = client.Transaction(t.Context(), func(tx *Tx) error {
		return tx.SetBlock(t.Context(), "world", 0, 0, Record{"id": 1})
	})
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v, want a protocol error", err)
	}

	// CONFLICT classification depends on its code, even without diagnostics.
	state.commits = []string{"-ERR CONFLICT\r\n"}
	if _, err := client.Transaction(t.Context(), func(*Tx) error { return nil }, TxRetries(0)); !errors.Is(err, ErrConflict) || errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v, want a conflict", err)
	}
}

func TestTransactionHoldsTheConnection(t *testing.T) {
	server, state := newTxServer(t)
	client := newTestClient(t, server, func(o *Options) { o.PipelineDepth = 4 })
	ctx := t.Context()

	pinged := make(chan error, 1)
	_, err := client.Transaction(ctx, func(tx *Tx) error {
		if err := tx.SetBlock(ctx, "world", 0, 0, Record{"id": 1}); err != nil {
			return err
		}
		go func() { pinged <- client.Ping(ctx) }()
		// The plain request waits for the transaction to end.
		select {
		case err := <-pinged:
			t.Errorf("Ping finished inside the transaction: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		return tx.SetBlock(ctx, "world", 1, 1, Record{"id": 2})
	})
	if err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	if err := <-pinged; err != nil {
		t.Fatalf("Ping: %v", err)
	}
	got := state.statements()
	if got[len(got)-1] != "PING" || slices.Index(got, "COMMIT") != len(got)-2 {
		t.Fatalf("got %q, want PING after COMMIT", got)
	}

	// Two transactions on one client run one after the other.
	var group sync.WaitGroup
	for i := range 4 {
		group.Add(1)
		go func() {
			defer group.Done()
			_, err := client.Transaction(ctx, func(tx *Tx) error {
				if err := tx.SetBlock(ctx, "world", int64(i), 0, Record{"id": i}); err != nil {
					return err
				}
				return tx.SetBlock(ctx, "world", int64(i), 1, Record{"id": i})
			})
			if err != nil {
				t.Errorf("Transaction: %v", err)
			}
		}()
	}
	group.Wait()
	open := false
	for _, statement := range state.statements() {
		switch statement {
		case "BEGIN":
			if open {
				t.Fatalf("a transaction began inside another: %q", state.statements())
			}
			open = true
		case "COMMIT":
			open = false
		}
	}
}

func TestPoolTransactionUsesItsOwnConnection(t *testing.T) {
	server, state := newTxServer(t)
	pool, err := NewPool(PoolOptions{
		Options:        Options{URI: server.URI(""), ConnectTimeout: 2 * time.Second, CommandTimeout: 2 * time.Second},
		MaxConnections: 2,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	defer func() { _ = pool.Close() }()
	ctx := t.Context()

	version, err := pool.Transaction(ctx, func(tx *Tx) error {
		if err := tx.SetBlock(ctx, "world", 0, 0, Record{"id": 1}); err != nil {
			return err
		}
		// Another operation of the pool goes to another connection while
		// the transaction is open.
		return pool.Ping(ctx)
	})
	if err != nil || version != 42 {
		t.Fatalf("Transaction: %d, %v", version, err)
	}
	entries := state.entries()
	begin := entries[slices.IndexFunc(entries, func(e string) bool { return strings.HasSuffix(e, ":BEGIN") })]
	ping := entries[slices.IndexFunc(entries, func(e string) bool { return strings.HasSuffix(e, ":PING") })]
	if strings.Split(begin, ":")[0] == strings.Split(ping, ":")[0] {
		t.Fatalf("PING ran on the transaction's connection: %q", entries)
	}
}

func TestTransactionPanicDropsTheConnection(t *testing.T) {
	server, state := newTxServer(t)
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	func() {
		defer func() {
			if r := recover(); r != "boom" {
				t.Fatalf("recovered %v, want boom", r)
			}
		}()
		_, _ = client.Transaction(ctx, func(tx *Tx) error {
			if err := tx.SetBlock(ctx, "world", 0, 0, Record{"id": 1}); err != nil {
				return err
			}
			panic("boom")
		})
	}()

	// The dropped connection rolled the transaction back on the server; the
	// client reconnects outside any transaction.
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if got := server.AcceptedConns(); got != 2 {
		t.Fatalf("got %d connections, want 2", got)
	}
	if slices.Contains(state.statements(), "COMMIT") {
		t.Fatalf("got %q, want no COMMIT", state.statements())
	}
}

func TestTransactionAfterItsFunctionReturned(t *testing.T) {
	server, state := newTxServer(t)
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	var escaped *Tx
	if _, err := client.Transaction(ctx, func(tx *Tx) error { escaped = tx; return nil }); err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	if err := escaped.DeleteBlock(ctx, "world", 0, 0); err == nil || !strings.Contains(err.Error(), "ended") {
		t.Fatalf("got %v, want a refusal", err)
	}
	want := []string{"BEGIN", "COMMIT"}
	if got := state.statements(); !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}

	// A cancelled context ends the wait for the connection.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := client.Transaction(cancelled, func(*Tx) error { return nil }); !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v, want a timeout", err)
	}
}

func TestTransactionClosesAStatementConflict(t *testing.T) {
	server, state := newTxServer(t)
	conflict := "-ERR CONFLICT reason=history_limit the table kept too many earlier chunk states\r\n"
	client := newTestClient(t, server, nil)
	ctx := t.Context()

	// A callback that returns another error after the conflict: ROLLBACK,
	// no retry.
	state.replies["SET BLOCK"] = []string{conflict}
	errStop := errors.New("stop")
	attempts := 0
	_, err := client.Transaction(ctx, func(tx *Tx) error {
		attempts++
		_ = tx.SetBlock(ctx, "world", 0, 0, Record{"id": 1})
		return errStop
	})
	if !errors.Is(err, errStop) || attempts != 1 {
		t.Fatalf("got %v after %d attempts, want errStop after 1", err, attempts)
	}

	// Past the retry limit: ROLLBACK after every attempt, then the conflict.
	state.replies["SET BLOCK"] = []string{conflict, conflict}
	_, err = client.Transaction(ctx, func(tx *Tx) error {
		return tx.SetBlock(ctx, "world", 0, 0, Record{"id": 1})
	}, TxRetries(1))
	var typed *ConflictError
	if !errors.As(err, &typed) || typed.Reason != ConflictHistoryLimit {
		t.Fatalf("got %v, want a history_limit conflict", err)
	}

	want := []string{
		"BEGIN", "DESCRIBE world", "SET BLOCK 0 0 IN world id = $1", "ROLLBACK",
		"BEGIN", "SET BLOCK 0 0 IN world id = $1", "ROLLBACK",
		"BEGIN", "SET BLOCK 0 0 IN world id = $1", "ROLLBACK",
		"PING",
	}
	// The connection is out of the transaction afterwards.
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if got := state.statements(); !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}

	// A ROLLBACK that does not answer +OK drops the connection.
	broken := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, statement string) {
		switch routing.Command(statement) {
		case "BEGIN":
			fakeserver.WriteSimple(conn, "OK")
		case "ROLLBACK":
			fakeserver.WriteServerError(conn, "ERR INTERNAL rollback failed")
		default:
			fakeserver.WriteRaw(conn, conflict)
		}
	}))
	other := newTestClient(t, broken, nil)
	if _, err := other.Transaction(ctx, func(tx *Tx) error { return tx.DeleteBlock(ctx, "world", 0, 0) }, TxRetries(0)); !errors.Is(err, ErrConflict) {
		t.Fatalf("got %v, want a conflict", err)
	}
	waitForFinishedConns(t, broken, 1)
}

func TestFoundationTransactionPrivateReadMetadata(t *testing.T) {
	server, state := newTxServer(t)
	state.replies["GET BLOCK"] = []string{testfixture.RespArray(testfixture.RespInt(5), testfixture.RespInt(1), testfixture.RespArray(testfixture.RespInt(7))), testfixture.RespArray(testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray(testfixture.RespInt(9)))}
	state.replies["GET AREA"] = []string{testfixture.RespArray(testfixture.RespInt(1), testfixture.RespArray())}
	c := newTestClient(t, server, nil)
	_, err := c.Transaction(t.Context(), func(tx *Tx) error {
		snapshot, err := tx.GetBlockWithMetadata(t.Context(), "world", 0, 0, "id")
		if err != nil {
			return err
		}
		if snapshot.Version == nil || *snapshot.Version != 5 || snapshot.Record["id"] != uint64(7) {
			t.Fatal(snapshot)
		}
		if err := tx.SetBlock(t.Context(), "world", 0, 0, Record{"id": 9}); err != nil {
			return err
		}
		private, err := tx.GetBlockWithMetadata(t.Context(), "world", 0, 0, "id")
		if err != nil {
			return err
		}
		if private.Version != nil || private.SchemaVersion != 1 || private.Record["id"] != uint64(9) {
			t.Fatal(private)
		}
		area, err := tx.GetAreaWithSchema(t.Context(), "world", 0, 0, 1, 1)
		if err != nil {
			return err
		}
		if area.SchemaVersion != 1 || area.Chunks == nil || len(area.Chunks) != 0 {
			t.Fatal(area)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestTransactionTagAndExplicitEmpty(t *testing.T) {
	const begin = "BEGIN TAG $1"
	const staged = "DELETE BLOCK 0 1 FROM space TAG $1"
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case begin, staged:
			if params := s.ParamsOf(conn); len(params) != 1 || params[0] == nil || len(params[0]) != 0 {
				t.Error("expected explicit empty bulk", params)
			}
			if line == begin {
				fakeserver.WriteSimple(conn, "OK")
			} else {
				fakeserver.WriteRaw(conn, testfixture.RespNull)
			}
		case "COMMIT":
			fakeserver.WriteRaw(conn, testfixture.RespInt(9))
		default:
			t.Error("unexpected statement", line)
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	fn := func(tx *Tx) error { return tx.DeleteBlock(ctx, "space", 0, 1, WithTag(nil)) }
	if version, err := c.Transaction(ctx, fn, TxTag(nil)); err != nil || version != 9 {
		t.Fatal(version, err)
	}
	if _, err := c.Transaction(ctx, fn, TxReadOnly(), TxTag(nil)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := c.Transaction(ctx, fn, TxTag(make([]byte, 257))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if got := server.Commands(); !slices.Equal(got, []string{"HELLO 3", begin, staged, "COMMIT"}) {
		t.Fatal(got)
	}
}

func TestBlockVersionParameterWire(t *testing.T) {
	const set = "SET BLOCK 0 1 IN space n = $1 IF VERSION $2 RETURNING n TAG $3"
	const del = "DELETE BLOCK 0 1 FROM space IF VERSION $1"
	maxVersion := []byte{255, 255, 255, 255, 255, 255, 255, 255}
	s := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, c net.Conn, line string) {
		switch line {
		case "DESCRIBE space":
			fakeserver.WriteRaw(c, testfixture.ModelDescription(2, false))
		case set:
			if params := s.ParamsOf(c); !reflect.DeepEqual(params, [][]byte{{5, 0, 0, 0, 0, 0, 0, 0}, maxVersion, {'t'}}) {
				t.Error(params)
			}
			fakeserver.WriteRaw(c, testfixture.RespMap("applied", "#t\r\n", "version", ":15\r\n",
				"rows", "*1\r\n*3\r\n:0\r\n:1\r\n:5\r\n"))
		case del:
			if params := s.ParamsOf(c); !reflect.DeepEqual(params, [][]byte{maxVersion}) {
				t.Error(params)
			}
			fakeserver.WriteRaw(c, "-ERR VERSION_MISMATCH current=15 reason=version_mismatch\r\n")
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(c, "unexpected")
		}
	}))
	c := newTestClient(t, s, nil)
	guard := IfVersionParameter(^uint64(0))
	got, err := c.SetBlockReturning(t.Context(), "space", 0, 1, Record{"n": 5}, Returning{Columns: []string{"n"}}, guard, WithTag([]byte("t")))
	if err != nil || !got.Applied || got.Version == nil || *got.Version != 15 {
		t.Fatal(got, err)
	}
	if _, err := c.DeleteBlock(t.Context(), "space", 0, 1, guard); !errors.Is(err, ErrVersionMismatch) {
		t.Fatal(err)
	}
	if _, err := c.DeleteBlock(t.Context(), "space", 0, 1, guard, IfVersion(14)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}
