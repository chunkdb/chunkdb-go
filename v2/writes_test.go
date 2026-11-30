package chunkdb

import (
	"errors"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestBlockWriteClause(t *testing.T) {
	clause, err := blockWriteClause("SET BLOCK", []WriteOption{If("coins >= $1"), WithArgs(Arg{"coins", 3})})
	if err != nil || clause.text != " IF coins >= $1" || !reflect.DeepEqual(clause.args, []Arg{{"coins", 3}}) {
		t.Fatalf("%+v %v", clause, err)
	}
	clause, err = blockWriteClause("SET BLOCK", []WriteOption{IfVersion(7)})
	if err != nil || clause.text != " IF VERSION 7" {
		t.Fatalf("%+v %v", clause, err)
	}
	for _, opts := range [][]WriteOption{
		{If("a = 1"), IfVersion(1)},
		{If(" ")},
		{IfAbsent()},
	} {
		if _, err := blockWriteClause("SET BLOCK", opts); !errors.Is(err, ErrProtocol) {
			t.Fatalf("accepted %v", err)
		}
	}
	if _, err := writeClause("SET CHUNK", []WriteOption{If("a = 1")}, true); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := writeClause("SET CHUNK", []WriteOption{WithArgs(Arg{"a", 1})}, true); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestExprOnlyInSetBlockValues(t *testing.T) {
	if _, err := normalize("label", TypeText(16), Expr("label")); !errors.Is(err, ErrProtocol) {
		t.Fatalf("a text column took an Expr: %v", err)
	}
	schema := &Schema{Table: "t", Columns: []Column{{Name: "label", Type: TypeText(16)}}}
	if _, err := encodeArgs("SET BLOCK", schema, []Arg{{"label", Expr("label")}}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("an argument took an Expr: %v", err)
	}
	if _, err := normalizedFormValue(schema.Columns[0], Expr("label")); !errors.Is(err, ErrProtocol) {
		t.Fatalf("a chunk block took an Expr: %v", err)
	}
}

func TestTxBlockClause(t *testing.T) {
	if clause, err := txBlockClause("SET BLOCK", []WriteOption{If("a = $1"), WithArgs(Arg{"a", 1})}); err != nil || clause.text != " IF a = $1" {
		t.Fatalf("%+v %v", clause, err)
	}
	for _, opt := range []WriteOption{IfVersion(1), IfAbsent()} {
		if _, err := txBlockClause("SET BLOCK", []WriteOption{opt}); !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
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

func TestTransactionDoesNotReconnectAfterAClosingErrorReply(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, statement string) {
		switch routing.Command(statement) {
		case "BEGIN":
			fakeserver.WriteSimple(conn, "OK")
		case "SET BLOCK":
			fakeserver.WriteServerError(conn, "ERR PROTOCOL reason=parameter_frame_limit frame exceeds its bound")
			_ = conn.Close()
		default:
			fakeserver.GenericHandler(s, conn, statement)
		}
	}))
	client := newTestClient(t, server, nil)
	attempts := 0
	_, err := client.Transaction(t.Context(), func(tx *Tx) error {
		attempts++
		if _, err := tx.call(t.Context(), "SET BLOCK 0 0 IN world nope = $1", [][]byte{{1}}); !IsCode(err, CodeProtocol) {
			t.Fatalf("got %v, want PROTOCOL", err)
		}
		err := tx.DeleteBlock(t.Context(), "world", 1, 1)
		if !errors.Is(err, ErrConnection) || server.AcceptedConns() != 1 {
			t.Fatalf("statement after closing error: %v on %d connections", err, server.AcceptedConns())
		}
		return err
	})
	if !errors.Is(err, ErrConnection) || attempts != 1 {
		t.Fatalf("got %v after %d attempts, want a connection error without retry", err, attempts)
	}
	if err := client.Ping(t.Context()); err != nil || server.AcceptedConns() != 2 {
		t.Fatalf("Ping after transaction: %v on %d connections", err, server.AcceptedConns())
	}
}

func TestTransactionCommitNotSentDropsTheConnection(t *testing.T) {
	server, state := newTxServer(t)
	client := newTestClient(t, server, func(o *Options) { o.CommandTimeout = 100 * time.Millisecond })

	var held *conn
	_, err := client.Transaction(t.Context(), func(tx *Tx) error {
		if err := tx.DeleteBlock(t.Context(), "world", 0, 0); err != nil {
			return err
		}
		// Another write holds the connection's write turn, so COMMIT gives
		// up waiting for it and is never sent.
		held = tx.conn
		held.writeTurn <- struct{}{}
		return nil
	})
	<-held.writeTurn
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v, want a command timeout", err)
	}
	if slices.Contains(state.statements(), "COMMIT") {
		t.Fatalf("got %q, want no COMMIT sent", state.statements())
	}

	// The transaction is still open on the server, so the next request must
	// not run on its connection.
	if err := client.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if got := server.AcceptedConns(); got != 2 {
		t.Fatalf("got %d connections, want 2", got)
	}
	if got := state.entries(); got[len(got)-1] != "2:PING" {
		t.Fatalf("got %q, want PING on a new connection", got)
	}
}

func TestTransactionLostReplyIsUnknownOnlyForCommit(t *testing.T) {
	for _, lost := range []string{"SET BLOCK", "COMMIT"} {
		t.Run(lost, func(t *testing.T) {
			server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, statement string) {
				switch routing.Command(statement) {
				case lost:
					_ = conn.Close()
				case "BEGIN":
					fakeserver.WriteSimple(conn, "OK")
				case "SET BLOCK":
					fakeserver.WriteRaw(conn, testfixture.RespNull)
				default:
					fakeserver.GenericHandler(s, conn, statement)
				}
			}))
			client := newTestClient(t, server, nil)
			_, err := client.Transaction(t.Context(), func(tx *Tx) error {
				_, err := tx.call(t.Context(), "SET BLOCK 0 0 IN world id = $1", [][]byte{{1}})
				return err
			})
			var typed *Error
			if !errors.As(err, &typed) || !errors.Is(err, ErrConnection) {
				t.Fatalf("got %v, want ErrConnection", err)
			}
			// Before COMMIT the server rolls the transaction back.
			want := RetryClass("")
			if lost == "COMMIT" {
				want = RetryUnknownOutcome
			}
			if typed.RetryClass != want {
				t.Fatalf("got retry class %q, want %q: %v", typed.RetryClass, want, err)
			}
		})
	}
}

func TestWriteTagParameterOrder(t *testing.T) {
	ctx := t.Context()
	const block = "SET BLOCK -1 2 IN space n = $2 IF n = $1 RETURNING n PUBLISH 'space.changed' $3 TAG $4"
	const deleteBlock = "DELETE BLOCK 0 1 FROM space TAG $1"
	const chunk = "SET CHUNK 0 1 IN space $1 IF ABSENT TAG $2"
	const columns = "SET CHUNK 0 1 IN space COLUMNS n $1 TAG $2"
	const metadata = "SET CHUNK 0 1 IN space META title = $1 TAG $2"
	desc := testfixture.ModelDescription(2, false)
	schema, err := parseSchema(fakeserver.ReadOne(t, desc))
	if err != nil {
		t.Fatal(err)
	}
	data := NewChunk(schema)
	form, err := EncodeChunk(schema, data)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := encodeSectionedBlockMutation(schema, data, "n")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][][]byte{
		block:       {{17, 0, 0, 0, 0, 0, 0, 0}, {23, 0, 0, 0, 0, 0, 0, 0}, {'p'}, {0, 255}},
		deleteBlock: {{}},
		chunk:       {form, {'t'}},
		columns:     {projected, {'t'}},
		metadata:    {[]byte("a"), {'t'}},
	}
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, line string) {
		if line == "DESCRIBE space" {
			fakeserver.WriteRaw(conn, desc)
			return
		}
		params := want[line]
		if params == nil || !slices.EqualFunc(params, s.ParamsOf(conn), func(a, b []byte) bool {
			return (a == nil) == (b == nil) && slices.Equal(a, b)
		}) {
			t.Error(line, s.ParamsOf(conn))
		}
		if line == block {
			row := testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(23))
			fakeserver.WriteRaw(conn, testfixture.RespMap("applied", testfixture.RespBool(true), "version", testfixture.RespInt(8), "rows", testfixture.RespArray(row)))
		} else {
			fakeserver.WriteRaw(conn, testfixture.RespInt(8))
		}
	}))
	c := newTestClient(t, server, nil)
	tag := []byte{0, 255}
	opt := WithTag(tag)
	tag[0] = 10
	result, err := c.SetBlockReturning(ctx, "space", -1, 2, Record{"n": 23}, Returning{Columns: []string{"n"}},
		If("n = $1"), WithArgs(Arg{Column: "n", Value: 17}), WithPublish("space.changed", []byte("p")), opt)
	if err != nil || !result.Applied || result.Version == nil || *result.Version != 8 || len(result.Rows) != 1 || result.Rows[0].Values["n"] != uint64(23) {
		t.Fatal(result, err)
	}
	if _, err := c.DeleteBlock(ctx, "space", 0, 1, WithTag(nil)); err != nil {
		t.Fatal(err)
	}
	opt = WithTag([]byte("t"))
	if _, err := c.SetChunkRaw(ctx, "space", 0, 1, form, IfAbsent(), opt); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetChunkColumns(ctx, "space", 0, 1, []string{"n"}, data, opt); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetChunkMetadata(ctx, "space", 0, 1, Record{"title": "a"}, opt); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteBlock(ctx, "space", 0, 1, WithTag(make([]byte, 257))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if got := server.Commands(); !slices.Equal(got, []string{"HELLO 3", "DESCRIBE space", block, deleteBlock, chunk, columns, metadata}) {
		t.Fatal(got)
	}
}

func TestWriteTagChangeAndChunksPushes(t *testing.T) {
	schema, err := parseSchema(fakeserver.ReadOne(t, testfixture.ModelDescription(2, false)))
	if err != nil {
		t.Fatal(err)
	}
	w := &Watch{}
	w.cacheSchema(schema)
	chunk := NewChunk(schema)
	chunk.SetBlock(0, 1, Record{"n": 7})
	chunk.Version = 8
	form, err := EncodeChunk(schema, chunk)
	if err != nil {
		t.Fatal(err)
	}
	blockRow := testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(1), testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(7)))
	chunkRow := testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(8), testfixture.RespBulk(string(form)))
	for _, tc := range []struct {
		wire string
		want []byte
	}{
		{testfixture.RespNull, nil},
		{testfixture.RespBulk(""), []byte{}},
		{testfixture.RespBulk("\x00\xff"), []byte{0, 255}},
	} {
		for _, kind := range []string{"change", "chunks"} {
			row := chunkRow
			if kind == "change" {
				row = blockRow
			}
			fields := []string{testfixture.RespBulk(kind), testfixture.RespBulk(schema.Epoch),
				testfixture.RespInt(8), testfixture.RespInt(1000), testfixture.RespNull, testfixture.RespInt(7),
				testfixture.RespArray(row), tc.wire, testfixture.RespNull}
			if kind == "change" {
				fields = append(fields, testfixture.RespArray())
			}
			event, err := w.decode(t.Context(), fakeserver.ReadOne(t, testfixture.Push(fields...)))
			if err != nil {
				t.Fatal(err)
			}
			var tag []byte
			switch e := event.(type) {
			case *ChangeEvent:
				tag = e.Tag
			case *ChunksEvent:
				tag = e.Tag
			default:
				t.Fatalf("unexpected event %T", event)
			}
			if (tag == nil) != (tc.want == nil) || !slices.Equal(tag, tc.want) {
				t.Fatal(kind, tag, tc.want)
			}
		}
	}
}

func TestReturningColumnKeyword(t *testing.T) {
	for _, column := range []string{"old", "new"} {
		r := Returning{Columns: []string{column}}
		if clause, err := r.clause("SET BLOCK", false); err != nil || clause != " RETURNING NEW "+column {
			t.Fatal(clause, err)
		}
	}
}
