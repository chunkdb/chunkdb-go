package chunkdb_test

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"math"
	"net"
	"reflect"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestDoRejectsSessionControlsBeforeDial(t *testing.T) {
	client, err := NewClient(Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	pool, err := NewPool(PoolOptions{MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, do := range []func(context.Context, string, ...[]byte) (Reply, error){client.Do, pool.Do} {
		for _, line := range []string{" begin\tREAD ONLY", "COMMIT;", "roLLback", "watch world", "WATCH CATALOG", "ACK 10", "UNWATCH",
			"REPLICATION HELLO 'a' 'b' 'c' 'd'", "rePlicaTion\tHeLLo'a' 'b' 'c' 'd'", "REPLICATION FETCH 0 0 OFFSET 9"} {
			var failure *Error
			if _, err := do(t.Context(), line); !errors.As(err, &failure) || failure.Phase != PhaseRequest {
				t.Errorf("%q: %v", line, err)
			}
		}
	}
}

func TestSessionControlsCannotEscapeOneConnectionPool(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, line string) {
		switch line {
		case "WATCH world":
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(0)))
		case "WATCH CATALOG":
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(0))+failoverProgress(testfixture.WatchEpoch, 1))
		case "PING":
			fakeserver.WriteSimple(cn, "PONG")
		default:
			fakeserver.WriteSimple(cn, "OK")
		}
	}))
	p := newTestPool(t, server, func(o *PoolOptions) { o.MaxConnections = 1 })
	ctx := t.Context()
	want := []string{"HELLO 3"}
	for _, line := range []string{"BEGIN", "WATCH world", "WATCH CATALOG", "REPLICATION HELLO 'a' 'b' 'c' 'd'"} {
		err := p.WithClient(ctx, func(ctx context.Context, c *Client) error {
			if _, err := c.Do(ctx, line); !errors.Is(err, ErrProtocol) {
				t.Errorf("%s: %v", line, err)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Ping(ctx); err != nil {
			t.Fatal(err)
		}
		want = append(want, "PING")
	}
	if got := server.Commands(); !reflect.DeepEqual(got, want) {
		t.Fatal(got)
	}
	if err := p.WithClient(ctx, func(_ context.Context, c *Client) error { return c.Close() }); err != nil {
		t.Fatal(err)
	}
	if err := p.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestLegacyReplyGobRegistration(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value any
	}{
		{"Reply", Reply{Kind: ReplySimple, Text: "PONG"}},
		{"ReplyKind", ReplySimple},
		{"MapEntry", MapEntry{Key: Reply{Kind: ReplySimple, Text: "key"}, Value: Reply{Kind: ReplySimple, Text: "value"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacyName := "github.com/chunkdb/chunkdb-go/v2." + tc.name
			gob.RegisterName(legacyName, tc.value)
			var data bytes.Buffer
			if err := gob.NewEncoder(&data).Encode(&tc.value); err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(data.Bytes(), []byte(legacyName)) {
				t.Fatalf("gob stream is missing %q", legacyName)
			}
			var decoded any
			if err := gob.NewDecoder(&data).Decode(&decoded); err != nil || !reflect.DeepEqual(decoded, tc.value) {
				t.Fatalf("decoded %v, want %v: %v", decoded, tc.value, err)
			}
		})
	}
}

const (
	// CKCF bytes laid out by the server's section directory. The block at
	// (1,0,1) is present, and the block at (1,1,1) has a NULL kind.
	wireFullChunk = "434b4346010000002a0000000000000007000000000000000b0000000000000005000000" +
		"010000006000000001000000" + "020000006100000010000000" + "030000007100000001000000" +
		"050000007200000018000000" + "060000008a00000034000000" +
		"a0" + "000000000009000b0000000000070000" + "20" +
		"010000000100000000000000140000000400000062617365" +
		"02000000010000000800000000000000080000000000000000000000020000000800000008000000080000000000000001000000"
	wireProjectedChunkBody = "a0" + "000000000009000b" + "010000000100000000000000140000000400000062617365" +
		"01000000010000000800000000000000080000000000000000000000"
	wireProjectedChunkDirectory = "010000005400000001000000" + "020000005500000008000000" +
		"050000005d00000018000000" + "06000000750000001c000000"
	wireProjectedChunk = "434b4346010001002a0000000000000007000000000000000b0000000000000004000000" +
		wireProjectedChunkDirectory + wireProjectedChunkBody
	wirePrivateChunk = "434b43460100030000000000000000000700000000000000000000000000000004000000" +
		wireProjectedChunkDirectory + wireProjectedChunkBody
	wireScaledChunk = "434b4346010001002a0000000000000007000000000000000b0000000000000005000000" +
		"010000006000000001000000" + "020000006100000008000000" + "050000006900000018000000" +
		"06000000810000001c000000" + "070000009d00000008000000" + wireProjectedChunkBody + "0200000004000000"
)

func TestChunkReplyWireForms(t *testing.T) {
	schema := &Schema{
		Table: "space", Version: 7, Dims: 3, ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 2,
		Columns:      []Column{{ID: 1, Name: "n", Type: TypeUint(8)}, {ID: 2, Name: "kind", Type: TypeUint(8), Null: true}},
		ChunkColumns: []Column{{ID: 1, Name: "title", Type: TypeText(8), Null: true}},
	}
	for _, tc := range []struct {
		name, form    string
		want          Record
		projected     bool
		private       bool
		scaled        bool
		version, time uint64
	}{
		{"full", wireFullChunk, Record{"n": uint64(9), "kind": uint64(7)}, false, false, false, 42, 11},
		{"projected", wireProjectedChunk, Record{"n": uint64(9)}, true, false, false, 42, 11},
		{"private", wirePrivateChunk, Record{"n": uint64(9)}, true, true, false, 0, 0},
		{"scaled", wireScaledChunk, Record{"n": uint64(9)}, true, false, true, 42, 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var columns []string
			if tc.projected {
				columns = []string{"n"}
			}
			form := fakeserver.ReadOne(t, testfixture.WireChunkBulk(t, tc.form)).Bulk
			var chunk *Chunk
			var err error
			if tc.scaled {
				full := *schema
				full.ChunkWidth, full.ChunkHeight, full.ChunkDepth = 4, 4, 4
				chunk, err = DecodeScaledChunk(&full, form, columns...)
				if err == nil && (chunk.Scale != 2 || chunk.Reduction != ReduceFirst || len(chunk.UnknownSections) != 0) {
					t.Fatal(chunk)
				}
			} else {
				chunk, err = DecodeChunk(schema, form, columns...)
			}
			if err != nil || chunk.Version != tc.version || chunk.CommitTimeMS != tc.time || chunk.SchemaVersion != 7 ||
				chunk.Width != 2 || chunk.Height != 2 || chunk.Depth != 2 || chunk.Projected != tc.projected || chunk.Private != tc.private {
				t.Fatal(chunk, err)
			}
			if !reflect.DeepEqual(chunk.Block3D(1, 0, 1), tc.want) || chunk.Block3D(1, 0, 0) != nil ||
				!reflect.DeepEqual(chunk.Metadata, Record{"title": "base"}) {
				t.Fatal(chunk)
			}
			if !tc.projected && !reflect.DeepEqual(chunk.Block3D(1, 1, 1), Record{"n": uint64(11), "kind": nil}) {
				t.Fatal("present block lost its NULL value", chunk.Block3D(1, 1, 1))
			}
		})
	}
	form := fakeserver.ReadOne(t, testfixture.WireChunkBulk(t, wireProjectedChunk)).Bulk
	if _, err := DecodeScaledChunk(schema, form, "n"); !errors.Is(err, ErrProtocol) {
		t.Fatal("SCALE decoder accepted a form without section 7", err)
	}
}

func TestShowSlotsPeerAndLastAckWire(t *testing.T) {
	peer := "[127.0.0.1]:51234"
	zero, maxTime := uint64(0), uint64(math.MaxUint64)
	for _, tc := range []struct {
		name, peer, ack string
		wantPeer        *string
		wantAck         *uint64
		attached        bool
		invalid         bool
	}{
		{"older server", "", "", nil, nil, false, false},
		{"detached", testfixture.RespNull, testfixture.RespNull, nil, nil, false, false},
		{"before first ACK", testfixture.RespBulk(peer), testfixture.RespNull, &peer, nil, true, false},
		{"redacted peer", testfixture.RespNull, testfixture.RespInt(0), nil, &zero, true, false},
		{"big elapsed time", testfixture.RespBulk(peer), "(18446744073709551615\r\n", &peer, &maxTime, true, false},
		{"bad peer", testfixture.RespInt(1), testfixture.RespNull, nil, nil, true, true},
		{"bad elapsed time", testfixture.RespNull, testfixture.RespInt(-1), nil, nil, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := testfixture.RespMap("table", testfixture.RespBulk("space"), "name", testfixture.RespBulk("consumer"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch),
				"acked", testfixture.RespInt(12), "revision", testfixture.RespInt(42), "lag_revisions", testfixture.RespInt(30), "retained_bytes", testfixture.RespInt(50),
				"attached", testfixture.RespBool(tc.attached), "lost", testfixture.RespBool(false), "lost_reason", testfixture.RespNull, "filters", testfixture.SlotFiltersReply(), "owner", testfixture.RespNull)
			if tc.peer != "" {
				row = testfixture.WithMapEntry(t, testfixture.WithMapEntry(t, row, "peer", tc.peer), "last_ack_ms", tc.ack)
			}
			client := newTestClient(t, fakeserver.New(t, fakeserver.RespondWith(testfixture.RespArray(row))), nil)
			slots, err := client.SlotsWithPrefix(t.Context(), "space", "con")
			if tc.invalid {
				if !errors.Is(err, ErrProtocol) {
					t.Fatal(slots, err)
				}
				return
			}
			if err != nil || len(slots) != 1 {
				t.Fatal(slots, err)
			}
			slot := slots[0]
			if !reflect.DeepEqual(slot.Peer, tc.wantPeer) || !reflect.DeepEqual(slot.LastAckMS, tc.wantAck) ||
				slot.LagRevisions != 30 || slot.Attached != tc.attached || slot.Owner != nil || slot.Filters == nil || len(slot.Filters.Area) != 6 {
				t.Fatal(slot)
			}
		})
	}
}

func TestFoundationRejectedParametersKeepConnection(t *testing.T) {
	server := fakeserver.New(t, func(s *fakeserver.Server, conn net.Conn, statement string) {
		switch fakeserver.VerbOf(statement) {
		case "HELLO":
			fakeserver.WriteRaw(conn, testfixture.FoundationHelloReply())
		case "PING":
			fakeserver.WriteSimple(conn, "PONG")
		default:
			if len(s.ParamsOf(conn)) != 2 {
				t.Errorf("incorrect lexical framing: %v", s.ParamsOf(conn))
			}
			fakeserver.WriteRaw(conn, "-ERR SYNTAX reason=parameter_refs Future-Key=retained diagnostic\r\n")
		}
	})
	c := newTestClient(t, server, nil)
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := c.Do(t.Context(), "bad $1 $1", []byte("one"), []byte("two"))
	var typed *Error
	if !errors.As(err, &typed) || typed.ServerCode != CodeSyntax || typed.ServerKeys["Future-Key"] != "retained" {
		t.Fatal(err)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	hellos := 0
	for _, statement := range server.Commands() {
		if fakeserver.VerbOf(statement) == "HELLO" {
			hellos++
		}
	}
	if hellos != 1 {
		t.Fatal("rejection caused reconnect", server.Commands())
	}
}
