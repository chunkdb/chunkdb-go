package chunkdb

import (
	"bufio"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
)

type protocolSocket struct {
	t      *testing.T
	socket net.Conn
	reader *bufio.Reader
}

func openProtocolSocket(t *testing.T, server *integration.Server) *protocolSocket {
	t.Helper()
	socket, err := net.DialTimeout("tcp", server.Address(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = socket.Close() })
	if err := socket.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		t.Fatal(err)
	}
	wire := &protocolSocket{t: t, socket: socket, reader: bufio.NewReader(socket)}
	wire.send("HELLO 3")
	hello, err := parseServerInfo(wire.read())
	if err != nil || hello.Protocol != 3 {
		t.Fatal(hello, err)
	}
	return wire
}

func (s *protocolSocket) send(statement string) {
	s.t.Helper()
	if _, err := fmt.Fprint(s.socket, statement+"\r\n"); err != nil {
		s.t.Fatal(err)
	}
}

func (s *protocolSocket) read() Reply {
	s.t.Helper()
	r, err := readReply(s.reader)
	if err != nil {
		s.t.Fatal(err)
	}
	return r
}

func (s *protocolSocket) push(kind string) []Reply {
	s.t.Helper()
	for {
		r := s.read()
		if r.Kind != ReplyPush || len(r.Array) == 0 || r.Array[0].Kind != ReplyBulk {
			s.t.Fatalf("waiting for %s push: %+v", kind, r)
		}
		switch got := string(r.Array[0].Bulk); got {
		case kind:
			return r.Array
		case "schema", "progress":
			continue
		default:
			s.t.Fatalf("waiting for %s push, got %+v", kind, r)
		}
	}
}

func protocolTable(t *testing.T, server *integration.Server) *Client {
	t.Helper()
	c, err := ConnectURI(t.Context(), server.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.Do(t.Context(), "CREATE TABLE feed (v u8) CHUNK 2 x 2"); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestIntegrationRawWatchMutations(t *testing.T) {
	server := integration.StartServer(t, ".", integration.ServerConfig{AuthNone: true})
	c := protocolTable(t, server)

	for i, tc := range []struct {
		kind, suffix string
		fields       int
	}{
		{"change", "", 11},
		{"chunks", " CHUNKS", 10},
		{"replication", " REPLICATION", 10},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			w := openProtocolSocket(t, server)
			w.send("WATCH feed" + tc.suffix)
			start, err := parsePositionMap(w.read())
			if err != nil {
				t.Fatal(err)
			}
			reply, err := c.Do(t.Context(), "SET BLOCK 0 0 IN feed v = $1 PUBLISH 'feed.saved' $2 TAG $3",
				[]byte{byte(i + 1), 0, 0, 0, 0, 0, 0, 0}, []byte{0, 255}, []byte{})
			if err != nil {
				t.Fatal(err)
			}
			revision, ok := reply.Uint64()
			if !ok {
				t.Fatal(reply)
			}
			push := w.push(tc.kind)
			if len(push) < tc.fields || push[1].Kind != ReplyBulk || string(push[1].Bulk) != start.Epoch {
				t.Fatal(push)
			}
			if rev, ok := push[2].Uint64(); !ok || rev != revision {
				t.Fatal(push)
			}
			if tc.kind == "replication" {
				if push[7].Kind != ReplyNull || push[8].Kind != ReplyNull || push[9].Kind != ReplyNull {
					t.Fatal("replication tag, txn and txn_tables must be null", push)
				}
				return
			}
			if push[7].Kind != ReplyBulk || len(push[7].Bulk) != 0 || push[8].Kind != ReplyNull {
				t.Fatal("empty tag and reserved txn", push)
			}
			messages := push[tc.fields-1]
			if messages.Kind != ReplyArray || len(messages.Array) != 1 {
				t.Fatal(messages)
			}
			pair := messages.Array[0]
			if pair.Kind != ReplyArray || len(pair.Array) != 2 || pair.Array[0].Kind != ReplyBulk ||
				string(pair.Array[0].Bulk) != "feed.saved" || pair.Array[1].Kind != ReplyBulk ||
				!slices.Equal(pair.Array[1].Bulk, []byte{0, 255}) {
				t.Fatal(pair)
			}
		})
	}
}

func TestIntegrationRawSlotMemberHandoff(t *testing.T) {
	server := integration.StartServer(t, ".", integration.ServerConfig{AuthNone: true,
		Args: []string{"--feed-progress-ms", "60000"}})
	c := protocolTable(t, server)
	if _, err := c.Do(t.Context(), "CREATE SLOT 'workers' ON feed PARTITIONS 2"); err != nil {
		t.Fatal(err)
	}
	first, second := openProtocolSocket(t, server), openProtocolSocket(t, server)
	const firstWatch = "WATCH feed SLOT 'workers' MEMBER 'alpha' ACK TIMEOUT 5000"
	const secondWatch = "WATCH feed SLOT 'workers' MEMBER 'beta' ACK TIMEOUT 5000"

	first.send(firstWatch)
	start, generation := readMemberStart(t, first, 0, 1)
	first.send(fmt.Sprintf("ACK %d GENERATION 'stale'", start.Revision))
	if r := first.read(); r.Kind != ReplyError || r.Code != CodeInvalidArgument || r.Keys["reason"] != "slot_generation" {
		t.Fatal(r)
	}
	second.send(secondWatch)
	push := first.push("rebalance")
	if len(push) < 3 || push[1].Kind != ReplyBulk || string(push[1].Bulk) != start.Epoch {
		t.Fatal(push)
	}
	if rev, ok := push[2].Uint64(); !ok || rev != start.Revision {
		t.Fatal(push)
	}
	assigned, nextGeneration := readMemberStart(t, second, 1)
	if assigned != start || nextGeneration == generation {
		t.Fatal(assigned, nextGeneration)
	}
	first.send("PING")
	if r := first.read(); r.Kind != ReplySimple || r.Text != "PONG" {
		t.Fatal(r)
	}
	first.send(firstWatch)
	assigned, nextGeneration = readMemberStart(t, first, 0)
	if assigned != start || nextGeneration == generation {
		t.Fatal(assigned, nextGeneration)
	}

	manual := openProtocolSocket(t, server)
	manual.send("WATCH feed SLOT 'workers' TAKEOVER")
	if r := manual.read(); r.Kind != ReplyError || r.Code != CodeSlotBusy || r.Keys["reason"] != "group_active" {
		t.Fatal(r)
	}

	slots, err := c.Slots(t.Context(), "feed")
	if err != nil || len(slots) != 1 || len(slots[0].Partitions) != 2 {
		t.Fatal(slots, err)
	}
	for i, partition := range slots[0].Partitions {
		if partition.Partition != i || partition.Acked != start.Revision || !partition.Attached {
			t.Fatal(partition)
		}
	}
	// A generation-qualified ACK sends no reply before UNWATCH's +OK.
	first.send(fmt.Sprintf("ACK %d GENERATION %s", assigned.Revision, literal(nextGeneration)))
	first.send("UNWATCH")
	if r := first.read(); r.Kind != ReplySimple || r.Text != "OK" {
		t.Fatal(r)
	}
}

func readMemberStart(t *testing.T, socket *protocolSocket, want ...uint64) (Position, string) {
	t.Helper()
	r := socket.read()
	start, err := parsePositionMap(r)
	generation, _ := r.Lookup("generation")
	partitions, _ := r.Lookup("partitions")
	if err != nil || generation.Kind != ReplyBulk || len(generation.Bulk) == 0 ||
		partitions.Kind != ReplyArray || len(partitions.Array) != len(want) {
		t.Fatal(r, err)
	}
	for i, p := range partitions.Array {
		if n, ok := p.Uint64(); !ok || n != want[i] {
			t.Fatal(partitions)
		}
	}
	return start, string(generation.Bulk)
}
