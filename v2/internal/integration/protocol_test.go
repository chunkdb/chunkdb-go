package integration_test

import (
	"bufio"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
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
	request := &protocolSocket{t: t, socket: socket, reader: bufio.NewReader(socket)}
	request.send("HELLO 3")
	hello := request.read()
	protocol, _ := hello.Lookup("protocol")
	if version, ok := protocol.Uint64(); !ok || version != 3 {
		t.Fatal(hello)
	}
	return request
}

func (s *protocolSocket) send(statement string) {
	s.t.Helper()
	if _, err := fmt.Fprint(s.socket, statement+"\r\n"); err != nil {
		s.t.Fatal(err)
	}
}

func (s *protocolSocket) read() Reply {
	s.t.Helper()
	r, err := wire.ReadReply(s.reader)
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
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{AuthNone: true})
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
			start := rawWatchPosition(t, w.read())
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
				if push[7].Kind != ReplyBulk || len(push[7].Bulk) != 0 || push[8].Kind != ReplyNull || push[9].Kind != ReplyNull {
					t.Fatal("empty replication tag, null txn and txn_tables", push)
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
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{AuthNone: true,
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
	first.send(fmt.Sprintf("ACK %d GENERATION %s", assigned.Revision, "'"+strings.ReplaceAll(nextGeneration, "'", "''")+"'"))
	first.send("UNWATCH")
	if r := first.read(); r.Kind != ReplySimple || r.Text != "OK" {
		t.Fatal(r)
	}
}

func readMemberStart(t *testing.T, socket *protocolSocket, want ...uint64) (Position, string) {
	t.Helper()
	r := socket.read()
	start := rawWatchPosition(t, r)
	generation, _ := r.Lookup("generation")
	partitions, _ := r.Lookup("partitions")
	if generation.Kind != ReplyBulk || len(generation.Bulk) == 0 ||
		partitions.Kind != ReplyArray || len(partitions.Array) != len(want) {
		t.Fatal(r)
	}
	for i, p := range partitions.Array {
		if n, ok := p.Uint64(); !ok || n != want[i] {
			t.Fatal(partitions)
		}
	}
	return start, string(generation.Bulk)
}

func rawWatchPosition(t *testing.T, r Reply) Position {
	t.Helper()
	epoch, _ := r.Lookup("epoch")
	value, _ := r.Lookup("revision")
	revision, ok := value.Uint64()
	if r.Kind != ReplyMap || epoch.Kind != ReplyBulk || !wire.ValidEpoch(string(epoch.Bulk)) || !ok {
		t.Fatal("invalid watch position", r)
	}
	return Position{Epoch: string(epoch.Bulk), Revision: revision}
}

func TestIntegrationFoundationFramingPipeline(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{AuthNone: true})
	socket, err := net.DialTimeout("tcp", net.JoinHostPort(server.Host, strconv.Itoa(server.Port)), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	if err := socket.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(socket)
	fakeserver.WriteRaw(socket, "HELLO 3\r\n")
	hello, err := wire.ReadReply(reader)
	if err != nil {
		t.Fatal(err)
	}
	features, _ := hello.Lookup("features")
	if !slices.ContainsFunc(features.Array, func(r Reply) bool {
		return r.Kind == ReplyBulk && string(r.Bulk) == "protocol_foundation"
	}) {
		t.Fatal(hello)
	}
	fakeserver.WriteRaw(socket, "PING\r\nbad $1 $1\r\n$3\r\none\r\n$3\r\ntwo\r\nPING\r\n")
	for i := range 3 {
		r, err := wire.ReadReply(reader)
		if err != nil {
			t.Fatalf("ordered reply %d: %v", i, err)
		}
		if i == 1 {
			if r.Kind != ReplyError || r.Code != CodeUnknownCommand || r.Keys["reason"] != "unknown_command" {
				t.Fatal(r)
			}
			if RetryClassForCode(r.Code) != RetryFatal {
				t.Fatal(r)
			}
		} else if r.Kind != ReplySimple || r.Text != "PONG" {
			t.Fatal(i, r)
		}
	}
}
