package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

// settleArea reads events until the cache is a complete copy at or after revision.
func settleArea(ctx context.Context, t *testing.T, s *chunkdb.AreaSubscription, revision uint64, seen func(chunkdb.Event)) {
	t.Helper()
	for !s.Consistent() || s.Position().Revision < revision {
		event, err := s.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		seen(event)
	}
}

// compareArea compares every version and value with the server, which has no writer now.
func compareArea(ctx context.Context, t *testing.T, s *chunkdb.AreaSubscription, c *chunkdb.Client, table string, area chunkdb.Area) {
	t.Helper()
	opts := chunkdb.ScanOptions{Selector: &chunkdb.ChunkSelector{Area: &area}, WithData: true}
	chunks := 0
	for more := true; more; {
		page, err := c.ScanChunksWithOptions(ctx, table, opts)
		if err != nil {
			t.Fatal(err)
		}
		if page.Epoch != s.Position().Epoch {
			t.Fatalf("epoch %s, want %s", s.Position().Epoch, page.Epoch)
		}
		for _, want := range page.Chunks {
			cached, ok := s.Chunk(want.CX, want.CY)
			if !ok || cached.Version != want.Version {
				t.Fatalf("chunk %d %d: %+v, want version %d", want.CX, want.CY, cached, want.Version)
			}
			got, err := cached.Decode()
			if err != nil || !reflect.DeepEqual(got, want.Chunk) {
				t.Fatalf("chunk %d %d: %+v, %v, want %+v", want.CX, want.CY, got, err, want.Chunk)
			}
			chunks++
			opts.After = &chunkdb.ChunkCoord{CX: want.CX, CY: want.CY}
		}
		more = page.More
	}
	if s.Len() != chunks {
		t.Fatalf("%d cached chunks, want %d", s.Len(), chunks)
	}
}

// proxyScans forwards connections to the server and calls page before it sends
// each page request of a client, with its number from 1.
func proxyScans(t *testing.T, target string, page func(number int)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	var pages atomic.Int64
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			go func() {
				_, _ = io.Copy(client, server)
				_ = client.Close()
			}()
			go func() {
				defer server.Close()
				buffer := make([]byte, 64<<10)
				for {
					n, err := client.Read(buffer)
					if bytes.Contains(buffer[:n], []byte("SCAN CHUNKS")) {
						page(int(pages.Add(1)))
					}
					if _, writeErr := server.Write(buffer[:n]); err != nil || writeErr != nil {
						return
					}
				}
			}()
		}
	}()
	return listener.Addr().String()
}

func TestIntegrationAreaSubscriptionWritesDuringLoads(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	client, writer := testclient.Connect(t, server, nil), testclient.Connect(t, server, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	const table = "world"
	createTable(t, client, table, chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(32)}, {Name: "label", Type: chunkdb.TypeText(16), Null: true}}, ChunkWidth: 4, ChunkHeight: 4})
	// One block in every second chunk of 24 by 24, so that a delete empties a chunk.
	for cy := range int64(24) {
		if _, err := writer.Transaction(ctx, func(tx *chunkdb.Tx) error {
			for cx := cy % 2; cx < 24; cx += 2 {
				if err := tx.SetBlock(ctx, table, cx*4, cy*4, chunkdb.Record{"n": 1}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	var last atomic.Uint64
	var commits, atFirstPage atomic.Int64
	atFirstPage.Store(-1)
	// The second request waits for two commits after the first one. The second of
	// them began after the first page did.
	proxy := proxyScans(t, net.JoinHostPort(server.Host, strconv.Itoa(server.Port)), func(number int) {
		switch number {
		case 1:
			atFirstPage.Store(commits.Load())
		case 2:
			for commits.Load() < atFirstPage.Load()+2 && ctx.Err() == nil {
				time.Sleep(time.Millisecond)
			}
		}
	})
	reader := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Addresses = []string{proxy} })
	writes := int64(0)
	write := func() error {
		x, y := writes*7%24*4, writes*5%24*4
		var revision uint64
		var err error
		switch {
		case writes%5 == 4:
			revision, err = writer.Transaction(ctx, func(tx *chunkdb.Tx) error {
				if err := tx.SetBlock(ctx, table, x, y, chunkdb.Record{"n": writes}); err != nil {
					return err
				}
				return tx.DeleteBlock(ctx, table, (x+4)%96, y)
			})
		case writes%2 == 0:
			revision, err = writer.SetBlock(ctx, table, x, y, chunkdb.Record{"n": writes, "label": fmt.Sprint("w", writes)})
		default:
			revision, err = writer.DeleteBlock(ctx, table, x, y)
		}
		writes++
		commits.Add(1)
		last.Store(max(last.Load(), revision))
		return err
	}
	var s *chunkdb.AreaSubscription
	area := chunkdb.Area{CX1: 15, CY1: 15}
	// The version that the caller has of each chunk, from the first load on.
	versions := map[[2]int64]uint64{}
	newer := func(cx, cy int64, version uint64) {
		at := [2]int64{cx, cy}
		if version <= versions[at] {
			t.Fatalf("chunk %d %d repeats version %d", cx, cy, version)
		}
		versions[at] = version
	}
	seen := func(event chunkdb.Event) {
		switch e := event.(type) {
		case *chunkdb.AreaLoadEvent:
			for _, chunk := range e.Chunks {
				newer(chunk.CX, chunk.CY, chunk.Version)
			}
		case *chunkdb.AreaChangeEvent:
			for _, chunk := range e.Chunks {
				newer(chunk.CX, chunk.CY, chunk.Version)
			}
		case *chunkdb.AreaMoveEvent:
			// A chunk that comes back is loaded again, maybe at the same version.
			for _, chunk := range e.Released {
				delete(versions, [2]int64{chunk.CX, chunk.CY})
			}
		case *chunkdb.AreaResetEvent:
			t.Fatalf("unexpected reset: %s", e.Reason)
		}
	}
	next := func() chunkdb.Event {
		event, err := s.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		seen(event)
		return event
	}
	duringMoves := 0
	for round := range int64(6) {
		var stop atomic.Bool
		written := make(chan error, 1)
		go func() {
			for !stop.Load() {
				if err := write(); err != nil {
					written <- err
					return
				}
			}
			written <- nil
		}()
		// Small pages, so that writes commit between two of them.
		if s == nil {
			var err error
			if s, err = reader.SubscribeArea(ctx, table, chunkdb.AreaOptions{Area: &area, PageSize: 8}); err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if first := atFirstPage.Load(); first < 0 || commits.Load() < first+2 {
				t.Fatal("no write ran during the first load")
			}
			for _, chunk := range s.Chunks() {
				versions[[2]int64{chunk.CX, chunk.CY}] = chunk.Version
			}
		} else {
			area = chunkdb.Area{CX0: round, CY0: round % 3, CX1: 15 + round, CY1: 15 + round%3}
			if err := s.Move(area); err != nil {
				t.Fatal(err)
			}
			for moved := false; !moved; {
				_, moved = next().(*chunkdb.AreaMoveEvent)
			}
			before := last.Load()
			for !s.Complete() {
				next()
			}
			if last.Load() > before {
				duringMoves++
			}
		}
		for events := 0; events < 40; events++ {
			next()
		}
		stop.Store(true)
		if err := <-written; err != nil {
			t.Fatal(err)
		}
		settleArea(ctx, t, s, last.Load(), seen)
		compareArea(ctx, t, s, client, table, area)
	}
	if duringMoves == 0 {
		t.Fatal("no write ran while a move was loading")
	}
}

func TestIntegrationAreaSubscriptionRebuilds(t *testing.T) {
	// No history outlives the last watch, so a reconnect cannot continue.
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4, Args: []string{"--feed-linger-ms", "0"}})
	client := testclient.Connect(t, server, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	const table = "world"
	createTable(t, client, table, chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(32)}}, ChunkWidth: 4, ChunkHeight: 4})
	set := func(x int64, values chunkdb.Record) uint64 {
		t.Helper()
		revision, err := client.SetBlock(ctx, table, x, 0, values)
		if err != nil {
			t.Fatal(err)
		}
		return revision
	}
	for cx := range int64(8) {
		set(cx*4, chunkdb.Record{"n": cx})
	}
	area := chunkdb.Area{CX1: 5}
	s, err := client.SubscribeArea(ctx, table, chunkdb.AreaOptions{Area: &area})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Len() != 6 {
		t.Fatal(s.Len())
	}
	connections, err := client.ShowConnections(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, connection := range connections {
		if connection.ID != client.ServerInfo().ConnectionID {
			if _, err := client.KillConnection(ctx, connection.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := client.DeleteBlock(ctx, table, 0, 0); err != nil {
		t.Fatal(err)
	}
	revision := set(4, chunkdb.Record{"n": 100})
	var reasons []chunkdb.AreaResetReason
	note := func(event chunkdb.Event) {
		if reset, ok := event.(*chunkdb.AreaResetEvent); ok {
			reasons = append(reasons, reset.Reason)
		}
	}
	settleArea(ctx, t, s, revision, note)
	if len(reasons) != 1 || reasons[0] != chunkdb.AreaResetResync {
		t.Fatal(reasons)
	}
	compareArea(ctx, t, s, client, table, area)
	if _, ok := s.Chunk(0, 0); ok {
		t.Fatal("a deleted chunk is still cached")
	}

	reasons = nil
	if err := client.AddColumn(ctx, table, chunkdb.ColumnDef{Name: "extra", Type: chunkdb.TypeUint(8), Default: 7}); err != nil {
		t.Fatal(err)
	}
	revision = set(4, chunkdb.Record{"n": 101, "extra": 8})
	settleArea(ctx, t, s, revision, note)
	if len(reasons) != 1 || reasons[0] != chunkdb.AreaResetSchema {
		t.Fatal(reasons)
	}
	compareArea(ctx, t, s, client, table, area)
	cached, _ := s.Chunk(2, 0)
	if chunk, err := cached.Decode(); err != nil || chunk.Columns["extra"][0] != uint64(7) {
		t.Fatal(chunk, err)
	}
}
