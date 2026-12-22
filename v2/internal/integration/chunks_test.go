package integration_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationConcurrentFirstChunkWrites(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	a, b := testclient.Connect(t, server, nil), testclient.Connect(t, server, nil)
	ctx := t.Context()
	createTable(t, a, "tiles", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "tile", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	prepare := func(c *chunkdb.Client, x int) *chunkdb.Chunk {
		t.Helper()
		if got, err := c.GetChunk(ctx, "tiles", 0, 0); err != nil || got != nil {
			t.Fatal(got, err)
		}
		schema, err := c.Schema(ctx, "tiles")
		if err != nil {
			t.Fatal(err)
		}
		chunk := chunkdb.NewChunk(schema)
		chunk.SetBlock(x, 0, chunkdb.Record{"tile": x + 1})
		return chunk
	}
	left, right := prepare(a, 0), prepare(b, 1)
	if _, err := b.SetChunk(ctx, "tiles", 0, 0, right, chunkdb.IfAbsent()); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SetChunk(ctx, "tiles", 0, 0, left, chunkdb.IfAbsent()); !errors.Is(err, chunkdb.ErrVersionMismatch) {
		t.Fatal("concurrent first write", err)
	}
	merged, err := a.GetChunk(ctx, "tiles", 0, 0)
	if err != nil || merged == nil {
		t.Fatal(merged, err)
	}
	merged.SetBlock(0, 0, left.Block(0, 0))
	if _, err := a.SetChunk(ctx, "tiles", 0, 0, merged, chunkdb.IfVersion(merged.Version)); err != nil {
		t.Fatal(err)
	}
	got, err := b.GetChunk(ctx, "tiles", 0, 0)
	if err != nil || got == nil || got.Block(0, 0)["tile"] != uint64(1) || got.Block(1, 0)["tile"] != uint64(2) {
		t.Fatal(got, err)
	}
}

func TestIntegrationChunkNull(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, func(o *chunkdb.Options) { o.Table = "things" })
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)
	for _, columns := range [][]string{nil, {"id"}} {
		chunk, err := client.GetChunk(ctx, "", 0, 0, columns...)
		if err != nil || chunk != nil {
			t.Fatalf("never-written chunk: %+v, %v", chunk, err)
		}
		if raw, err := client.GetChunkRaw(ctx, "", 0, 0, columns...); err != nil || raw != nil {
			t.Fatalf("never-written raw chunk: %v, %v", raw, err)
		}
	}
	checkUnpopulated := func() {
		t.Helper()
		area, err := client.GetArea(ctx, "", 0, 0, 0, 0)
		if err != nil || len(area) != 0 {
			t.Fatalf("empty area: %+v, %v", area, err)
		}
		page, err := client.ScanChunks(ctx, "", nil, 0)
		if err != nil || len(page.Chunks) != 0 || page.More {
			t.Fatalf("empty scan: %+v, %v", page, err)
		}
	}
	checkUnpopulated()
	if _, err := client.SetBlock(ctx, "", 0, 0, chunkdb.Record{"id": 1}); err != nil {
		t.Fatal(err)
	}
	version, err := client.DeleteBlock(ctx, "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	chunk, err := client.GetChunk(ctx, "", 0, 0)
	if err != nil || chunk == nil || chunk.Version != version || slices.Contains(chunk.Present, true) {
		t.Fatalf("written empty chunk: %+v, %v", chunk, err)
	}
	raw, err := client.GetChunkRaw(ctx, "", 0, 0, "id")
	if err != nil || len(raw) < 36 || binary.LittleEndian.Uint64(raw[8:]) != version {
		t.Fatalf("written empty raw chunk: %v, %v", raw, err)
	}
	checkUnpopulated()
}

func TestIntegrationIfVersion(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)

	first, err := client.SetBlock(ctx, "things", 1, 1, chunkdb.Record{"id": 1})
	if err != nil {
		t.Fatalf("SetBlock: %v", err)
	}
	// Another block of the same chunk changes the chunk's version.
	second, err := client.SetBlock(ctx, "things", 2, 2, chunkdb.Record{"id": 2})
	if err != nil || second == first {
		t.Fatalf("SetBlock: %d, %v", second, err)
	}

	_, err = client.SetBlock(ctx, "things", 1, 1, chunkdb.Record{"id": 3}, chunkdb.IfVersion(first))
	var mismatch *chunkdb.VersionMismatchError
	if !errors.As(err, &mismatch) || mismatch.Current != second || !errors.Is(err, chunkdb.ErrVersionMismatch) {
		t.Fatalf("got %v, want a mismatch at version %d", err, second)
	}
	if got, _ := client.GetBlock(ctx, "things", 1, 1, "id"); got["id"] != uint64(1) {
		t.Fatalf("a refused write changed the block: %v", got)
	}
	third, err := client.SetBlock(ctx, "things", 1, 1, chunkdb.Record{"id": 3}, chunkdb.IfVersion(mismatch.Current))
	if err != nil {
		t.Fatalf("SetBlock IF VERSION: %v", err)
	}

	if _, err := client.DeleteBlock(ctx, "things", 1, 1, chunkdb.IfVersion(first)); !errors.Is(err, chunkdb.ErrVersionMismatch) {
		t.Fatalf("got %v, want a mismatch", err)
	}
	if _, err := client.DeleteBlock(ctx, "things", 1, 1, chunkdb.IfVersion(third)); err != nil {
		t.Fatalf("DeleteBlock IF VERSION: %v", err)
	}

	chunk, err := client.GetChunk(ctx, "things", 0, 0)
	if err != nil {
		t.Fatalf("GetChunk: %v", err)
	}
	chunk.SetBlock(3, 3, chunkdb.Record{"id": 9})
	written, err := client.SetChunk(ctx, "things", 0, 0, chunk, chunkdb.IfVersion(chunk.Version))
	if err != nil {
		t.Fatalf("SetChunk IF VERSION: %v", err)
	}
	_, err = client.SetChunk(ctx, "things", 0, 0, chunk, chunkdb.IfVersion(chunk.Version))
	if !errors.As(err, &mismatch) || mismatch.Current != written {
		t.Fatalf("got %v, want a mismatch at version %d", err, written)
	}
	// NULL has no version; create a fresh form with an ordinary write.
	empty, err := client.GetChunk(ctx, "things", 7, 7)
	if err != nil || empty != nil {
		t.Fatalf("never-written chunk: %+v, %v", empty, err)
	}
	if raw, err := client.GetChunkRaw(ctx, "things", 7, 7); err != nil || raw != nil {
		t.Fatalf("never-written raw chunk: %v, %v", raw, err)
	}
	schema, err := client.Schema(ctx, "things")
	if err != nil {
		t.Fatal(err)
	}
	empty = chunkdb.NewChunk(schema)
	empty.SetBlock(0, 0, chunkdb.Record{"id": 1})
	created, err := client.SetChunk(ctx, "things", 7, 7, empty)
	if err != nil {
		t.Fatalf("SetChunk creating a chunk: %v", err)
	}
	if _, err := client.SetChunk(ctx, "things", 7, 7, empty, chunkdb.IfVersion(created+1)); !errors.Is(err, chunkdb.ErrVersionMismatch) {
		t.Fatalf("got %v, want a mismatch", err)
	}
}

func TestIntegrationChunks(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	ctx := t.Context()
	createTable(t, client, "things", typesSpec)

	blocks := map[[2]int64]chunkdb.Record{
		{0, 0}: {"id": uint64(1), "name": "a\r\nb", "blob": []byte{0, '\n'}, "mask": mustBits(t, "1100000001")},
		{3, 0}: {"id": uint64(2), "temp": int64(-7), "d": 2.5},
		{1, 2}: {"id": uint64(math.MaxUint64), "solid": true, "name": ""},
	}
	var version uint64
	for at, record := range blocks {
		var err error
		if version, err = client.SetBlock(ctx, "things", at[0], at[1], record); err != nil {
			t.Fatalf("SetBlock: %v", err)
		}
	}

	chunk, err := client.GetChunk(ctx, "things", 0, 0)
	if err != nil {
		t.Fatalf("GetChunk: %v", err)
	}
	if chunk.Version != version || chunk.Width != 4 || chunk.Height != 4 {
		t.Fatalf("got version %d size %dx%d", chunk.Version, chunk.Width, chunk.Height)
	}
	for at := range blocks {
		block, err := client.GetBlock(ctx, "things", at[0], at[1])
		if err != nil {
			t.Fatalf("GetBlock: %v", err)
		}
		if got := chunk.Block(int(at[0]), int(at[1])); !sameRecord(got, block) {
			t.Fatalf("block %v: chunk has %v, GetBlock %v", at, got, block)
		}
	}
	present := 0
	for _, p := range chunk.Present {
		if p {
			present++
		}
	}
	if present != len(blocks) {
		t.Fatalf("got %d present blocks, want %d", present, len(blocks))
	}

	// Named columns only.
	part, err := client.GetChunk(ctx, "things", 0, 0, "name", "temp")
	if err != nil || len(part.Columns) != 2 || part.Columns["name"][0] != "a\r\nb" || part.Columns["temp"][3] != int64(-7) {
		t.Fatalf("GetChunk COLUMNS: %+v, %v", part, err)
	}

	// A typed chunk written to another chunk reads back the same.
	chunk.SetBlock(2, 3, chunkdb.Record{"id": 5, "blob": []byte("\r\n\x00")})
	chunk.DeleteBlock(3, 0)
	if _, err := client.SetChunk(ctx, "things", -1, 4, chunk); err != nil {
		t.Fatalf("SetChunk: %v", err)
	}
	copied, err := client.GetChunk(ctx, "things", -1, 4)
	if err != nil {
		t.Fatalf("GetChunk: %v", err)
	}
	// The new block (2, 3) took its defaults: what the client encodes is
	// what the server stores.
	schema, _ := client.Schema(ctx, "things")
	form, _ := chunkdb.EncodeChunk(schema, chunk)
	want, _ := chunkdb.DecodeChunk(schema, form)
	for i := range chunk.Present {
		lx, ly := i%4, i/4
		got, wantBlock := copied.Block(lx, ly), want.Block(lx, ly)
		if (got == nil) != (wantBlock == nil) || (got != nil && !sameRecord(got, wantBlock)) {
			t.Fatalf("block %d: got %v, want %v", i, got, wantBlock)
		}
	}
	if copied.Block(3, 0) != nil || copied.Block(2, 3)["h"] != float32(1.5) {
		t.Fatalf("got %v and %v", copied.Block(3, 0), copied.Block(2, 3))
	}
	if got, _ := client.GetBlock(ctx, "things", -2, 19, "blob", "small"); !sameRecord(got, chunkdb.Record{"blob": []byte("\r\n\x00"), "small": uint64(5)}) {
		t.Fatalf("got %v", got)
	}

	// The raw form copies a chunk without decoding it.
	raw, err := client.GetChunkRaw(ctx, "things", 0, 0)
	if err != nil {
		t.Fatalf("GetChunkRaw: %v", err)
	}
	if _, err := client.SetChunkRaw(ctx, "things", 10, 10, raw); err != nil {
		t.Fatalf("SetChunkRaw: %v", err)
	}
	again, err := client.GetChunkRaw(ctx, "things", 10, 10)
	if err != nil || !bytes.Equal(again[:8], raw[:8]) || !bytes.Equal(again[16:24], raw[16:24]) || !bytes.Equal(again[32:], raw[32:]) {
		t.Fatalf("GetChunkRaw: %v; the copy differs", err)
	}
	if _, err := client.SetChunkRaw(ctx, "things", 10, 10, raw[:12]); !errors.Is(err, chunkdb.ErrProtocol) {
		t.Fatalf("got %v, want local refusal for a short form", err)
	}
}

func TestIntegrationChunkModelTwoDimensions(t *testing.T) {
	for _, tlsEnabled := range []bool{false, true} {
		name := "plain"
		if tlsEnabled {
			name = "tls"
		}
		t.Run(name, func(t *testing.T) {
			server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: tlsEnabled})
			c := testclient.Connect(t, server, func(o *chunkdb.Options) { o.TLSInsecure = tlsEnabled; o.Table = "space" })
			createTable(t, c, "space", chunkdb.TableSpec{ChunkWidth: 2, ChunkHeight: 2,
				Columns:      []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}},
				ChunkColumns: []chunkdb.ColumnDef{{Name: "owner", Type: chunkdb.TypeUint(8), Required: true}, {Name: "label", Type: chunkdb.TypeText(16), Null: true, Default: "seed"}}})
			initial, err := c.SetChunkMetadata(t.Context(), "", 0, 0, chunkdb.Record{"owner": 1}, chunkdb.IfAbsent())
			if err != nil {
				t.Fatal(err)
			}
			if _, err = c.SetBlock(t.Context(), "", 0, 0, chunkdb.Record{"n": 7}, chunkdb.IfVersion(initial)); err != nil {
				t.Fatal(err)
			}
			chunk, err := c.GetChunk(t.Context(), "", 0, 0, "n")
			if err != nil || chunk == nil || chunk.Metadata["owner"] != uint64(1) || chunk.Metadata["label"] != "seed" || chunk.CommitTimeMS == 0 {
				t.Fatal(chunk, err)
			}
			chunk.SetBlock(0, 0, chunkdb.Record{"n": 9})
			chunk.Metadata = chunkdb.Record{"owner": 99}
			if _, err = c.SetChunkColumns(t.Context(), "", 0, 0, []string{"n"}, chunk); err != nil {
				t.Fatal(err)
			}
			if _, err = c.Transaction(t.Context(), func(tx *chunkdb.Tx) error {
				if err := tx.SetChunkMetadata(t.Context(), "", 0, 0, chunkdb.Record{"label": nil}); err != nil {
					return err
				}
				return tx.SetBlock(t.Context(), "", 0, 0, chunkdb.Record{"n": 10})
			}); err != nil {
				t.Fatal(err)
			}
			chunk, err = c.GetChunk(t.Context(), "", 0, 0)
			if err != nil || chunk.Metadata["owner"] != uint64(1) || chunk.Metadata["label"] != nil || chunk.Block(0, 0)["n"] != uint64(10) {
				t.Fatal(chunk, err)
			}
			// Full writes replace metadata while partial writes preserve it.
			chunk.Metadata = chunkdb.Record{"owner": 3}
			if _, err = c.SetChunk(t.Context(), "", 0, 0, chunk); err != nil {
				t.Fatal(err)
			}
			zero := uint64(0)
			page, err := c.ScanChunksWithOptions(t.Context(), "", chunkdb.ScanOptions{Since: &zero, WithData: true, Columns: []string{"n"}})
			if err != nil || len(page.Chunks) != 1 || page.Chunks[0].Chunk.Metadata["owner"] != uint64(3) || page.Position == nil {
				t.Fatal(page, err)
			}
			raw, err := c.GetChunkRaw(t.Context(), "", 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = c.SetChunkRaw(t.Context(), "", 1, 0, raw); err != nil {
				t.Fatal(err)
			}
			area, err := c.GetAreaWithSchema(t.Context(), "", 0, 0, 1, 0, "n")
			if err != nil || len(area.Chunks) != 2 || area.Chunks[1].Chunk.Metadata["owner"] != uint64(3) {
				t.Fatal(area, err)
			}
			createTable(t, c, "quota", chunkdb.TableSpec{ChunkWidth: 1, ChunkHeight: 1,
				Columns:      []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}, {Name: "text", Type: chunkdb.TypeText(1024)}},
				ChunkColumns: []chunkdb.ColumnDef{{Name: "label", Type: chunkdb.TypeText(1024), Null: true}}})
			quotaSchema, err := c.Schema(t.Context(), "quota")
			if err != nil {
				t.Fatal(err)
			}
			large := chunkdb.NewChunk(quotaSchema)
			large.SetBlock(0, 0, chunkdb.Record{"text": strings.Repeat("x", 512)})
			large.Metadata = chunkdb.Record{"label": strings.Repeat("y", 512)}
			if _, err = c.SetChunk(t.Context(), "quota", 0, 0, large); err != nil {
				t.Fatal(err)
			}
			if err = c.SetTableOption(t.Context(), "quota", "var_max_chunk_bytes", 13); err != nil {
				t.Fatal(err)
			}
			large, err = c.GetChunk(t.Context(), "quota", 0, 0)
			if err != nil || large.Metadata["label"] != strings.Repeat("y", 512) {
				t.Fatal(large, err)
			}
			if _, err = c.SetChunk(t.Context(), "quota", 0, 0, large); err != nil {
				t.Fatal("non-growing full replacement", err)
			}
			large.Columns["text"][0] = strings.Repeat("x", 400)
			if _, err = c.SetChunkColumns(t.Context(), "quota", 0, 0, []string{"text"}, large); err != nil {
				t.Fatal("shrinking partial replacement", err)
			}
			shrunk, err := c.GetChunk(t.Context(), "quota", 0, 0)
			if err != nil || shrunk.Block(0, 0)["text"] != strings.Repeat("x", 400) || shrunk.Metadata["label"] != strings.Repeat("y", 512) {
				t.Fatal(shrunk, err)
			}
			raw, err = c.GetChunkRaw(t.Context(), "quota", 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = c.SetChunkRaw(t.Context(), "quota", 0, 0, raw); err != nil {
				t.Fatal("non-growing raw replacement", err)
			}
		})
	}
}

func TestIntegrationChunkModelThreeDimensions(t *testing.T) {
	for _, tlsEnabled := range []bool{false, true} {
		name := "plain"
		if tlsEnabled {
			name = "tls"
		}
		t.Run(name, func(t *testing.T) {
			server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: tlsEnabled, Workers: 4})
			c := testclient.Connect(t, server, func(o *chunkdb.Options) { o.TLSInsecure = tlsEnabled; o.Table = "space" })
			spec := chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkColumns: []chunkdb.ColumnDef{{Name: "owner", Type: chunkdb.TypeUint(8), Required: true}, {Name: "label", Type: chunkdb.TypeText(16), Null: true, Default: "seed"}}, ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 2}
			createTable(t, c, "space", spec)
			schema, err := c.Describe(t.Context(), "")
			if err != nil || schema.Dims != 3 {
				t.Fatal(schema, err)
			}
			if chunk, err := c.GetChunk3D(t.Context(), "", 0, 0, 0); err != nil || chunk != nil {
				t.Fatal(chunk, err)
			}
			if _, err := c.SetBlock3D(t.Context(), "", 0, 0, 0, chunkdb.Record{"n": 7}); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
				t.Fatal("first block write lacks required metadata", err)
			}
			initial, err := c.SetChunkMetadata3D(t.Context(), "", 0, 0, 0, chunkdb.Record{"owner": 1, "label": "base"}, chunkdb.IfAbsent())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.SetBlock3D(t.Context(), "", 0, 0, 0, chunkdb.Record{"n": 7}, chunkdb.IfVersion(initial)); err != nil {
				t.Fatal(err)
			}
			chunk, err := c.GetChunk3D(t.Context(), "", 0, 0, 0, "n")
			if err != nil || chunk == nil || chunk.Metadata["owner"] != uint64(1) || chunk.Metadata["label"] != "base" {
				t.Fatal(chunk, err)
			}
			chunk.SetBlock3D(0, 0, 0, chunkdb.Record{"n": 9})
			chunk.Metadata = chunkdb.Record{"owner": 99}
			if _, err := c.SetChunkColumns3D(t.Context(), "", 0, 0, 0, []string{"n"}, chunk); err != nil {
				t.Fatal(err)
			}
			if _, err := c.SetChunkMetadata3D(t.Context(), "", 0, 0, 0, chunkdb.Record{"label": nil}); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Transaction(t.Context(), func(tx *chunkdb.Tx) error {
				if err := tx.SetChunkMetadata3D(t.Context(), "", 0, 0, 0, chunkdb.Record{"owner": 2}); err != nil {
					return err
				}
				return tx.SetBlock3D(t.Context(), "", 0, 0, 0, chunkdb.Record{"n": 10})
			}); err != nil {
				t.Fatal(err)
			}
			chunk, err = c.GetChunk3D(t.Context(), "", 0, 0, 0)
			if err != nil || chunk.Metadata["owner"] != uint64(2) || chunk.Metadata["label"] != nil || chunk.Block3D(0, 0, 0)["n"] != uint64(10) {
				t.Fatal(chunk, err)
			}
			raw, err := c.GetChunkRaw3D(t.Context(), "", 0, 0, 0)
			if err != nil || !bytes.HasPrefix(raw, []byte("CKCF")) {
				t.Fatal(raw, err)
			}
			if _, err := c.SetChunkMetadata3D(t.Context(), "", 1, 0, 0, chunkdb.Record{"owner": 5}); err != nil {
				t.Fatal(err)
			}
			empty := chunkdb.NewChunk(schema)
			empty.Metadata = chunkdb.Record{"owner": 0}
			deleted, err := c.SetChunk3D(t.Context(), "", 1, 0, 0, empty)
			if err != nil {
				t.Fatal(err)
			}
			tombstone, err := c.GetChunk3D(t.Context(), "", 1, 0, 0)
			if err != nil || tombstone == nil || tombstone.Version != deleted || tombstone.Metadata["label"] != "seed" {
				t.Fatal(tombstone, err)
			}
			zero := uint64(0)
			page, err := c.ScanChunks3DWithOptions(t.Context(), "", chunkdb.ScanOptions3D{Since: &zero, WithData: true, Columns: []string{"n"}})
			if err != nil || page.Epoch != schema.Epoch || page.Position == nil || *page.Position < deleted || len(page.Chunks) != 2 {
				t.Fatal(page, err)
			}
			if page.Chunks[0].Deleted == nil || *page.Chunks[0].Deleted || page.Chunks[0].Chunk.Metadata["owner"] != uint64(2) {
				t.Fatal(page)
			}
			if page.Chunks[1].Deleted == nil || !*page.Chunks[1].Deleted || page.Chunks[1].Version != deleted || page.Chunks[1].Chunk != nil {
				t.Fatal(page)
			}
			live, err := c.ScanChunks3D(t.Context(), "", nil, 1)
			if err != nil || len(live.Chunks) != 1 || live.More {
				t.Fatal(live, err)
			}
			area, err := c.GetArea3DWithSchema(t.Context(), "", 0, 0, 0, 1, 0, 0, "n")
			if err != nil || area.SchemaVersion != schema.Version || len(area.Chunks) != 1 || area.Chunks[0].Chunk.Metadata["owner"] != uint64(2) {
				t.Fatal(area, err)
			}
			ball, err := c.GetAreaAround3D(t.Context(), "", 0, 0, 0, 1)
			if err != nil || len(ball) != 1 || ball[0].CX != 0 || ball[0].CY != 0 || ball[0].CZ != 0 {
				t.Fatal(ball, err)
			}
			_, err = c.SetChunkMetadata3D(t.Context(), "", 0, 0, 0, chunkdb.Record{"owner": 3}, chunkdb.IfAbsent())
			var mismatch *chunkdb.VersionMismatchError
			if !errors.As(err, &mismatch) || mismatch.Current != chunk.Version || mismatch.Current == 0 {
				t.Fatal("occupied IF ABSENT must return current producing version", err)
			}
			unchanged, err := c.GetChunkRaw3D(t.Context(), "", 0, 0, 0)
			if err != nil || !bytes.Equal(raw, unchanged) {
				t.Fatal("failed condition changed chunk state", err)
			}
			quiet, err := c.ScanChunks3DWithOptions(t.Context(), "", chunkdb.ScanOptions3D{Since: page.Position})
			if err != nil || len(quiet.Chunks) != 0 || quiet.Position == nil || *quiet.Position != *page.Position {
				t.Fatal("failed condition advanced the completed frontier", quiet, err)
			}
			if _, err := c.SetChunkMetadata3D(t.Context(), "", 1, 0, 0, chunkdb.Record{"owner": 6}, chunkdb.IfAbsent()); err != nil {
				t.Fatal(err)
			}
			pool, err := chunkdb.ConnectPool(t.Context(), chunkdb.PoolOptions{Options: chunkdb.Options{URI: server.URI + "space", TLSInsecure: tlsEnabled}, MaxConnections: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			row, err := pool.GetBlock3D(t.Context(), "", 0, 0, 0)
			if err != nil || row["n"] != uint64(10) {
				t.Fatal(row, err)
			}
			if err := c.DropTable(t.Context(), "space"); err != nil {
				t.Fatal(err)
			}
			createTable(t, c, "space", spec)
			if _, err := c.ScanChunks3DWithOptions(t.Context(), "", chunkdb.ScanOptions3D{Epoch: page.Epoch}); !errors.Is(err, chunkdb.ErrProtocol) {
				t.Fatal(err)
			}
		})
	}
}
