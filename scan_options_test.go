package chunkdb

import (
	"errors"
	"math"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func scanReply(rows string, more bool, position string, floor int64) string {
	return scanReplyAtEpoch(rows, more, position, floor, strings.Repeat("a", 32))
}

func scanReplyAtEpoch(rows string, more bool, position string, floor int64, epoch string) string {
	return respMap("chunks", rows, "more", respBool(more), "epoch", respBulk(epoch),
		"position", position, "retained_deletion_floor", respInt(floor))
}

func TestChunkModelScanRetainsZeroZAndTombstoneVersion(t *testing.T) {
	schema, err := parseSchema(readOne(t, modelDescription(3, false)))
	if err != nil {
		t.Fatal(err)
	}
	chunk := NewChunk(schema)
	chunk.Version, chunk.CommitTimeMS = 42, 11
	chunk.SetBlock3D(1, 0, 1, Record{"n": 9})
	chunk.Metadata = Record{"title": "base"}
	form, err := encodeSectionedChunk(schema, chunk, "n")
	if err != nil {
		t.Fatal(err)
	}
	var mode atomic.Int32
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		if commandOf(line) == "DESCRIBE" {
			writeRaw(conn, modelDescription(3, false))
			return
		}
		switch mode.Load() {
		case 0:
			rows := respArray(respArray(respInt(math.MinInt64), respInt(0), respInt(0), respInt(41), respNull, respBool(true)),
				respArray(respInt(-1), respInt(2), respInt(0), respInt(42), respBulk(string(form)), respBulk("extension")))
			writeRaw(conn, scanReply(rows, false, respInt(43), 12))
		case 1:
			writeRaw(conn, scanReply(respArray(respArray(respInt(1), respInt(2), respInt(0), "(18446744073709551615\r\n")), false, respNull, 0))
		case 2:
			writeRaw(conn, "-ERR RESYNC_REQUIRED reason=history_lost floor=18446744073709551614 current=18446744073709551615 requested history has been compacted\r\n")
		}
	}))
	client := newTestClient(t, server, nil)
	since := uint64(40)
	options := ScanOptions3D{After: &ChunkCoord3D{CX: math.MinInt64, CY: -1}, Since: &since,
		Limit: 2, WithData: true, Columns: []string{"n"}, Epoch: strings.Repeat("a", 32)}
	page, err := client.ScanChunks3DWithOptions(t.Context(), "space", options)
	if err != nil {
		t.Fatal(err)
	}
	if got := server.lastCommand(t); got != "SCAN CHUNKS FROM space AFTER -9223372036854775808 -1 0 SINCE 40 LIMIT 2 WITH DATA COLUMNS n" {
		t.Fatal(got)
	}
	if page.Position == nil || *page.Position != 43 || page.RetainedDeletionFloor != 12 || len(page.Chunks) != 2 {
		t.Fatalf("page %+v", page)
	}
	deleted, live := page.Chunks[0], page.Chunks[1]
	if deleted.CZ != 0 || deleted.Version != 41 || deleted.Chunk != nil || deleted.Deleted == nil || !*deleted.Deleted {
		t.Fatalf("deleted %+v", deleted)
	}
	if live.CZ != 0 || live.Version != 42 || live.Deleted == nil || *live.Deleted || live.Chunk.Depth != 2 || live.Chunk.Metadata["title"] != "base" || live.Chunk.Block3D(1, 0, 1)["n"] != uint64(9) {
		t.Fatalf("live %+v", live)
	}
	mode.Store(1)
	readOnly, err := client.ScanChunks3DWithOptions(t.Context(), "space", ScanOptions3D{})
	if err != nil || readOnly.Position != nil || readOnly.Chunks[0].Version != math.MaxUint64 || readOnly.Chunks[0].Deleted != nil {
		t.Fatalf("read-only %+v %v", readOnly, err)
	}
	mode.Store(2)
	_, err = client.ScanChunks3DWithOptions(t.Context(), "space", options)
	var serverError *Error
	if !errors.As(err, &serverError) || serverError.ServerCode != CodeResyncRequired || serverError.Metadata.Reason != "history_lost" || serverError.Metadata.Floor == nil || *serverError.Metadata.Floor != math.MaxUint64-1 || serverError.Metadata.Current == nil || *serverError.Metadata.Current != math.MaxUint64 || serverError.RetryClass != RetryFatal {
		t.Fatalf("history loss hidden: %v", err)
	}
}

func TestChunkModelScanRejectsBrokenPageProgressAndIdentity(t *testing.T) {
	schema, err := parseSchema(readOne(t, modelDescription(3, false)))
	if err != nil {
		t.Fatal(err)
	}
	since := uint64(3)
	base := readOne(t, scanReply(respArray(respArray(respInt(1), respInt(2), respInt(0), respInt(4))), false, respInt(5), 2))
	for _, test := range []struct {
		name  string
		reply Reply
		after []int64
		data  bool
		epoch string
	}{
		{"missing frontier", replaceMapValue(base, "position", Reply{Kind: ReplyBulk, Bulk: []byte("bad")}), nil, false, ""},
		{"repeated coordinate", base, []int64{1, 2, 0}, false, ""},
		{"changed lifetime", replaceMapValue(base, "epoch", readOne(t, respBulk(strings.Repeat("b", 32)))), nil, false, ""},
		{"requested lifetime", base, nil, false, strings.Repeat("b", 32)},
		{"lost history", replaceMapValue(base, "retained_deletion_floor", readOne(t, respInt(4))), nil, false, ""},
		{"nonadvancing revision", replaceMapValue(base, "chunks", readOne(t, respArray(respArray(respInt(1), respInt(2), respInt(0), respInt(3))))), nil, false, ""},
		{"empty more", replaceMapValue(replaceMapValue(base, "chunks", readOne(t, respArray())), "more", readOne(t, respBool(true))), nil, false, ""},
		{"wrong arity", replaceMapValue(base, "chunks", readOne(t, respArray(respArray(respInt(1), respInt(2), respInt(4))))), nil, false, ""},
		{"ordinary tombstone", replaceMapValue(base, "chunks", readOne(t, respArray(respArray(respInt(1), respInt(2), respInt(0), respInt(4), respNull)))), nil, true, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			selectedSince := &since
			if test.name == "ordinary tombstone" {
				selectedSince = nil
			}
			if _, err := decodeScanPage(schema, test.reply, 3, test.after, 1, selectedSince, test.data, nil, test.epoch, false, scanEntry3D); !errors.Is(err, ErrProtocol) {
				t.Fatalf("accepted broken page: %v", err)
			}
		})
	}
}

func TestFilteredScanAfterValidation(t *testing.T) {
	schema, err := parseSchema(readOne(t, modelDescription(2, false)))
	if err != nil {
		t.Fatal(err)
	}
	rows := respArray(respArray(respInt(2), respInt(0), respInt(4)))
	for _, tc := range []struct {
		more  bool
		after string
	}{
		{true, ""},
		{true, respNull},
		{true, respArray(respInt(2), respInt(0), respInt(0))},
		{true, respArray(respInt(1), respInt(0))},
		{false, respArray(respInt(3), respInt(0))},
	} {
		frame := scanReply(rows, tc.more, respInt(5), 0)
		if tc.after != "" {
			frame = withMapEntry(t, frame, "after", tc.after)
		}
		if _, err := decodeScanPage(schema, readOne(t, frame), 2, []int64{1, 0}, 2, nil, false, nil, "", true, scanEntry3D); !errors.Is(err, ErrProtocol) {
			t.Errorf("more=%v after=%q: %v", tc.more, tc.after, err)
		}
	}
}

func TestSimpleScanRejectsThreeDimensionalTable(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		if line == "DESCRIBE space" {
			writeRaw(conn, modelDescription(3, false))
			return
		}
		writeRaw(conn, scanReply(respArray(respArray(respInt(0), respInt(0), respInt(1), respInt(7)),
			respArray(respInt(0), respInt(0), respInt(2), respInt(8))), false, respInt(8), 0))
	}))
	c := newTestClient(t, server, nil)
	if page, err := c.ScanChunks(t.Context(), "space", nil, 0); !errors.Is(err, ErrProtocol) || len(page.Chunks) != 0 {
		t.Fatalf("ScanChunks returned %+v, %v", page, err)
	}
	if got := server.lastCommand(t); got != "DESCRIBE space" {
		t.Fatalf("sent a scan for a three-dimensional table: %q", got)
	}
}

func TestAllChunksStopsOnReplacedTableOrRepeatedCursor(t *testing.T) {
	for _, tc := range []struct {
		name, nextEpoch string
		nextX           int64
		wantError       bool
	}{
		{"same epoch", strings.Repeat("a", 32), 1, false},
		{"replacement epoch", strings.Repeat("b", 32), 1, true},
		{"repeated coordinate", strings.Repeat("a", 32), 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initial := strings.Repeat("a", 32)
			var advanced atomic.Bool
			server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
				switch line {
				case "DESCRIBE space":
					desc := modelDescription(2, false)
					if advanced.Load() {
						desc = strings.Replace(desc, initial, tc.nextEpoch, 1)
					}
					writeRaw(conn, desc)
				case "SCAN CHUNKS FROM space LIMIT 1":
					writeRaw(conn, scanReply(respArray(respArray(respInt(0), respInt(0), respInt(1))), true, respInt(1), 0))
				case "SCAN CHUNKS FROM space AFTER 0 0 LIMIT 1":
					advanced.Store(true)
					rows := respArray(respArray(respInt(tc.nextX), respInt(0), respInt(2)))
					writeRaw(conn, scanReplyAtEpoch(rows, false, respInt(2), 0, tc.nextEpoch))
				default:
					t.Errorf("unexpected request: %q", line)
					writeServerError(conn, "ERR SYNTAX unexpected request")
				}
			}))
			c := newTestClient(t, server, nil)
			var coords []ChunkCoord
			var scanErr error
			for coord, err := range c.AllChunks(t.Context(), "space", 1) {
				if err != nil {
					scanErr = err
				} else {
					coords = append(coords, coord)
				}
			}
			if tc.wantError {
				if !errors.Is(scanErr, ErrProtocol) || len(coords) != 1 || coords[0] != (ChunkCoord{}) {
					t.Fatalf("got %v, %v, want the first coordinate and ErrProtocol", coords, scanErr)
				}
			} else if scanErr != nil || len(coords) != 2 || coords[0] != (ChunkCoord{}) || coords[1] != (ChunkCoord{CX: 1}) {
				t.Fatalf("got %v, %v, want both coordinates", coords, scanErr)
			}
			want := []string{"HELLO 3", "DESCRIBE space", "SCAN CHUNKS FROM space LIMIT 1", "SCAN CHUNKS FROM space AFTER 0 0 LIMIT 1"}
			if got := server.commands(); !slices.Equal(got, want) {
				t.Fatalf("pinned scan issued extra requests: got %q, want %q", got, want)
			}
		})
	}
}

func TestUnpinnedScanRefreshesReplacedTable(t *testing.T) {
	for _, oldDims := range []int{2, 3} {
		t.Run(map[int]string{2: "stale epoch", 3: "stale dimensions"}[oldDims], func(t *testing.T) {
			var replaced atomic.Bool
			oldEpoch := strings.Repeat("a", 32)
			newEpoch := strings.Repeat("b", 32)
			server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
				switch line {
				case "DESCRIBE space":
					if replaced.Load() {
						writeRaw(conn, strings.Replace(modelDescription(2, false), oldEpoch, newEpoch, 1))
					} else {
						writeRaw(conn, modelDescription(oldDims, false))
					}
				case "SCAN CHUNKS FROM space":
					rows := respArray(respArray(respInt(4), respInt(5), respInt(7), respBulk("extension")))
					writeRaw(conn, scanReplyAtEpoch(rows, false, respInt(7), 0, newEpoch))
				default:
					t.Errorf("unexpected request: %q", line)
					writeServerError(conn, "ERR SYNTAX unexpected request")
				}
			}))
			c := newTestClient(t, server, nil)
			if schema, err := c.Schema(t.Context(), "space"); err != nil || schema.Dims != oldDims || schema.Epoch != oldEpoch {
				t.Fatalf("old schema: %+v, %v", schema, err)
			}
			replaced.Store(true)
			for range 2 {
				page, err := c.ScanChunks(t.Context(), "space", nil, 0)
				if err != nil || page.More || !slices.Equal(page.Chunks, []ChunkCoord{{CX: 4, CY: 5}}) {
					t.Fatalf("scan after table replacement: %+v, %v", page, err)
				}
			}
			want := []string{"HELLO 3", "DESCRIBE space"}
			if oldDims == 2 {
				want = append(want, "SCAN CHUNKS FROM space")
			}
			want = append(want, "DESCRIBE space", "SCAN CHUNKS FROM space", "SCAN CHUNKS FROM space")
			if got := server.commands(); !slices.Equal(got, want) {
				t.Fatalf("requests: got %q, want %q", got, want)
			}
		})
	}
}
