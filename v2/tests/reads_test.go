package chunkdb_test

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestRectangularBlocksAllowScanWire(t *testing.T) {
	hello := strings.Replace(fakeserver.HelloReplyWith(testfixture.RespNull, "area_paging", "block_selection", "block_value_lookup"),
		testfixture.RespBulk("options")+testfixture.RespMap(), testfixture.RespBulk("options")+
			testfixture.RespMap("block_value_lookup", testfixture.RespBool(true), "future", testfixture.RespNull), 1)
	server := fakeserver.New(t, func(s *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "HELLO 3 WITH block_value_lookup = TRUE":
			fakeserver.WriteRaw(conn, hello)
		case "DESCRIBE space":
			fakeserver.WriteRaw(conn, testfixture.ModelDescription(2, false))
		case "GET BLOCKS 0 0 TO 99 1 FROM space COLUMNS n LIMIT 32 WITH SCHEMA WHERE n = $1 ALLOW SCAN":
			if params := s.ParamsOf(conn); len(params) != 1 || !slices.Equal(params[0], []byte{3, 0, 0, 0, 0, 0, 0, 0}) {
				t.Error(params)
			}
			fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(7), testfixture.AreaPageWire(nil, true, []int64{31, 0})))
		default:
			t.Error("unexpected statement", line)
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	})
	c := newTestClient(t, server, func(o *Options) { o.SessionOptions = map[string]any{"block_value_lookup": true} })
	options := c.ServerInfo().Options
	if applied := options["block_value_lookup"]; applied.Kind != ReplyBoolean || !applied.Bool || options["future"].Kind != ReplyNull {
		t.Fatal(options)
	}
	opts := AreaPageOptions{Limit: 32, Where: Where("n = $1", Arg{Column: "n", Value: 3}), AllowScan: true}
	page, err := c.GetBlocksPage(t.Context(), "space", BlockRange{X1: 99, Y1: 1}, opts)
	if err != nil || !page.More || page.After == nil || *page.After != (ChunkCoord{CX: 31}) || page.SchemaVersion != 7 || len(page.Chunks) != 0 {
		t.Fatal(page, err)
	}
	if _, err := c.GetAreaPage(t.Context(), "space", 0, 0, 0, 0, opts); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func blockLookupWireCursor(index, column, block uint32, key ...byte) string {
	// engine_cql.cpp EncodeLookupCursor uses a 16-byte epoch, little-endian
	// schema, index, column, chunk coordinates and local offset, then key.
	buf := make([]byte, 16)
	for i := range buf {
		buf[i] = 0xaa
	}
	buf = binary.LittleEndian.AppendUint64(buf, 7)
	buf = binary.LittleEndian.AppendUint32(buf, index)
	buf = binary.LittleEndian.AppendUint32(buf, column)
	buf = binary.LittleEndian.AppendUint64(buf, 0)
	buf = binary.LittleEndian.AppendUint64(buf, 0)
	buf = binary.LittleEndian.AppendUint64(buf, 0)
	buf = binary.LittleEndian.AppendUint32(buf, block)
	return base64.StdEncoding.EncodeToString(append(buf, key...))
}

func TestGetBlocksWhereRawWire(t *testing.T) {
	for _, tc := range []struct {
		name string
		dims int
	}{
		{"2D", 2},
		{"3D", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const indexed = "GET BLOCKS FROM space WHERE n >= $1 COLUMNS n LIMIT 2"
			const scan = "GET BLOCKS FROM space WHERE n <> $1 COLUMNS n LIMIT 2"
			const noIndex = "WHERE needs a usable secondary index or ALLOW SCAN"
			indexCursor, scanCursor := blockLookupWireCursor(1, 1, 1, 17), blockLookupWireCursor(0, 0, 1)
			page := func(rows []string, cursor string) string {
				after := testfixture.RespNull
				if cursor != "" {
					after = testfixture.RespBulk(cursor)
				}
				return testfixture.RespMap("rows", testfixture.RespArray(rows...), "more", testfixture.RespBool(cursor != ""),
					"after", after, "future", testfixture.RespNull)
			}
			row := func(x, y, n int64) string {
				axes := []string{testfixture.RespInt(x), testfixture.RespInt(y)}
				if tc.dims == 3 {
					axes = append(axes, testfixture.RespInt(0))
				}
				return testfixture.RespArray(append(axes, testfixture.RespInt(n))...)
			}
			frame := []byte{17, 0, 0, 0, 0, 0, 0, 0}
			server := fakeserver.New(t, func(s *fakeserver.Server, conn net.Conn, line string) {
				switch line {
				case "HELLO 3":
					fakeserver.WriteRaw(conn, fakeserver.HelloReplyWithLimits(testfixture.RespNull, 1, 64<<20, "block_value_lookup", "future_feature"))
					return
				case "BEGIN READ ONLY":
					fakeserver.WriteSimple(conn, "OK")
					return
				case "COMMIT":
					fakeserver.WriteRaw(conn, testfixture.RespNull)
					return
				}
				if params := s.ParamsOf(conn); len(params) != 1 || !slices.Equal(params[0], frame) {
					t.Error("incorrect WHERE parameter", params)
				}
				switch line {
				case indexed:
					fakeserver.WriteRaw(conn, page([]string{row(0, 0, 17), row(1, 0, 17)}, indexCursor))
				case indexed + " AFTER '" + indexCursor + "'":
					fakeserver.WriteRaw(conn, page([]string{row(0, 1, 18)}, ""))
				case indexed + " AFTER '" + indexCursor + "' ALLOW SCAN":
					fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=index_unavailable the selected index is unavailable; use ALLOW SCAN from the first page")
				case indexed + " ALLOW SCAN":
					fakeserver.WriteRaw(conn, page(nil, scanCursor))
				case scan:
					fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT reason=no_index columns=n "+noIndex)
				case scan + " ALLOW SCAN":
					fakeserver.WriteRaw(conn, page(nil, scanCursor))
				case scan + " AFTER '" + scanCursor + "' ALLOW SCAN":
					fakeserver.WriteRaw(conn, page([]string{row(0, 1, 18)}, ""))
				default:
					t.Error("unexpected statement", line)
					fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
				}
			})
			c := newTestClient(t, server, nil)
			ctx := t.Context()
			params := [][]byte{frame}
			opts := BlockLookupOptions{Limit: 2, Dims: tc.dims}
			first, err := c.GetBlocksWhereRaw(ctx, "space", "n >= $1", params, opts, "n")
			if err != nil || !first.More || first.After != indexCursor || len(first.Rows) != 2 {
				t.Fatal(first, err)
			}
			opts.After = first.After
			last, err := c.GetBlocksWhereRaw(ctx, "space", "n >= $1", params, opts, "n")
			if err != nil || last.More || last.After != "" || len(last.Rows) != 1 {
				t.Fatal(last, err)
			}
			if got, ok := last.Rows[0][tc.dims].Int64(); !ok || got != 18 {
				t.Fatal(last.Rows)
			}
			opts.After = ""
			_, err = c.GetBlocksWhereRaw(ctx, "space", "n <> $1", params, opts, "n")
			var refusal *Error
			if !IsCode(err, CodeInvalidArgument) || !errors.As(err, &refusal) || refusal.ServerKeys["reason"] != "no_index" ||
				refusal.ServerKeys["columns"] != "n" || refusal.ServerMessage != noIndex || len(server.Commands()) != 4 {
				t.Fatal(err, server.Commands())
			}
			opts.AllowScan = true
			first, err = c.GetBlocksWhereRaw(ctx, "space", "n <> $1", params, opts, "n")
			if err != nil || len(first.Rows) != 0 || !first.More || first.After != scanCursor {
				t.Fatal(first, err)
			}
			opts.After = first.After
			p := newTestPool(t, server, nil)
			if pooled, err := p.GetBlocksWhereRaw(ctx, "space", "n <> $1", params, opts, "n"); err != nil || len(pooled.Rows) != 1 {
				t.Fatal(pooled, err)
			}
			if _, err := c.Transaction(ctx, func(tx *Tx) error {
				page, err := tx.GetBlocksWhereRaw(ctx, "space", "n <> $1", params, opts, "n")
				if err == nil && len(page.Rows) != 1 {
					t.Error(page)
				}
				return err
			}, TxReadOnly()); err != nil {
				t.Fatal(err)
			}
			opts.After = indexCursor
			_, err = c.GetBlocksWhereRaw(ctx, "space", "n >= $1", params, opts, "n")
			if !IsCode(err, CodeInvalidArgument) || !errors.As(err, &refusal) || refusal.Metadata.Reason != "index_unavailable" {
				t.Fatal(err)
			}
			opts.After = ""
			restarted, err := c.GetBlocksWhereRaw(ctx, "space", "n >= $1", params, opts, "n")
			if err != nil || !restarted.More || restarted.After != scanCursor {
				t.Fatal(restarted, err)
			}
		})
	}
}

func TestBlockLookupUsesRawFramesWithCachedSchema(t *testing.T) {
	cached := testfixture.ModelDescription(2, false)
	frame := []byte{0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	const query = "GET BLOCKS FROM space WHERE n >= $1 COLUMNS n"
	server := fakeserver.New(t, func(s *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "block_value_lookup"))
		case "DESCRIBE space":
			fakeserver.WriteRaw(conn, cached) // n was u8 when the client cached it.
		case query:
			if params := s.ParamsOf(conn); len(params) != 1 || !slices.Equal(params[0], frame) {
				t.Error("expected the caller's i16 parameter", params)
			}
			// A signed i16 result has the same RESP encoding as u8 here.
			row := testfixture.RespArray(testfixture.RespInt(-5), testfixture.RespInt(7), testfixture.RespInt(17))
			fakeserver.WriteRaw(conn, testfixture.RespMap("rows", testfixture.RespArray(row), "more", testfixture.RespBool(false), "after", testfixture.RespNull))
		default:
			t.Error("unexpected statement", line)
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	})
	c := newTestClient(t, server, nil)
	if _, err := c.Schema(t.Context(), "space"); err != nil {
		t.Fatal(err)
	}
	page, err := c.GetBlocksWhereRaw(t.Context(), "space", "n >= $1", [][]byte{frame}, BlockLookupOptions{}, "n")
	if err != nil || len(page.Rows) != 1 || len(page.Rows[0]) != 3 || page.Rows[0][2].Kind != ReplyInteger {
		t.Fatal(page, err)
	}
	if got, ok := page.Rows[0][2].Int64(); !ok || got != 17 {
		t.Fatal(page.Rows)
	}
	if got := server.Commands(); !slices.Equal(got, []string{"HELLO 3", "DESCRIBE space", query}) {
		t.Fatal(got)
	}
}

func TestBlockLookupRejectsOversizedRowsAtHeader(t *testing.T) {
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "block_value_lookup"))
		case "GET BLOCKS FROM space WHERE n = 17 LIMIT 1":
			fakeserver.WriteRaw(conn, "%3\r\n$4\r\nrows\r\n*100000\r\n")
			_ = conn.Close() // The row bodies never arrive.
		}
	})
	c := newTestClient(t, server, nil)
	_, err := c.GetBlocksWhereRaw(t.Context(), "space", "n = 17", nil, BlockLookupOptions{Limit: 1})
	if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "lookup row count exceeds the 1-row limit") {
		t.Fatal(err)
	}
}

func TestAreaPageMissingFeatureAndReadBudget(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, _ string) { fakeserver.WriteSimple(conn, "PONG") }))
	client := newTestClient(t, server, nil)
	if _, err := client.GetAreaPage(t.Context(), "space", 0, 0, 0, 0, AreaPageOptions{}); err == nil || !strings.Contains(err.Error(), "area_paging") {
		t.Fatal(err)
	}
	if got := server.Commands(); !reflect.DeepEqual(got, []string{"HELLO 3"}) {
		t.Fatal(got)
	}
	limited := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch routing.Command(line) {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.AreaPageHello(80))
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, testfixture.ModelDescription(2, false))
		case "GET AREA":
			fakeserver.WriteRaw(conn, "*1\r\n*3\r\n:0\r\n:0\r\n$33554432\r\n")
		default:
			fakeserver.WriteSimple(conn, "PONG")
		}
	})
	c := newTestClient(t, limited, nil)
	if _, err := c.GetArea(t.Context(), "space", 0, 0, 0, 0); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "negotiated") {
		t.Fatal("did not refuse before body", err)
	}
	if got := limited.LastCommand(t); !strings.HasPrefix(got, "GET AREA ") {
		t.Fatalf("did not read an area reply: last request was %q", got)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if limited.AcceptedConns() != 2 {
		t.Fatal("poisoned stream was reused", limited.AcceptedConns())
	}
}

func TestAreaSchemaRefreshKeepsConnection(t *testing.T) {
	var revision atomic.Int64
	revision.Store(7)
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch routing.Command(line) {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.AreaPageHello(64<<20))
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, strings.Replace(testfixture.ModelDescription(2, false), testfixture.RespBulk("version")+testfixture.RespInt(7), testfixture.RespBulk("version")+testfixture.RespInt(revision.Load()), 1))
		case "GET AREA":
			revision.Store(8)
			fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(8), testfixture.AreaPageWire(nil, false, nil)))
		default:
			fakeserver.WriteSimple(conn, "PONG")
		}
	})
	client := newTestClient(t, server, nil)
	page, err := client.GetAreaPage(t.Context(), "space", 0, 0, 0, 0, AreaPageOptions{})
	if err != nil || page.SchemaVersion != 8 || server.AcceptedConns() != 1 {
		t.Fatal(page, err, server.AcceptedConns())
	}
	describes := 0
	for _, line := range server.Commands() {
		if strings.HasPrefix(line, "DESCRIBE") {
			describes++
		}
	}
	if describes != 2 {
		t.Fatal("schema refresh did not run", describes)
	}
}

func TestSimpleScanRejectsThreeDimensionalTable(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		if line == "DESCRIBE space" {
			fakeserver.WriteRaw(conn, testfixture.ModelDescription(3, false))
			return
		}
		fakeserver.WriteRaw(conn, testfixture.ScanReply(testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(1), testfixture.RespInt(7)),
			testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(2), testfixture.RespInt(8))), false, testfixture.RespInt(8), 0))
	}))
	c := newTestClient(t, server, nil)
	if page, err := c.ScanChunks(t.Context(), "space", nil, 0); !errors.Is(err, ErrProtocol) || len(page.Chunks) != 0 {
		t.Fatalf("ScanChunks returned %+v, %v", page, err)
	}
	if got := server.LastCommand(t); got != "DESCRIBE space" {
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
			server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
				switch line {
				case "DESCRIBE space":
					desc := testfixture.ModelDescription(2, false)
					if advanced.Load() {
						desc = strings.Replace(desc, initial, tc.nextEpoch, 1)
					}
					fakeserver.WriteRaw(conn, desc)
				case "SCAN CHUNKS FROM space LIMIT 1":
					fakeserver.WriteRaw(conn, testfixture.ScanReply(testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(1))), true, testfixture.RespInt(1), 0))
				case "SCAN CHUNKS FROM space AFTER 0 0 LIMIT 1":
					advanced.Store(true)
					rows := testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(tc.nextX), testfixture.RespInt(0), testfixture.RespInt(2)))
					fakeserver.WriteRaw(conn, testfixture.ScanReplyAtEpoch(rows, false, testfixture.RespInt(2), 0, tc.nextEpoch))
				default:
					t.Errorf("unexpected request: %q", line)
					fakeserver.WriteServerError(conn, "ERR SYNTAX unexpected request")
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
			if got := server.Commands(); !slices.Equal(got, want) {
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
			server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
				switch line {
				case "DESCRIBE space":
					if replaced.Load() {
						fakeserver.WriteRaw(conn, strings.Replace(testfixture.ModelDescription(2, false), oldEpoch, newEpoch, 1))
					} else {
						fakeserver.WriteRaw(conn, testfixture.ModelDescription(oldDims, false))
					}
				case "SCAN CHUNKS FROM space":
					rows := testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(4), testfixture.RespInt(5), testfixture.RespInt(7), testfixture.RespBulk("extension")))
					fakeserver.WriteRaw(conn, testfixture.ScanReplyAtEpoch(rows, false, testfixture.RespInt(7), 0, newEpoch))
				default:
					t.Errorf("unexpected request: %q", line)
					fakeserver.WriteServerError(conn, "ERR SYNTAX unexpected request")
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
			if got := server.Commands(); !slices.Equal(got, want) {
				t.Fatalf("requests: got %q, want %q", got, want)
			}
		})
	}
}

func TestFoundationExplicitTableSelection(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, statement string) {
		if statement == "BEGIN" || statement == "ROLLBACK" {
			fakeserver.WriteSimple(conn, "OK")
			return
		}
		fakeserver.GenericHandler(s, conn, statement)
	}))
	c, err := NewClient(Options{URI: server.URI("")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.DefaultTable() != "" {
		t.Fatal(c.DefaultTable())
	}
	if _, err := c.GetBlock(t.Context(), "", 0, 0); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	pool, err := NewPool(PoolOptions{Options: Options{URI: server.URI("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.GetBlock(t.Context(), "", 0, 0); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if err := pool.CreateSlot(t.Context(), "", "consumer"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if len(server.Commands()) != 0 {
		t.Fatal("unselected helpers dialed server", server.Commands())
	}
	_, err = c.Transaction(t.Context(), func(tx *Tx) error { _, err := tx.GetBlock(t.Context(), "", 0, 0); return err })
	if !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	for _, statement := range server.Commands() {
		if strings.Contains(statement, "default") || strings.HasPrefix(statement, "GET") || strings.HasPrefix(statement, "DESCRIBE") {
			t.Fatal("unselected transaction sent data request", server.Commands())
		}
	}
	selected, err := NewClient(Options{URI: server.URI("") + "default"})
	if err != nil {
		t.Fatal(err)
	}
	defer selected.Close()
	if selected.DefaultTable() != "default" {
		t.Fatal(selected.DefaultTable())
	}
	if _, err := selected.DeleteBlock(t.Context(), "", 0, 0); err != nil {
		t.Fatal(err)
	}
	if server.LastCommand(t) != "DELETE BLOCK 0 0 FROM default" {
		t.Fatal(server.Commands())
	}
}

func TestSelectionStatementsAndFilteredPageReplies(t *testing.T) {
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch routing.Command(line) {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "area_paging", "scan_area", "block_selection"))
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, testfixture.ModelDescription(2, false))
		case "SCAN CHUNKS":
			if strings.Contains(line, "BLOCKS") {
				fakeserver.WriteRaw(conn, testfixture.RespMap("chunks", testfixture.RespArray(), "more", testfixture.RespBool(true),
					"epoch", testfixture.RespBulk(strings.Repeat("a", 32)), "position", testfixture.RespInt(9),
					"retained_deletion_floor", testfixture.RespInt(0), "after", testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(0))))
			} else {
				fakeserver.WriteRaw(conn, testfixture.ScanReply(testfixture.RespArray(), false, testfixture.RespInt(9), 0))
			}
		case "GET AREA", "GET BLOCKS":
			fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(7), testfixture.AreaPageWire(nil, true, []int64{-1, 0})))
		case "AGGREGATE":
			fakeserver.WriteRaw(conn, testfixture.RespMap("count(*)", testfixture.RespInt(1)))
		}
	})
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	bounds := BlockRange{X0: -1, Y0: 0, X1: 0, Y1: 0}
	for _, test := range []struct {
		selector ChunkSelector
		clause   string
	}{
		{ChunkSelector{Area: &Area{CX0: -1, CY0: 0, CX1: 0, CY1: 0}}, "AREA -1 0 TO 0 0"},
		{ChunkSelector{Around: &Around{CX: -1, CY: 0, Radius: 1}}, "AREA AROUND -1 0 RADIUS 1"},
		{ChunkSelector{Blocks: &bounds}, "BLOCKS -1 0 TO 0 0"},
	} {
		page, err := c.ScanChunksWithOptions(ctx, "space", ScanOptions{Selector: &test.selector, Limit: 1})
		if err != nil || server.LastCommand(t) != "SCAN CHUNKS FROM space "+test.clause+" LIMIT 1" {
			t.Fatal(page, err, server.LastCommand(t))
		}
		if test.selector.Blocks != nil && (!page.More || page.After == nil || *page.After != (ChunkCoord{CX: -1, CY: 0}) || len(page.Chunks) != 0) {
			t.Fatal(page)
		}
	}
	options := AreaPageOptions{Limit: 1, Where: Where("n > $1", Arg{Column: "n", Value: 1})}
	checkPage := func(page AreaPage, err error) {
		t.Helper()
		if err != nil || !page.More || page.After == nil || *page.After != (ChunkCoord{CX: -1, CY: 0}) || len(page.Chunks) != 0 {
			t.Fatal(page, err)
		}
	}
	checkPage(c.GetBlocksPage(ctx, "space", bounds, options, "n"))
	if got := server.LastCommand(t); got != "GET BLOCKS -1 0 TO 0 0 FROM space COLUMNS n LIMIT 1 WITH SCHEMA WHERE n > $1" {
		t.Fatal(got)
	}
	checkPage(c.GetAreaPage(ctx, "space", -1, 0, 0, 0, options, "n"))
	if got := server.LastCommand(t); got != "GET AREA -1 0 TO 0 0 FROM space COLUMNS n LIMIT 1 WITH SCHEMA WHERE n > $1" {
		t.Fatal(got)
	}
	result, err := c.Aggregate(ctx, "space", ChunkSelector{Blocks: &bounds}, CountAll())
	if err != nil || len(result.Values) != 1 || result.Values[0] != int64(1) || server.LastCommand(t) != "AGGREGATE BLOCKS -1 0 TO 0 0 FROM space COUNT(*)" {
		t.Fatal(result, err, server.LastCommand(t))
	}
}

func TestFilteredScanTransactionWire(t *testing.T) {
	const first = "SCAN CHUNKS FROM space LIMIT 2 WHERE n > $1 WITH DATA COLUMNS n"
	const second = "SCAN CHUNKS FROM space AFTER 0 1 0 LIMIT 2 WHERE n > $1 WITH DATA COLUMNS n"
	const last = "SCAN CHUNKS FROM space AFTER 1 0 0 LIMIT 2 WHERE n > $1 WITH DATA COLUMNS n"
	row := testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(42), testfixture.WireChunkBulk(t, wireProjectedChunk))
	page := func(rows string, more bool, after string) string {
		return testfixture.RespMap("chunks", rows, "more", testfixture.RespBool(more), "after", after, "epoch", testfixture.RespBulk("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
			"position", testfixture.RespInt(43), "retained_deletion_floor", testfixture.RespInt(12))
	}
	frames := map[string]string{
		"BEGIN READ ONLY": "+OK\r\n",
		"DESCRIBE space":  testfixture.ModelDescription(3, false),
		"COMMIT":          testfixture.RespNull,
		first:             page(testfixture.RespArray(row), true, testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(1), testfixture.RespInt(0))),
		second:            page(testfixture.RespArray(), true, testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0), testfixture.RespInt(0))),
		last:              page(testfixture.RespArray(), false, testfixture.RespNull),
	}
	// Integer parameters use eight little-endian bytes even for a u8 column.
	wantParams := [][]byte{{4, 0, 0, 0, 0, 0, 0, 0}}
	s := fakeserver.New(t, fakeserver.WithHello(func(s *fakeserver.Server, conn net.Conn, line string) {
		if line == first || line == second || line == last {
			if params := s.ParamsOf(conn); !reflect.DeepEqual(params, wantParams) {
				t.Errorf("%s: parameter frames %x, want %x", line, params, wantParams)
				fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT wrong scan parameter")
				return
			}
		}
		if frame, ok := frames[line]; ok {
			fakeserver.WriteRaw(conn, frame)
		} else {
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	c := newTestClient(t, s, nil)
	ctx := t.Context()
	version, err := c.Transaction(ctx, func(tx *Tx) error {
		opts := ScanOptions3D{Limit: 2, Where: Where("n > $1", Arg{Column: "n", Value: 4}), WithData: true, Columns: []string{"n"}}
		for i, want := range []*ChunkCoord3D{{CY: 1}, {CX: 1}, nil} {
			got, err := tx.ScanChunks3DWithOptions(ctx, "space", opts)
			if err != nil {
				return err
			}
			if !reflect.DeepEqual(got.After, want) || got.More != (want != nil) || got.Position == nil || *got.Position != 43 || got.RetainedDeletionFloor != 12 {
				t.Errorf("page %d: %+v", i, got)
			}
			if i == 0 {
				if len(got.Chunks) != 1 || got.Chunks[0].Version != 42 || got.Chunks[0].Chunk == nil || got.Chunks[0].Chunk.Metadata["title"] != "base" {
					t.Errorf("first page: %+v", got)
				}
			} else if len(got.Chunks) != 0 {
				t.Errorf("page %d returned rows: %+v", i, got.Chunks)
			}
			opts.After, opts.Epoch = got.After, got.Epoch
		}
		return nil
	}, TxReadOnly())
	if err != nil || version != 0 {
		t.Fatal(version, err)
	}
	if got := s.Commands(); len(got) == 0 || fakeserver.VerbOf(got[0]) != "HELLO" || !slices.Equal(got[1:], []string{"BEGIN READ ONLY", "DESCRIBE space", first, second, last, "COMMIT"}) {
		t.Fatal(got)
	}
}

func TestPointBatchWire(t *testing.T) {
	const command = "GET BLOCKS (-1 2 0), (8 9 0), (-1 2 0) FROM space COLUMNS n"
	value := testfixture.RespArray(":42\r\n")
	row := testfixture.RespArray("(18446744073709551615\r\n", value)
	versioned := testfixture.RespArray(row, testfixture.RespArray(testfixture.RespNull, testfixture.RespNull), row)
	plain := testfixture.RespArray(value, testfixture.RespNull, value)
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWithLimits(testfixture.RespNull, 1, 1024, "block_batches", "future"))
		case "DESCRIBE space":
			fakeserver.WriteRaw(conn, testfixture.ModelDescription(3, false))
		case command + " WITH SCHEMA":
			fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(7), plain))
		case command + " WITH VERSION WITH SCHEMA":
			fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(7), versioned))
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(conn, "unexpected")
		}
	})
	c := newTestClient(t, server, nil)
	points := []BlockPoint3D{{X: -1, Y: 2}, {X: 8, Y: 9}, {X: -1, Y: 2}}
	for _, opts := range []ReadOptions{{}, {WithVersion: true}, {WithSchema: true}, {WithVersion: true, WithSchema: true}} {
		got, err := c.GetBlockPoints3D(t.Context(), "space", points, opts, "n")
		if err != nil || len(got.Blocks) != 3 {
			t.Fatal(got, err)
		}
		if got.Blocks[0].Record["n"] != uint64(42) || got.Blocks[1].Record != nil || got.Blocks[1].Version != nil ||
			!reflect.DeepEqual(got.Blocks[0], got.Blocks[2]) {
			t.Fatal(got)
		}
		if (got.SchemaVersion == 7) != opts.WithSchema || got.Blocks[0].SchemaVersion != got.SchemaVersion {
			t.Fatal(got)
		}
		if version := got.Blocks[0].Version; (version != nil) != opts.WithVersion || version != nil && *version != ^uint64(0) {
			t.Fatal(got)
		}
	}
	if _, err := c.GetBlockPoints(t.Context(), "space", nil, ReadOptions{}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestPointBatchRejectsWrongReplyCount(t *testing.T) {
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, c net.Conn, line string) {
		switch line {
		case "DESCRIBE space":
			fakeserver.WriteRaw(c, testfixture.ModelDescription(2, false))
		case "GET BLOCKS (0 0), (1 2) FROM space COLUMNS n WITH SCHEMA":
			fakeserver.WriteRaw(c, "*2\r\n:7\r\n*1\r\n_\r\n")
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(c, "unexpected")
		}
	}))
	client := newTestClient(t, s, nil)
	if _, err := client.GetBlockPoints(t.Context(), "space", []BlockPoint{{}, {X: 1, Y: 2}}, ReadOptions{}, "n"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestDefaultPointBatchRefreshesItsProjection(t *testing.T) {
	const first = "GET BLOCKS (0 0) FROM space COLUMNS n WITH SCHEMA"
	const second = "GET BLOCKS (0 0) FROM space COLUMNS n, label WITH SCHEMA"
	old := testfixture.ModelDescription(2, false)
	n := testfixture.FakeColumn(1, "n", "u8", false, false, ":0\r\n")
	label := testfixture.FakeColumn(2, "label", "text(8)", true, false, "_\r\n")
	current := strings.Replace(old, testfixture.RespBulk("version")+":7\r\n", testfixture.RespBulk("version")+":8\r\n", 1)
	current = strings.Replace(current, testfixture.RespArray(n), testfixture.RespArray(n, label), 1)
	changed := false
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "DESCRIBE space":
			if changed {
				fakeserver.WriteRaw(conn, current)
			} else {
				fakeserver.WriteRaw(conn, old)
			}
		case first:
			if changed {
				fakeserver.WriteRaw(conn, "*2\r\n:8\r\n*1\r\n*1\r\n:4\r\n")
			} else {
				fakeserver.WriteRaw(conn, "*2\r\n:7\r\n*1\r\n*1\r\n:4\r\n")
				changed = true
			}
		case "GET BLOCKS (0 0) FROM space COLUMNS n":
			// A request without the version wrapper succeeds with a stale projection.
			fakeserver.WriteRaw(conn, "*1\r\n*1\r\n:4\r\n")
			changed = true
		case second:
			fakeserver.WriteRaw(conn, "*2\r\n:8\r\n*1\r\n*2\r\n:4\r\n$3\r\nnew\r\n")
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(conn, "unexpected")
		}
	}))
	c := newTestClient(t, server, nil)
	points := []BlockPoint{{}}
	if _, err := c.GetBlockPoints(t.Context(), "space", points, ReadOptions{}); err != nil {
		t.Fatal(err)
	}
	got, err := c.GetBlockPoints(t.Context(), "space", points, ReadOptions{})
	if err != nil || len(got.Blocks) != 1 || got.Blocks[0].Record["label"] != "new" ||
		got.SchemaVersion != 0 || got.Blocks[0].SchemaVersion != 0 {
		t.Fatal(got, err)
	}
}

func TestTypedValueLookupWire(t *testing.T) {
	const first = "GET BLOCKS FROM space WHERE n = $1 COLUMNS n LIMIT 1"
	// engine_cql.cpp EncodeLookupCursor emits epoch, schema version, index
	// and column IDs, chunk coordinates and the last local block index.
	cursorBytes := append(bytes.Repeat([]byte{0xaa}, 16), make([]byte, 44)...)
	binary.LittleEndian.PutUint64(cursorBytes[16:], 7)
	cursor := base64.StdEncoding.EncodeToString(cursorBytes)
	checkParams := func(s *fakeserver.Server, c net.Conn) {
		t.Helper()
		if params := s.ParamsOf(c); !reflect.DeepEqual(params, [][]byte{{42, 0, 0, 0, 0, 0, 0, 0}}) {
			t.Error(params)
		}
	}
	s := fakeserver.New(t, func(s *fakeserver.Server, c net.Conn, line string) {
		switch line {
		case "HELLO 3":
			fakeserver.WriteRaw(c, fakeserver.HelloReplyWith(testfixture.RespNull, "block_value_lookup"))
		case "DESCRIBE space":
			fakeserver.WriteRaw(c, testfixture.ModelDescription(2, false))
		case first + " ALLOW SCAN":
			checkParams(s, c)
			fakeserver.WriteRaw(c, testfixture.RespMap("rows", "*1\r\n*3\r\n:0\r\n:0\r\n:42\r\n", "more", "#t\r\n", "after", testfixture.RespBulk(cursor)))
		case first + " AFTER '" + cursor + "' ALLOW SCAN":
			checkParams(s, c)
			fakeserver.WriteRaw(c, testfixture.RespMap("rows", "*1\r\n*3\r\n:2\r\n:0\r\n:42\r\n", "more", "#f\r\n", "after", "_\r\n"))
		case first + " AFTER 'resume' ALLOW SCAN":
			checkParams(s, c)
			fakeserver.WriteRaw(c, "-ERR INVALID_ARGUMENT reason=invalid_argument invalid GET BLOCKS lookup cursor\r\n")
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(c, "unexpected")
		}
	})
	c := newTestClient(t, s, nil)
	where := Where("n = $1", Arg{Column: "n", Value: 42})
	opts := BlockLookupOptions{Limit: 1, AllowScan: true}
	page, err := c.GetBlocksWhere(t.Context(), "space", where, opts, "n")
	if err != nil || !page.More || page.After != cursor || len(page.Rows) != 1 {
		t.Fatal(page, err)
	}
	opts.After = page.After
	page, err = c.GetBlocksWhere(t.Context(), "space", where, opts, "n")
	if err != nil || page.More || page.After != "" || len(page.Rows) != 1 || len(page.Rows[0]) != 3 {
		t.Fatal(page, err)
	}
	if got, ok := page.Rows[0][2].Int64(); !ok || got != 42 {
		t.Fatal(page)
	}
	opts.After = "resume"
	if _, err := c.GetBlocksWhere(t.Context(), "space", where, opts, "n"); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	}
}
