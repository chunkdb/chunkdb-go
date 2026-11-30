package chunkdb

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestRectangularBlocksAllowScanWire(t *testing.T) {
	hello := strings.Replace(helloReplyWith(testfixture.RespNull, "area_paging", "block_selection", "block_value_lookup"),
		testfixture.RespBulk("options")+testfixture.RespMap(), testfixture.RespBulk("options")+
			testfixture.RespMap("block_value_lookup", testfixture.RespBool(true), "future", testfixture.RespNull), 1)
	server := newFakeServer(t, func(s *fakeServer, conn net.Conn, line string) {
		switch line {
		case "HELLO 3 WITH block_value_lookup = TRUE":
			writeRaw(conn, hello)
		case "DESCRIBE space":
			writeRaw(conn, modelDescription(2, false))
		case "GET BLOCKS 0 0 TO 99 1 FROM space COLUMNS n LIMIT 32 WITH SCHEMA WHERE n = $1 ALLOW SCAN":
			if params := s.paramsOf(conn); len(params) != 1 || !slices.Equal(params[0], []byte{3, 0, 0, 0, 0, 0, 0, 0}) {
				t.Error(params)
			}
			writeRaw(conn, testfixture.RespArray(testfixture.RespInt(7), areaPageWire(nil, true, []int64{31, 0})))
		default:
			t.Error("unexpected statement", line)
			writeServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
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

func TestBlockLookupPageValidation(t *testing.T) {
	empty := testfixture.RespArray()
	i := testfixture.RespInt
	row := testfixture.RespArray(i(0), i(1), i(2), i(5))
	truncated := testfixture.RespArray(i(0), i(1), i(2))
	extended := testfixture.RespArray(i(0), i(1), i(2), i(5), testfixture.RespBulk("future"))
	terminal := func(rows ...string) string {
		return testfixture.RespMap("rows", testfixture.RespArray(rows...), "more", testfixture.RespBool(false), "after", testfixture.RespNull)
	}
	noDeadline := func() error { return nil }
	for _, wire := range []string{
		testfixture.RespMap("rows", empty, "more", testfixture.RespBool(true), "after", testfixture.RespNull),
		testfixture.RespMap("rows", empty, "more", testfixture.RespBool(false), "after", testfixture.RespBulk("more")),
		terminal(row, row), terminal(truncated),
	} {
		if _, err := decodeBlockLookupPage(readOne(t, wire), 3, 1, 1, noDeadline); !errors.Is(err, ErrProtocol) {
			t.Fatal(wire, err)
		}
	}
	page, err := decodeBlockLookupPage(readOne(t, terminal(extended)), 3, 1, 1, noDeadline)
	if err != nil || len(page.Rows) != 1 || len(page.Rows[0]) != 5 || string(page.Rows[0][4].Bulk) != "future" {
		t.Fatal(page, err)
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
			server := newFakeServer(t, func(s *fakeServer, conn net.Conn, line string) {
				switch line {
				case "HELLO 3":
					writeRaw(conn, helloReplyWithLimits(testfixture.RespNull, 1, 64<<20, "block_value_lookup", "future_feature"))
					return
				case "BEGIN READ ONLY":
					writeSimple(conn, "OK")
					return
				case "COMMIT":
					writeRaw(conn, testfixture.RespNull)
					return
				}
				if params := s.paramsOf(conn); len(params) != 1 || !slices.Equal(params[0], frame) {
					t.Error("incorrect WHERE parameter", params)
				}
				switch line {
				case indexed:
					writeRaw(conn, page([]string{row(0, 0, 17), row(1, 0, 17)}, indexCursor))
				case indexed + " AFTER '" + indexCursor + "'":
					writeRaw(conn, page([]string{row(0, 1, 18)}, ""))
				case indexed + " AFTER '" + indexCursor + "' ALLOW SCAN":
					writeServerError(conn, "ERR INVALID_ARGUMENT reason=index_unavailable the selected index is unavailable; use ALLOW SCAN from the first page")
				case indexed + " ALLOW SCAN":
					writeRaw(conn, page(nil, scanCursor))
				case scan:
					writeServerError(conn, "ERR INVALID_ARGUMENT reason=no_index columns=n "+noIndex)
				case scan + " ALLOW SCAN":
					writeRaw(conn, page(nil, scanCursor))
				case scan + " AFTER '" + scanCursor + "' ALLOW SCAN":
					writeRaw(conn, page([]string{row(0, 1, 18)}, ""))
				default:
					t.Error("unexpected statement", line)
					writeServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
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
				refusal.ServerKeys["columns"] != "n" || refusal.ServerMessage != noIndex || len(server.commands()) != 4 {
				t.Fatal(err, server.commands())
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
	cached := modelDescription(2, false)
	frame := []byte{0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	const query = "GET BLOCKS FROM space WHERE n >= $1 COLUMNS n"
	server := newFakeServer(t, func(s *fakeServer, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			writeRaw(conn, helloReplyWith(testfixture.RespNull, "block_value_lookup"))
		case "DESCRIBE space":
			writeRaw(conn, cached) // n was u8 when the client cached it.
		case query:
			if params := s.paramsOf(conn); len(params) != 1 || !slices.Equal(params[0], frame) {
				t.Error("expected the caller's i16 parameter", params)
			}
			// A signed i16 result has the same RESP encoding as u8 here.
			row := testfixture.RespArray(testfixture.RespInt(-5), testfixture.RespInt(7), testfixture.RespInt(17))
			writeRaw(conn, testfixture.RespMap("rows", testfixture.RespArray(row), "more", testfixture.RespBool(false), "after", testfixture.RespNull))
		default:
			t.Error("unexpected statement", line)
			writeServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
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
	if got := server.commands(); !slices.Equal(got, []string{"HELLO 3", "DESCRIBE space", query}) {
		t.Fatal(got)
	}
}

func TestBlockLookupRejectsOversizedRowsAtHeader(t *testing.T) {
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			writeRaw(conn, helloReplyWith(testfixture.RespNull, "block_value_lookup"))
		case "GET BLOCKS FROM space WHERE n = 17 LIMIT 1":
			writeRaw(conn, "%3\r\n$4\r\nrows\r\n*100000\r\n")
			_ = conn.Close() // The row bodies never arrive.
		}
	})
	c := newTestClient(t, server, nil)
	_, err := c.GetBlocksWhereRaw(t.Context(), "space", "n = 17", nil, BlockLookupOptions{Limit: 1})
	if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "lookup row count exceeds the 1-row limit") {
		t.Fatal(err)
	}
}
