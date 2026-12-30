package chunkdb

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/chunkform"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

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
		if _, err := decodeBlockLookupPage(fakeserver.ReadOne(t, wire), 3, 1, 1, noDeadline); !errors.Is(err, ErrProtocol) {
			t.Fatal(wire, err)
		}
	}
	page, err := decodeBlockLookupPage(fakeserver.ReadOne(t, terminal(extended)), 3, 1, 1, noDeadline)
	if err != nil || len(page.Rows) != 1 || len(page.Rows[0]) != 5 || string(page.Rows[0][4].Bulk) != "future" {
		t.Fatal(page, err)
	}
}

func TestAreaPageCursorValidation(t *testing.T) {
	request := areaPage2D(math.MinInt64, 0, math.MinInt64+2, 0, nil, AreaPageOptions{Limit: 2})
	good := testfixture.AreaPageWire(nil, true, []int64{math.MinInt64 + 1, 0})
	_, more, after, err := validateAreaPage(fakeserver.ReadOne(t, good), request, 2)
	if err != nil || !more || after == nil || *after != ([3]int64{math.MinInt64 + 1, 0}) {
		t.Fatal(more, after, err)
	}
	for _, wire := range []string{
		testfixture.AreaPageWire(nil, true, nil), testfixture.AreaPageWire(nil, false, nil), testfixture.AreaPageWire(nil, false, []int64{math.MinInt64 + 1, 0}),
		testfixture.AreaPageWire(nil, true, []int64{math.MinInt64 + 2, 0}), testfixture.AreaPageWire(nil, true, []int64{math.MinInt64, 0, 0}),
		testfixture.AreaPageWire([]string{testfixture.RespArray(testfixture.RespInt(math.MinInt64+2), testfixture.RespInt(0), testfixture.RespBulk(""))}, true, []int64{math.MinInt64 + 1, 0}),
	} {
		if _, _, _, err := validateAreaPage(fakeserver.ReadOne(t, wire), request, 2); !errors.Is(err, ErrProtocol) {
			t.Fatal("invalid page accepted", wire, err)
		}
	}
	request.after = &[3]int64{math.MinInt64 + 2, 0}
	if _, _, after, err := validateAreaPage(fakeserver.ReadOne(t, testfixture.AreaPageWire(nil, false, nil)), request, 2); err != nil || after != nil {
		t.Fatal(after, err)
	}
	radius := int64(1)
	ball := areaPage3D(0, 0, 0, 0, 0, 0, &radius, AreaPageOptions3D{Limit: 1})
	if ball.contains([3]int64{1, 0, 1}) || ball.contains([3]int64{0, 1, 1}) || !ball.contains([3]int64{0, 0, 1}) {
		t.Fatal("ball ignored an active axis")
	}
	if _, _, _, err := validateAreaPage(fakeserver.ReadOne(t, testfixture.AreaPageWire(nil, true, []int64{1, 0, 1})), ball, 2); err == nil {
		t.Fatal("outside cursor accepted")
	}
	// A cursor outside the area starts at the next cell of the area.
	outside := areaPage2D(0, 0, 2, 1, nil, AreaPageOptions{Limit: 2, After: &ChunkCoord{CX: 0, CY: 9}})
	row := func(x, y int64) string {
		return testfixture.RespArray(testfixture.RespInt(x), testfixture.RespInt(y), testfixture.RespBulk(""))
	}
	for wire, valid := range map[string]bool{
		testfixture.AreaPageWire([]string{row(1, 0), row(1, 1)}, true, []int64{1, 1}): true,
		testfixture.AreaPageWire([]string{row(0, 1)}, true, []int64{1, 1}):            false,
		testfixture.AreaPageWire(nil, true, []int64{2, 0}):                            false,
		testfixture.AreaPageWire(nil, false, nil):                                     false,
	} {
		if _, _, _, err := validateAreaPage(fakeserver.ReadOne(t, wire), outside, 4); (err == nil) != valid {
			t.Fatal(wire, err)
		}
	}
	outside.after = &[3]int64{2, 7}
	if _, _, _, err := validateAreaPage(fakeserver.ReadOne(t, testfixture.AreaPageWire(nil, false, nil)), outside, 4); err != nil {
		t.Fatal(err)
	}
	clipped := areaPage2D(0, 0, 0, 0, &radius, AreaPageOptions{Limit: 2, Within: &Area{0, 0, 9, 9}, After: &ChunkCoord{CX: -1, CY: 0}})
	for wire, valid := range map[string]bool{
		testfixture.AreaPageWire([]string{row(0, 0), row(0, 1)}, true, []int64{0, 1}):  true,
		testfixture.AreaPageWire([]string{row(0, -1), row(0, 0)}, true, []int64{0, 0}): false,
	} {
		if _, _, _, err := validateAreaPage(fakeserver.ReadOne(t, wire), clipped, 4); (err == nil) != valid {
			t.Fatal(wire, err)
		}
	}
	radius = math.MaxInt64
	wide := areaPage3D(math.MinInt64, 0, 0, math.MinInt64, 0, 0, &radius, AreaPageOptions3D{Limit: 1})
	if _, _, after, err := validateAreaPage(fakeserver.ReadOne(t, testfixture.AreaPageWire(nil, true, []int64{math.MinInt64, -math.MaxInt64, 0})), wide, 2); err != nil || after == nil {
		t.Fatal(after, err)
	}
}

func TestAreaPagesClientPoolAndTransaction(t *testing.T) {
	for _, dims := range []int{2, 3} {
		t.Run(fmt.Sprint(dims), func(t *testing.T) {
			description := testfixture.ModelDescription(dims, false)
			schema, err := parseSchema(fakeserver.ReadOne(t, description))
			if err != nil {
				t.Fatal(err)
			}
			chunk := NewChunk(schema)
			chunk.Version = 42
			chunk.CommitTimeMS = 11
			chunk.Metadata = Record{"title": "seed"}
			if dims == 2 {
				chunk.SetBlock(0, 0, Record{"n": 9})
			} else {
				chunk.SetBlock3D(0, 0, 0, Record{"n": 9})
			}
			form, err := encodeSectionedChunk(schema, chunk, "n")
			if err != nil {
				t.Fatal(err)
			}
			point := func(x int64) []int64 {
				if dims == 3 {
					return []int64{x, 0, 0}
				}
				return []int64{x, 0}
			}
			server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
				switch routing.Command(line) {
				case "HELLO":
					fakeserver.WriteRaw(conn, fakeserver.AreaPageHello(64<<20))
				case "DESCRIBE":
					fakeserver.WriteRaw(conn, description)
				case "GET AREA":
					last, more := int64(1), true
					row := int64(0)
					if strings.Contains(line, " AFTER ") {
						last, more, row = 3, false, 3
					}
					fields := make([]string, 0, dims+1)
					for _, value := range point(row) {
						fields = append(fields, testfixture.RespInt(value))
					}
					fields = append(fields, testfixture.RespBulk(string(form)))
					cursor := point(last)
					if !more {
						cursor = nil
					}
					fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(7), testfixture.AreaPageWire([]string{testfixture.RespArray(fields...)}, more, cursor)))
				case "COMMIT":
					fakeserver.WriteRaw(conn, testfixture.RespNull)
				default:
					fakeserver.WriteSimple(conn, "OK")
				}
			})
			client := newTestClient(t, server, nil)
			pool, err := ConnectPool(t.Context(), PoolOptions{Options: Options{URI: server.URI("")}, MaxConnections: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			if dims == 2 {
				page, err := client.GetAreaPage(t.Context(), "space", 0, 0, 3, 0, AreaPageOptions{Limit: 2})
				if err != nil || !page.More || page.After == nil || *page.After != (ChunkCoord{1, 0}) || len(page.Chunks) != 1 || page.Chunks[0].Chunk.Metadata["title"] != "seed" {
					t.Fatal(page, err)
				}
				last, err := client.GetAreaPage(t.Context(), "space", 0, 0, 3, 0, AreaPageOptions{Limit: 2, After: page.After}, "n")
				if err != nil || last.More || last.After != nil {
					t.Fatal(last, err)
				}
				if got := server.LastCommand(t); got != "GET AREA 0 0 TO 3 0 FROM space COLUMNS n LIMIT 2 AFTER 1 0 WITH SCHEMA" {
					t.Fatal(got)
				}
				if _, err := pool.GetAreaPage(t.Context(), "space", 0, 0, 3, 0, AreaPageOptions{Limit: 2}); err != nil {
					t.Fatal(err)
				}
				if _, err := client.Transaction(t.Context(), func(tx *Tx) error {
					_, err := tx.GetAreaPage(t.Context(), "space", 0, 0, 3, 0, AreaPageOptions{Limit: 2})
					return err
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				page, err := client.GetAreaPage3D(t.Context(), "space", 0, 0, 0, 3, 0, 0, AreaPageOptions3D{Limit: 2})
				if err != nil || page.After == nil || *page.After != (ChunkCoord3D{1, 0, 0}) || page.Chunks[0].CZ != 0 {
					t.Fatal(page, err)
				}
				last, err := client.GetAreaPage3D(t.Context(), "space", 0, 0, 0, 3, 0, 0, AreaPageOptions3D{Limit: 2, After: page.After}, "n")
				if err != nil || last.More || last.After != nil {
					t.Fatal(last, err)
				}
				if got := server.LastCommand(t); got != "GET AREA 0 0 0 TO 3 0 0 FROM space COLUMNS n LIMIT 2 AFTER 1 0 0 WITH SCHEMA" {
					t.Fatal(got)
				}
				if _, err := pool.GetAreaPage3D(t.Context(), "space", 0, 0, 0, 3, 0, 0, AreaPageOptions3D{Limit: 2}); err != nil {
					t.Fatal(err)
				}
				if _, err := client.Transaction(t.Context(), func(tx *Tx) error {
					_, err := tx.GetAreaPage3D(t.Context(), "space", 0, 0, 0, 3, 0, 0, AreaPageOptions3D{Limit: 2})
					return err
				}); err != nil {
					t.Fatal(err)
				}
			}
			before := server.Commands()
			if _, err := client.GetAreaAroundPage(t.Context(), "space", 0, 0, -1, AreaPageOptions{}); err == nil {
				t.Fatal("negative radius accepted")
			}
			if _, err := client.GetAreaPage(t.Context(), "space", 0, 0, 1, 0, AreaPageOptions{Limit: 257}); err == nil {
				t.Fatal("over-limit page accepted")
			}
			if !reflect.DeepEqual(before, server.Commands()) {
				t.Fatal("invalid request was sent")
			}
		})
	}
}

func TestRawAreaCardinalityAdmission(t *testing.T) {
	for _, test := range []struct{ statement, header string }{
		{"GET AREA 0 0 TO 0 0 FROM after COLUMNS limit", "*2\r\n"},
		{"GET AREA-1-2 TO 0 0 FROM after COLUMNS limit", "*2\r\n"},
		{"GET AREA-1-2 TO 0 0 FROM t LIMIT 1", "%3\r\n+chunks\r\n*2\r\n"},
		{"GET AREA 0 0 TO 0 0 FROM t COLUMNS n, after WITH SCHEMA", "*2\r\n:1\r\n*2\r\n"},
		{"GET AREA 0 0 TO 0 0 FROM t LIMIT 1", "%3\r\n+chunks\r\n*2\r\n"},
		{"GET AREA AROUND 0 0 RADIUS 1WITHIN-1 0TO 1 1FROM within COLUMNS within", "*2\r\n"},
		{"GET AREA AROUND 0 0 RADIUS 1 WITHIN 0 0 TO 1 1 FROM t LIMIT 1 AFTER -9 0", "%3\r\n+chunks\r\n*2\r\n"},
		{"GET AREA 0 0 TO 0 0 FROM t COLUMNS \"limit\",\"after\" AFTER 0 0 WITH SCHEMA", "*2\r\n:1\r\n%3\r\n+chunks\r\n*2\r\n"},
		{"GET AREA -1 0TO 1 0FROM\"after\"COLUMNS\"limit\",after LIMIT 1AFTER-1 0WITH SCHEMA", "*2\r\n:1\r\n%3\r\n+chunks\r\n*2\r\n"},
		{"GET AREA-1-2 TO 0 0FROM after COLUMNS limit LIMIT 1AFTER-1-2 WITH SCHEMA", "*2\r\n:1\r\n%3\r\n+chunks\r\n*2\r\n"},
	} {
		t.Run(test.statement, func(t *testing.T) {
			server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
				if routing.Command(line) == "HELLO" {
					fakeserver.WriteRaw(conn, fakeserver.HelloReplyWithLimits(testfixture.RespNull, 1, 64<<20, "area_paging"))
					return
				}
				if line == "BEGIN" {
					fakeserver.WriteSimple(conn, "OK")
					return
				}
				fakeserver.WriteRaw(conn, test.header)
			})
			client := newTestClient(t, server, nil)
			if _, err := client.Do(t.Context(), test.statement); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "cardinality") {
				t.Fatal("raw area waited for oversized array", err)
			}
			before := server.AcceptedConns()
			_, err := client.Transaction(t.Context(), func(tx *Tx) error {
				tx.mu.Lock()
				defer tx.mu.Unlock()
				_, err := tx.call(t.Context(), test.statement, nil)
				return err
			})
			if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "cardinality") {
				t.Fatal("transaction raw reader bypassed cardinality", err)
			}
			if server.AcceptedConns() != before+1 {
				t.Fatal("transaction reconnected after budget failure", server.AcceptedConns(), before)
			}
		})
	}
}

func TestAreaAggregateDecodedCells(t *testing.T) {
	columns := make([]string, 1024)
	for i := range columns {
		columns[i] = testfixture.FakeColumn(int64(i+1), fmt.Sprintf("v%d", i), "text(1)", true, false, testfixture.RespNull)
	}
	description := strings.Replace(fakeserver.DescribeReply("space", 1, columns), testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2)), testfixture.RespArray(testfixture.RespInt(1024), testfixture.RespInt(1)), 1)
	form := chunkform.Form{
		Header: chunkform.Header{Schema: 1, Version: 1},
		Sections: []chunkform.Section{
			{Kind: chunkform.Presence, Body: make([]byte, 128)},
			{Kind: chunkform.BlockSpans, Body: make([]byte, 4)},
		},
	}
	full, err := serializeSectionedForm(form, math.MaxUint32)
	if err != nil {
		t.Fatal(err)
	}
	form.Header.Flags = chunkform.Projected
	projected, err := serializeSectionedForm(form, math.MaxUint32)
	if err != nil {
		t.Fatal(err)
	}
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch routing.Command(line) {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.AreaPageHello(64<<20))
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, description)
		case "BEGIN", "ROLLBACK":
			fakeserver.WriteSimple(conn, "OK")
		case "COMMIT":
			fakeserver.WriteRaw(conn, testfixture.RespNull)
		case "PING":
			fakeserver.WriteSimple(conn, "PONG")
		default:
			data := full
			if strings.Contains(line, "COLUMNS v0 LIMIT") || strings.HasSuffix(line, "COLUMNS v0") || strings.Contains(line, "COLUMNS v0 WITH") {
				data = projected
			}
			rows := make([]string, 5)
			for i := range rows {
				rows[i] = testfixture.RespArray(testfixture.RespInt(int64(i)), testfixture.RespInt(0), testfixture.RespBulk(string(data)))
			}
			reply := testfixture.RespArray(rows...)
			if strings.Contains(line, " LIMIT ") {
				reply = testfixture.AreaPageWire(rows, false, nil)
			}
			if strings.Contains(line, " WITH SCHEMA") {
				reply = testfixture.RespArray(testfixture.RespInt(1), reply)
			}
			fakeserver.WriteRaw(conn, reply)
		}
	})
	client := newTestClient(t, server, nil)
	if _, err := client.GetArea(t.Context(), "space", 0, 0, 4, 0); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "decoded area") {
		t.Fatal("unpaged area was not admitted as a whole", err)
	}
	if _, err := client.GetAreaWithSchema(t.Context(), "space", 0, 0, 4, 0); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "decoded area") {
		t.Fatal("metadata area was not admitted as a whole", err)
	}
	if _, err := client.GetAreaPage(t.Context(), "space", 0, 0, 4, 0, AreaPageOptions{Limit: 5}); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "decoded area") {
		t.Fatal("page was not admitted as a whole", err)
	}
	page, err := client.GetAreaPage(t.Context(), "space", 0, 0, 4, 0, AreaPageOptions{Limit: 5}, "v0")
	if err != nil || len(page.Chunks) != 5 || len(page.Chunks[0].Chunk.Columns) != 1 {
		t.Fatal(page, err)
	}
	if _, err := client.Do(t.Context(), "GET AREA 0 0 TO 4 0 FROM space LIMIT 5 WITH SCHEMA"); err != nil {
		t.Fatal("raw wire-bounded page", err)
	}
	if err := client.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Transaction(t.Context(), func(tx *Tx) error {
		if _, err := tx.GetAreaPage(t.Context(), "space", 0, 0, 4, 0, AreaPageOptions{Limit: 5}); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "decoded area") {
			return fmt.Errorf("missing local limit: %w", err)
		}
		_, err := tx.GetAreaPage(t.Context(), "space", 0, 0, 4, 0, AreaPageOptions{Limit: 5}, "v0")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if server.AcceptedConns() != 1 {
		t.Fatal("local decode admission closed its synchronized connection", server.AcceptedConns())
	}
}

func TestAreaPageCompletedNullCursor(t *testing.T) {
	for _, dims := range []int{2, 3} {
		for _, around := range []bool{false, true} {
			t.Run(fmt.Sprintf("dims=%d/around=%v", dims, around), func(t *testing.T) {
				request := areaPageRequest{dims: dims, first: [3]int64{}, last: [3]int64{1, 0, 0}, limit: 2}
				if around {
					request = ballRequest(dims, 1)
					request.limit = uint64(2*dims + 1)
				}
				point := []int64{0, 0}
				last := []int64{1, 0}
				if dims == 3 {
					point = append(point, 0)
					last = append(last, 0)
				}
				fields := make([]string, 0, dims+1)
				for _, value := range point {
					fields = append(fields, testfixture.RespInt(value))
				}
				fields = append(fields, testfixture.RespBulk(""))
				row := testfixture.RespArray(fields...)
				for _, rows := range [][]string{nil, {row}} {
					if _, more, after, err := validateAreaPage(fakeserver.ReadOne(t, testfixture.AreaPageWire(rows, false, nil)), request, request.limit); err != nil || more || after != nil {
						t.Fatal("valid completed page", more, after, err)
					}
				}
				if _, _, _, err := validateAreaPage(fakeserver.ReadOne(t, testfixture.AreaPageWire([]string{row}, false, last)), request, request.limit); err == nil {
					t.Fatal("completed nonnull cursor accepted")
				}
				if _, _, _, err := validateAreaPage(fakeserver.ReadOne(t, testfixture.AreaPageWire([]string{row}, true, last)), request, request.limit); err == nil {
					t.Fatal("unfinished endpoint accepted")
				}
			})
		}
	}
}

// ballRequest selects the chunks within radius of the origin.
func ballRequest(dims int, radius int64) areaPageRequest {
	if dims == 2 {
		return areaPage2D(0, 0, 0, 0, &radius, AreaPageOptions{})
	}
	return areaPage3D(0, 0, 0, 0, 0, 0, &radius, AreaPageOptions3D{})
}

// TestAreaProgressExactPrefixes compares every page end with a plain list of
// cells, for cursors inside and outside the area.
func TestAreaProgressExactPrefixes(t *testing.T) {
	one, two := int64(1), int64(2)
	for _, request := range []areaPageRequest{
		areaPage2D(-1, -1, 1, 1, nil, AreaPageOptions{}), areaPage3D(-1, -1, -1, 0, 1, 0, nil, AreaPageOptions3D{}),
		ballRequest(2, 2), ballRequest(3, 1),
		areaPage2D(0, 0, 0, 0, &two, AreaPageOptions{Within: &Area{0, -1, 9, 1}}),
		areaPage2D(0, 0, 0, 0, &two, AreaPageOptions{Within: &Area{1, 1, 2, 2}}),
		areaPage2D(0, 0, 0, 0, &one, AreaPageOptions{Within: &Area{1, 1, 2, 2}}),
		areaPage3D(0, 0, 0, 0, 0, 0, &two, AreaPageOptions3D{Within: &Area3D{-2, 0, 1, 0, 2, 2}}),
		areaPage3D(0, 0, 0, 0, 0, 0, &two, AreaPageOptions3D{Within: &Area3D{1, 1, 1, 2, 2, 2}}),
	} {
		var all, points [][3]int64
		for x := int64(-3); x <= 3; x++ {
			for y := int64(-3); y <= 3; y++ {
				for z := int64(-3); z <= 3; z++ {
					if request.dims == 2 && z != 0 {
						continue
					}
					point := [3]int64{x, y, z}
					all = append(all, point)
					inside := request.radius == nil || x*x+y*y+z*z <= int64(*request.radius**request.radius)
					for axis := range request.dims {
						inside = inside && point[axis] >= request.first[axis] && point[axis] <= request.last[axis]
					}
					if inside != request.contains(point) {
						t.Fatal(request.clause(), point, inside)
					}
					if inside {
						points = append(points, point)
					}
				}
			}
		}
		for from := -1; from < len(all); from++ {
			start := 0
			request.after = nil
			if from >= 0 {
				request.after = &all[from]
				for start < len(points) && !areaPointLess(all[from], points[start], 3) {
					start++
				}
			}
			for limit := 1; limit <= len(points)+1; limit++ {
				if got, err := request.validProgress(nil, uint64(limit), nil); err != nil || got != (len(points)-start <= limit) {
					t.Fatalf("%s after=%v limit=%d: completed %t %v", request.clause(), request.after, limit, got, err)
				}
				for end := range points {
					want := end >= start && end-start < limit && end != len(points)-1
					if got, err := request.validProgress(&points[end], uint64(limit), nil); err != nil || got != want {
						t.Fatalf("%s after=%v cursor=%v limit=%d: %t %v, want %t", request.clause(), request.after, points[end], limit, got, err, want)
					}
				}
			}
			if got, err := request.validProgress(&[3]int64{3, 3, 3}, 1000, nil); err != nil || got {
				t.Fatal(request.clause(), "cursor outside the area", err)
			}
		}
	}
}

func TestClippedBallAtTheEndsOfTheCoordinates(t *testing.T) {
	const low, high = math.MinInt64, math.MaxInt64
	wide, one := int64(high), int64(1)
	for _, tc := range []struct {
		request areaPageRequest
		cells   uint64
	}{
		{areaPage3D(0, 0, 0, 0, 0, 0, &wide, AreaPageOptions3D{Within: &Area3D{high, -1, -1, high, 1, 1}}), 1},
		{areaPage2D(low, low, low, low, &wide, AreaPageOptions{Within: &Area{-1, low, high, low}}), 1},
		{areaPage2D(low, low, low, low, &wide, AreaPageOptions{Within: &Area{0, low, high, high}}), 0},
		{areaPage2D(high, high, high, high, &one, AreaPageOptions{Within: &Area{low, low, high, high}}), 3},
	} {
		check := func(limit uint64, want bool) {
			t.Helper()
			if got, err := tc.request.validProgress(nil, limit, nil); err != nil || got != want {
				t.Fatal(tc.request.clause(), limit, got, err)
			}
		}
		check(max(tc.cells, 1), true)
		if tc.cells > 1 {
			check(tc.cells-1, false)
		}
		if (tc.request.firstPoint() == nil) != (tc.cells == 0) {
			t.Fatal(tc.request.clause())
		}
	}
}

func TestAreaBoxProgressHasConstantWork(t *testing.T) {
	request := areaPageRequest{dims: 3, first: [3]int64{math.MinInt64, math.MinInt64, math.MinInt64}, last: [3]int64{math.MaxInt64, math.MaxInt64, math.MaxInt64}}
	check := func(cursor *[3]int64, limit uint64, want bool) {
		t.Helper()
		calls := 0
		got, err := request.validProgress(cursor, limit, func() error {
			calls++
			if calls > 2 {
				return errors.New("rectangle validation enumerated cells")
			}
			return nil
		})
		if err != nil || got != want || calls != 2 {
			t.Fatal(got, err, calls, want)
		}
	}
	check(nil, math.MaxUint64, false)
	request.after = &[3]int64{math.MaxInt64, math.MaxInt64, math.MaxInt64 - 1}
	check(nil, 1, true)
	request.after = &[3]int64{math.MaxInt64, math.MaxInt64, math.MaxInt64 - 2}
	check(&[3]int64{math.MaxInt64, math.MaxInt64, math.MaxInt64 - 1}, 1, true)
	request = areaPageRequest{dims: 2, first: [3]int64{math.MinInt64, 0}, last: [3]int64{math.MaxInt64, 0}}
	check(nil, math.MaxUint64, false)
	request.after = &[3]int64{math.MinInt64, 0}
	check(nil, math.MaxUint64, true)
}

func TestAreaBallProgressChecksWholeRowsAndDeadline(t *testing.T) {
	for _, dims := range []int{2, 3} {
		request := ballRequest(dims, 2)
		rows, cells := 5, 13
		if dims == 3 {
			rows, cells = 13, 33
		}
		calls := 0
		valid, err := request.validProgress(nil, uint64(cells), func() error { calls++; return nil })
		if err != nil || !valid || calls != rows+2 {
			t.Fatal(dims, valid, err, calls)
		}
		calls = 0
		_, err = request.validProgress(nil, uint64(cells), func() error {
			calls++
			if calls == 3 {
				return context.DeadlineExceeded
			}
			return nil
		})
		if !errors.Is(err, context.DeadlineExceeded) || calls != 3 {
			t.Fatal(err, calls)
		}
	}
}

func TestAreaDecodeRetainsAndReleasesOriginalDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	control := &areaResponseControl{deadline: callDeadline{parent: context.Background(), ctx: ctx, cancel: cancel}}
	value, err := decodeAreaResponse(control, func() (int, error) {
		if ctx.Err() != nil {
			t.Fatal("deadline canceled before typed decode")
		}
		return 7, nil
	})
	if value != 7 || err != nil || !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal(value, err, ctx.Err())
	}
	ctx, cancel = context.WithCancel(context.Background())
	control.deadline.ctx, control.deadline.cancel = ctx, cancel
	_, err = decodeAreaResponse(control, func() (int, error) { return 0, &staleSchemaError{err: protocolErrorf("GET AREA", "refresh")} })
	var stale *staleSchemaError
	if !errors.As(err, &stale) || !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal(err, ctx.Err())
	}
}

func TestAreaBallProgressInterruptsBetweenRows(t *testing.T) {
	request := ballRequest(3, 2)
	calls := 0
	valid, err := request.validProgress(nil, 33, func() error {
		calls++
		if calls == 3 {
			return context.DeadlineExceeded
		}
		return nil
	})
	if valid || !errors.Is(err, context.DeadlineExceeded) || calls != 3 {
		t.Fatal(valid, err, calls)
	}
}

func TestAreaDecodeExpiredDeadlineClosesOnlySource(t *testing.T) {
	source, peer := net.Pipe()
	defer source.Close()
	defer peer.Close()
	owner := &Client{}
	current := &conn{}
	owner.active = current
	old := &conn{client: owner, netConn: source}
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(1, 0))
	control := &areaResponseControl{connection: old, deadline: callDeadline{parent: ctx, ctx: ctx, cancel: cancel, command: "GET AREA"}}
	called := false
	value, err := decodeAreaResponse(control, func() (int, error) { called = true; return 9, nil })
	if value != 0 || called || !errors.Is(err, ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) || !old.failed || owner.active != current {
		t.Fatal(value, called, err, old.failed, owner.active == current)
	}
	if _, err = peer.Write([]byte("must be closed")); err == nil {
		t.Fatal("expired source remained open")
	}
}

func TestAreaCallTransfersOriginalDeadline(t *testing.T) {
	server := fakeserver.New(t, func(_ *fakeserver.Server, connection net.Conn, line string) {
		if routing.Command(line) == "HELLO" {
			fakeserver.WriteRaw(connection, fakeserver.AreaPageHello(64<<20))
			return
		}
		fakeserver.WriteRaw(connection, testfixture.AreaPageWire(nil, false, nil))
	})
	client := newTestClient(t, server, func(options *Options) { options.CommandTimeout = time.Hour })
	end := time.Now().Add(time.Minute)
	ctx, cancel := context.WithDeadline(t.Context(), end)
	defer cancel()
	var control *areaResponseControl
	_, err := client.call(ctx, "GET AREA 0 0 TO 0 0 FROM space LIMIT 1", nil, areaReplyOptions{response: &control, AreaReplyOptions: wire.AreaReplyOptions{KnownShape: true, Page: true, Limit: 1}})
	if err != nil || control == nil {
		t.Fatal(err, control)
	}
	deadline, exists := control.deadline.ctx.Deadline()
	if !exists || deadline != end || control.deadline.ctx.Err() != nil || control.connection == nil {
		t.Fatal(deadline, end, control.deadline.ctx.Err())
	}
	_, err = decodeAreaResponse(control, func() (int, error) { return 7, nil })
	if err != nil || !errors.Is(control.deadline.ctx.Err(), context.Canceled) || ctx.Err() != nil {
		t.Fatal(err, control.deadline.ctx.Err(), ctx.Err())
	}
}

func TestAreaDecodeCancellationDuringCallbackClosesOnlySource(t *testing.T) {
	source, peer := net.Pipe()
	defer source.Close()
	defer peer.Close()
	owner, replacement := &Client{}, &conn{}
	owner.active = replacement
	connection := &conn{client: owner, netConn: source}
	ctx, cancel := context.WithCancel(t.Context())
	control := &areaResponseControl{connection: connection, deadline: callDeadline{parent: ctx, ctx: ctx, cancel: cancel, command: "GET AREA"}}
	value, err := decodeAreaResponse(control, func() (int, error) {
		cancel()
		return 9, nil
	})
	if value != 0 || !errors.Is(err, ErrTimeout) || !errors.Is(err, context.Canceled) || !connection.failed || owner.active != replacement {
		t.Fatal(value, err, connection.failed, owner.active == replacement)
	}
	if _, err := peer.Write([]byte("closed")); err == nil {
		t.Fatal("expired source remained open")
	}
}

func TestAreaDecodeCaughtTimeoutReleasesPoolAndPreventsCommit(t *testing.T) {
	for _, mode := range []string{"pool", "transaction", "pool-transaction"} {
		t.Run(mode, func(t *testing.T) {
			var commits atomic.Int32
			server := fakeserver.New(t, func(_ *fakeserver.Server, connection net.Conn, line string) {
				switch routing.Command(line) {
				case "HELLO":
					fakeserver.WriteRaw(connection, fakeserver.AreaPageHello(64<<20))
				case "GET AREA":
					fakeserver.WriteRaw(connection, testfixture.AreaPageWire(nil, false, nil))
				case "PING":
					fakeserver.WriteSimple(connection, "PONG")
				case "COMMIT":
					commits.Add(1)
					fakeserver.WriteRaw(connection, testfixture.RespNull)
				default:
					fakeserver.WriteSimple(connection, "OK")
				}
			})
			caught := func(caller session) error {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var control *areaResponseControl
				_, err := caller.call(ctx, "GET AREA 0 0 TO 0 0 FROM space LIMIT 1", nil, areaReplyOptions{response: &control, AreaReplyOptions: wire.AreaReplyOptions{KnownShape: true, Page: true, Limit: 1}})
				if err != nil {
					return err
				}
				_, err = decodeAreaResponse(control, func() (int, error) { cancel(); return 7, nil })
				if !errors.Is(err, ErrTimeout) || !control.connection.failed {
					t.Fatal(err, control.connection.failed)
				}
				return nil // Deliberately catch the timeout inside the owner callback.
			}
			if mode == "transaction" {
				client := newTestClient(t, server, nil)
				if _, err := client.Transaction(t.Context(), func(tx *Tx) error { return caught(tx) }); !errors.Is(err, ErrTimeout) {
					t.Fatal(err)
				}
				prior := server.AcceptedConns()
				if err := client.Ping(t.Context()); err != nil || server.AcceptedConns() != prior+1 {
					t.Fatal(err, server.AcceptedConns(), prior)
				}
			} else {
				pool := newTestPool(t, server, func(options *PoolOptions) { options.MaxConnections = 1 })
				if mode == "pool" {
					if err := pool.WithClient(t.Context(), func(_ context.Context, client *Client) error { return caught(client) }); err != nil {
						t.Fatal(err)
					}
				} else if _, err := pool.Transaction(t.Context(), func(tx *Tx) error { return caught(tx) }); !errors.Is(err, ErrTimeout) {
					t.Fatal(err)
				}
				prior := server.AcceptedConns()
				if err := pool.Ping(t.Context()); err != nil || server.AcceptedConns() != prior+1 {
					t.Fatal(err, server.AcceptedConns(), prior)
				}
			}
			if commits.Load() != 0 {
				t.Fatal("caught decoding timeout committed a transaction")
			}
		})
	}
}

// withScaleSection appends section 7 to a form, which the client's own
// serializer refuses to write.
func withScaleSection(t *testing.T, data []byte, scale uint32, reduction uint16) []byte {
	t.Helper()
	form, err := parseSectionedForm(data, 1<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	body := binary.LittleEndian.AppendUint32(nil, scale)
	body = binary.LittleEndian.AppendUint16(body, reduction)
	body = binary.LittleEndian.AppendUint16(body, 0)
	form.Sections = append(form.Sections, chunkform.Section{Kind: chunkform.Scale, Body: body})
	out := append([]byte{}, data[:chunkform.HeaderBytes]...)
	binary.LittleEndian.PutUint16(out[32:], uint16(len(form.Sections)))
	offset := chunkform.HeaderBytes + len(form.Sections)*chunkform.DirectoryEntryBytes
	for _, section := range form.Sections {
		out = binary.LittleEndian.AppendUint16(out, section.Kind)
		out = binary.LittleEndian.AppendUint16(out, 0)
		out = binary.LittleEndian.AppendUint32(out, uint32(offset))
		out = binary.LittleEndian.AppendUint32(out, uint32(len(section.Body)))
		offset += len(section.Body)
	}
	for _, section := range form.Sections {
		out = append(out, section.Body...)
	}
	return out
}

func TestDownsampledForm(t *testing.T) {
	columns := []Column{{ID: 1, Name: "h", Type: TypeUint(8)}}
	samples := &Schema{Table: "t", Dims: 2, Version: 3, ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 1, Columns: columns}
	full := &Schema{Table: "t", Dims: 2, Version: 3, ChunkWidth: 4, ChunkHeight: 4, ChunkDepth: 1, Columns: columns}
	chunk := NewChunk(samples)
	chunk.SetBlock(1, 0, Record{"h": 9})
	data, err := encodeSectionedChunk(samples, chunk)
	if err != nil {
		t.Fatal(err)
	}
	scaled := withScaleSection(t, data, 2, 1)
	read, err := decodeAreaChunk(full, scaled, nil, 2, ReduceMax)
	if err != nil || read.Scale != 2 || read.Reduction != ReduceMax || read.Width != 2 || read.Height != 2 || read.Block(1, 0)["h"] != uint64(9) {
		t.Fatalf("%+v %v", read, err)
	}
	if _, err := decodeAreaChunk(full, scaled, nil, 2, ReduceMin); !errors.Is(err, ErrProtocol) {
		t.Fatalf("accepted another reduction: %v", err)
	}
	if _, err := decodeSectionedChunk(full, scaled); !errors.Is(err, ErrProtocol) {
		t.Fatalf("a full read accepted a downsampled form: %v", err)
	}
	for _, broken := range [][]byte{withScaleSection(t, data, 3, 1), withScaleSection(t, data, 2, 9), withScaleSection(t, data, 0, 1)} {
		if _, err := decodeAreaChunk(full, broken, nil, 2, ReduceMax); !errors.Is(err, ErrProtocol) {
			t.Fatalf("accepted a broken scale section: %v", err)
		}
	}
	if _, err := EncodeChunk(full, read); !errors.Is(err, ErrProtocol) {
		t.Fatalf("encoded a downsampled chunk: %v", err)
	}
	for _, bad := range []struct {
		scale     int
		reduction Reduction
	}{{2, ""}, {0, ReduceMax}, {-1, ReduceMax}, {2, "MEDIAN"}} {
		if _, err := scaleClause(bad.scale, bad.reduction); !errors.Is(err, ErrProtocol) {
			t.Fatal(bad, err)
		}
	}
	if clause, err := scaleClause(4, ReduceMode); err != nil || clause != " SCALE 4 USING MODE" {
		t.Fatal(clause, err)
	}
}

func TestChunkModelScanRetainsZeroZAndTombstoneVersion(t *testing.T) {
	schema, err := parseSchema(fakeserver.ReadOne(t, testfixture.ModelDescription(3, false)))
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
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		if routing.Command(line) == "DESCRIBE" {
			fakeserver.WriteRaw(conn, testfixture.ModelDescription(3, false))
			return
		}
		switch mode.Load() {
		case 0:
			rows := testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(math.MinInt64), testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(41), testfixture.RespNull, testfixture.RespBool(true)),
				testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(42), testfixture.RespBulk(string(form)), testfixture.RespBulk("extension")))
			fakeserver.WriteRaw(conn, testfixture.ScanReply(rows, false, testfixture.RespInt(43), 12))
		case 1:
			fakeserver.WriteRaw(conn, testfixture.ScanReply(testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(0), "(18446744073709551615\r\n")), false, testfixture.RespNull, 0))
		case 2:
			fakeserver.WriteRaw(conn, "-ERR RESYNC_REQUIRED reason=history_lost floor=18446744073709551614 current=18446744073709551615 requested history has been compacted\r\n")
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
	if got := server.LastCommand(t); got != "SCAN CHUNKS FROM space AFTER -9223372036854775808 -1 0 SINCE 40 LIMIT 2 WITH DATA COLUMNS n" {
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
	schema, err := parseSchema(fakeserver.ReadOne(t, testfixture.ModelDescription(3, false)))
	if err != nil {
		t.Fatal(err)
	}
	since := uint64(3)
	base := fakeserver.ReadOne(t, testfixture.ScanReply(testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(4))), false, testfixture.RespInt(5), 2))
	for _, test := range []struct {
		name  string
		reply Reply
		after []int64
		data  bool
		epoch string
	}{
		{"missing frontier", replaceMapValue(base, "position", Reply{Kind: ReplyBulk, Bulk: []byte("bad")}), nil, false, ""},
		{"repeated coordinate", base, []int64{1, 2, 0}, false, ""},
		{"changed lifetime", replaceMapValue(base, "epoch", fakeserver.ReadOne(t, testfixture.RespBulk(strings.Repeat("b", 32)))), nil, false, ""},
		{"requested lifetime", base, nil, false, strings.Repeat("b", 32)},
		{"lost history", replaceMapValue(base, "retained_deletion_floor", fakeserver.ReadOne(t, testfixture.RespInt(4))), nil, false, ""},
		{"nonadvancing revision", replaceMapValue(base, "chunks", fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(3))))), nil, false, ""},
		{"empty more", replaceMapValue(replaceMapValue(base, "chunks", fakeserver.ReadOne(t, testfixture.RespArray())), "more", fakeserver.ReadOne(t, testfixture.RespBool(true))), nil, false, ""},
		{"wrong arity", replaceMapValue(base, "chunks", fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(4))))), nil, false, ""},
		{"ordinary tombstone", replaceMapValue(base, "chunks", fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(4), testfixture.RespNull)))), nil, true, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			selectedSince := &since
			if test.name == "ordinary tombstone" {
				selectedSince = nil
			}
			if _, err := decodeScanPage(schema, test.reply, 3, test.after, 1, selectedSince, test.data, nil, test.epoch, false, scanDecoded(scanEntry3D)); !errors.Is(err, ErrProtocol) {
				t.Fatalf("accepted broken page: %v", err)
			}
		})
	}
}

func TestFilteredScanAfterValidation(t *testing.T) {
	schema, err := parseSchema(fakeserver.ReadOne(t, testfixture.ModelDescription(2, false)))
	if err != nil {
		t.Fatal(err)
	}
	rows := testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(4)))
	for _, tc := range []struct {
		more  bool
		after string
	}{
		{true, ""},
		{true, testfixture.RespNull},
		{true, testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(0))},
		{true, testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0))},
		{false, testfixture.RespArray(testfixture.RespInt(3), testfixture.RespInt(0))},
	} {
		frame := testfixture.ScanReply(rows, tc.more, testfixture.RespInt(5), 0)
		if tc.after != "" {
			frame = testfixture.WithMapEntry(t, frame, "after", tc.after)
		}
		if _, err := decodeScanPage(schema, fakeserver.ReadOne(t, frame), 2, []int64{1, 0}, 2, nil, false, nil, "", true, scanDecoded(scanEntry3D)); !errors.Is(err, ErrProtocol) {
			t.Errorf("more=%v after=%q: %v", tc.more, tc.after, err)
		}
	}
}

func TestFoundationUnknownColumnAndExtendedRows(t *testing.T) {
	schema, err := parseSchema(fakeserver.ReadOne(t, fakeserver.DescribeReply("world", 1, []string{
		testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(7)), testfixture.FakeColumn(2, "future", "decimal(20)", false, false, testfixture.RespBulk("123.40")), testfixture.FakeColumn(3, "flag", "bool", false, false, testfixture.RespBool(true)),
	})))
	if err != nil {
		t.Fatal(err)
	}
	if schema.Columns[1].Type.String() != "decimal(20)" || string(schema.Columns[1].Default.([]byte)) != "123.40" {
		t.Fatal(schema)
	}
	row, err := decodeWatchRow(schema.Columns, fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespInt(8), testfixture.RespBulk("999.99"), testfixture.RespBool(false), testfixture.RespMap("extra", testfixture.RespNull))))
	if err != nil || row["id"] != uint64(8) || string(row["future"].([]byte)) != "999.99" || row["flag"] != false {
		t.Fatal(row, err)
	}
	if _, err := decodeWatchRow(schema.Columns, fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespInt(8), testfixture.RespInt(9), testfixture.RespBool(false)))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := DecodeChunk(schema, nil); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := EncodeChunk(schema, NewChunk(schema)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestFoundationReadMetadata(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, statement string) {
		switch {
		case strings.HasPrefix(statement, "DESCRIBE"):
			fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", 1, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0))}))
		case strings.HasPrefix(statement, "GET BLOCK"):
			row := testfixture.RespArray(testfixture.RespInt(7), testfixture.RespMap("future", testfixture.RespNull))
			if strings.Contains(statement, "GET BLOCK 1 ") {
				row = testfixture.RespNull
			}
			v := "(18446744073709551615\r\n"
			if strings.Contains(statement, "GET BLOCK 2 ") {
				v = testfixture.RespNull
			}
			version, schema := strings.Contains(statement, "WITH VERSION"), strings.Contains(statement, "WITH SCHEMA")
			switch {
			case version && schema:
				fakeserver.WriteRaw(conn, testfixture.RespArray(v, testfixture.RespInt(1), row, testfixture.RespNull))
			case version:
				fakeserver.WriteRaw(conn, testfixture.RespArray(v, row, testfixture.RespNull))
			case schema:
				fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(1), row, testfixture.RespNull))
			default:
				fakeserver.WriteRaw(conn, row)
			}
		case strings.HasPrefix(statement, "GET AREA"):
			fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(1), testfixture.RespArray(), testfixture.RespMap("future", testfixture.RespNull)))
		}
	}))
	c := newTestClient(t, server, nil)
	for _, opts := range []ReadOptions{{}, {WithVersion: true}, {WithSchema: true}, {WithVersion: true, WithSchema: true}} {
		for x := int64(0); x < 3; x++ {
			got, err := c.GetBlockWithOptions(t.Context(), "world", x, 0, opts)
			if err != nil {
				t.Fatal(opts, x, err)
			}
			if x == 1 {
				if got.Record != nil {
					t.Fatal(got)
				}
			} else if got.Record["id"] != uint64(7) {
				t.Fatal(got)
			}
			if opts.WithVersion && x != 2 {
				if got.Version == nil || *got.Version != math.MaxUint64 {
					t.Fatal(got)
				}
			} else if got.Version != nil {
				t.Fatal(got)
			}
			if opts.WithSchema && got.SchemaVersion != 1 {
				t.Fatal(got)
			}
		}
	}
	area, err := c.GetAreaWithSchema(t.Context(), "world", 0, 0, 1, 1)
	if err != nil || area.SchemaVersion != 1 || area.Chunks == nil || len(area.Chunks) != 0 {
		t.Fatal(area, err)
	}
	for _, wire := range []string{testfixture.RespNull, testfixture.RespArray(testfixture.RespNull), testfixture.RespArray(testfixture.RespBulk("x"), testfixture.RespInt(1), testfixture.RespNull), testfixture.RespArray(testfixture.RespInt(1), testfixture.RespBulk("x"), testfixture.RespNull)} {
		if _, _, err := parseBlockEnvelope(fakeserver.ReadOne(t, wire), ReadOptions{true, true}); !errors.Is(err, ErrProtocol) {
			t.Fatal(wire, err)
		}
	}
}

func replaceMapValue(r Reply, key string, value Reply) Reply {
	r = cloneReply(r)
	for i := range r.Map {
		if string(r.Map[i].Key.Bulk) == key {
			r.Map[i].Value = value
			return r
		}
	}
	r.Map = append(r.Map, MapEntry{Key: Reply{Kind: ReplyBulk, Bulk: []byte(key)}, Value: value})
	return r
}

func TestFoundationNullableCompletedFrontier(t *testing.T) {
	r := fakeserver.ReadOne(t, fakeserver.DescribeReply("world", 1, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0))}))
	for _, wire := range []string{testfixture.RespNull, testfixture.RespInt(0), "(18446744073709551615\r\n"} {
		schema, err := parseSchema(replaceMapValue(r, "revision", fakeserver.ReadOne(t, wire)))
		if err != nil {
			t.Fatal(err)
		}
		if wire == testfixture.RespNull {
			if schema.Revision != nil {
				t.Fatal("unknown frontier became numeric", schema.Revision)
			}
		} else {
			expected, _ := fakeserver.ReadOne(t, wire).Uint64()
			if schema.Revision == nil || *schema.Revision != expected {
				t.Fatal(schema)
			}
			clone := schema.clone()
			*clone.Revision = 17
			if *schema.Revision != expected {
				t.Fatal("revision aliases cache")
			}
		}
	}
	for _, wire := range []string{testfixture.RespInt(-1), "(18446744073709551616\r\n", testfixture.RespBulk("0")} {
		if _, err := parseSchema(replaceMapValue(r, "revision", fakeserver.ReadOne(t, wire))); !errors.Is(err, ErrProtocol) {
			t.Fatal(wire, err)
		}
	}
}

func featureStatusReply(name string) string {
	fields := []string{"enabled", testfixture.RespArray(testfixture.RespBulk("feed_slots"), testfixture.RespBulk("future_storage")), "compat", "(18446744073709551615\r\n", "ro_compat", testfixture.RespInt(2), "incompat", testfixture.RespInt(3), "future", testfixture.RespMap("nested", testfixture.RespNull)}
	if name != "" {
		fields = append(fields, "name", testfixture.RespBulk(name))
	}
	return testfixture.RespMap(fields...)
}

func TestDescribeGeometryLimits(t *testing.T) {
	r := fakeserver.ReadOne(t, fakeserver.DescribeReply("world", 1, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0))}))
	// A chunk side is at most 4096 blocks, 1048576 blocks in all; a large side is at most 1000000 chunks.
	for key, largest := range map[string][2]int64{"chunk": {4096, 256}, "large": {1000000, 1000000}} {
		reply := replaceMapValue(r, key, fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespInt(largest[0]), testfixture.RespInt(largest[1]))))
		schema, err := parseSchema(reply)
		if err != nil {
			t.Fatal(key, err)
		}
		width, height := schema.ChunkWidth, schema.ChunkHeight
		if key == "large" {
			width, height = schema.LargeWidth, schema.LargeHeight
		}
		if int64(width) != largest[0] || int64(height) != largest[1] {
			t.Fatalf("%s: got %d x %d", key, width, height)
		}
		over := largest[0] + 1
		for _, pair := range [][2]int64{{over, 1}, {1, over}, {1 << 31, 1}, {1, 1 << 31}, {math.MaxUint32, 1}, {1, math.MaxUint32}} {
			bad := replaceMapValue(r, key, fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespInt(pair[0]), testfixture.RespInt(pair[1]))))
			if _, err := parseSchema(bad); !errors.Is(err, ErrProtocol) {
				t.Fatalf("%s %v: got %v, want ErrProtocol", key, pair, err)
			}
		}
	}
}

// A downsampled read of a three-dimensional table with chunk columns and a
// block-column projection: samples divide every axis, the metadata stays
// complete, and only the projected column is decoded.
func TestDownsampledThreeDimensionalProjectedForm(t *testing.T) {
	columns := []Column{{ID: 1, Name: "h", Type: TypeUint(8)}, {ID: 2, Name: "kind", Type: TypeUint(8), Null: true}}
	metadata := []Column{{ID: 3, Name: "biome", Type: TypeUint(8)}}
	samples := &Schema{Table: "v", Dims: 3, Version: 2, ChunkWidth: 2, ChunkHeight: 2, ChunkDepth: 2, Columns: columns, ChunkColumns: metadata}
	full := &Schema{Table: "v", Dims: 3, Version: 2, ChunkWidth: 4, ChunkHeight: 4, ChunkDepth: 4, Columns: columns, ChunkColumns: metadata}
	chunk := NewChunk(samples)
	chunk.SetBlock3D(1, 0, 1, Record{"h": uint64(9), "kind": uint64(3)})
	chunk.Metadata = Record{"biome": uint64(5)}
	data, err := encodeSectionedChunk(samples, chunk, "h")
	if err != nil {
		t.Fatal(err)
	}
	scaled := withScaleSection(t, data, 2, 4)
	read, err := decodeAreaChunk(full, scaled, []string{"h"}, 2, ReduceFirst)
	if err != nil {
		t.Fatal(err)
	}
	if read.Scale != 2 || read.Reduction != ReduceFirst || read.Width != 2 || read.Height != 2 || read.Depth != 2 || !read.Projected {
		t.Fatalf("%+v", read)
	}
	if block := read.Block3D(1, 0, 1); len(block) != 1 || block["h"] != uint64(9) || read.Block3D(0, 0, 0) != nil {
		t.Fatalf("sample %+v", block)
	}
	if read.Metadata["biome"] != uint64(5) {
		t.Fatalf("metadata %+v", read.Metadata)
	}
	if read.UnknownSections != nil {
		t.Fatalf("the scale section kept as unknown: %v", read.UnknownSections)
	}
	if _, err := decodeAreaChunk(full, scaled, nil, 2, ReduceFirst); !errors.Is(err, ErrProtocol) {
		t.Fatalf("a projected form read as a full one: %v", err)
	}
	uneven := *full
	uneven.ChunkDepth = 3
	if _, err := decodeAreaChunk(&uneven, scaled, []string{"h"}, 2, ReduceFirst); !errors.Is(err, ErrProtocol) {
		t.Fatalf("a scale that does not divide the depth: %v", err)
	}
	if _, err := EncodeChunk(full, read); !errors.Is(err, ErrProtocol) {
		t.Fatalf("encoded a downsampled chunk: %v", err)
	}
}

func TestAggregateStatement(t *testing.T) {
	for _, tc := range []struct {
		selector ChunkSelector
		byChunk  bool
		want     string
	}{
		{ChunkSelector{Chunk: &ChunkCoord{1, -2}}, false, "AGGREGATE CHUNK 1 -2 FROM t COUNT(*), SUM(h)"},
		{ChunkSelector{Chunk3D: &ChunkCoord3D{1, 2, 3}}, false, "AGGREGATE CHUNK 1 2 3 FROM t COUNT(*), SUM(h)"},
		{ChunkSelector{Area: &Area{0, 0, 1, 1}}, true, "AGGREGATE AREA 0 0 TO 1 1 FROM t COUNT(*), SUM(h) BY CHUNK"},
		{ChunkSelector{Area3D: &Area3D{0, 0, 0, 1, 1, 1}}, false, "AGGREGATE AREA 0 0 0 TO 1 1 1 FROM t COUNT(*), SUM(h)"},
		{ChunkSelector{Around: &Around{0, 0, 2, nil}}, false, "AGGREGATE AREA AROUND 0 0 RADIUS 2 FROM t COUNT(*), SUM(h)"},
		{ChunkSelector{Around3D: &Around3D{0, 0, 1, 2, nil}}, true, "AGGREGATE AREA AROUND 0 0 1 RADIUS 2 FROM t COUNT(*), SUM(h) BY CHUNK"},
		{ChunkSelector{Around: &Around{0, 0, 2, &Area{0, -1, 1, 1}}}, false, "AGGREGATE AREA AROUND 0 0 RADIUS 2 WITHIN 0 -1 TO 1 1 FROM t COUNT(*), SUM(h)"},
		{ChunkSelector{Around3D: &Around3D{0, 0, 1, 2, &Area3D{0, 0, 0, 1, 1, 1}}}, false, "AGGREGATE AREA AROUND 0 0 1 RADIUS 2 WITHIN 0 0 0 TO 1 1 1 FROM t COUNT(*), SUM(h)"},
	} {
		got, err := aggregateStatement("t", tc.selector, []AggregateFunction{CountAll(), SumOf("h")}, nil, tc.byChunk)
		if err != nil || got != tc.want {
			t.Fatalf("got %q, %v; want %q", got, err, tc.want)
		}
	}
	got, _ := aggregateStatement("t", ChunkSelector{Chunk: &ChunkCoord{}}, []AggregateFunction{MinOf("a"), MaxOf("b"), AvgOf("c"), CountOf("c")}, nil, false)
	if got != "AGGREGATE CHUNK 0 0 FROM t MIN(a), MAX(b), AVG(c), COUNT(c)" || CountOf("c").Name() != "count(c)" {
		t.Fatal(got)
	}
	for _, bad := range []struct {
		selector  ChunkSelector
		functions []AggregateFunction
	}{
		{ChunkSelector{}, []AggregateFunction{CountAll()}},
		{ChunkSelector{Chunk: &ChunkCoord{}, Area: &Area{}}, []AggregateFunction{CountAll()}},
		{ChunkSelector{Around: &Around{0, 0, -1, nil}}, []AggregateFunction{CountAll()}},
		{ChunkSelector{Around: &Around{0, 0, 1, &Area{1, 0, 0, 0}}}, []AggregateFunction{CountAll()}},
		{ChunkSelector{Chunk: &ChunkCoord{}}, nil},
		{ChunkSelector{Chunk: &ChunkCoord{}}, []AggregateFunction{CountOf("Bad Name")}},
		{ChunkSelector{Chunk: &ChunkCoord{}}, []AggregateFunction{SumOf("Bad Name")}},
		{ChunkSelector{Chunk: &ChunkCoord{}}, []AggregateFunction{{Op: "MEDIAN", Column: "h"}}},
	} {
		if _, err := aggregateStatement("t", bad.selector, bad.functions, nil, false); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%+v: %v", bad, err)
		}
	}
}

func TestParseAggregate(t *testing.T) {
	huge, _ := new(big.Int).SetString("36893488147419103230", 10)
	functions := []AggregateFunction{CountAll(), SumOf("u"), MinOf("h"), AvgOf("d"), MaxOf("d")}
	reply := fakeserver.ReadOne(t, testfixture.RespMap("count(*)", testfixture.RespInt(3), "sum(u)", "(36893488147419103230\r\n",
		"min(h)", testfixture.RespInt(-3), "avg(d)", ",1\r\n", "max(d)", testfixture.RespNull))
	result, err := parseAggregate(reply, functions)
	if err != nil {
		t.Fatal(err)
	}
	want := []any{int64(3), huge, int64(-3), 1.0, nil}
	if !reflect.DeepEqual(result.Values, want) || result.Names[1] != "sum(u)" {
		t.Fatalf("%+v", result)
	}
	if v, ok := result.Value("min(h)"); !ok || v != int64(-3) {
		t.Fatal(v, ok)
	}
	if _, ok := result.Value("max(x)"); ok {
		t.Fatal("unknown name found")
	}
	for _, bad := range []Reply{
		{Kind: ReplyArray},
		mapReply("count(*)", intReply(1)),
		mapReply("sum(u)", intReply(1), "count(*)", intReply(1), "min(h)", intReply(1), "avg(d)", intReply(1), "max(d)", intReply(1)),
		mapReply("count(*)", bulkReply("x"), "sum(u)", intReply(1), "min(h)", intReply(1), "avg(d)", intReply(1), "max(d)", intReply(1)),
	} {
		if _, err := parseAggregate(bad, functions); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%+v: %v", bad, err)
		}
	}
}

func TestParseAggregateRows(t *testing.T) {
	huge, _ := new(big.Int).SetString("-9223372036854775809", 10)
	row := func(values ...Reply) Reply { return Reply{Kind: ReplyArray, Array: values} }
	reply := fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(-1), testfixture.RespInt(2), "(-9223372036854775809\r\n"),
		testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0), testfixture.RespInt(1), testfixture.RespNull)))
	rows, err := parseAggregateRows(reply, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	want := []AggregateRow{{CX: 0, CY: -1, Values: []any{int64(2), huge}}, {CX: 1, Values: []any{int64(1), nil}}}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("%+v", rows)
	}
	rows, err = parseAggregateRows(fakeserver.ReadOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(3), testfixture.RespInt(4)))), 3, 1)
	if err != nil || rows[0].CX != 1 || rows[0].CY != 2 || rows[0].CZ != 3 || rows[0].Values[0] != int64(4) {
		t.Fatalf("%+v %v", rows, err)
	}
	for _, bad := range []Reply{mapReply(), row(row(intReply(0))), row(row(bulkReply("x"), intReply(0), intReply(1)))} {
		if _, err := parseAggregateRows(bad, 2, 1); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%+v: %v", bad, err)
		}
	}
}

func TestAggregateStatementWhere(t *testing.T) {
	got, err := aggregateStatement("t", ChunkSelector{Chunk: &ChunkCoord{}}, []AggregateFunction{CountAll()}, Where("h > $1", Arg{"h", 1}), true)
	if err != nil || got != "AGGREGATE CHUNK 0 0 FROM t COUNT(*) WHERE h > $1 BY CHUNK" {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := aggregateStatement("t", ChunkSelector{Chunk: &ChunkCoord{}}, []AggregateFunction{CountAll()}, Where(""), false); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestDecodeFilteredScanPage(t *testing.T) {
	schema, err := parseSchema(fakeserver.ReadOne(t, testfixture.ModelDescription(3, false)))
	if err != nil {
		t.Fatal(err)
	}
	base := fakeserver.ReadOne(t, testfixture.ScanReply(testfixture.RespArray(), false, testfixture.RespInt(5), 2))
	epoch, _ := base.Lookup("epoch")
	point := func(axes ...int64) Reply {
		r := Reply{Kind: ReplyArray}
		for _, a := range axes {
			r.Array = append(r.Array, intReply(a))
		}
		return r
	}
	page := func(more bool, after Reply, rows ...Reply) Reply {
		return mapReply("chunks", Reply{Kind: ReplyArray, Array: rows}, "more", Reply{Kind: ReplyBoolean, Bool: more}, "after", after,
			"epoch", epoch, "position", intReply(5), "retained_deletion_floor", intReply(2))
	}
	empty, err := decodeScanPage(schema, page(true, point(1, 2, 0)), 3, nil, 1, nil, false, nil, "", true, scanDecoded(scanEntry3D))
	if err != nil || len(empty.Chunks) != 0 || !empty.More || !reflect.DeepEqual(empty.After, &ChunkCoord3D{1, 2, 0}) {
		t.Fatalf("%+v %v", empty, err)
	}
	last, err := decodeScanPage(schema, page(false, Reply{Kind: ReplyNull}, point(3, 0, 0, 4)), 3, []int64{1, 2, 0}, 0, nil, false, nil, "", true, scanDecoded(scanEntry3D))
	if err != nil || len(last.Chunks) != 1 || last.After != nil {
		t.Fatalf("%+v %v", last, err)
	}
	for name, reply := range map[string]Reply{
		"more without after":  page(true, Reply{Kind: ReplyNull}),
		"after without more":  page(false, point(2, 0, 0)),
		"after not advancing": page(true, point(1, 2, 0)),
		"after before a row":  page(true, point(2, 0, 0), point(3, 0, 0, 4)),
		"wrong arity":         page(true, point(2, 0)),
	} {
		if _, err := decodeScanPage(schema, reply, 3, []int64{1, 2, 0}, 0, nil, false, nil, "", true, scanDecoded(scanEntry3D)); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%s accepted: %v", name, err)
		}
	}
	missing := fakeserver.ReadOne(t, testfixture.ScanReply(testfixture.RespArray(), false, testfixture.RespInt(5), 2))
	if _, err := decodeScanPage(schema, missing, 3, nil, 0, nil, false, nil, "", true, scanDecoded(scanEntry3D)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestAreaReplyWireEnvelopes(t *testing.T) {
	const area = "GET AREA -1 2 0 TO -1 2 0 FROM "
	const plain = area + "space COLUMNS n"
	const withSchema = area + "space COLUMNS n WITH SCHEMA"
	const withScale = area + "volume COLUMNS n LIMIT 1 WITH SCHEMA SCALE 2 USING FIRST"
	row := testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.WireChunkBulk(t, wireProjectedChunk))
	scaled := testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.WireChunkBulk(t, wireScaledChunk))
	description := testfixture.ModelDescription(3, false)
	volume := strings.Replace(description, testfixture.RespBulk("space"), testfixture.RespBulk("volume"), 1)
	volume = strings.Replace(volume, testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2), testfixture.RespInt(2)), testfixture.RespArray(testfixture.RespInt(4), testfixture.RespInt(4), testfixture.RespInt(4)), 1)
	frames := map[string]string{
		"DESCRIBE space":  description,
		"DESCRIBE volume": volume,
		plain:             testfixture.RespArray(row),
		withSchema:        testfixture.RespArray(testfixture.RespInt(7), testfixture.RespArray(row)),
		withScale:         testfixture.RespArray(testfixture.RespInt(7), testfixture.AreaPageWire([]string{scaled}, false, nil)),
	}
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		if fakeserver.VerbOf(line) == "HELLO" {
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "area_paging", "area_scale"))
		} else if frame, ok := frames[line]; ok {
			fakeserver.WriteRaw(conn, frame)
		} else {
			fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	})
	client := newTestClient(t, server, nil)
	ctx := t.Context()
	check := func(chunks []AreaChunk3D, scale int, err error) {
		t.Helper()
		if err != nil || len(chunks) != 1 {
			t.Fatal(chunks, err)
		}
		row := chunks[0]
		if row.CX != -1 || row.CY != 2 || row.CZ != 0 || row.Chunk == nil || row.Chunk.Scale != scale || row.Chunk.Metadata["title"] != "base" ||
			!reflect.DeepEqual(row.Chunk.Block3D(1, 0, 1), Record{"n": uint64(9)}) {
			t.Fatal(row)
		}
	}
	chunks, err := client.GetArea3D(ctx, "space", -1, 2, 0, -1, 2, 0, "n")
	check(chunks, 0, err)
	read, err := client.GetArea3DWithSchema(ctx, "space", -1, 2, 0, -1, 2, 0, "n")
	check(read.Chunks, 0, err)
	page, err := client.GetAreaPage3D(ctx, "volume", -1, 2, 0, -1, 2, 0, AreaPageOptions3D{Limit: 1, Scale: 2, Reduction: ReduceFirst}, "n")
	check(page.Chunks, 2, err)
	if read.SchemaVersion != 7 || page.SchemaVersion != 7 || page.More || page.After != nil {
		t.Fatal(read, page)
	}
}

func TestAreaSemanticFailureClosesConnection(t *testing.T) {
	for _, mode := range []string{"client", "pool", "transaction"} {
		for _, defect := range []string{"cursor", "envelope", "form"} {
			t.Run(mode+"/"+defect, func(t *testing.T) {
				closed := make(chan error, 1)
				var staged, applied atomic.Int64
				server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
					switch routing.Command(line) {
					case "HELLO":
						fakeserver.WriteRaw(conn, fakeserver.AreaPageHello(64<<20))
					case "DESCRIBE":
						fakeserver.WriteRaw(conn, testfixture.ModelDescription(2, false))
					case "BEGIN", "ROLLBACK":
						fakeserver.WriteSimple(conn, "OK")
					case "SET BLOCK":
						staged.Add(1)
						fakeserver.WriteRaw(conn, testfixture.RespNull)
					case "COMMIT":
						applied.Add(staged.Load())
						fakeserver.WriteRaw(conn, testfixture.RespNull)
					case "GET BLOCK":
						fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(1)))
					case "GET AREA":
						reply := testfixture.RespArray(testfixture.RespInt(7), testfixture.AreaPageWire(nil, true, nil))
						if defect == "envelope" {
							reply = testfixture.RespArray(testfixture.RespInt(7))
						}
						if defect == "form" {
							reply = testfixture.RespArray(testfixture.RespInt(7), testfixture.AreaPageWire([]string{testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespBulk("invalid form"))}, false, nil))
						}
						fakeserver.WriteRaw(conn, reply)
						_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
						var one [1]byte
						_, err := conn.Read(one[:])
						if errors.Is(err, io.EOF) {
							err = nil
						}
						closed <- err
					default:
						fakeserver.WriteSimple(conn, "PONG")
					}
				})
				client := newTestClient(t, server, nil)
				var err error
				switch mode {
				case "pool":
					pool, poolErr := ConnectPool(t.Context(), PoolOptions{Options: Options{URI: server.URI("")}, MaxConnections: 1})
					if poolErr != nil {
						t.Fatal(poolErr)
					}
					defer pool.Close()
					_, err = pool.GetAreaPage(t.Context(), "space", 0, 0, 1, 0, AreaPageOptions{Limit: 2})
					if !errors.Is(err, ErrProtocol) {
						t.Fatal("semantic page was accepted", err)
					}
					if peerErr := <-closed; peerErr != nil {
						t.Fatal("malformed pooled socket was reused", peerErr)
					}
					before := server.AcceptedConns()
					if err := pool.Ping(t.Context()); err != nil {
						t.Fatal(err)
					}
					if server.AcceptedConns() != before+1 {
						t.Fatal("pool reused malformed socket")
					}
					return
				case "transaction":
					_, err = client.Transaction(t.Context(), func(tx *Tx) error {
						if err := tx.SetBlock(t.Context(), "space", 0, 0, Record{"n": 1}); err != nil {
							return err
						}
						if _, err := tx.GetAreaPage(t.Context(), "space", 0, 0, 1, 0, AreaPageOptions{Limit: 2}); !errors.Is(err, ErrProtocol) {
							return fmt.Errorf("semantic failure missing: %w", err)
						}
						if _, err := tx.GetBlock(t.Context(), "space", 0, 0); !errors.Is(err, ErrProtocol) {
							return fmt.Errorf("transaction continued after malformed response: %w", err)
						}
						return nil
					})
					if staged.Load() != 1 || applied.Load() != 0 {
						t.Fatal("malformed read allowed commit", staged.Load(), applied.Load())
					}
					for _, line := range server.Commands() {
						if line == "COMMIT" || strings.HasPrefix(line, "GET BLOCK") {
							t.Fatal("transaction reused malformed socket", line)
						}
					}
				default:
					_, err = client.GetAreaPage(t.Context(), "space", 0, 0, 1, 0, AreaPageOptions{Limit: 2})
				}
				if !errors.Is(err, ErrProtocol) {
					t.Fatal("semantic page was accepted", err)
				}
				client.mu.Lock()
				active := client.active
				client.mu.Unlock()
				if active != nil {
					t.Fatal("malformed response connection remained published")
				}
				if peerErr := <-closed; peerErr != nil {
					t.Fatal("malformed socket was reused", peerErr)
				}
				before := server.AcceptedConns()
				if err := client.Ping(t.Context()); err != nil {
					t.Fatal(err)
				}
				if server.AcceptedConns() != before+1 {
					t.Fatal("client reused malformed socket")
				}
			})
		}
	}
}

func TestUnpagedScaledAreaWire(t *testing.T) {
	// typed_chunk_form.cpp emits these sections in order for one 3D FIRST
	// sample projected to u8 column n, with the text chunk column title.
	form, err := hex.DecodeString(
		"434b4346010001000b000000000000000700000000000000640000000000000005000000" +
			"01000000600000000100000002000000610000000100000005000000620000001a000000" +
			"060000007c0000001c000000070000009800000008000000" +
			"0104" +
			"010000000100000000000000140000000600000073616d706c65" +
			"01000000010000000800000000000000010000000000000000000000" +
			"0200000004000000")
	if err != nil {
		t.Fatal(err)
	}
	reply := testfixture.RespArray(":7\r\n", testfixture.RespArray(testfixture.RespArray(
		":0\r\n", ":0\r\n", ":0\r\n", testfixture.RespBulk(string(form)))))
	server := fakeserver.New(t, func(s *fakeserver.Server, c net.Conn, line string) {
		switch line {
		case "HELLO 3":
			fakeserver.WriteRaw(c, fakeserver.HelloReplyWith(testfixture.RespNull, "area_scale", "block_selection"))
		case "DESCRIBE space":
			fakeserver.WriteRaw(c, testfixture.ModelDescription(3, false))
		case "GET AREA AROUND 0 0 0 RADIUS 0 FROM space COLUMNS n WITH SCHEMA SCALE 2 USING FIRST WHERE n = $1":
			if params := s.ParamsOf(c); !reflect.DeepEqual(params, [][]byte{{4, 0, 0, 0, 0, 0, 0, 0}}) {
				t.Error(params)
			}
			fakeserver.WriteRaw(c, reply)
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(c, "unexpected")
		}
	})
	c, err := Connect(t.Context(), Options{URI: server.URI("")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	page, err := c.GetAreaAroundPage3D(t.Context(), "space", 0, 0, 0, 0,
		AreaPageOptions3D{Unpaged: true, Scale: 2, Reduction: ReduceFirst, Where: Where("n = $1", Arg{Column: "n", Value: 4})}, "n")
	if err != nil || page.More || page.After != nil || page.SchemaVersion != 7 || len(page.Chunks) != 1 {
		t.Fatal(page, err)
	}
	chunk := page.Chunks[0].Chunk
	if !chunk.Projected || chunk.Scale != 2 || chunk.Depth != 1 || chunk.Block3D(0, 0, 0)["n"] != uint64(4) || chunk.Metadata["title"] != "sample" {
		t.Fatal(chunk)
	}
}

func TestUnpagedScaleBudgetsDecodedSamples(t *testing.T) {
	const count = 32
	columns := make([]Column, 0, count)
	wireColumns := make([]string, 0, count)
	names := make([]string, 0, count)
	values := make(Record, count)
	for i := range count {
		name := fmt.Sprintf("n%d", i)
		columns = append(columns, Column{ID: uint32(i + 1), Name: name, Type: TypeUint(8)})
		wireColumns = append(wireColumns, testfixture.FakeColumn(int64(i+1), name, "u8", false, false, "_\r\n"))
		names = append(names, name)
		values[name] = uint64(i)
	}
	schema := &Schema{Version: 7, Dims: 3, ChunkWidth: 1, ChunkHeight: 1, ChunkDepth: 1, Columns: columns}
	sample := NewChunk(schema)
	sample.Version, sample.CommitTimeMS = 11, 100
	sample.SetBlock3D(0, 0, 0, values)
	form, err := encodeSectionedChunk(schema, sample, names...)
	if err != nil {
		t.Fatal(err)
	}
	form = withScaleSection(t, form, 64, 4)
	areaReply := testfixture.RespArray(":7\r\n", testfixture.RespArray(testfixture.RespArray(
		":0\r\n", ":0\r\n", ":0\r\n", testfixture.RespBulk(string(form)))))
	schemaReply := testfixture.RespMap(
		"table", testfixture.RespBulk("space"), "version", ":7\r\n", "dims", ":3\r\n",
		"columns", testfixture.RespArray(wireColumns...),
		"chunk_columns", testfixture.RespArray(), "chunk", "*3\r\n:64\r\n:64\r\n:64\r\n",
		"large", "*3\r\n:8\r\n:8\r\n:8\r\n", "options", testfixture.RespMap(),
	)
	want := "GET AREA 0 0 0 TO 0 0 0 FROM space COLUMNS " + strings.Join(names, ", ") + " WITH SCHEMA SCALE 64 USING FIRST"
	server := fakeserver.New(t, func(_ *fakeserver.Server, c net.Conn, line string) {
		switch line {
		case "HELLO 3":
			fakeserver.WriteRaw(c, fakeserver.HelloReplyWith(testfixture.RespNull, "area_scale"))
		case "DESCRIBE space":
			fakeserver.WriteRaw(c, schemaReply)
		case want:
			fakeserver.WriteRaw(c, areaReply)
		default:
			t.Errorf("unexpected request %q", line)
			fakeserver.WriteSimple(c, "unexpected")
		}
	})
	c, err := Connect(t.Context(), Options{URI: server.URI("")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	page, err := c.GetAreaPage3D(t.Context(), "space", 0, 0, 0, 0, 0, 0, AreaPageOptions3D{Unpaged: true, Scale: 64, Reduction: ReduceFirst})
	if err != nil || len(page.Chunks) != 1 {
		t.Fatal(page, err)
	}
	got := page.Chunks[0].Chunk
	if got.Width != 1 || got.Height != 1 || got.Depth != 1 || !reflect.DeepEqual(got.Block3D(0, 0, 0), values) {
		t.Fatal(got)
	}
}
