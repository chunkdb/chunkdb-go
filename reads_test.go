package chunkdb

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func areaPageHello(maxBytes int64) string {
	return helloReplyWithLimits(testfixture.RespNull, 256, maxBytes, "area_paging")
}

func areaPageWire(rows []string, more bool, after []int64) string {
	cursor := testfixture.RespNull
	if after != nil {
		axes := make([]string, len(after))
		for i, value := range after {
			axes[i] = testfixture.RespInt(value)
		}
		cursor = testfixture.RespArray(axes...)
	}
	return testfixture.RespMap("chunks", testfixture.RespArray(rows...), "more", testfixture.RespBool(more), "after", cursor)
}

func TestAreaPageCursorValidation(t *testing.T) {
	request := areaPage2D(math.MinInt64, 0, math.MinInt64+2, 0, nil, AreaPageOptions{Limit: 2})
	good := areaPageWire(nil, true, []int64{math.MinInt64 + 1, 0})
	_, more, after, err := validateAreaPage(readOne(t, good), request, 2)
	if err != nil || !more || after == nil || *after != ([3]int64{math.MinInt64 + 1, 0}) {
		t.Fatal(more, after, err)
	}
	for _, wire := range []string{
		areaPageWire(nil, true, nil), areaPageWire(nil, false, nil), areaPageWire(nil, false, []int64{math.MinInt64 + 1, 0}),
		areaPageWire(nil, true, []int64{math.MinInt64 + 2, 0}), areaPageWire(nil, true, []int64{math.MinInt64, 0, 0}),
		areaPageWire([]string{testfixture.RespArray(testfixture.RespInt(math.MinInt64+2), testfixture.RespInt(0), testfixture.RespBulk(""))}, true, []int64{math.MinInt64 + 1, 0}),
	} {
		if _, _, _, err := validateAreaPage(readOne(t, wire), request, 2); !errors.Is(err, ErrProtocol) {
			t.Fatal("invalid page accepted", wire, err)
		}
	}
	request.after = &[3]int64{math.MinInt64 + 2, 0}
	if _, _, after, err := validateAreaPage(readOne(t, areaPageWire(nil, false, nil)), request, 2); err != nil || after != nil {
		t.Fatal(after, err)
	}
	radius := int64(1)
	ball := areaPage3D(0, 0, 0, 0, 0, 0, &radius, AreaPageOptions3D{Limit: 1})
	if ball.contains([3]int64{1, 0, 1}) || ball.contains([3]int64{0, 1, 1}) || !ball.contains([3]int64{0, 0, 1}) {
		t.Fatal("ball ignored an active axis")
	}
	if _, _, _, err := validateAreaPage(readOne(t, areaPageWire(nil, true, []int64{1, 0, 1})), ball, 2); err == nil {
		t.Fatal("outside cursor accepted")
	}
	radius = math.MaxInt64
	wide := areaPage3D(math.MinInt64, 0, 0, math.MinInt64, 0, 0, &radius, AreaPageOptions3D{Limit: 1})
	if _, _, after, err := validateAreaPage(readOne(t, areaPageWire(nil, true, []int64{math.MinInt64, -math.MaxInt64, 0})), wide, 2); err != nil || after == nil {
		t.Fatal(after, err)
	}
}

func TestAreaPagesClientPoolAndTransaction(t *testing.T) {
	for _, dims := range []int{2, 3} {
		t.Run(fmt.Sprint(dims), func(t *testing.T) {
			description := modelDescription(dims, false)
			schema, err := parseSchema(readOne(t, description))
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
			server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
				switch commandOf(line) {
				case "HELLO":
					writeRaw(conn, areaPageHello(64<<20))
				case "DESCRIBE":
					writeRaw(conn, description)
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
					writeRaw(conn, testfixture.RespArray(testfixture.RespInt(7), areaPageWire([]string{testfixture.RespArray(fields...)}, more, cursor)))
				case "COMMIT":
					writeRaw(conn, testfixture.RespNull)
				default:
					writeSimple(conn, "OK")
				}
			})
			client := newTestClient(t, server, nil)
			pool, err := ConnectPool(t.Context(), PoolOptions{Options: Options{URI: server.uri("")}, MaxConnections: 1})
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
				if got := server.lastCommand(t); got != "GET AREA 0 0 TO 3 0 FROM space COLUMNS n LIMIT 2 AFTER 1 0 WITH SCHEMA" {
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
				if got := server.lastCommand(t); got != "GET AREA 0 0 0 TO 3 0 0 FROM space COLUMNS n LIMIT 2 AFTER 1 0 0 WITH SCHEMA" {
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
			before := server.commands()
			if _, err := client.GetAreaAroundPage(t.Context(), "space", 0, 0, -1, AreaPageOptions{}); err == nil {
				t.Fatal("negative radius accepted")
			}
			if _, err := client.GetAreaPage(t.Context(), "space", 0, 0, 1, 0, AreaPageOptions{Limit: 257}); err == nil {
				t.Fatal("over-limit page accepted")
			}
			if !reflect.DeepEqual(before, server.commands()) {
				t.Fatal("invalid request was sent")
			}
		})
	}
}

func TestAreaPageMissingFeatureAndReadBudget(t *testing.T) {
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, _ string) { writeSimple(conn, "PONG") }))
	client := newTestClient(t, server, nil)
	if _, err := client.GetAreaPage(t.Context(), "space", 0, 0, 0, 0, AreaPageOptions{}); err == nil || !strings.Contains(err.Error(), "area_paging") {
		t.Fatal(err)
	}
	if got := server.commands(); !reflect.DeepEqual(got, []string{"HELLO 3"}) {
		t.Fatal(got)
	}
	limited := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch commandOf(line) {
		case "HELLO":
			writeRaw(conn, areaPageHello(80))
		case "DESCRIBE":
			writeRaw(conn, modelDescription(2, false))
		case "GET AREA":
			writeRaw(conn, "*1\r\n*3\r\n:0\r\n:0\r\n$33554432\r\n")
		default:
			writeSimple(conn, "PONG")
		}
	})
	c := newTestClient(t, limited, nil)
	if _, err := c.GetArea(t.Context(), "space", 0, 0, 0, 0); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "negotiated") {
		t.Fatal("did not refuse before body", err)
	}
	if got := limited.lastCommand(t); !strings.HasPrefix(got, "GET AREA ") {
		t.Fatalf("did not read an area reply: last request was %q", got)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if limited.acceptedConns() != 2 {
		t.Fatal("poisoned stream was reused", limited.acceptedConns())
	}
}

func TestRawAreaCardinalityAdmission(t *testing.T) {
	for _, test := range []struct{ statement, header string }{
		{"GET AREA 0 0 TO 0 0 FROM after COLUMNS limit", "*2\r\n"},
		{"GET AREA-1-2 TO 0 0 FROM after COLUMNS limit", "*2\r\n"},
		{"GET AREA-1-2 TO 0 0 FROM t LIMIT 1", "%3\r\n+chunks\r\n*2\r\n"},
		{"GET AREA 0 0 TO 0 0 FROM t COLUMNS n, after WITH SCHEMA", "*2\r\n:1\r\n*2\r\n"},
		{"GET AREA 0 0 TO 0 0 FROM t LIMIT 1", "%3\r\n+chunks\r\n*2\r\n"},
		{"GET AREA 0 0 TO 0 0 FROM t COLUMNS \"limit\",\"after\" AFTER 0 0 WITH SCHEMA", "*2\r\n:1\r\n%3\r\n+chunks\r\n*2\r\n"},
		{"GET AREA -1 0TO 1 0FROM\"after\"COLUMNS\"limit\",after LIMIT 1AFTER-1 0WITH SCHEMA", "*2\r\n:1\r\n%3\r\n+chunks\r\n*2\r\n"},
		{"GET AREA-1-2 TO 0 0FROM after COLUMNS limit LIMIT 1AFTER-1-2 WITH SCHEMA", "*2\r\n:1\r\n%3\r\n+chunks\r\n*2\r\n"},
	} {
		t.Run(test.statement, func(t *testing.T) {
			server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
				if commandOf(line) == "HELLO" {
					writeRaw(conn, helloReplyWithLimits(testfixture.RespNull, 1, 64<<20, "area_paging"))
					return
				}
				if line == "BEGIN" {
					writeSimple(conn, "OK")
					return
				}
				writeRaw(conn, test.header)
			})
			client := newTestClient(t, server, nil)
			if _, err := client.Do(t.Context(), test.statement); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "cardinality") {
				t.Fatal("raw area waited for oversized array", err)
			}
			before := server.acceptedConns()
			_, err := client.Transaction(t.Context(), func(tx *Tx) error {
				tx.mu.Lock()
				defer tx.mu.Unlock()
				_, err := tx.call(t.Context(), test.statement, nil)
				return err
			})
			if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "cardinality") {
				t.Fatal("transaction raw reader bypassed cardinality", err)
			}
			if server.acceptedConns() != before+1 {
				t.Fatal("transaction reconnected after budget failure", server.acceptedConns(), before)
			}
		})
	}
}

func TestAreaAggregateDecodedCells(t *testing.T) {
	columns := make([]string, 1024)
	for i := range columns {
		columns[i] = testfixture.FakeColumn(int64(i+1), fmt.Sprintf("v%d", i), "text(1)", true, false, testfixture.RespNull)
	}
	description := strings.Replace(describeReply("space", 1, columns), testfixture.RespArray(testfixture.RespInt(2), testfixture.RespInt(2)), testfixture.RespArray(testfixture.RespInt(1024), testfixture.RespInt(1)), 1)
	form := sectionedForm{header: chunkFormHeader{schema: 1, version: 1}, sections: []chunkFormSection{{sectionPresence, make([]byte, 128)}, {sectionBlockSpans, make([]byte, 4)}}}
	full, err := serializeSectionedForm(form, math.MaxUint32)
	if err != nil {
		t.Fatal(err)
	}
	form.header.flags = chunkFormProjected
	projected, err := serializeSectionedForm(form, math.MaxUint32)
	if err != nil {
		t.Fatal(err)
	}
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch commandOf(line) {
		case "HELLO":
			writeRaw(conn, areaPageHello(64<<20))
		case "DESCRIBE":
			writeRaw(conn, description)
		case "BEGIN", "ROLLBACK":
			writeSimple(conn, "OK")
		case "COMMIT":
			writeRaw(conn, testfixture.RespNull)
		case "PING":
			writeSimple(conn, "PONG")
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
				reply = areaPageWire(rows, false, nil)
			}
			if strings.Contains(line, " WITH SCHEMA") {
				reply = testfixture.RespArray(testfixture.RespInt(1), reply)
			}
			writeRaw(conn, reply)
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
	if server.acceptedConns() != 1 {
		t.Fatal("local decode admission closed its synchronized connection", server.acceptedConns())
	}
}

func TestAreaSemanticFailureClosesConnection(t *testing.T) {
	for _, mode := range []string{"client", "pool", "transaction"} {
		for _, defect := range []string{"cursor", "envelope", "form"} {
			t.Run(mode+"/"+defect, func(t *testing.T) {
				closed := make(chan error, 1)
				var staged, applied atomic.Int64
				server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
					switch commandOf(line) {
					case "HELLO":
						writeRaw(conn, areaPageHello(64<<20))
					case "DESCRIBE":
						writeRaw(conn, modelDescription(2, false))
					case "BEGIN", "ROLLBACK":
						writeSimple(conn, "OK")
					case "SET BLOCK":
						staged.Add(1)
						writeRaw(conn, testfixture.RespNull)
					case "COMMIT":
						applied.Add(staged.Load())
						writeRaw(conn, testfixture.RespNull)
					case "GET BLOCK":
						writeRaw(conn, testfixture.RespArray(testfixture.RespInt(1)))
					case "GET AREA":
						reply := testfixture.RespArray(testfixture.RespInt(7), areaPageWire(nil, true, nil))
						if defect == "envelope" {
							reply = testfixture.RespArray(testfixture.RespInt(7))
						}
						if defect == "form" {
							reply = testfixture.RespArray(testfixture.RespInt(7), areaPageWire([]string{testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespBulk("invalid form"))}, false, nil))
						}
						writeRaw(conn, reply)
						_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
						var one [1]byte
						_, err := conn.Read(one[:])
						if errors.Is(err, io.EOF) {
							err = nil
						}
						closed <- err
					default:
						writeSimple(conn, "PONG")
					}
				})
				client := newTestClient(t, server, nil)
				var err error
				switch mode {
				case "pool":
					pool, poolErr := ConnectPool(t.Context(), PoolOptions{Options: Options{URI: server.uri("")}, MaxConnections: 1})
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
					before := server.acceptedConns()
					if err := pool.Ping(t.Context()); err != nil {
						t.Fatal(err)
					}
					if server.acceptedConns() != before+1 {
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
					for _, line := range server.commands() {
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
				before := server.acceptedConns()
				if err := client.Ping(t.Context()); err != nil {
					t.Fatal(err)
				}
				if server.acceptedConns() != before+1 {
					t.Fatal("client reused malformed socket")
				}
			})
		}
	}
}

func TestAreaSchemaRefreshKeepsConnection(t *testing.T) {
	var revision atomic.Int64
	revision.Store(7)
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch commandOf(line) {
		case "HELLO":
			writeRaw(conn, areaPageHello(64<<20))
		case "DESCRIBE":
			writeRaw(conn, strings.Replace(modelDescription(2, false), testfixture.RespBulk("version")+testfixture.RespInt(7), testfixture.RespBulk("version")+testfixture.RespInt(revision.Load()), 1))
		case "GET AREA":
			revision.Store(8)
			writeRaw(conn, testfixture.RespArray(testfixture.RespInt(8), areaPageWire(nil, false, nil)))
		default:
			writeSimple(conn, "PONG")
		}
	})
	client := newTestClient(t, server, nil)
	page, err := client.GetAreaPage(t.Context(), "space", 0, 0, 0, 0, AreaPageOptions{})
	if err != nil || page.SchemaVersion != 8 || server.acceptedConns() != 1 {
		t.Fatal(page, err, server.acceptedConns())
	}
	describes := 0
	for _, line := range server.commands() {
		if strings.HasPrefix(line, "DESCRIBE") {
			describes++
		}
	}
	if describes != 2 {
		t.Fatal("schema refresh did not run", describes)
	}
}

func TestAreaPageCompletedNullCursor(t *testing.T) {
	for _, dims := range []int{2, 3} {
		for _, around := range []bool{false, true} {
			t.Run(fmt.Sprintf("dims=%d/around=%v", dims, around), func(t *testing.T) {
				request := areaPageRequest{dims: dims, first: [3]int64{}, last: [3]int64{1, 0, 0}, limit: 2}
				if around {
					radius := uint64(1)
					request.radius = &radius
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
					if _, more, after, err := validateAreaPage(readOne(t, areaPageWire(rows, false, nil)), request, request.limit); err != nil || more || after != nil {
						t.Fatal("valid completed page", more, after, err)
					}
				}
				if _, _, _, err := validateAreaPage(readOne(t, areaPageWire([]string{row}, false, last)), request, request.limit); err == nil {
					t.Fatal("completed nonnull cursor accepted")
				}
				if _, _, _, err := validateAreaPage(readOne(t, areaPageWire([]string{row}, true, last)), request, request.limit); err == nil {
					t.Fatal("unfinished endpoint accepted")
				}
			})
		}
	}
}

func TestAreaProgressExactPrefixes(t *testing.T) {
	for _, dims := range []int{2, 3} {
		for _, ball := range []bool{false, true} {
			request := areaPageRequest{dims: dims, first: [3]int64{-1, -1, -1}, last: [3]int64{1, 1, 1}}
			if ball {
				radius := uint64(2)
				request.first, request.radius = [3]int64{}, &radius
			}
			var points [][3]int64
			for x := int64(-2); x <= 2; x++ {
				for y := int64(-2); y <= 2; y++ {
					for z := int64(-2); z <= 2; z++ {
						if dims == 2 && z != 0 {
							continue
						}
						inside := x >= -1 && x <= 1 && y >= -1 && y <= 1 && (dims == 2 || z >= -1 && z <= 1)
						if ball {
							inside = x*x+y*y+z*z <= 4
						}
						if inside {
							points = append(points, [3]int64{x, y, z})
						}
					}
				}
			}
			for start := 0; start <= len(points); start++ {
				request.after = nil
				if start != 0 {
					request.after = &points[start-1]
				}
				for limit := 1; limit <= len(points)+1; limit++ {
					for end := start; end <= len(points); end++ {
						var cursor *[3]int64
						if end != len(points) {
							cursor = &points[end]
						}
						count := end - start + 1
						if cursor == nil {
							count--
						}
						want := count <= limit
						if cursor != nil && end == len(points)-1 {
							want = false
						}
						got, err := request.validProgress(cursor, uint64(limit), nil)
						if err != nil || got != want {
							t.Fatalf("dims=%d ball=%t start=%d end=%d limit=%d: %t %v, want %t", dims, ball, start, end, limit, got, err, want)
						}
					}
				}
			}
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
	radius := uint64(2)
	for _, dims := range []int{2, 3} {
		request := areaPageRequest{dims: dims, radius: &radius}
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
	radius := uint64(2)
	request := areaPageRequest{dims: 3, radius: &radius}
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
	server := newFakeServer(t, func(_ *fakeServer, connection net.Conn, line string) {
		if commandOf(line) == "HELLO" {
			writeRaw(connection, areaPageHello(64<<20))
			return
		}
		writeRaw(connection, areaPageWire(nil, false, nil))
	})
	client := newTestClient(t, server, func(options *Options) { options.CommandTimeout = time.Hour })
	end := time.Now().Add(time.Minute)
	ctx, cancel := context.WithDeadline(t.Context(), end)
	defer cancel()
	var control *areaResponseControl
	_, err := client.call(ctx, "GET AREA 0 0 TO 0 0 FROM space LIMIT 1", nil, areaReplyOptions{knownShape: true, page: true, limit: 1, response: &control})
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
			server := newFakeServer(t, func(_ *fakeServer, connection net.Conn, line string) {
				switch commandOf(line) {
				case "HELLO":
					writeRaw(connection, areaPageHello(64<<20))
				case "GET AREA":
					writeRaw(connection, areaPageWire(nil, false, nil))
				case "PING":
					writeSimple(connection, "PONG")
				case "COMMIT":
					commits.Add(1)
					writeRaw(connection, testfixture.RespNull)
				default:
					writeSimple(connection, "OK")
				}
			})
			caught := func(caller session) error {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var control *areaResponseControl
				_, err := caller.call(ctx, "GET AREA 0 0 TO 0 0 FROM space LIMIT 1", nil, areaReplyOptions{knownShape: true, page: true, limit: 1, response: &control})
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
				prior := server.acceptedConns()
				if err := client.Ping(t.Context()); err != nil || server.acceptedConns() != prior+1 {
					t.Fatal(err, server.acceptedConns(), prior)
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
				prior := server.acceptedConns()
				if err := pool.Ping(t.Context()); err != nil || server.acceptedConns() != prior+1 {
					t.Fatal(err, server.acceptedConns(), prior)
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
	form.sections = append(form.sections, chunkFormSection{kind: sectionScale, body: body})
	out := append([]byte{}, data[:sectionedHeaderBytes]...)
	binary.LittleEndian.PutUint16(out[32:], uint16(len(form.sections)))
	offset := sectionedHeaderBytes + len(form.sections)*sectionDirectoryBytes
	for _, section := range form.sections {
		out = binary.LittleEndian.AppendUint16(out, section.kind)
		out = binary.LittleEndian.AppendUint16(out, 0)
		out = binary.LittleEndian.AppendUint32(out, uint32(offset))
		out = binary.LittleEndian.AppendUint32(out, uint32(len(section.body)))
		offset += len(section.body)
	}
	for _, section := range form.sections {
		out = append(out, section.body...)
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

func scanReply(rows string, more bool, position string, floor int64) string {
	return scanReplyAtEpoch(rows, more, position, floor, strings.Repeat("a", 32))
}

func scanReplyAtEpoch(rows string, more bool, position string, floor int64, epoch string) string {
	return testfixture.RespMap("chunks", rows, "more", testfixture.RespBool(more), "epoch", testfixture.RespBulk(epoch),
		"position", position, "retained_deletion_floor", testfixture.RespInt(floor))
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
			rows := testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(math.MinInt64), testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(41), testfixture.RespNull, testfixture.RespBool(true)),
				testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(42), testfixture.RespBulk(string(form)), testfixture.RespBulk("extension")))
			writeRaw(conn, scanReply(rows, false, testfixture.RespInt(43), 12))
		case 1:
			writeRaw(conn, scanReply(testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(0), "(18446744073709551615\r\n")), false, testfixture.RespNull, 0))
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
	base := readOne(t, scanReply(testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(4))), false, testfixture.RespInt(5), 2))
	for _, test := range []struct {
		name  string
		reply Reply
		after []int64
		data  bool
		epoch string
	}{
		{"missing frontier", replaceMapValue(base, "position", Reply{Kind: ReplyBulk, Bulk: []byte("bad")}), nil, false, ""},
		{"repeated coordinate", base, []int64{1, 2, 0}, false, ""},
		{"changed lifetime", replaceMapValue(base, "epoch", readOne(t, testfixture.RespBulk(strings.Repeat("b", 32)))), nil, false, ""},
		{"requested lifetime", base, nil, false, strings.Repeat("b", 32)},
		{"lost history", replaceMapValue(base, "retained_deletion_floor", readOne(t, testfixture.RespInt(4))), nil, false, ""},
		{"nonadvancing revision", replaceMapValue(base, "chunks", readOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(3))))), nil, false, ""},
		{"empty more", replaceMapValue(replaceMapValue(base, "chunks", readOne(t, testfixture.RespArray())), "more", readOne(t, testfixture.RespBool(true))), nil, false, ""},
		{"wrong arity", replaceMapValue(base, "chunks", readOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(4))))), nil, false, ""},
		{"ordinary tombstone", replaceMapValue(base, "chunks", readOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(0), testfixture.RespInt(4), testfixture.RespNull)))), nil, true, ""},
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
		frame := scanReply(rows, tc.more, testfixture.RespInt(5), 0)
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
		writeRaw(conn, scanReply(testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(1), testfixture.RespInt(7)),
			testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(2), testfixture.RespInt(8))), false, testfixture.RespInt(8), 0))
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
					writeRaw(conn, scanReply(testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(1))), true, testfixture.RespInt(1), 0))
				case "SCAN CHUNKS FROM space AFTER 0 0 LIMIT 1":
					advanced.Store(true)
					rows := testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(tc.nextX), testfixture.RespInt(0), testfixture.RespInt(2)))
					writeRaw(conn, scanReplyAtEpoch(rows, false, testfixture.RespInt(2), 0, tc.nextEpoch))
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
					rows := testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(4), testfixture.RespInt(5), testfixture.RespInt(7), testfixture.RespBulk("extension")))
					writeRaw(conn, scanReplyAtEpoch(rows, false, testfixture.RespInt(7), 0, newEpoch))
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

func TestFoundationUnknownColumnAndExtendedRows(t *testing.T) {
	schema, err := parseSchema(readOne(t, describeReply("world", 1, []string{
		testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(7)), testfixture.FakeColumn(2, "future", "decimal(20)", false, false, testfixture.RespBulk("123.40")), testfixture.FakeColumn(3, "flag", "bool", false, false, testfixture.RespBool(true)),
	})))
	if err != nil {
		t.Fatal(err)
	}
	if schema.Columns[1].Type.String() != "decimal(20)" || string(schema.Columns[1].Default.([]byte)) != "123.40" {
		t.Fatal(schema)
	}
	row, err := decodeWatchRow(schema.Columns, readOne(t, testfixture.RespArray(testfixture.RespInt(8), testfixture.RespBulk("999.99"), testfixture.RespBool(false), testfixture.RespMap("extra", testfixture.RespNull))))
	if err != nil || row["id"] != uint64(8) || string(row["future"].([]byte)) != "999.99" || row["flag"] != false {
		t.Fatal(row, err)
	}
	if _, err := decodeWatchRow(schema.Columns, readOne(t, testfixture.RespArray(testfixture.RespInt(8), testfixture.RespInt(9), testfixture.RespBool(false)))); !errors.Is(err, ErrProtocol) {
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
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, statement string) {
		switch {
		case strings.HasPrefix(statement, "DESCRIBE"):
			writeRaw(conn, describeReply("world", 1, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0))}))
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
				writeRaw(conn, testfixture.RespArray(v, testfixture.RespInt(1), row, testfixture.RespNull))
			case version:
				writeRaw(conn, testfixture.RespArray(v, row, testfixture.RespNull))
			case schema:
				writeRaw(conn, testfixture.RespArray(testfixture.RespInt(1), row, testfixture.RespNull))
			default:
				writeRaw(conn, row)
			}
		case strings.HasPrefix(statement, "GET AREA"):
			writeRaw(conn, testfixture.RespArray(testfixture.RespInt(1), testfixture.RespArray(), testfixture.RespMap("future", testfixture.RespNull)))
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
		if _, _, err := parseBlockEnvelope(readOne(t, wire), ReadOptions{true, true}); !errors.Is(err, ErrProtocol) {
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
	r := readOne(t, describeReply("world", 1, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0))}))
	for _, wire := range []string{testfixture.RespNull, testfixture.RespInt(0), "(18446744073709551615\r\n"} {
		schema, err := parseSchema(replaceMapValue(r, "revision", readOne(t, wire)))
		if err != nil {
			t.Fatal(err)
		}
		if wire == testfixture.RespNull {
			if schema.Revision != nil {
				t.Fatal("unknown frontier became numeric", schema.Revision)
			}
		} else {
			expected, _ := readOne(t, wire).Uint64()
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
		if _, err := parseSchema(replaceMapValue(r, "revision", readOne(t, wire))); !errors.Is(err, ErrProtocol) {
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

func TestFoundationStatusMetadata(t *testing.T) {
	wire := testfixture.RespMap("directory", featureStatusReply(""), "tables", testfixture.RespArray(featureStatusReply("world")), "activation_pending", testfixture.RespBool(true), "future_root", testfixture.RespArray(testfixture.RespNull))
	server := newFakeServer(t, respondWith(wire))
	c := newTestClient(t, server, nil)
	got, err := c.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !got.ActivationPending || got.Directory.Compat != math.MaxUint64 || got.Directory.Enabled[1] != "future_storage" || got.Tables[0].Name != "world" || got.Tables[0].ReadOnlyCompat != 2 || got.Fields["future_root"].Kind != ReplyArray || got.Directory.Fields["future"].Kind != ReplyMap {
		t.Fatal(got)
	}
	pool, err := NewPool(PoolOptions{Options: Options{URI: server.uri("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Status(t.Context()); err != nil {
		t.Fatal(err)
	}
	r := readOne(t, wire)
	for _, key := range []string{"directory", "tables", "activation_pending"} {
		if _, err := parseStatus(replaceMapValue(r, key, Reply{Kind: ReplyNull})); !errors.Is(err, ErrProtocol) {
			t.Fatal(key, err)
		}
	}
	directory, _ := r.Lookup("directory")
	for _, key := range []string{"compat", "ro_compat", "incompat"} {
		for _, invalid := range []string{testfixture.RespInt(-1), "(18446744073709551616\r\n", testfixture.RespBulk("1")} {
			if _, err := parseStatus(replaceMapValue(r, "directory", replaceMapValue(directory, key, readOne(t, invalid)))); !errors.Is(err, ErrProtocol) {
				t.Fatal(key, invalid, err)
			}
		}
	}
	if _, err := parseFeatureStatus(replaceMapValue(directory, "enabled", readOne(t, testfixture.RespArray(testfixture.RespInt(1))))); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func slotFiltersReply() string {
	return testfixture.RespMap("area", testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(-2), testfixture.RespInt(-3), testfixture.RespInt(4), testfixture.RespInt(5), testfixture.RespInt(6)), "columns", testfixture.RespArray(testfixture.RespBulk("renamed"), testfixture.RespNull), "column_ids", testfixture.RespArray(testfixture.RespInt(7), "(18446744073709551615\r\n"), "no_before", testfixture.RespBool(true), "chunks", testfixture.RespBool(true), "future", testfixture.RespArray(testfixture.RespNull))
}

func TestFoundationPersistedSlotMetadata(t *testing.T) {
	slot := testfixture.RespMap("table", testfixture.RespBulk("world"), "name", testfixture.RespBulk("consumer"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch), "acked", testfixture.RespInt(12), "retained_bytes", testfixture.RespInt(50), "lost", testfixture.RespBool(true), "filters", slotFiltersReply(), "lost_reason", testfixture.RespBulk("future_loss"), "future", testfixture.RespMap())
	server := newFakeServer(t, respondWith(testfixture.RespArray(slot)))
	c := newTestClient(t, server, nil)
	slots, err := c.Slots(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	got := slots[0]
	if got.LostReason == nil || *got.LostReason != "future_loss" || len(got.Filters.Area) != 6 || *got.Filters.Columns[0] != "renamed" || got.Filters.Columns[1] != nil || got.Filters.ColumnIDs[1] != math.MaxUint64 || !got.Filters.Chunks || !got.Filters.NoBefore || got.Fields["future"].Kind != ReplyMap {
		t.Fatal(got)
	}
	r := readOne(t, slotFiltersReply())
	for key, value := range map[string]string{"area": testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(3)), "columns": testfixture.RespNull, "column_ids": testfixture.RespArray(testfixture.RespInt(7)), "no_before": testfixture.RespNull, "chunks": testfixture.RespInt(1)} {
		if _, err := parseSlotFilters(replaceMapValue(r, key, readOne(t, value))); !errors.Is(err, ErrProtocol) {
			t.Fatal(key, err)
		}
	}
	noProjection := replaceMapValue(replaceMapValue(replaceMapValue(r, "area", Reply{Kind: ReplyNull}), "columns", Reply{Kind: ReplyNull}), "column_ids", Reply{Kind: ReplyNull})
	filters, err := parseSlotFilters(noProjection)
	if err != nil || filters.Columns != nil || filters.ColumnIDs != nil || filters.Area != nil {
		t.Fatal(filters, err)
	}
}

func TestFoundationChunksApplicationDeliveryAck(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	c, err := NewClient(Options{})
	if err != nil {
		t.Fatal(err)
	}
	w := &Watch{client: c, slot: "consumer", start: Position{testfixture.WatchEpoch, 10}, delivered: Position{testfixture.WatchEpoch, 10}, schemas: map[watchSchemaKey][]Column{{testfixture.WatchEpoch, 1}: {{ID: 1, Name: "id", Type: TypeUint(8)}}}, pushes: make(chan Reply, 5), closing: make(chan struct{}), done: make(chan struct{}), nextGate: make(chan struct{}, 1), controlGate: make(chan struct{}, 1)}
	w.ackContext, w.ackCancel = context.WithCancel(context.Background())
	defer w.ackCancel()
	w.conn = &conn{client: c, netConn: left, writer: bufio.NewWriter(left), writeTurn: make(chan struct{}, 1)}
	frames := []string{
		testfixture.Push(testfixture.RespBulk("chunks"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(1), testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(11), testfixture.RespBulk("form"), testfixture.RespNull)), testfixture.RespNull, testfixture.RespNull, testfixture.RespNull),
		testfixture.Push(testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespArray(), testfixture.RespNull),
		foundationSchemaPush(2),
		testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(14), testfixture.RespNull, testfixture.RespNull),
		testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(15)),
	}
	for _, frame := range frames {
		w.pushes <- readOne(t, frame)
	}
	if len(w.pushes) != 5 {
		t.Fatal("fixture did not queue decoded events")
	}
	if err := w.Ack(t.Context(), 11); !errors.Is(err, ErrProtocol) {
		t.Fatal("queued CHUNKS advanced ACK", err)
	}
	if _, ok := nextWatch(t, w).(*ChunksEvent); !ok {
		t.Fatal("expected chunks")
	}
	lines := make(chan string, 2)
	go func() {
		reader := bufio.NewReader(right)
		for range 2 {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			lines <- line
		}
	}()
	if err := w.Ack(t.Context(), 11); err != nil {
		t.Fatal(err)
	}
	select {
	case line := <-lines:
		if line != "ACK 11\r\n" {
			t.Fatal(line)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("delivered CHUNKS ACK not received")
	}
	if _, ok := nextWatch(t, w).(*CatalogEvent); !ok {
		t.Fatal("catalog")
	}
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrProtocol) {
		t.Fatal("reserved catalog advanced ACK", err)
	}
	if _, ok := nextWatch(t, w).(*SchemaEvent); !ok {
		t.Fatal("schema")
	}
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrProtocol) {
		t.Fatal("schema advanced ACK", err)
	}
	if _, ok := nextWatch(t, w).(*ResyncEvent); !ok {
		t.Fatal("resync")
	}
	if err := w.Ack(t.Context(), 14); !errors.Is(err, ErrProtocol) {
		t.Fatal("resync advanced ACK", err)
	}
	nextWatch(t, w)
	if err := w.Ack(t.Context(), 15); err != nil {
		t.Fatal(err)
	}
	select {
	case line := <-lines:
		if line != "ACK 15\r\n" {
			t.Fatal(line)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("delivered progress ACK not received")
	}
}

func TestFoundationExplicitTableSelection(t *testing.T) {
	server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, statement string) {
		if statement == "BEGIN" || statement == "ROLLBACK" {
			writeSimple(conn, "OK")
			return
		}
		genericHandler(s, conn, statement)
	}))
	c, err := NewClient(Options{URI: server.uri("")})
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
	pool, err := NewPool(PoolOptions{Options: Options{URI: server.uri("")}, MaxConnections: 1})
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
	if len(server.commands()) != 0 {
		t.Fatal("unselected helpers dialed server", server.commands())
	}
	_, err = c.Transaction(t.Context(), func(tx *Tx) error { _, err := tx.GetBlock(t.Context(), "", 0, 0); return err })
	if !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	for _, statement := range server.commands() {
		if strings.Contains(statement, "default") || strings.HasPrefix(statement, "GET") || strings.HasPrefix(statement, "DESCRIBE") {
			t.Fatal("unselected transaction sent data request", server.commands())
		}
	}
	selected, err := NewClient(Options{URI: server.uri("") + "default"})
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
	if server.lastCommand(t) != "DELETE BLOCK 0 0 FROM default" {
		t.Fatal(server.commands())
	}
}

func TestDescribeGeometryLimits(t *testing.T) {
	r := readOne(t, describeReply("world", 1, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespInt(0))}))
	// A chunk side is at most 4096 blocks, 1048576 blocks in all; a large side is at most 1000000 chunks.
	for key, largest := range map[string][2]int64{"chunk": {4096, 256}, "large": {1000000, 1000000}} {
		reply := replaceMapValue(r, key, readOne(t, testfixture.RespArray(testfixture.RespInt(largest[0]), testfixture.RespInt(largest[1]))))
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
			bad := replaceMapValue(r, key, readOne(t, testfixture.RespArray(testfixture.RespInt(pair[0]), testfixture.RespInt(pair[1]))))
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
		{ChunkSelector{Around: &Around{0, 0, 2}}, false, "AGGREGATE AREA AROUND 0 0 RADIUS 2 FROM t COUNT(*), SUM(h)"},
		{ChunkSelector{Around3D: &Around3D{0, 0, 1, 2}}, true, "AGGREGATE AREA AROUND 0 0 1 RADIUS 2 FROM t COUNT(*), SUM(h) BY CHUNK"},
	} {
		got, err := aggregateStatement("t", tc.selector, []AggregateFunction{CountAll(), SumOf("h")}, nil, tc.byChunk)
		if err != nil || got != tc.want {
			t.Fatalf("got %q, %v; want %q", got, err, tc.want)
		}
	}
	got, _ := aggregateStatement("t", ChunkSelector{Chunk: &ChunkCoord{}}, []AggregateFunction{MinOf("a"), MaxOf("b"), AvgOf("c")}, nil, false)
	if got != "AGGREGATE CHUNK 0 0 FROM t MIN(a), MAX(b), AVG(c)" {
		t.Fatal(got)
	}
	for _, bad := range []struct {
		selector  ChunkSelector
		functions []AggregateFunction
	}{
		{ChunkSelector{}, []AggregateFunction{CountAll()}},
		{ChunkSelector{Chunk: &ChunkCoord{}, Area: &Area{}}, []AggregateFunction{CountAll()}},
		{ChunkSelector{Around: &Around{0, 0, -1}}, []AggregateFunction{CountAll()}},
		{ChunkSelector{Chunk: &ChunkCoord{}}, nil},
		{ChunkSelector{Chunk: &ChunkCoord{}}, []AggregateFunction{{Op: AggregateCount, Column: "h"}}},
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
	reply := readOne(t, testfixture.RespMap("count(*)", testfixture.RespInt(3), "sum(u)", "(36893488147419103230\r\n",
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
	reply := readOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(-1), testfixture.RespInt(2), "(-9223372036854775809\r\n"),
		testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0), testfixture.RespInt(1), testfixture.RespNull)))
	rows, err := parseAggregateRows(reply, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	want := []AggregateRow{{CX: 0, CY: -1, Values: []any{int64(2), huge}}, {CX: 1, Values: []any{int64(1), nil}}}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("%+v", rows)
	}
	rows, err = parseAggregateRows(readOne(t, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(2), testfixture.RespInt(3), testfixture.RespInt(4)))), 3, 1)
	if err != nil || rows[0].CX != 1 || rows[0].CY != 2 || rows[0].CZ != 3 || rows[0].Values[0] != int64(4) {
		t.Fatalf("%+v %v", rows, err)
	}
	for _, bad := range []Reply{mapReply(), row(row(intReply(0))), row(row(bulkReply("x"), intReply(0), intReply(1)))} {
		if _, err := parseAggregateRows(bad, 2, 1); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%+v: %v", bad, err)
		}
	}
}

func TestSelectionStatementsAndFilteredPageReplies(t *testing.T) {
	server := newFakeServer(t, func(_ *fakeServer, conn net.Conn, line string) {
		switch commandOf(line) {
		case "HELLO":
			writeRaw(conn, helloReplyWith(testfixture.RespNull, "area_paging", "scan_area", "block_selection"))
		case "DESCRIBE":
			writeRaw(conn, modelDescription(2, false))
		case "SCAN CHUNKS":
			if strings.Contains(line, "BLOCKS") {
				writeRaw(conn, testfixture.RespMap("chunks", testfixture.RespArray(), "more", testfixture.RespBool(true),
					"epoch", testfixture.RespBulk(strings.Repeat("a", 32)), "position", testfixture.RespInt(9),
					"retained_deletion_floor", testfixture.RespInt(0), "after", testfixture.RespArray(testfixture.RespInt(-1), testfixture.RespInt(0))))
			} else {
				writeRaw(conn, scanReply(testfixture.RespArray(), false, testfixture.RespInt(9), 0))
			}
		case "GET AREA", "GET BLOCKS":
			writeRaw(conn, testfixture.RespArray(testfixture.RespInt(7), areaPageWire(nil, true, []int64{-1, 0})))
		case "AGGREGATE":
			writeRaw(conn, testfixture.RespMap("count(*)", testfixture.RespInt(1)))
		}
	})
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	bounds := BlockRange{-1, 0, 0, 0}
	for _, test := range []struct {
		selector ChunkSelector
		clause   string
	}{
		{ChunkSelector{Area: &Area{-1, 0, 0, 0}}, "AREA -1 0 TO 0 0"},
		{ChunkSelector{Around: &Around{-1, 0, 1}}, "AREA AROUND -1 0 RADIUS 1"},
		{ChunkSelector{Blocks: &bounds}, "BLOCKS -1 0 TO 0 0"},
	} {
		page, err := c.ScanChunksWithOptions(ctx, "space", ScanOptions{Selector: &test.selector, Limit: 1})
		if err != nil || server.lastCommand(t) != "SCAN CHUNKS FROM space "+test.clause+" LIMIT 1" {
			t.Fatal(page, err, server.lastCommand(t))
		}
		if test.selector.Blocks != nil && (!page.More || page.After == nil || *page.After != (ChunkCoord{-1, 0}) || len(page.Chunks) != 0) {
			t.Fatal(page)
		}
	}
	options := AreaPageOptions{Limit: 1, Where: Where("n > $1", Arg{"n", 1})}
	checkPage := func(page AreaPage, err error) {
		t.Helper()
		if err != nil || !page.More || page.After == nil || *page.After != (ChunkCoord{-1, 0}) || len(page.Chunks) != 0 {
			t.Fatal(page, err)
		}
	}
	checkPage(c.GetBlocksPage(ctx, "space", bounds, options, "n"))
	if got := server.lastCommand(t); got != "GET BLOCKS -1 0 TO 0 0 FROM space COLUMNS n LIMIT 1 WITH SCHEMA WHERE n > $1" {
		t.Fatal(got)
	}
	checkPage(c.GetAreaPage(ctx, "space", -1, 0, 0, 0, options, "n"))
	if got := server.lastCommand(t); got != "GET AREA -1 0 TO 0 0 FROM space COLUMNS n LIMIT 1 WITH SCHEMA WHERE n > $1" {
		t.Fatal(got)
	}
	result, err := c.Aggregate(ctx, "space", ChunkSelector{Blocks: &bounds}, CountAll())
	if err != nil || len(result.Values) != 1 || result.Values[0] != int64(1) || server.lastCommand(t) != "AGGREGATE BLOCKS -1 0 TO 0 0 FROM space COUNT(*)" {
		t.Fatal(result, err, server.lastCommand(t))
	}
}
