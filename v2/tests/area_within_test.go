package chunkdb_test

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

// withinServer describes a table of dims axes and answers the statements that
// take a round area.
func withinServer(t *testing.T, dims int, features ...string) *fakeserver.Server {
	t.Helper()
	return fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch command := routing.Command(line); command {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, features...))
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, testfixture.ModelDescription(dims, false))
		case "BEGIN", "ROLLBACK":
			fakeserver.WriteSimple(conn, "OK")
		case "EXPLAIN":
			fakeserver.WriteRaw(conn, planReply())
		case "GET AREA":
			page := testfixture.AreaPageWire(nil, false, nil)
			if !strings.Contains(line, " LIMIT ") {
				page = testfixture.RespArray()
			}
			fakeserver.WriteRaw(conn, testfixture.RespArray(testfixture.RespInt(7), page))
		case "SCAN CHUNKS":
			fakeserver.WriteRaw(conn, testfixture.ScanReply(testfixture.RespArray(), false, testfixture.RespInt(9), 0))
		case "AGGREGATE":
			fakeserver.WriteRaw(conn, testfixture.RespMap("count(*)", testfixture.RespInt(1)))
		case "CHECK TABLE":
			fakeserver.WriteRaw(conn, testfixture.RespMap("chunks", testfixture.RespInt(1), "damaged", testfixture.RespArray()))
		default:
			fakeserver.WriteRaw(conn, areaResult(0, 0, testfixture.RespArray()))
		}
	})
}

var withinFeatures = []string{"area_within", "area_paging", "area_writes", "area_copy", "explain"}

type withinCase struct {
	dims int
	run  func(context.Context, *Client) error
	want string
}

func withinCases() []withinCase {
	ball := ChunkSelector{Around: &Around{CX: 1, CY: 2, Radius: 3, Within: &Area{CX0: -1, CY0: 0, CX1: 1, CY1: 9}}}
	ball3D := ChunkSelector{Around3D: &Around3D{Radius: 2, Within: &Area3D{CZ0: 1, CX1: 1, CY1: 1, CZ1: 4}}}
	page := AreaPageOptions{Limit: 100, After: &ChunkCoord{CX: -5, CY: 7}, Within: ball.Around.Within}
	const text, text3D = "AREA AROUND 1 2 RADIUS 3 WITHIN -1 0 TO 1 9", "AREA AROUND 0 0 0 RADIUS 2 WITHIN 0 0 1 TO 1 1 4"
	return []withinCase{
		{2, func(ctx context.Context, c *Client) error {
			_, err := c.GetAreaAroundPage(ctx, "space", 1, 2, 3, page)
			return err
		}, "GET " + text + " FROM space COLUMNS n LIMIT 100 AFTER -5 7 WITH SCHEMA"},
		{2, func(ctx context.Context, c *Client) error {
			_, err := c.GetAreaAroundPage(ctx, "space", 1, 2, 3, AreaPageOptions{Unpaged: true, Within: page.Within})
			return err
		}, "GET " + text + " FROM space COLUMNS n WITH SCHEMA"},
		{3, func(ctx context.Context, c *Client) error {
			_, err := c.GetAreaAroundPage3D(ctx, "space", 0, 0, 0, 2, AreaPageOptions3D{Limit: 100, Within: ball3D.Around3D.Within})
			return err
		}, "GET " + text3D + " FROM space COLUMNS n LIMIT 100 WITH SCHEMA"},
		{2, func(ctx context.Context, c *Client) error {
			_, err := c.ScanChunksWithOptions(ctx, "space", ScanOptions{Selector: &ball, Limit: 4})
			return err
		}, "SCAN CHUNKS FROM space " + text + " LIMIT 4"},
		{3, func(ctx context.Context, c *Client) error {
			_, err := c.ScanChunks3DWithOptions(ctx, "space", ScanOptions3D{Selector: &ball3D})
			return err
		}, "SCAN CHUNKS FROM space " + text3D},
		{2, func(ctx context.Context, c *Client) error {
			_, err := c.Aggregate(ctx, "space", ball, CountAll())
			return err
		}, "AGGREGATE " + text + " FROM space COUNT(*)"},
		{2, func(ctx context.Context, c *Client) error {
			_, err := c.SetArea(ctx, "space", ball, Record{"n": 5}, AreaWriteOptions{})
			return err
		}, "SET " + text + " IN space n = $1"},
		{3, func(ctx context.Context, c *Client) error {
			_, err := c.DeleteArea(ctx, "space", ball3D, AreaWriteOptions{})
			return err
		}, "DELETE " + text3D + " FROM space"},
		{2, func(ctx context.Context, c *Client) error {
			_, err := c.CopyArea(ctx, "plans", "space", ball, BlockPoint3D{X: 4}, AreaCopyOptions{})
			return err
		}, "COPY " + text + " FROM plans INTO space AT 4 0"},
		{3, func(ctx context.Context, c *Client) error {
			_, err := c.MoveArea(ctx, "space", ball3D, BlockPoint3D{Z: 4}, AreaCopyOptions{})
			return err
		}, "MOVE " + text3D + " IN space AT 0 0 4"},
		{2, func(ctx context.Context, c *Client) error {
			_, err := c.CheckTable(ctx, "space", ball)
			return err
		}, "CHECK TABLE space " + text},
		{2, func(ctx context.Context, c *Client) error {
			_, err := c.Explain(ctx, ReadAreaAroundPage("space", 1, 2, 3, page))
			return err
		}, "EXPLAIN GET " + text + " FROM space COLUMNS n LIMIT 100 AFTER -5 7 WITH SCHEMA"},
		{3, func(ctx context.Context, c *Client) error {
			_, err := c.Explain(ctx, ReadAggregate("space", ball3D, nil, CountAll()))
			return err
		}, "EXPLAIN AGGREGATE " + text3D + " FROM space COUNT(*)"},
	}
}

func TestAreaWithinStatements(t *testing.T) {
	for _, tc := range withinCases() {
		t.Run(tc.want, func(t *testing.T) {
			server := withinServer(t, tc.dims, withinFeatures...)
			if err := tc.run(t.Context(), newTestClient(t, server, nil)); err != nil {
				t.Fatal(err)
			}
			if got := server.LastCommand(t); got != tc.want {
				t.Fatalf("got  %s\nwant %s", got, tc.want)
			}
			older := withinServer(t, tc.dims, withinFeatures[1:]...)
			if err := tc.run(t.Context(), newTestClient(t, older, nil)); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "does not support area_within") {
				t.Fatal(err)
			}
			if slices.ContainsFunc(older.Commands(), func(line string) bool { return strings.Contains(line, "WITHIN") }) {
				t.Fatal("sent", older.Commands())
			}
		})
	}
}

func TestAreaWithinInPoolAndTransaction(t *testing.T) {
	server := withinServer(t, 2, withinFeatures...)
	box := Area{CX1: 1, CY1: 1}
	options := AreaPageOptions{Limit: 3, Within: &box}
	const want = "GET AREA AROUND 0 0 RADIUS 1 WITHIN 0 0 TO 1 1 FROM space COLUMNS n LIMIT 3 WITH SCHEMA"
	if _, err := newTestPool(t, server, nil).GetAreaAroundPage(t.Context(), "space", 0, 0, 1, options); err != nil || server.LastCommand(t) != want {
		t.Fatal(err, server.LastCommand(t))
	}
	stop := errors.New("stop")
	if _, err := newTestClient(t, server, nil).Transaction(t.Context(), func(tx *Tx) error {
		if _, err := tx.GetAreaAroundPage(t.Context(), "space", 0, 0, 1, options); err != nil || server.LastCommand(t) != want {
			t.Error(err, server.LastCommand(t))
		}
		return stop
	}); !errors.Is(err, stop) {
		t.Fatal(err)
	}
}

func TestAreaWithinRejectsWrongBoxes(t *testing.T) {
	server := withinServer(t, 2, withinFeatures...)
	c := newTestClient(t, server, nil)
	reversed := &Area{CX0: 1}
	for name, run := range map[string]func() error{
		"reversed page box": func() error {
			_, err := c.GetAreaAroundPage(t.Context(), "space", 0, 0, 1, AreaPageOptions{Within: reversed})
			return err
		},
		"reversed selector box": func() error {
			_, err := c.DeleteArea(t.Context(), "space", ChunkSelector{Around: &Around{Radius: 1, Within: reversed}}, AreaWriteOptions{})
			return err
		},
		"box without a ball": func() error {
			_, err := c.GetAreaPage(t.Context(), "space", 0, 0, 1, 1, AreaPageOptions{Within: &Area{}})
			return err
		},
		"block range": func() error {
			_, err := c.GetBlocksPage(t.Context(), "space", BlockRange{}, AreaPageOptions{Within: &Area{}})
			return err
		},
	} {
		if err := run(); !errors.Is(err, ErrProtocol) {
			t.Error(name, err)
		}
	}
	if got := server.Commands(); len(got) != 1 {
		t.Fatal("sent", got)
	}
}
