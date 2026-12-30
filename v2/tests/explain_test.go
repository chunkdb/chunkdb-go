package chunkdb_test

import (
	"context"
	"errors"
	"math/big"
	"net"
	"reflect"
	"strings"
	"testing"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func indexRange(low, high string, includeLow, includeHigh bool) string {
	return testfixture.RespMap("low", low, "include_low", testfixture.RespBool(includeLow),
		"high", high, "include_high", testfixture.RespBool(includeHigh), "future", testfixture.RespArray())
}

// planReply is a complete plan. Pairs replace its fields or add new ones; an
// empty value drops a field.
func planReply(pairs ...string) string {
	fields := []string{
		"statement", testfixture.RespBulk("GET BLOCKS"), "table", testfixture.RespBulk("space"),
		"access", testfixture.RespBulk("scan"), "index", testfixture.RespNull, "residual", testfixture.RespNull,
		"reason", testfixture.RespBulk("no_condition"), "detail", testfixture.RespBulk("no condition"),
		"allow_scan", testfixture.RespBulk("not_needed"), "refused", testfixture.RespBool(false),
	}
	for i := 0; i < len(pairs); i += 2 {
		at := 0
		for at < len(fields) && fields[at] != pairs[i] {
			at += 2
		}
		switch {
		case at == len(fields):
			fields = append(fields, pairs[i], pairs[i+1])
		case pairs[i+1] == "":
			fields = append(fields[:at], fields[at+2:]...)
		default:
			fields[at+1] = pairs[i+1]
		}
	}
	return testfixture.RespMap(fields...)
}

// newExplainServer describes a table of dims axes, answers EXPLAIN with
// reply, and refuses the reads themselves.
func newExplainServer(t *testing.T, dims int, reply string, features ...string) *fakeserver.Server {
	t.Helper()
	return fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch routing.Command(line) {
		case "HELLO":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, features...))
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, testfixture.ModelDescription(dims, false))
		case "BEGIN", "ROLLBACK":
			fakeserver.WriteSimple(conn, "OK")
		case "COMMIT":
			fakeserver.WriteRaw(conn, testfixture.RespNull)
		case "EXPLAIN":
			fakeserver.WriteRaw(conn, reply)
		default:
			fakeserver.WriteServerError(conn, "ERR NO_TABLE the test runs no reads")
		}
	})
}

var explainFeatures = []string{"explain", "area_paging", "block_selection", "block_value_lookup", "area_scale"}

func TestExplainSendsTheStatementOfTheRead(t *testing.T) {
	where := Where("n > $1", Arg{Column: "n", Value: 3})
	since := uint64(4)
	page := AreaPageOptions{Limit: 8, After: &ChunkCoord{CX: 1, CY: 1}, Where: where}
	page3D := AreaPageOptions3D{Unpaged: true, Scale: 2, Reduction: ReduceMax}
	blocks := page
	blocks.AllowScan = true
	lookup := BlockLookupOptions{Limit: 5, After: "cursor", AllowScan: true}
	area := ChunkSelector{Area: &Area{CX1: 2, CY1: 2}}
	ball := ChunkSelector{Around3D: &Around3D{Radius: 1}}
	frame := [][]byte{{3, 0, 0, 0, 0, 0, 0, 0}}
	for _, tc := range []struct {
		name string
		dims int
		spec ReadSpec
		read func(context.Context, *Client) error
		want string
	}{
		{"blocks by value", 2, ReadBlocksWhere("space", where, lookup, "n"), func(ctx context.Context, c *Client) error {
			_, err := c.GetBlocksWhere(ctx, "space", where, lookup, "n")
			return err
		}, "GET BLOCKS FROM space WHERE n > $1 COLUMNS n LIMIT 5 AFTER 'cursor' ALLOW SCAN"},
		{"blocks by raw value", 2, ReadBlocksWhereRaw("space", "n > $1", frame, BlockLookupOptions{}), func(ctx context.Context, c *Client) error {
			_, err := c.GetBlocksWhereRaw(ctx, "space", "n > $1", frame, BlockLookupOptions{})
			return err
		}, "GET BLOCKS FROM space WHERE n > $1"},
		{"blocks by range", 2, ReadBlocksPage("space", BlockRange{X1: 9, Y1: 9}, blocks, "n"), func(ctx context.Context, c *Client) error {
			_, err := c.GetBlocksPage(ctx, "space", BlockRange{X1: 9, Y1: 9}, blocks, "n")
			return err
		}, "GET BLOCKS 0 0 TO 9 9 FROM space COLUMNS n LIMIT 8 AFTER 1 1 WITH SCHEMA WHERE n > $1 ALLOW SCAN"},
		{"blocks by box", 3, ReadBlocksPage3D("space", BlockRange3D{X1: 9, Y1: 9, Z1: 9}, page3D), func(ctx context.Context, c *Client) error {
			_, err := c.GetBlocksPage3D(ctx, "space", BlockRange3D{X1: 9, Y1: 9, Z1: 9}, page3D)
			return err
		}, "GET BLOCKS 0 0 0 TO 9 9 9 FROM space COLUMNS n WITH SCHEMA SCALE 2 USING MAX"},
		{"area", 2, ReadAreaPage("space", 0, 0, 3, 3, page), func(ctx context.Context, c *Client) error {
			_, err := c.GetAreaPage(ctx, "space", 0, 0, 3, 3, page)
			return err
		}, "GET AREA 0 0 TO 3 3 FROM space COLUMNS n LIMIT 8 AFTER 1 1 WITH SCHEMA WHERE n > $1"},
		{"area 3D", 3, ReadAreaPage3D("space", 0, 0, 0, 3, 3, 3, page3D), func(ctx context.Context, c *Client) error {
			_, err := c.GetAreaPage3D(ctx, "space", 0, 0, 0, 3, 3, 3, page3D)
			return err
		}, "GET AREA 0 0 0 TO 3 3 3 FROM space COLUMNS n WITH SCHEMA SCALE 2 USING MAX"},
		{"disc", 2, ReadAreaAroundPage("space", 1, 1, 2, page), func(ctx context.Context, c *Client) error {
			_, err := c.GetAreaAroundPage(ctx, "space", 1, 1, 2, page)
			return err
		}, "GET AREA AROUND 1 1 RADIUS 2 FROM space COLUMNS n LIMIT 8 AFTER 1 1 WITH SCHEMA WHERE n > $1"},
		{"ball", 3, ReadAreaAroundPage3D("space", 1, 1, 1, 2, page3D), func(ctx context.Context, c *Client) error {
			_, err := c.GetAreaAroundPage3D(ctx, "space", 1, 1, 1, 2, page3D)
			return err
		}, "GET AREA AROUND 1 1 1 RADIUS 2 FROM space COLUMNS n WITH SCHEMA SCALE 2 USING MAX"},
		{"scan", 2, ReadChunkScan("space", ScanOptions{Selector: &area, Limit: 7, Since: &since, Where: where, WithData: true}), func(ctx context.Context, c *Client) error {
			_, err := c.ScanChunksWithOptions(ctx, "space", ScanOptions{Selector: &area, Limit: 7, Since: &since, Where: where, WithData: true})
			return err
		}, "SCAN CHUNKS FROM space AREA 0 0 TO 2 2 SINCE 4 LIMIT 7 WHERE n > $1 WITH DATA"},
		{"scan 3D", 3, ReadChunkScan3D("space", ScanOptions3D{After: &ChunkCoord3D{CZ: 1}}), func(ctx context.Context, c *Client) error {
			_, err := c.ScanChunks3DWithOptions(ctx, "space", ScanOptions3D{After: &ChunkCoord3D{CZ: 1}})
			return err
		}, "SCAN CHUNKS FROM space AFTER 0 0 1"},
		{"aggregate", 2, ReadAggregate("space", area, where, CountAll(), SumOf("n")), func(ctx context.Context, c *Client) error {
			_, err := c.AggregateWhere(ctx, "space", area, where, CountAll(), SumOf("n"))
			return err
		}, "AGGREGATE AREA 0 0 TO 2 2 FROM space COUNT(*), SUM(n) WHERE n > $1"},
		{"aggregate by chunk", 3, ReadAggregateByChunk("space", ball, nil, CountAll()), func(ctx context.Context, c *Client) error {
			_, err := c.AggregateByChunk(ctx, "space", ball, CountAll())
			return err
		}, "AGGREGATE AREA AROUND 0 0 0 RADIUS 1 FROM space COUNT(*) BY CHUNK"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newExplainServer(t, tc.dims, planReply(), explainFeatures...)
			ctx := t.Context()
			c := newTestClient(t, server, nil)
			if err := tc.read(ctx, c); !IsCode(err, CodeNoTable) {
				t.Fatal(err)
			}
			if got := server.LastCommand(t); got != tc.want {
				t.Fatalf("the read sent %q, want %q", got, tc.want)
			}
			params := server.LastParams(t)
			p := newTestPool(t, server, nil)
			explained := 0
			explain := func(run func(context.Context, ReadSpec) (ReadPlan, error)) error {
				plan, err := run(ctx, tc.spec)
				if err != nil {
					return err
				}
				if plan.Statement != "GET BLOCKS" || plan.Reason != "no_condition" {
					t.Errorf("got %+v", plan)
				}
				if got := server.LastCommand(t); got != "EXPLAIN "+tc.want || !reflect.DeepEqual(server.LastParams(t), params) {
					t.Errorf("sent %q with %v, want the read with %v", got, server.LastParams(t), params)
				}
				explained++
				return nil
			}
			if err := errors.Join(explain(c.Explain), explain(p.Explain)); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Transaction(ctx, func(tx *Tx) error { return explain(tx.Explain) }, TxReadOnly()); err != nil || explained != 3 {
				t.Fatal(err, explained)
			}
		})
	}
}

func TestExplainPlan(t *testing.T) {
	bulk, null := testfixture.RespBulk, testfixture.RespNull
	index := func(prefix string, ranges ...string) string {
		return testfixture.RespMap("name", bulk("by_n"), "column", bulk("n"), "prefix", prefix,
			"ranges", testfixture.RespArray(ranges...), "kind", bulk("future"))
	}
	indexed := func(index string) string {
		return planReply("access", bulk("index"), "index", index, "reason", null, "detail", null, "refused_by", bulk("future"))
	}
	run := func(reply string) (ReadPlan, error) {
		server := newExplainServer(t, 2, reply, explainFeatures...)
		return newTestClient(t, server, nil).Explain(t.Context(), ReadBlocksWhere("space", Where("n = 1"), BlockLookupOptions{}))
	}
	for name, tc := range map[string]struct {
		reply string
		want  ReadPlan
	}{
		"refused scan": {
			planReply("residual", bulk("n / 2 = 1"), "reason", bulk("no_index"), "detail", bulk("words"), "allow_scan", bulk("needed"), "refused", testfixture.RespBool(true)),
			ReadPlan{Statement: "GET BLOCKS", Table: "space", Access: AccessScan, Residual: "n / 2 = 1", Reason: "no_index", Detail: "words", AllowScan: ScanNeeded, Refused: true},
		},
		"integers": {
			indexed(index(null, indexRange(testfixture.RespInt(-5), "(18446744073709551615\r\n", true, false), indexRange(null, testfixture.RespInt(7), true, true))),
			ReadPlan{Statement: "GET BLOCKS", Table: "space", Access: AccessIndex, AllowScan: ScanNotNeeded, Index: &ReadPlanIndex{Name: "by_n", Column: "n", Ranges: []IndexRange{
				{Low: int64(-5), IncludeLow: true, High: new(big.Int).SetUint64(1<<64 - 1)}, {IncludeLow: true, High: int64(7), IncludeHigh: true},
			}}},
		},
		"other types": {
			indexed(index(testfixture.RespInt(2), indexRange(bulk("a\xff"), bulk(""), true, true), indexRange(",1.5\r\n", testfixture.RespBool(true), true, true))),
			ReadPlan{Statement: "GET BLOCKS", Table: "space", Access: AccessIndex, AllowScan: ScanNotNeeded, Index: &ReadPlanIndex{Name: "by_n", Column: "n", Prefix: 2, Ranges: []IndexRange{
				{Low: []byte("a\xff"), IncludeLow: true, High: []byte{}, IncludeHigh: true}, {Low: 1.5, IncludeLow: true, High: true, IncludeHigh: true},
			}}},
		},
		"no match": {
			indexed(index(null)),
			ReadPlan{Statement: "GET BLOCKS", Table: "space", Access: AccessIndex, AllowScan: ScanNotNeeded, Index: &ReadPlanIndex{Name: "by_n", Column: "n", Ranges: []IndexRange{}}},
		},
		"later values": {
			planReply("reason", bulk("future_reason"), "allow_scan", bulk("future_permission")),
			ReadPlan{Statement: "GET BLOCKS", Table: "space", Access: AccessScan, Reason: "future_reason", Detail: "no condition", AllowScan: "future_permission"},
		},
	} {
		if got, err := run(tc.reply); err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %+v, %v, want %+v", name, got, err, tc.want)
		}
	}

	broken := map[string]string{
		"not a map":           testfixture.RespArray(),
		"index is null":       planReply("access", bulk("index")),
		"index is text":       planReply("index", bulk("by_n")),
		"index has no fields": planReply("index", testfixture.RespMap()),
		"empty table":         planReply("table", bulk("")),
		"refused is text":     planReply("refused", bulk("true")),
		"residual is number":  planReply("residual", testfixture.RespInt(1)),
		"negative prefix":     indexed(index(testfixture.RespInt(-1))),
		"range is null":       indexed(index(null, null)),
		"bound is a list":     indexed(index(null, indexRange(testfixture.RespArray(), null, true, true))),
		"range has no high":   indexed(index(null, testfixture.RespMap("low", null, "include_low", testfixture.RespBool(true)))),
	}
	for _, field := range []string{"statement", "table", "access", "index", "residual", "reason", "detail", "allow_scan", "refused"} {
		broken["no "+field] = planReply(field, "")
	}
	for name, reply := range broken {
		if plan, err := run(reply); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "invalid read plan") {
			t.Errorf("%s: got %+v, %v", name, plan, err)
		}
	}
}

func TestExplainRequiresTheFeature(t *testing.T) {
	server := newExplainServer(t, 2, planReply(), explainFeatures[1:]...)
	c, p := newTestClient(t, server, nil), newTestPool(t, server, nil)
	read := ReadBlocksWhere("space", Where("n = $1", Arg{Column: "n", Value: 1}), BlockLookupOptions{})
	for _, explain := range []func(context.Context, ReadSpec) (ReadPlan, error){c.Explain, p.Explain} {
		if _, err := explain(t.Context(), read); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "does not support explain") {
			t.Fatal(err)
		}
	}
	for _, line := range server.Commands() {
		if line != "HELLO 3" {
			t.Fatal("sent", line)
		}
	}
	if _, err := c.Explain(t.Context(), ReadSpec{}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestExplainReturnsTheErrorOfTheRead(t *testing.T) {
	server := newExplainServer(t, 2, "-ERR NO_COLUMN column=missing unknown column\r\n", explainFeatures...)
	c := newTestClient(t, server, nil)
	_, err := c.Explain(t.Context(), ReadBlocksWhere("space", Where("missing = 1"), BlockLookupOptions{}))
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.ServerCode != "NO_COLUMN" || refusal.Command != "EXPLAIN" {
		t.Fatal(err)
	}
	// The read checks its arguments before it sends anything.
	sent := len(server.Commands())
	if _, err := c.Explain(t.Context(), ReadBlocksWhere("space", nil, BlockLookupOptions{})); !errors.Is(err, ErrProtocol) || len(server.Commands()) != sent {
		t.Fatal(err, server.Commands())
	}
}

func TestExplainFollowsTheReadPreference(t *testing.T) {
	g := &testGroup{monitor: true, handle: func(_ string, conn net.Conn, statement string) bool {
		if routing.Command(statement) != "EXPLAIN" {
			return false
		}
		fakeserver.WriteRaw(conn, planReply())
		return true
	}}
	g.start(t)
	g.opts.Group.ReadPreference = ReadPreferFollower
	client := g.connect(t)
	ctx := t.Context()
	read := ReadAggregate("world", ChunkSelector{Chunk: &ChunkCoord{}}, nil, CountAll())
	const raw = "EXPLAIN AGGREGATE CHUNK 0 0 FROM world COUNT(*)"
	explainOn := func(server *fakeserver.Server) {
		t.Helper()
		if got := server.LastCommand(t); got != raw {
			t.Fatal(got)
		}
	}
	if _, err := client.Explain(ctx, read); err != nil {
		t.Fatal(err)
	}
	explainOn(g.b)
	if _, err := client.Do(ctx, raw); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Transaction(ctx, func(tx *Tx) error {
		_, err := tx.Explain(ctx, read)
		explainOn(g.a)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, statement := range g.b.Commands() {
		if statement == raw {
			count++
		}
	}
	if count != 2 {
		t.Fatal(g.a.Commands(), g.b.Commands())
	}
}
