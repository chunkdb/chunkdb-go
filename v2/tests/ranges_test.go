package chunkdb_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

const (
	fakeClusterID = "c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1"
	rangeWait     = 20 * time.Second
	// rangeHistories is the number of random histories. Each takes about a second.
	rangeHistories = 8
)

type cell [2]int64

func (a cell) less(b cell) bool { return slices.Compare(a[:], b[:]) < 0 }

// cells are the chunks of a statement in coordinate order.
type cells []cell

type rect struct{ first, last cell }

func (r rect) has(c cell) bool {
	return c[0] >= r.first[0] && c[0] <= r.last[0] && c[1] >= r.first[1] && c[1] <= r.last[1]
}

// everywhere has all chunks that the tests use.
var everywhere = rect{cell{-12, -12}, cell{12, 12}}

// leaf is a node of the map. It is a range until it has children.
type leaf struct {
	id, group int
	box       rect
	axis      int
	at        int64
	low, high *leaf
	epoch     string
	forgotten bool // The group no longer remembers what came after the range.
	importing bool // The group has the range, but does not serve it yet.
}

func (n *leaf) find(c cell) *leaf {
	for n.low != nil {
		if n.high == nil || c[n.axis] < n.at {
			n = n.low
		} else {
			n = n.high
		}
	}
	return n
}

// fakeCluster keeps chunks in groups of one member each and refuses what a
// server refuses. Group 0 has the maps and is the one that the client knows.
type fakeCluster struct {
	t      *testing.T
	groups []*fakeserver.Server
	opts   Options

	mu        sync.Mutex
	root      *leaf
	nextRange int
	chunks    map[cell]int64 // Versions.
	version   int64
	// map is the published one. It can be behind the ranges.
	mapVersion int64
	published  string
	// commits has the results of writes with an ID, by group.
	commits []map[string]int64
	// applied counts how often each ID was written.
	applied map[string]int
	// before can answer a statement in another way.
	before func(group int, conn net.Conn, statement string) bool
	// drop ends the connection after the statement has been applied.
	drop  func(group int, statement string) bool
	log   []string
	plain bool // The table is not sharded, and the server knows no clusters.
	// positions adds a position to each reply: the number of statements so far.
	positions bool
}

func newFakeCluster(t *testing.T, groups int) *fakeCluster {
	t.Helper()
	f := &fakeCluster{t: t, chunks: map[cell]int64{}, applied: map[string]int{}, nextRange: 2,
		root: &leaf{id: 1, box: everywhere, epoch: rangeEpoch(1)}}
	cert, ca := testfixture.EcdsaCertificate(t)
	ready := make(chan struct{})
	for i := range groups {
		f.commits = append(f.commits, map[string]int64{})
		login := &fakeserver.Login{User: "app", Password: "password", Certificate: cert.Certificate[0], Hello: func(signature string) string {
			<-ready
			return f.hello(i, signature)
		}}
		f.groups = append(f.groups, fakeserver.NewTLS(t, &tls.Config{Certificates: []tls.Certificate{cert}},
			login.Handler(func(server *fakeserver.Server, conn net.Conn, statement string) { f.serve(i, server, conn, statement) })))
	}
	close(ready)
	f.publish()
	f.opts = Options{TLS: true, CA: ca, User: "app", Password: "password", Table: "world",
		Addresses: []string{f.groups[0].Addr()}, Group: &GroupOptions{}}
	return f
}

func rangeEpoch(id int) string   { return fmt.Sprintf("e%031d", id) }
func groupIDOf(group int) string { return fmt.Sprintf("a%031d", group+1) }

func (f *fakeCluster) hello(group int, signature string) string {
	bulk := testfixture.RespBulk
	endpoint := "chunks://" + f.groups[group].Addr() + "/"
	info := testfixture.RespMap("state", bulk("bootstrapped"), "writes_fenced", testfixture.RespBool(false),
		"group_id", bulk(groupIDOf(group)), "member_id", bulk("a"), "identity", bulk(memberIdentity(groupIDOf(group))),
		"genesis", bulk(strings.Repeat("b", 64)), "configuration_index", testfixture.RespInt(1), "term", testfixture.RespInt(1),
		"role", bulk("leader"), "leader_id", bulk("a"), "leader_endpoint", bulk(endpoint))
	features := []string{"failover", "quorum_failover", "request_ids", "area_paging", "area_within", "block_selection",
		"area_writes", "area_copy", "block_value_lookup", "explain", "read_positions"}
	fields := []string{"replication", testfixture.RespMap("role", bulk("unknown"), "read_only", testfixture.RespBool(false), "group", info)}
	if !f.plain {
		features = append(features, "range_maps")
		version := testfixture.RespNull
		if group == 0 {
			version = testfixture.RespInt(1)
		}
		fields = append(fields, "cluster", testfixture.RespMap("id", bulk(fakeClusterID), "group", bulk(groupIDOf(group)), "version", version,
			"map_group", bulk(groupIDOf(0)), "endpoints", testfixture.RespArray(bulk("chunks://"+f.groups[0].Addr()+"/"))))
	}
	return fakeserver.AppendMapFields(fakeserver.HelloReplyWith(signature, features...), testfixture.RespMap(fields...))
}

func (f *fakeCluster) connect() *Client {
	f.t.Helper()
	client, err := Connect(f.t.Context(), f.opts)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = client.Close() })
	return client
}

// publish makes the present ranges the map that clients read.
func (f *fakeCluster) publish() {
	bulk, integer := testfixture.RespBulk, testfixture.RespInt
	var nodes, groups []string
	used := map[int]bool{}
	var visit func(n *leaf)
	visit = func(n *leaf) {
		switch {
		case n.low == nil:
			nodes = append(nodes, testfixture.RespArray(integer(3), integer(int64(n.id)), bulk(groupIDOf(n.group))))
			used[n.group] = true
		case n.high == nil:
			visit(n.low)
		default:
			nodes = append(nodes, testfixture.RespArray(integer(int64(n.axis)), integer(n.at)))
			visit(n.low)
			visit(n.high)
		}
	}
	visit(f.root)
	for i, server := range f.groups {
		if used[i] {
			groups = append(groups, testfixture.RespMap("id", bulk(groupIDOf(i)), "name", bulk("g"+strconv.Itoa(i)),
				"endpoints", testfixture.RespArray(bulk("chunks://"+server.Addr()+"/"))))
		}
	}
	f.mapVersion++
	f.published = testfixture.RespMap("cluster", bulk(fakeClusterID), "version", integer(f.mapVersion), "map", bulk("land"),
		"dimensions", integer(2), "tables", testfixture.RespArray(bulk("world")), "groups", testfixture.RespArray(groups...),
		"nodes", testfixture.RespArray(nodes...))
}

func (f *fakeCluster) begin(box rect, group int) *leaf {
	id := f.nextRange
	f.nextRange++
	return &leaf{id: id, group: group, box: box, epoch: rangeEpoch(id)}
}

// split divides the range of a chunk between two groups.
func (f *fakeCluster) split(c cell, axis int, at int64, low, high int) {
	n := f.root.find(c)
	if at <= n.box.first[axis] || at > n.box.last[axis] {
		return
	}
	below, above := n.box, n.box
	below.last[axis], above.first[axis] = at-1, at
	n.axis, n.at = axis, at
	n.low, n.high = f.begin(below, low), f.begin(above, high)
	f.handOver(n.group, low, high)
}

func (f *fakeCluster) move(c cell, group int) *leaf {
	n := f.root.find(c)
	n.low = f.begin(n.box, group)
	f.handOver(n.group, group)
	return n
}

// handOver copies the results of requests to the new owners.
func (f *fakeCluster) handOver(from int, to ...int) {
	for _, group := range to {
		for id, version := range f.commits[from] {
			f.commits[group][id] = version
		}
	}
}

// owner returns the range of the chunks, or the refusal of a group.
func (f *fakeCluster) owner(group int, area cells) (*leaf, string) {
	var found *leaf
	several := false
	for _, c := range area {
		n := f.root.find(c)
		several = several || found != nil && found != n
		found = n
	}
	if found != nil && !several && found.group == group && !found.importing {
		return found, ""
	}
	// The latest range that the group had with all these chunks.
	var known *leaf
	var visit func(n *leaf)
	visit = func(n *leaf) {
		if n == nil || slices.ContainsFunc(area, func(c cell) bool { return !n.box.has(c) }) {
			return
		}
		if n.group == group && n.low != nil && !n.forgotten {
			known = n
		}
		visit(n.low)
		visit(n.high)
	}
	if len(area) != 0 {
		visit(f.root)
	}
	if known != nil {
		return nil, f.movedReply(known)
	}
	if several {
		return nil, "ERR INVALID_ARGUMENT reason=cross_range the chunks lie in several ranges"
	}
	return nil, "ERR INVALID_ARGUMENT reason=range_not_here this group does not serve the range"
}

func (f *fakeCluster) movedReply(n *leaf) string {
	successor := func(next *leaf) string {
		endpoint := "chunks://" + f.groups[next.group].Addr() + "/"
		if next.group == n.group {
			endpoint = ""
		}
		return fmt.Sprintf("%d@%s@%s", next.id, groupIDOf(next.group), endpoint)
	}
	if n.high == nil {
		return fmt.Sprintf("ERR INVALID_ARGUMENT reason=range_moved range=%d next=%s the range moved", n.id, successor(n.low))
	}
	return fmt.Sprintf("ERR INVALID_ARGUMENT reason=range_moved range=%d next=%s,%s axis=%d at=%d the range was divided",
		n.id, successor(n.low), successor(n.high), n.axis, n.at)
}

func (f *fakeCluster) byID(id int) *leaf {
	var found *leaf
	var visit func(n *leaf)
	visit = func(n *leaf) {
		if n != nil {
			if n.id == id {
				found = n
			}
			visit(n.low)
			visit(n.high)
		}
	}
	visit(f.root)
	return found
}

var (
	pointText  = `(-?\d+) (-?\d+)`
	boxText    = regexp.MustCompile(`^(?:(AREA|BLOCKS) )?` + pointText + ` TO ` + pointText)
	ballText   = regexp.MustCompile(`^(?:AREA )?AROUND ` + pointText + ` RADIUS (\d+)(?: WITHIN ` + pointText + ` TO ` + pointText + `)?`)
	chunkText  = regexp.MustCompile(`^CHUNK ` + pointText)
	afterText  = regexp.MustCompile(` AFTER ` + pointText)
	limitText  = regexp.MustCompile(` LIMIT (\d+)`)
	rangeText  = regexp.MustCompile(` RANGE (\d+)`)
	blocksText = regexp.MustCompile(`\(` + pointText + `\)`)
	idText     = regexp.MustCompile(` ID \$(\d+)`)
)

func number(text string) int64 {
	n, _ := strconv.ParseInt(text, 10, 64)
	return n
}

func cellOf(match []string) cell { return cell{number(match[0]), number(match[1])} }

func half(n int64) int64 { return int64(math.Floor(float64(n) / 2)) }

// selected returns the chunks at the start of an area text.
func selected(text string, blocks bool) (cells, bool) {
	keep := func(cell) bool { return false }
	if m := boxText.FindStringSubmatch(text); m != nil {
		box := rect{cellOf(m[2:]), cellOf(m[4:])}
		if blocks || m[1] == "BLOCKS" {
			box = rect{cell{half(box.first[0]), half(box.first[1])}, cell{half(box.last[0]), half(box.last[1])}}
		}
		keep = box.has
	} else if m := ballText.FindStringSubmatch(text); m != nil {
		center, radius := cellOf(m[1:]), number(m[3])
		keep = func(c cell) bool {
			dx, dy := c[0]-center[0], c[1]-center[1]
			return dx*dx+dy*dy <= radius*radius && (m[4] == "" || rect{cellOf(m[4:]), cellOf(m[6:])}.has(c))
		}
	} else if m := chunkText.FindStringSubmatch(text); m != nil {
		keep = func(c cell) bool { return c == cellOf(m[1:]) }
	} else {
		return nil, false
	}
	var area cells
	for x := everywhere.first[0]; x <= everywhere.last[0]; x++ {
		for y := everywhere.first[1]; y <= everywhere.last[1]; y++ {
			if keep(cell{x, y}) {
				area = append(area, cell{x, y})
			}
		}
	}
	return area, true
}

func (f *fakeCluster) serve(group int, server *fakeserver.Server, conn net.Conn, line string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, _, statement, _ := routing.CutAfter(line)
	f.log = append(f.log, strconv.Itoa(group)+" "+line)
	if f.before != nil && f.before(group, conn, statement) {
		return
	}
	reply := func(text string) {
		if strings.HasPrefix(text, "ERR ") {
			f.log = append(f.log, "  "+text)
			fakeserver.WriteServerError(conn, text)
			return
		}
		if index := int64(len(f.log)); f.positions {
			text = "|2\r\n" + testfixture.RespBulk("position") + testfixture.RespBulk(fmt.Sprintf("1:%s:1:%d", groupIDOf(group), index)) +
				testfixture.RespBulk("position_index") + testfixture.RespInt(index) + text
		}
		fakeserver.WriteRaw(conn, text)
	}
	command := routing.Command(statement)
	_, rest, _ := strings.Cut(statement, command+" ")
	switch command {
	case "SHOW REPLICATION GROUP":
		reply("ERR PERMISSION_DENIED right=MONITOR table=* denied")
	case "DESCRIBE":
		base := fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns)
		if f.plain {
			reply(fakeserver.AppendMapFields(base, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(1))))
			return
		}
		reply(fakeserver.AppendMapFields(base, testfixture.RespMap("epoch", testfixture.RespNull, "revision", testfixture.RespNull,
			"map", testfixture.RespBulk("land"), "id", testfixture.RespBulk(strings.Repeat("d", 32)), "definition", testfixture.RespInt(1),
			"definition_key", testfixture.RespBulk(strings.Repeat("f", 32)))))
	case "SHOW RANGE":
		if group != 0 {
			reply("ERR INVALID_ARGUMENT reason=not_map_group map_group=" + groupIDOf(0) + " endpoints=chunks://" + f.groups[0].Addr() + "/ another group has the maps")
			return
		}
		reply(f.published)
	case "BEGIN", "ROLLBACK":
		fakeserver.WriteSimple(conn, "OK")
	case "COMMIT":
		reply(testfixture.RespNull)
	case "SHOW COMMIT":
		if version, ok := f.commits[group][string(server.ParamsOf(conn)[0])]; ok {
			reply(testfixture.RespMap("txn", testfixture.RespInt(1), "versions", testfixture.RespMap("world", testfixture.RespInt(version)), "durability", testfixture.RespBulk("synced")))
			return
		}
		reply(testfixture.RespNull)
	default:
		reply(f.answer(group, server, conn, command, statement, rest))
	}
}

func (f *fakeCluster) answer(group int, server *fakeserver.Server, conn net.Conn, command, statement, rest string) string {
	integer, null := testfixture.RespInt, testfixture.RespNull
	write := func(area cells) string {
		var id string
		if m := idText.FindStringSubmatch(statement); m != nil {
			id = string(server.ParamsOf(conn)[number(m[1])-1])
			if version, ok := f.commits[group][id]; ok {
				return integer(version)
			}
		}
		if _, refusal := f.owner(group, area); refusal != "" {
			return refusal
		}
		f.version++
		var versions []string
		for _, c := range area {
			f.chunks[c] = f.version
			versions = append(versions, testfixture.RespArray(integer(c[0]), integer(c[1]), integer(f.version)))
		}
		if id != "" {
			f.commits[group][id] = f.version
			f.applied[id]++
		}
		if f.drop != nil && f.drop(group, statement) {
			_ = conn.Close()
		}
		if strings.HasPrefix(command, "SET CHUNK") && command != "SET CHUNKS" {
			return integer(f.version)
		}
		return testfixture.RespMap("chunks", integer(int64(len(versions))), "blocks", integer(int64(len(versions))), "versions", testfixture.RespArray(versions...))
	}
	var after *cell
	if m := afterText.FindStringSubmatch(statement); m != nil {
		c := cellOf(m[1:])
		after = &c
	}
	limit := 1024
	if m := limitText.FindStringSubmatch(statement); m != nil {
		limit = int(number(m[1]))
	}
	switch command {
	case "GET CHUNK":
		at := cellOf(strings.Fields(rest))
		if _, refusal := f.owner(group, cells{at}); refusal != "" {
			return refusal
		}
		if f.chunks[at] == 0 {
			return null
		}
		return testfixture.RespBulk(fakeserver.EmptyWorldForm())
	case "GET BLOCK":
		at := cellOf(strings.Fields(rest))
		if _, refusal := f.owner(group, cells{{half(at[0]), half(at[1])}}); refusal != "" {
			return refusal
		}
		return null
	case "SET CHUNK":
		return write(cells{cellOf(strings.Fields(rest))})
	case "SET CHUNKS":
		var area cells
		for _, m := range regexp.MustCompile(`\(`+pointText+` \$`).FindAllStringSubmatch(rest, -1) {
			area = append(area, cellOf(m[1:]))
		}
		return write(area)
	case "SET AREA", "DELETE AREA", "SET BLOCKS", "DELETE BLOCKS", "MOVE AREA":
		area, _ := selected(rest, strings.HasSuffix(command, "BLOCKS"))
		return write(area)
	case "GET AREA", "GET BLOCKS":
		if points := blocksText.FindAllStringSubmatch(rest, -1); len(points) != 0 {
			var area cells
			var rows []string
			for _, m := range points {
				at := cellOf(m[1:])
				c := cell{half(at[0]), half(at[1])}
				area = append(area, c)
				rows = append(rows, testfixture.RespArray(integer(f.chunks[c]), null))
			}
			if _, refusal := f.owner(group, area); refusal != "" {
				return refusal
			}
			return testfixture.RespArray(integer(1), testfixture.RespArray(rows...))
		}
		if strings.HasPrefix(rest, "FROM ") {
			return f.lookup(group, statement, limit)
		}
		area, _ := selected(rest, command == "GET BLOCKS")
		if _, refusal := f.owner(group, area); refusal != "" && len(area) != 0 {
			return refusal
		}
		paged := strings.Contains(statement, " LIMIT ")
		rows, visited := []string{}, 0
		var last *cell
		more := false
		for _, c := range area {
			if after != nil && !after.less(c) {
				continue
			}
			if paged && visited == limit {
				more = true
				break
			}
			visited++
			last = &c
			if f.chunks[c] != 0 {
				rows = append(rows, testfixture.RespArray(integer(c[0]), integer(c[1]), testfixture.RespBulk(fakeserver.EmptyWorldForm())))
			}
		}
		result := testfixture.RespArray(rows...)
		if paged {
			var cursor []int64
			if more {
				cursor = last[:]
			}
			result = testfixture.AreaPageWire(rows, more, cursor)
		}
		if strings.Contains(statement, " WITH SCHEMA") {
			result = testfixture.RespArray(integer(1), result)
		}
		return result
	case "SCAN CHUNKS":
		var area cells
		var n *leaf
		var refusal string
		if m := rangeText.FindStringSubmatch(statement); m != nil {
			n = f.byID(int(number(m[1])))
			switch {
			case n != nil && n.low == nil && n.group == group && !n.importing:
				area, _ = selected(fmt.Sprintf("AREA %d %d TO %d %d", n.box.first[0], n.box.first[1], n.box.last[0], n.box.last[1]), false)
			case n != nil && n.low != nil && n.group == group && !n.forgotten:
				return f.movedReply(n)
			default:
				return "ERR INVALID_ARGUMENT reason=range_not_here this group does not serve the range"
			}
		} else {
			_, tail, _ := strings.Cut(statement, " FROM world ")
			var ok bool
			if area, ok = selected(tail, false); !ok {
				return "ERR INVALID_ARGUMENT reason=range_required name a range"
			}
			if n, refusal = f.owner(group, area); refusal != "" {
				return refusal
			}
		}
		var rows []string
		more := false
		for _, c := range area {
			if f.chunks[c] == 0 || after != nil && !after.less(c) {
				continue
			}
			if len(rows) == limit {
				more = true
				break
			}
			rows = append(rows, testfixture.RespArray(integer(c[0]), integer(c[1]), integer(f.chunks[c])))
		}
		return testfixture.ScanReplyAtEpoch(testfixture.RespArray(rows...), more, integer(f.version+1), 0, n.epoch)
	case "AGGREGATE":
		area, _ := selected(rest, false)
		if _, refusal := f.owner(group, area); refusal != "" && len(area) != 0 {
			return refusal
		}
		return f.aggregate(area, statement)
	}
	return "ERR SYNTAX unknown statement " + command
}

// aggregate treats the version of a chunk as the value of its only block.
func (f *fakeCluster) aggregate(area cells, statement string) string {
	_, text, _ := strings.Cut(statement, " FROM world ")
	text, byChunk := strings.CutSuffix(text, " BY CHUNK")
	functions := strings.Split(text, ", ")
	results := func(area cells) []string {
		var values []int64
		for _, c := range area {
			if f.chunks[c] != 0 {
				values = append(values, f.chunks[c])
			}
		}
		var sum int64
		for _, v := range values {
			sum += v
		}
		var out []string
		for _, function := range functions {
			verb, _, _ := strings.Cut(function, "(")
			switch {
			case verb == "COUNT":
				out = append(out, testfixture.RespInt(int64(len(values))))
			case len(values) == 0:
				out = append(out, testfixture.RespNull)
			case verb == "SUM":
				out = append(out, testfixture.RespInt(sum))
			case verb == "MIN":
				out = append(out, testfixture.RespInt(slices.Min(values)))
			case verb == "MAX":
				out = append(out, testfixture.RespInt(slices.Max(values)))
			case verb == "AVG":
				out = append(out, ","+strconv.FormatFloat(float64(sum)/float64(len(values)), 'g', -1, 64)+"\r\n")
			}
		}
		return out
	}
	if byChunk {
		var rows []string
		for _, c := range area {
			if f.chunks[c] != 0 {
				rows = append(rows, testfixture.RespArray(append([]string{testfixture.RespInt(c[0]), testfixture.RespInt(c[1])}, results(cells{c})...)...))
			}
		}
		return testfixture.RespArray(rows...)
	}
	var fields []string
	for i, value := range results(area) {
		fields = append(fields, strings.ToLower(functions[i]), value)
	}
	return testfixture.RespMap(fields...)
}

// lookup returns the lowest block of each chunk. Its cursor is the number of
// rows before the page.
func (f *fakeCluster) lookup(group int, statement string, limit int) string {
	m := rangeText.FindStringSubmatch(statement)
	if m == nil {
		return "ERR INVALID_ARGUMENT reason=range_required name a range"
	}
	n := f.byID(int(number(m[1])))
	if n == nil || n.group != group {
		return "ERR INVALID_ARGUMENT reason=range_not_here this group does not serve the range"
	}
	if n.low != nil {
		return f.movedReply(n)
	}
	from := 0
	if m := regexp.MustCompile(` AFTER '(\d+)'`).FindStringSubmatch(statement); m != nil {
		from = int(number(m[1]))
	}
	var rows []string
	for _, c := range f.populated(n.box) {
		rows = append(rows, testfixture.RespArray(testfixture.RespInt(2*c[0]), testfixture.RespInt(2*c[1])))
	}
	end := min(len(rows), from+limit)
	cursor := testfixture.RespNull
	if end < len(rows) {
		cursor = testfixture.RespBulk(strconv.Itoa(end))
	}
	return testfixture.RespMap("rows", testfixture.RespArray(rows[from:end]...), "more", testfixture.RespBool(end < len(rows)), "after", cursor)
}

func (f *fakeCluster) populated(box rect) cells {
	var found cells
	for c := range f.chunks {
		if box.has(c) {
			found = append(found, c)
		}
	}
	slices.SortFunc(found, func(a, b cell) int { return slices.Compare(a[:], b[:]) })
	return found
}

// fill writes a chunk at every point of the box for which keep is true.
func (f *fakeCluster) fill(box rect, keep func(c cell) bool) {
	for x := box.first[0]; x <= box.last[0]; x++ {
		for y := box.first[1]; y <= box.last[1]; y++ {
			if keep == nil || keep(cell{x, y}) {
				f.version++
				f.chunks[cell{x, y}] = f.version
			}
		}
	}
}

func (f *fakeCluster) locked(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

// sent returns the statements since the last call that contain text.
func (f *fakeCluster) sent(text string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var found []string
	for _, line := range f.log {
		if strings.Contains(line, text) && line[0] != ' ' {
			found = append(found, line)
		}
	}
	f.log = nil
	return found
}

// history returns what the servers got and refused, and their ranges.
func (f *fakeCluster) history() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var text strings.Builder
	for _, line := range f.log {
		if !strings.Contains(line, "SHOW REPLICATION") && !strings.Contains(line, "PERMISSION") {
			text.WriteString(line + "\n")
		}
	}
	var visit func(n *leaf, depth int)
	visit = func(n *leaf, depth int) {
		if n != nil {
			fmt.Fprintf(&text, "%s%d group %d box %v forgotten %t\n", strings.Repeat("  ", depth), n.id, n.group, n.box, n.forgotten)
			visit(n.low, depth+1)
			visit(n.high, depth+1)
		}
	}
	visit(f.root, 0)
	return text.String()
}

func rangeContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), rangeWait)
	t.Cleanup(cancel)
	return ctx
}

func areaCells(chunks []AreaChunk) cells {
	var found cells
	for _, chunk := range chunks {
		found = append(found, cell{chunk.CX, chunk.CY})
	}
	return found
}

func sameCells(t *testing.T, what string, got, want cells) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s\n got %v\nwant %v", what, got, want)
	}
}

// Every read of the model in one check: areas, balls, pages, scans, aggregates
// and lists of points, with each of them compared to the chunks of the model.
func checkReads(t *testing.T, ctx context.Context, f *fakeCluster, client *Client, random *rand.Rand) {
	t.Helper()
	pick := func() int64 { return random.Int64N(25) - 12 }
	x0, y0, x1, y1 := pick(), pick(), pick(), pick()
	x0, x1, y0, y1 = min(x0, x1), max(x0, x1), min(y0, y1), max(y0, y1)
	box := rect{cell{x0, y0}, cell{x1, y1}}
	center, radius := cell{pick(), pick()}, random.Int64N(9)
	inBall := func(c cell) bool {
		dx, dy := c[0]-center[0], c[1]-center[1]
		return dx*dx+dy*dy <= radius*radius
	}
	var inBox, ball, clipped, all cells
	f.locked(func() {
		all = f.populated(everywhere)
		for _, c := range all {
			if box.has(c) {
				inBox = append(inBox, c)
			}
			if inBall(c) {
				ball = append(ball, c)
				if box.has(c) {
					clipped = append(clipped, c)
				}
			}
		}
	})
	fail := func(what string, err error) {
		if err != nil {
			t.Helper()
			t.Fatalf("%s: %v\n%s", what, err, f.history())
		}
	}
	switch random.IntN(9) {
	case 0:
		chunks, err := client.GetArea(ctx, "", x0, y0, x1, y1)
		fail("area", err)
		sameCells(t, "area", areaCells(chunks), inBox)
	case 1:
		chunks, err := client.GetAreaAround(ctx, "", center[0], center[1], radius)
		fail("ball", err)
		sameCells(t, "ball", areaCells(chunks), ball)
	case 2:
		var got cells
		options := AreaPageOptions{Limit: uint64(1 + random.IntN(40)), Within: &Area{CX0: x0, CY0: y0, CX1: x1, CY1: y1}}
		for {
			page, err := client.GetAreaAroundPage(ctx, "", center[0], center[1], radius, options)
			fail("ball page", err)
			got = append(got, areaCells(page.Chunks)...)
			if !page.More {
				break
			}
			options.After = page.After
		}
		sameCells(t, "pages of a clipped ball", got, clipped)
	case 3:
		var got cells
		options := AreaPageOptions{Limit: uint64(1 + random.IntN(40))}
		for {
			page, err := client.GetBlocksPage(ctx, "", BlockRange{X0: 2 * x0, Y0: 2*y0 + 1, X1: 2 * x1, Y1: 2*y1 + 1}, options)
			fail("block page", err)
			got = append(got, areaCells(page.Chunks)...)
			if !page.More {
				break
			}
			options.After = page.After
		}
		sameCells(t, "pages of blocks", got, inBox)
	case 4:
		var got cells
		for chunk, err := range client.AllChunks(ctx, "", 1+random.IntN(60)) {
			fail("scan", err)
			got = append(got, cell{chunk.CX, chunk.CY})
		}
		sameCells(t, "scan", got, all)
	case 5:
		var got cells
		options := ScanOptions{Selector: &ChunkSelector{Around: &Around{CX: center[0], CY: center[1], Radius: radius}}, Limit: 1 + random.IntN(9)}
		for {
			page, err := client.ScanChunksWithOptions(ctx, "", options)
			fail("ball scan", err)
			for _, chunk := range page.Chunks {
				got = append(got, cell{chunk.CX, chunk.CY})
				options.After = &ChunkCoord{CX: chunk.CX, CY: chunk.CY}
			}
			if !page.More {
				break
			}
		}
		sameCells(t, "scan of a ball", got, ball)
	case 6:
		result, err := client.Aggregate(ctx, "", ChunkSelector{Area: &Area{CX0: x0, CY0: y0, CX1: x1, CY1: y1}}, AvgOf("id"), CountAll(), MaxOf("id"), SumOf("id"))
		fail("aggregate", err)
		var sum, highest int64
		f.locked(func() {
			for _, c := range inBox {
				sum += f.chunks[c]
				highest = max(highest, f.chunks[c])
			}
		})
		want := []any{nil, int64(0), nil, nil}
		if len(inBox) != 0 {
			want = []any{float64(sum) / float64(len(inBox)), int64(len(inBox)), highest, sum}
		}
		if !slices.Equal(result.Values, want) || !slices.Equal(result.Names, []string{"avg(id)", "count(*)", "max(id)", "sum(id)"}) {
			t.Fatalf("aggregate = %v, want %v", result, want)
		}
	case 7:
		rows, err := client.AggregateByChunk(ctx, "", ChunkSelector{Area: &Area{CX0: x0, CY0: y0, CX1: x1, CY1: y1}}, CountAll())
		fail("rows", err)
		var got cells
		for _, row := range rows {
			got = append(got, cell{row.CX, row.CY})
		}
		sameCells(t, "aggregate by chunk", got, inBox)
	case 8:
		points := make([]BlockPoint, 30)
		for i := range points {
			points[i] = BlockPoint{X: 2*pick() + random.Int64N(2), Y: 2*pick() + random.Int64N(2)}
		}
		read, err := client.GetBlockPoints(ctx, "", points, ReadOptions{WithVersion: true})
		fail("points", err)
		f.locked(func() {
			for i, block := range read.Blocks {
				if want := f.chunks[cell{half(points[i].X), half(points[i].Y)}]; block.Version == nil || int64(*block.Version) != want {
					t.Fatalf("point %d of %v has version %v, want %d", i, points, block.Version, want)
				}
			}
		})
	}
}

// Reads and writes with IDs go on while ranges are divided and moved, while the
// map lags behind them, and while replies get lost. No chunk is missing or
// doubled, and no write applies twice.
func TestRangesUnderRandomChanges(t *testing.T) {
	for seed := range uint64(rangeHistories) {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 490))
			f := newFakeCluster(t, 4)
			f.fill(everywhere, func(cell) bool { return random.IntN(3) != 0 })
			client, ctx := f.connect(), rangeContext(t)
			pick := func() int64 { return random.Int64N(25) - 12 }
			var form []byte
			if chunk, err := client.GetChunkRaw(ctx, "", 0, 0); err != nil {
				t.Fatal(err)
			} else if form = chunk; form == nil {
				form = []byte(fakeserver.EmptyWorldForm())
			}
			for range 120 {
				f.locked(func() {
					switch at := (cell{pick(), pick()}); random.IntN(5) {
					case 0:
						f.split(at, random.IntN(2), pick(), random.IntN(4), random.IntN(4))
					case 1:
						n := f.move(at, random.IntN(4))
						n.forgotten = random.IntN(4) == 0
						if n.forgotten {
							f.publish() // Otherwise nobody could find the range.
						}
					case 2:
						f.publish()
					}
				})
				if random.IntN(3) != 0 {
					checkReads(t, ctx, f, client, random)
					continue
				}
				at, id := cell{pick(), pick()}, NewRequestID()
				lost, moved := random.IntN(2) == 0, random.IntN(2) == 0
				f.locked(func() {
					f.drop = func(int, string) bool {
						if !lost {
							return false
						}
						lost = false
						if moved {
							f.move(at, random.IntN(4))
						}
						return true
					}
				})
				version, err := client.SetChunkRaw(ctx, "", at[0], at[1], form, WithID(id), WithIDRetries(3))
				if err != nil {
					t.Fatalf("write: %v\n%s", err, f.history())
				}
				f.locked(func() {
					f.drop = nil
					if f.applied[string(id)] != 1 || f.chunks[at] != int64(version) {
						t.Fatalf("write applied %d times, version %d of %d", f.applied[string(id)], version, f.chunks[at])
					}
				})
			}
		})
	}
}

// fourQuarters gives each quarter around the origin to a group of its own.
func fourQuarters(f *fakeCluster) {
	f.locked(func() {
		f.split(cell{0, 0}, 0, 0, 0, 1)
		f.split(cell{-1, 0}, 1, 0, 0, 2)
		f.split(cell{0, 0}, 1, 0, 1, 3)
		f.publish()
	})
}

func TestAreasOverBorders(t *testing.T) {
	f := newFakeCluster(t, 4)
	f.fill(rect{cell{-3, -3}, cell{3, 3}}, nil)
	fourQuarters(f)
	client, ctx := f.connect(), rangeContext(t)

	chunks, err := client.GetArea(ctx, "", -2, -1, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	want := cells{{-2, -1}, {-2, 0}, {-2, 1}, {-1, -1}, {-1, 0}, {-1, 1}, {0, -1}, {0, 0}, {0, 1}, {1, -1}, {1, 0}, {1, 1}}
	sameCells(t, "area", areaCells(chunks), want)
	statements := f.sent("GET AREA")
	slices.Sort(statements)
	if got := strings.Join(statements, "\n"); !strings.HasPrefix(statements[0], "0 GET AREA -2 -1 TO -1 -1 FROM world") || len(statements) != 4 ||
		!strings.Contains(got, "1 GET AREA 0 -1 TO 1 -1 ") || !strings.Contains(got, "2 GET AREA -2 0 TO -1 1 ") || !strings.Contains(got, "3 GET AREA 0 0 TO 1 1 ") {
		t.Fatalf("statements:\n%s", got)
	}

	if _, err := client.GetAreaAround(ctx, "", 0, 0, 1); err != nil {
		t.Fatal(err)
	}
	// The ball has no chunk at -1 -1, so group 0 is not asked.
	statements = f.sent("GET AREA AROUND")
	if len(statements) != 3 || slices.ContainsFunc(statements, func(s string) bool { return s[0] == '0' || !strings.Contains(s, "AROUND 0 0 RADIUS 1 WITHIN ") }) {
		t.Fatalf("statements: %q", statements)
	}

	// An area of one owner is sent as the caller wrote it.
	if _, err := client.GetAreaAround(ctx, "", 5, 5, 2); err != nil {
		t.Fatal(err)
	}
	if statements = f.sent("GET AREA"); len(statements) != 1 || !strings.HasPrefix(statements[0], "3 GET AREA AROUND 5 5 RADIUS 2 FROM world") {
		t.Fatalf("statements: %q", statements)
	}

	plan, err := client.Explain(ctx, ReadAreaPage("", -2, -1, 1, 1, AreaPageOptions{}))
	if !IsCode(err, CodeSyntax) || len(f.sent("0 EXPLAIN GET AREA -2 -1 TO -1 -1 ")) != 1 {
		t.Fatalf("plan %v, %v", plan, err)
	}
	if schema, err := client.Describe(ctx, ""); err != nil || schema.Map != "land" || schema.Epoch != "" || schema.Revision != nil ||
		schema.Definition != 1 || schema.ID == "" || schema.DefinitionKey == "" {
		t.Fatalf("schema %+v, %v", schema, err)
	}
}

func TestStatementsFollowTheirRange(t *testing.T) {
	t.Run("moved", func(t *testing.T) {
		f := newFakeCluster(t, 3)
		client, ctx := f.connect(), rangeContext(t)
		if _, err := client.GetChunkRaw(ctx, "", 1, 1); err != nil {
			t.Fatal(err)
		}
		f.locked(func() {
			f.move(cell{1, 1}, 1)
			f.move(cell{1, 1}, 2)
		})
		f.sent("")
		if _, err := client.GetChunkRaw(ctx, "", 1, 1); err != nil {
			t.Fatal(err)
		}
		// Group 0 names group 1, which names group 2. The map is not needed.
		if got := f.sent(""); !slices.Equal(slices.DeleteFunc(got, func(s string) bool { return strings.Contains(s, "SHOW REPLICATION") }),
			[]string{"0 GET CHUNK 1 1 FROM world", "1 GET CHUNK 1 1 FROM world", "2 GET CHUNK 1 1 FROM world"}) {
			t.Fatalf("statements: %q", got)
		}
		if _, err := client.GetChunkRaw(ctx, "", 1, 1); err != nil || len(f.sent("GET CHUNK")) != 1 {
			t.Fatalf("the client did not keep the new owner: %v", err)
		}
	})
	t.Run("not served yet", func(t *testing.T) {
		f := newFakeCluster(t, 2)
		client, ctx := f.connect(), rangeContext(t)
		if _, err := client.GetChunkRaw(ctx, "", 1, 1); err != nil {
			t.Fatal(err)
		}
		asked := 0
		f.locked(func() {
			f.move(cell{1, 1}, 1)
			f.root.find(cell{1, 1}).importing = true
			f.before = func(group int, _ net.Conn, statement string) bool {
				if group == 1 && strings.HasPrefix(statement, "GET CHUNK") {
					if asked++; asked == 3 {
						f.root.find(cell{1, 1}).importing = false
					}
				}
				return false
			}
		})
		if _, err := client.GetChunkRaw(ctx, "", 1, 1); err != nil {
			t.Fatal(err)
		}
		// The old map still names group 0, but the client does not go back.
		if got := f.sent("0 GET CHUNK"); len(got) != 2 || asked != 3 {
			t.Fatalf("group 0 got %q, group 1 was asked %d times", got, asked)
		}
	})
	t.Run("two groups that name each other", func(t *testing.T) {
		f := newFakeCluster(t, 2)
		client, ctx := f.connect(), rangeContext(t)
		asked, next := 0, 100
		f.locked(func() {
			f.before = func(group int, conn net.Conn, statement string) bool {
				if !strings.HasPrefix(statement, "GET CHUNK") {
					return false
				}
				asked++
				previous := next
				if next++; asked == 1 {
					previous = 1
				}
				fakeserver.WriteServerError(conn, fmt.Sprintf("ERR INVALID_ARGUMENT reason=range_moved range=%d next=%d@%s@chunks://%s/ moved",
					previous, next, groupIDOf(1-group), f.groups[1-group].Addr()))
				return true
			}
		})
		_, err := client.GetChunkRaw(ctx, "", 1, 1)
		f.sent("")
		if !IsReason(err, ReasonRangeMoved) || !errors.Is(err, ErrRangeEnded) || asked > 30 {
			t.Fatalf("%v after %d statements", err, asked)
		}
	})
	t.Run("without the map group", func(t *testing.T) {
		f := newFakeCluster(t, 3)
		fourth := func() { f.split(cell{0, 0}, 0, 0, 1, 2); f.publish() }
		f.locked(fourth)
		client, ctx := f.connect(), rangeContext(t)
		if _, err := client.GetChunkRaw(ctx, "", 1, 1); err != nil {
			t.Fatal(err)
		}
		f.locked(func() {
			f.before = func(group int, conn net.Conn, _ string) bool {
				if group == 0 {
					_ = conn.Close()
				}
				return group == 0
			}
			f.move(cell{1, 1}, 1)
		})
		f.groups[0].DropConnections()
		if _, err := client.GetArea(ctx, "", -1, -1, 1, 1); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("a frozen range", func(t *testing.T) {
		f := newFakeCluster(t, 1)
		client, ctx := f.connect(), rangeContext(t)
		refused := 0
		f.locked(func() {
			f.before = func(_ int, conn net.Conn, statement string) bool {
				if !strings.HasPrefix(statement, "SET CHUNK") || refused == 2 {
					return false
				}
				refused++
				fakeserver.WriteServerError(conn, "ERR BUSY reason=range_frozen range=1 the range is being handed over")
				return true
			}
		})
		if _, err := client.SetChunkRaw(ctx, "", 1, 1, []byte(fakeserver.EmptyWorldForm())); err != nil || len(f.sent("SET CHUNK")) != 3 {
			t.Fatalf("%v after %d refusals", err, refused)
		}
	})
	t.Run("the map has a border that the client does not know", func(t *testing.T) {
		f := newFakeCluster(t, 2)
		f.fill(rect{cell{-1, 0}, cell{1, 0}}, nil)
		client, ctx := f.connect(), rangeContext(t)
		if _, err := client.GetChunkRaw(ctx, "", 1, 1); err != nil {
			t.Fatal(err)
		}
		f.locked(func() {
			f.split(cell{0, 0}, 0, 0, 0, 1)
			f.root.forgotten = true
			f.publish()
		})
		chunks, err := client.GetArea(ctx, "", -1, 0, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		sameCells(t, "area", areaCells(chunks), cells{{-1, 0}, {0, 0}, {1, 0}})
	})
}

func TestWritesOverBorders(t *testing.T) {
	f := newFakeCluster(t, 4)
	fourQuarters(f)
	client, ctx := f.connect(), rangeContext(t)
	area := ChunkSelector{Area: &Area{CX0: -1, CY0: -1, CX1: 0, CY1: 0}}
	var crossing *CrossRangeError

	_, err := client.DeleteArea(ctx, "", area, AreaWriteOptions{})
	if !errors.As(err, &crossing) || len(crossing.Ranges) != 4 || len(f.sent("DELETE")) != 0 {
		t.Fatalf("delete over four ranges: %v", err)
	}
	result, err := client.DeleteArea(ctx, "", area, AreaWriteOptions{AllowSplit: true})
	if err != nil || result.Chunks != 4 || len(result.Versions) != 4 || result.Versions[1] != (ChunkVersion{CX: -1, CY: 0, Version: result.Versions[1].Version}) {
		t.Fatalf("split delete: %+v, %v", result, err)
	}

	form := []byte(fakeserver.EmptyWorldForm())
	writes := []ChunkWrite{{CX: 1, CY: 1, Form: form}, {CX: -1, CY: 1, Form: form}, {CX: 1, CY: 2, Form: form}}
	if _, err := client.SetChunks(ctx, "", writes); !errors.As(err, &crossing) {
		t.Fatalf("chunks of two ranges: %v", err)
	}
	f.sent("")
	if result, err := client.SetChunks(ctx, "", writes, AllowSplit()); err != nil || result.Chunks != 3 || len(f.sent("SET CHUNKS")) != 2 {
		t.Fatalf("split chunks: %+v, %v", result, err)
	}

	// The third part fails after two are committed.
	f.locked(func() {
		f.before = func(group int, conn net.Conn, statement string) bool {
			if !strings.HasPrefix(statement, "DELETE") || group != 1 {
				return false
			}
			fakeserver.WriteServerError(conn, "ERR DISK_FULL no space")
			return true
		}
	})
	var partial *SplitWriteError
	result, err = client.DeleteArea(ctx, "", area, AreaWriteOptions{AllowSplit: true})
	if !errors.As(err, &partial) || partial.Committed != 2 || !IsCode(err, CodeDiskFull) || result.Chunks != 2 {
		t.Fatalf("partial delete: %+v, %v", result, err)
	}

	// A block that leaves its range cannot be copied, split or not.
	f.sent("")
	_, err = client.MoveArea(ctx, "", ChunkSelector{Area: &Area{CX0: -3, CY0: 1, CX1: 2, CY1: 2}}, BlockPoint3D{X: -4, Y: 2}, AreaCopyOptions{AllowSplit: true})
	if !errors.As(err, &crossing) || len(f.sent("MOVE")) != 0 {
		t.Fatalf("move over a border: %v", err)
	}
	if _, err = client.MoveArea(ctx, "", ChunkSelector{Area: &Area{CX0: -3, CY0: 1, CX1: 2, CY1: 2}}, BlockPoint3D{X: -6, Y: 7}, AreaCopyOptions{AllowSplit: true}); err != nil {
		t.Fatal(err)
	}
	if got := f.sent("MOVE"); !slices.Equal(got, []string{"2 MOVE AREA -3 1 TO -1 2 IN world AT -6 7", "3 MOVE AREA 0 1 TO 2 2 IN world AT 0 7"}) {
		t.Fatalf("parts of the move: %q", got)
	}
}

func TestLostRepliesOfMovedRanges(t *testing.T) {
	form := []byte(fakeserver.EmptyWorldForm())
	for name, applied := range map[string]bool{"applied": true, "not applied": false} {
		t.Run(name, func(t *testing.T) {
			f := newFakeCluster(t, 2)
			client, ctx := f.connect(), rangeContext(t)
			if _, err := client.GetChunkRaw(ctx, "", 1, 1); err != nil {
				t.Fatal(err)
			}
			f.sent("")
			lost := false
			lose := func() bool {
				if lost {
					return false
				}
				lost = true
				f.move(cell{1, 1}, 1)
				return true
			}
			f.locked(func() {
				f.drop = func(int, string) bool { return applied && lose() }
				f.before = func(_ int, conn net.Conn, statement string) bool {
					if applied || !strings.HasPrefix(statement, "SET CHUNK") || !lose() {
						return false
					}
					_ = conn.Close()
					return true
				}
			})
			id := NewRequestID()
			// One repeat is enough: to follow the range does not count.
			version, err := client.SetChunkRaw(ctx, "", 1, 1, form, WithID(id), WithIDRetries(1))
			var writes int
			f.locked(func() { writes = f.applied[string(id)] })
			if err != nil || writes != 1 || version != 1 {
				t.Fatalf("version %d, applied %d times: %v", version, writes, err)
			}
			want := []string{"0 SET CHUNK 1 1 IN world $1 ID $2", "0 SET CHUNK 1 1 IN world $1 ID $2"}
			if !applied {
				want = append(want, "1 SET CHUNK 1 1 IN world $1 ID $2")
			}
			if got := f.sent("SET CHUNK"); !slices.Equal(got, want) {
				t.Fatalf("statements: %q", got)
			}
			if status, err := client.ShowCommit(ctx, id); err != nil || status == nil || status.Version != 1 {
				t.Fatalf("result %+v, %v", status, err)
			}
		})
	}
	t.Run("without an ID", func(t *testing.T) {
		f := newFakeCluster(t, 2)
		client, ctx := f.connect(), rangeContext(t)
		f.locked(func() { f.drop = func(int, string) bool { f.move(cell{1, 1}, 1); return true } })
		_, err := client.SetChunkRaw(ctx, "", 1, 1, form)
		var failure *Error
		if !errors.As(err, &failure) || failure.RetryClass != RetryUnknownOutcome || len(f.sent("SET CHUNK")) != 1 {
			t.Fatalf("a write without an ID was repeated or has a known outcome: %v", err)
		}
	})
}

func TestTransactionsUseOneRange(t *testing.T) {
	f := newFakeCluster(t, 4)
	fourQuarters(f)
	client, ctx := f.connect(), rangeContext(t)
	form := []byte(fakeserver.EmptyWorldForm())
	inTransaction := func(statements []string) []string {
		return slices.DeleteFunc(statements, func(s string) bool { return strings.Contains(s, "SHOW ") || strings.Contains(s, "DESCRIBE") })
	}

	if _, err := client.GetChunkRaw(ctx, "", 1, 1); err != nil {
		t.Fatal(err)
	}
	f.sent("")
	if _, err := client.Transaction(ctx, func(tx *Tx) error {
		if _, err := tx.GetChunkRaw(ctx, "", 1, 1); err != nil {
			return err
		}
		return tx.SetChunkRaw(ctx, "", 2, 2, form)
	}); !errors.Is(err, ErrProtocol) { // The fake answers a version instead of null.
		t.Fatal(err)
	}
	if got := inTransaction(f.sent("")); len(got) != 4 || got[0] != "3 BEGIN" || got[3] != "3 ROLLBACK" {
		t.Fatalf("statements: %q", got)
	}

	var crossing *CrossRangeError
	_, err := client.Transaction(ctx, func(tx *Tx) error {
		if _, err := tx.GetChunkRaw(ctx, "", 1, 1); err != nil {
			return err
		}
		_, err := tx.GetChunkRaw(ctx, "", -1, -1)
		return err
	})
	if !errors.As(err, &crossing) || len(crossing.Ranges) != 2 || len(f.sent("GET CHUNK -1 -1")) != 0 {
		t.Fatalf("two ranges in one transaction: %v", err)
	}

	// The range moves after the first statement, and then again before the first
	// statement of the next attempt.
	runs := 0
	f.sent("")
	_, err = client.Transaction(ctx, func(tx *Tx) error {
		f.locked(func() { runs++ })
		if runs == 2 {
			f.locked(func() { f.move(cell{1, 1}, 2) })
		}
		if _, err := tx.GetChunkRaw(ctx, "", 1, 1); err != nil {
			return err
		}
		if runs == 1 {
			f.locked(func() { f.move(cell{1, 1}, 0) })
		}
		_, err := tx.GetChunkRaw(ctx, "", 1, 2)
		return err
	})
	if got := inTransaction(f.sent("")); err != nil || runs != 2 || !slices.Equal(got, []string{
		"3 BEGIN", "3 GET CHUNK 1 1 FROM world", "3 GET CHUNK 1 2 FROM world", "3 ROLLBACK",
		"0 BEGIN", "0 GET CHUNK 1 1 FROM world", "0 ROLLBACK",
		"2 BEGIN", "2 GET CHUNK 1 1 FROM world", "2 GET CHUNK 1 2 FROM world", "2 COMMIT",
	}) {
		t.Fatalf("%v after %d runs: %q", err, runs, got)
	}

	// The server ends the transaction at its first statement.
	runs = 0
	f.locked(func() {
		f.before = func(_ int, conn net.Conn, statement string) bool {
			if runs != 1 || !strings.HasPrefix(statement, "GET CHUNK") {
				return false
			}
			fakeserver.WriteServerError(conn, "ERR CONFLICT reason=range_frozen the range is being handed over")
			return true
		}
	})
	if _, err = client.Transaction(ctx, func(tx *Tx) error {
		f.locked(func() { runs++ })
		_, err := tx.GetChunkRaw(ctx, "", 1, 1)
		return err
	}); err != nil || runs != 2 {
		t.Fatalf("%v after %d runs", err, runs)
	}

	// COMMIT finds that the range is gone.
	runs = 0
	f.locked(func() {
		f.before = func(_ int, conn net.Conn, statement string) bool {
			if statement != "COMMIT" || runs != 1 {
				return false
			}
			f.move(cell{1, 1}, 1)
			fakeserver.WriteServerError(conn, "ERR CONFLICT reason=range_moved the range went to another group")
			f.publish()
			return true
		}
	})
	if _, err = client.Transaction(ctx, func(tx *Tx) error {
		f.locked(func() { runs++ })
		_, err := tx.GetChunkRaw(ctx, "", 1, 1)
		return err
	}); err != nil || runs != 2 {
		t.Fatalf("%v after %d runs", err, runs)
	}
	_, err = client.Transaction(ctx, func(tx *Tx) error {
		f.locked(func() { runs = 1 })
		_, err := tx.GetChunkRaw(ctx, "", 1, 1)
		return err
	}, TxRetries(0))
	var conflict *ConflictError
	if !errors.As(err, &conflict) || conflict.Reason != ConflictRangeMoved || !errors.Is(err, ErrConflict) {
		t.Fatalf("conflict without a repeat: %v", err)
	}
}

func TestLostCommitOfMovedRange(t *testing.T) {
	f := newFakeCluster(t, 2)
	client, ctx := f.connect(), rangeContext(t)
	id, runs := NewRequestID(), 0
	f.locked(func() {
		f.before = func(group int, conn net.Conn, statement string) bool {
			if statement != "COMMIT" || runs != 1 {
				return false
			}
			f.commits[group][string(id)] = 41
			f.move(cell{1, 1}, 1)
			f.publish()
			_ = conn.Close()
			return true
		}
	})
	result, err := client.TransactionWithResult(ctx, func(tx *Tx) error {
		f.locked(func() { runs++ })
		_, err := tx.GetChunkRaw(ctx, "", 1, 1)
		return err
	}, TxID(id), TxIDRetries(2))
	if err != nil || runs != 1 || result.Version != 41 {
		t.Fatalf("%+v after %d runs: %v", result, runs, err)
	}
}

func TestScanOfOneRange(t *testing.T) {
	f := newFakeCluster(t, 4)
	f.fill(rect{cell{-3, -3}, cell{3, 3}}, nil)
	fourQuarters(f)
	client, ctx := f.connect(), rangeContext(t)
	m, err := client.RangeMap(ctx, "")
	if err != nil || len(m.Ranges) != 4 || len(m.Groups) != 4 || m.Name != "land" || !slices.Equal(m.Tables, []string{"world"}) {
		t.Fatalf("map %+v, %v", m, err)
	}
	since := uint64(1)
	page, err := client.ScanChunksWithOptions(ctx, "", ScanOptions{Range: m.Ranges[2].ID, Since: &since, Epoch: rangeEpoch(int(m.Ranges[2].ID))})
	if err != nil || len(page.Chunks) != 12 || page.Position == nil || page.Epoch == "" || len(page.Ranges) != 1 {
		t.Fatalf("page %+v, %v", page, err)
	}
	if _, err = client.ScanChunksWithOptions(ctx, "", ScanOptions{Since: &since}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("one revision for several ranges: %v", err)
	}
	page, err = client.ScanChunksWithOptions(ctx, "", ScanOptions{})
	if err != nil || len(page.Chunks) != 49 || page.Epoch != "" || page.Position != nil || len(page.Ranges) != 4 {
		t.Fatalf("page %+v, %v", page, err)
	}
	f.locked(func() { f.move(cell{1, 1}, 0) })
	if _, err = client.ScanChunksWithOptions(ctx, "", ScanOptions{Range: m.Ranges[3].ID}); !errors.Is(err, ErrRangeEnded) {
		t.Fatalf("a range that moved: %v", err)
	}
	if _, err = client.ScanChunksWithOptions(ctx, "", ScanOptions{Range: m.Ranges[3].ID}); !errors.Is(err, ErrRangeEnded) {
		t.Fatalf("a range that is no longer in the map: %v", err)
	}
	group, err := client.GroupClient(ctx, m.Ranges[2].Group)
	if err != nil {
		t.Fatal(err)
	}
	f.sent("")
	if _, err := group.Do(ctx, "SCAN CHUNKS FROM world RANGE "+strconv.FormatUint(m.Ranges[2].ID, 10)); err != nil || len(f.sent("1 SCAN")) != 1 {
		t.Fatalf("statement for one group: %v", err)
	}
	if _, err := client.GroupClient(ctx, strings.Repeat("9", 32)); err == nil {
		t.Fatal("an unknown group has a client")
	}
}

func TestLookupOverRanges(t *testing.T) {
	f := newFakeCluster(t, 4)
	f.fill(rect{cell{-3, -3}, cell{3, 3}}, nil)
	fourQuarters(f)
	client, ctx := f.connect(), rangeContext(t)
	lookup := func(options BlockLookupOptions, between func(page int)) (cells, error) {
		var got cells
		for i := 0; ; i++ {
			page, err := client.GetBlocksWhere(ctx, "", Where("id = 0"), options)
			if err != nil {
				return got, err
			}
			for _, row := range page.Rows {
				x, _ := row[0].Int64()
				y, _ := row[1].Int64()
				got = append(got, cell{x / 2, y / 2})
			}
			if !page.More {
				slices.SortFunc(got, func(a, b cell) int { return slices.Compare(a[:], b[:]) })
				return got, nil
			}
			options.After = page.After
			if between != nil {
				between(i)
			}
		}
	}
	want := f.populated(everywhere)
	got, err := lookup(BlockLookupOptions{Limit: 5}, nil)
	if err != nil {
		t.Fatal(err)
	}
	sameCells(t, "lookup", got, want)
	// A range that the lookup has not reached can change.
	got, err = lookup(BlockLookupOptions{Limit: 5}, func(page int) {
		if page == 0 {
			f.locked(func() { f.split(cell{2, 2}, 0, 2, 1, 2) })
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	sameCells(t, "lookup during a split", got, want)
	if _, err = lookup(BlockLookupOptions{Limit: 5}, func(page int) {
		if page == 0 {
			f.locked(func() { f.move(cell{-1, -1}, 3) })
		}
	}); !errors.Is(err, ErrRangeEnded) {
		t.Fatalf("a cursor of a range that moved: %v", err)
	}
}

// A server without range maps sees the statements of an earlier client.
func TestServerWithoutRanges(t *testing.T) {
	f := newFakeCluster(t, 1)
	f.plain = true
	client, ctx := f.connect(), rangeContext(t)
	if _, err := client.GetChunkRaw(ctx, "", 1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetArea(ctx, "", -1, -1, 1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := client.DeleteArea(ctx, "", ChunkSelector{Area: &Area{CX0: -1, CY0: -1, CX1: 1, CY1: 1}}, AreaWriteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Transaction(ctx, func(tx *Tx) error { _, err := tx.GetChunkRaw(ctx, "", 1, 1); return err }); err != nil {
		t.Fatal(err)
	}
	if m, err := client.RangeMap(ctx, ""); m != nil || err != nil {
		t.Fatalf("map %v, %v", m, err)
	}
	want := []string{"0 SHOW REPLICATION GROUP", "0 GET CHUNK 1 1 FROM world", "0 DESCRIBE world",
		"0 GET AREA -1 -1 TO 1 1 FROM world COLUMNS id, temp, solid, h, d, mask, name, blob", "0 DELETE AREA -1 -1 TO 1 1 FROM world",
		"0 BEGIN", "0 GET CHUNK 1 1 FROM world", "0 COMMIT", "0 DESCRIBE world"}
	if got := f.sent(""); !slices.Equal(got, want) {
		t.Fatalf("statements: %q", got)
	}
}

func TestPositionsBelongToGroups(t *testing.T) {
	f := newFakeCluster(t, 4)
	f.positions = true
	fourQuarters(f)
	own := f.opts
	own.ReadOwnWrites = true
	writer, err := Connect(t.Context(), own)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	ctx, form := rangeContext(t), []byte(fakeserver.EmptyWorldForm())
	for _, at := range []cell{{1, -1}, {-1, 1}} {
		if _, err := writer.SetChunkRaw(ctx, "", at[0], at[1], form); err != nil {
			t.Fatal(err)
		}
	}
	read := func(ctx context.Context, client *Client, at cell, want string) {
		t.Helper()
		f.sent("")
		if _, err := client.GetChunkRaw(ctx, "", at[0], at[1]); err != nil {
			t.Fatal(err)
		}
		if got := f.sent("GET CHUNK"); len(got) != 1 || !strings.HasPrefix(got[0][2:], want) {
			t.Fatalf("read of %v: %q, want %q", at, got, want)
		}
	}
	positions := writer.ReadPositions()
	if len(positions) < 2 || positions[len(positions)-2].GroupID != groupIDOf(1) || positions[len(positions)-1].GroupID != groupIDOf(2) {
		t.Fatalf("positions %+v", positions)
	}
	first, second := positions[len(positions)-2].Text, positions[len(positions)-1].Text
	read(ctx, writer, cell{1, -1}, "AFTER POSITION '"+first+"'")
	read(ctx, writer, cell{-1, 1}, "AFTER POSITION '"+second+"'")
	// The writer has seen nothing of this group.
	read(ctx, writer, cell{1, 1}, "GET CHUNK")

	reader := f.connect()
	required := AfterPosition(ctx, first, second)
	read(required, reader, cell{1, -1}, "AFTER POSITION '"+first+"'")
	read(required, reader, cell{-1, 1}, "AFTER POSITION '"+second+"'")
	// A chunk of a write can have moved to a group without a position.
	read(required, reader, cell{1, 1}, "AFTER LATEST")
	read(AfterLatest(ctx), reader, cell{1, 1}, "AFTER LATEST")
	// The server refuses the position of a foreign group.
	foreign := "1:" + strings.Repeat("9", 32) + ":1:7"
	read(AfterPosition(ctx, foreign), reader, cell{1, 1}, "AFTER POSITION '"+foreign+"'")
}

func TestPoolUsesRanges(t *testing.T) {
	f := newFakeCluster(t, 4)
	f.fill(rect{cell{-3, -3}, cell{3, 3}}, nil)
	fourQuarters(f)
	pool, err := NewPool(PoolOptions{Options: f.opts, MaxConnections: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx := rangeContext(t)
	var group sync.WaitGroup
	failures := make(chan error, 16)
	for range 16 {
		group.Add(1)
		go func() {
			defer group.Done()
			chunks, err := pool.GetArea(ctx, "", -3, -3, 3, 3)
			if err == nil && len(chunks) != 49 {
				err = fmt.Errorf("%d chunks", len(chunks))
			}
			failures <- err
		}()
	}
	group.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	// All clients of the pool share the map.
	if loads := f.sent("SHOW RANGE MAP"); len(loads) != 1 {
		t.Fatalf("the map was read by %q", loads)
	}
	// A lease keeps one session with each group.
	if err := pool.WithClient(ctx, func(ctx context.Context, client *Client) error {
		_, err := client.GetArea(ctx, "", -3, -3, 3, 3)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
