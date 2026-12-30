package chunkdb

import (
	"context"
	"errors"
	"slices"
)

const (
	explainCommand = "EXPLAIN"
	featureExplain = "explain"
)

// ReadAccess tells how a read finds its blocks.
type ReadAccess string

// The access paths of a read.
const (
	// AccessIndex reads through a secondary index.
	AccessIndex ReadAccess = "index"
	// AccessScan walks chunk coordinates.
	AccessScan ReadAccess = "scan"
)

// ScanPermission tells whether a read depends on ALLOW SCAN.
type ScanPermission string

// The values of [ReadPlan.AllowScan].
const (
	ScanNeeded       ScanPermission = "needed"
	ScanNotNeeded    ScanPermission = "not_needed"
	ScanOnIndexLimit ScanPermission = "on_index_limit"
)

// ReadPlan is the reply of [Client.Explain]. A newer server can report values
// of Access, Reason and AllowScan that this version has no constant for.
type ReadPlan struct {
	// Statement names the read, such as "GET BLOCKS".
	Statement string
	Table     string
	Access    ReadAccess
	// Index is the index that fits WHERE, or nil. A scan also names it when
	// the read cannot use it.
	Index *ReadPlanIndex
	// Residual is the part of WHERE that the index bounds do not decide. Empty
	// means that nothing is left.
	Residual string
	// Reason tells why the read is a scan, such as "no_index". It is empty for
	// a read through an index.
	Reason string
	// Detail is Reason in words. The text can change between server versions.
	Detail    string
	AllowScan ScanPermission
	// Refused is true if the read as written fails with INVALID_ARGUMENT and
	// this Reason.
	Refused bool
}

// ReadPlanIndex is the index of a [ReadPlan].
type ReadPlanIndex struct {
	Name   string
	Column string
	// Prefix is the number of leading bytes in the index, or zero for an index
	// over whole values.
	Prefix int64
	// Ranges are the key bounds to read. An empty list means that no value can
	// match.
	Ranges []IndexRange
}

// IndexRange is one range of index keys. A nil bound is open. Other bounds are
// int64, *big.Int (an integer outside the int64 range), float64, bool, or
// []byte for text, bytes and bits columns. Bounds of a prefix index are cut to
// its length, so a text bound can end inside a character.
type IndexRange struct {
	Low, High               any
	IncludeLow, IncludeHigh bool
}

// ReadSpec describes a read for [Client.Explain]. Make one with the function
// named after the method that runs the read. It takes the same arguments.
type ReadSpec struct {
	table string
	run   func(ctx context.Context, s session) error
}

// ReadBlocksWhere describes [Client.GetBlocksWhere].
func ReadBlocksWhere(table string, where *Condition, opts BlockLookupOptions, columns ...string) ReadSpec {
	columns = slices.Clone(columns)
	return ReadSpec{table, func(ctx context.Context, s session) error {
		_, err := getBlocksWhere(ctx, s, table, where, opts, columns)
		return err
	}}
}

// ReadBlocksWhereRaw describes [Client.GetBlocksWhereRaw].
func ReadBlocksWhereRaw(table, where string, params [][]byte, opts BlockLookupOptions, columns ...string) ReadSpec {
	columns = slices.Clone(columns)
	return ReadSpec{table, func(ctx context.Context, s session) error {
		_, err := getBlocksWhereRaw(ctx, s, table, where, params, opts, columns)
		return err
	}}
}

func readPage(table string, request areaPageRequest, columns []string) ReadSpec {
	columns = slices.Clone(columns)
	return ReadSpec{table, func(ctx context.Context, s session) error {
		_, err := getAreaPage(ctx, s, table, request, columns)
		return err
	}}
}

// ReadBlocksPage describes [Client.GetBlocksPage].
func ReadBlocksPage(table string, bounds BlockRange, options AreaPageOptions, columns ...string) ReadSpec {
	return readPage(table, blockPage2D(bounds, options), columns)
}

// ReadBlocksPage3D describes [Client.GetBlocksPage3D].
func ReadBlocksPage3D(table string, bounds BlockRange3D, options AreaPageOptions3D, columns ...string) ReadSpec {
	return readPage(table, blockPage3D(bounds, options), columns)
}

// ReadAreaPage describes [Client.GetAreaPage]. With Unpaged it also describes
// [Client.GetArea].
func ReadAreaPage(table string, x0, y0, x1, y1 int64, options AreaPageOptions, columns ...string) ReadSpec {
	return readPage(table, areaPage2D(x0, y0, x1, y1, nil, options), columns)
}

// ReadAreaPage3D describes [Client.GetAreaPage3D].
func ReadAreaPage3D(table string, x0, y0, z0, x1, y1, z1 int64, options AreaPageOptions3D, columns ...string) ReadSpec {
	return readPage(table, areaPage3D(x0, y0, z0, x1, y1, z1, nil, options), columns)
}

// ReadAreaAroundPage describes [Client.GetAreaAroundPage].
func ReadAreaAroundPage(table string, x, y, radius int64, options AreaPageOptions, columns ...string) ReadSpec {
	return readPage(table, areaPage2D(x, y, x, y, &radius, options), columns)
}

// ReadAreaAroundPage3D describes [Client.GetAreaAroundPage3D].
func ReadAreaAroundPage3D(table string, x, y, z, radius int64, options AreaPageOptions3D, columns ...string) ReadSpec {
	return readPage(table, areaPage3D(x, y, z, x, y, z, &radius, options), columns)
}

// ReadChunkScan describes [Client.ScanChunksWithOptions].
func ReadChunkScan(table string, opts ScanOptions) ReadSpec {
	return ReadSpec{table, func(ctx context.Context, s session) error {
		_, err := scanChunks2D(ctx, s, table, opts)
		return err
	}}
}

// ReadChunkScan3D describes [Client.ScanChunks3DWithOptions].
func ReadChunkScan3D(table string, opts ScanOptions3D) ReadSpec {
	return ReadSpec{table, func(ctx context.Context, s session) error {
		_, err := scanChunks3D(ctx, s, table, opts)
		return err
	}}
}

func readAggregate(table string, selector ChunkSelector, where *Condition, functions []AggregateFunction, byChunk bool) ReadSpec {
	functions = slices.Clone(functions)
	return ReadSpec{table, func(ctx context.Context, s session) error {
		_, err := aggregate(ctx, s, table, selector, functions, where, byChunk)
		return err
	}}
}

// ReadAggregate describes [Client.AggregateWhere].
func ReadAggregate(table string, selector ChunkSelector, where *Condition, functions ...AggregateFunction) ReadSpec {
	return readAggregate(table, selector, where, functions, false)
}

// ReadAggregateByChunk describes [Client.AggregateByChunkWhere].
func ReadAggregateByChunk(table string, selector ChunkSelector, where *Condition, functions ...AggregateFunction) ReadSpec {
	return readAggregate(table, selector, where, functions, true)
}

// Explain reports how the server would find the blocks of a read, without
// reading a chunk. It needs the explain feature and the rights of the read,
// and returns the error the read would return for an unknown table or column,
// a wrong option or a wrong cursor. A read that the server would refuse for
// its access path is not an error: see [ReadPlan.Refused].
//
// The plan describes the moment of the call. An index can appear, disappear
// or lag behind before the read runs. For a read over several ranges of a
// sharded table it describes the first one, and the others can differ.
func (c *Client) Explain(ctx context.Context, read ReadSpec) (ReadPlan, error) {
	return explain(ctx, c, read)
}

// Explain reports how a read of the transaction would find its blocks. As the
// first statement it takes the snapshot. It adds nothing to what COMMIT checks
// and does not count toward the read limit.
func (tx *Tx) Explain(ctx context.Context, read ReadSpec) (ReadPlan, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return explain(ctx, tx, read)
}

// Explain runs [Client.Explain] on a leased client.
func (p *Pool) Explain(ctx context.Context, read ReadSpec) (ReadPlan, error) {
	return withPooledTableClient(ctx, p, read.table, func(ctx context.Context, c *Client) (ReadPlan, error) {
		return c.Explain(ctx, read)
	})
}

// errExplained ends a read whose statement was explained instead of run.
var errExplained = errors.New("the read was explained")

// explainSession lets a read build its statement and parameters as usual and
// sends them behind EXPLAIN.
type explainSession struct {
	session
	plan *ReadPlan
}

func (e *explainSession) call(ctx context.Context, statement string, params [][]byte, _ ...areaReplyOptions) (Reply, error) {
	reply, err := e.session.call(ctx, explainCommand+" "+statement, params)
	if err != nil {
		return Reply{}, err
	}
	if *e.plan, err = decodeReadPlan(reply); err != nil {
		return Reply{}, err
	}
	return Reply{}, errExplained
}

// connectedSession is the client or transaction that sends for s.
func connectedSession(s session) session {
	if e, ok := s.(*explainSession); ok {
		return e.session
	}
	return s
}

func explain(ctx context.Context, s session, read ReadSpec) (ReadPlan, error) {
	if read.run == nil {
		return ReadPlan{}, requestErrorf(explainCommand, "describe a read, for example with ReadBlocksWhere")
	}
	ctx, err := pinSession(ctx, s)
	if err != nil {
		return ReadPlan{}, err
	}
	info, err := s.areaInfo(ctx)
	if err != nil {
		return ReadPlan{}, err
	}
	if err := requireFeature(info, explainCommand, featureExplain); err != nil {
		return ReadPlan{}, err
	}
	e := &explainSession{session: s, plan: new(ReadPlan)}
	if err := read.run(ctx, e); !errors.Is(err, errExplained) {
		return ReadPlan{}, err
	}
	return *e.plan, nil
}

func decodeReadPlan(reply Reply) (ReadPlan, error) {
	fields := planFields{reply: reply, ok: reply.Kind == ReplyMap}
	plan := ReadPlan{
		Statement: fields.text("statement"),
		Table:     fields.text("table"),
		Access:    ReadAccess(fields.text("access")),
		Residual:  fields.optionalText("residual"),
		Reason:    fields.optionalText("reason"),
		Detail:    fields.optionalText("detail"),
		AllowScan: ScanPermission(fields.text("allow_scan")),
		Refused:   fields.boolean("refused"),
	}
	if index := fields.value("index"); index.Kind != ReplyNull {
		inner := planFields{reply: index, ok: index.Kind == ReplyMap}
		plan.Index = &ReadPlanIndex{Name: inner.text("name"), Column: inner.text("column")}
		if prefix := inner.value("prefix"); prefix.Kind != ReplyNull {
			n, ok := prefix.Int64()
			plan.Index.Prefix = n
			inner.ok = inner.ok && ok && n > 0
		}
		ranges := inner.value("ranges")
		inner.ok = inner.ok && ranges.Kind == ReplyArray
		plan.Index.Ranges = make([]IndexRange, 0, len(ranges.Array))
		for _, item := range ranges.Array {
			bounds := planFields{reply: item, ok: item.Kind == ReplyMap}
			plan.Index.Ranges = append(plan.Index.Ranges, IndexRange{
				Low: bounds.bound("low"), IncludeLow: bounds.boolean("include_low"),
				High: bounds.bound("high"), IncludeHigh: bounds.boolean("include_high"),
			})
			inner.ok = inner.ok && bounds.ok
		}
		fields.ok = fields.ok && inner.ok
	}
	if !fields.ok || plan.Access == AccessIndex && plan.Index == nil {
		return ReadPlan{}, protocolErrorf(explainCommand, "invalid read plan")
	}
	return plan, nil
}

// planFields reads the known fields of a reply map. A missing field or a field
// of another type clears ok.
type planFields struct {
	reply Reply
	ok    bool
}

func (f *planFields) value(name string) Reply {
	value, found := f.reply.Lookup(name)
	f.ok = f.ok && found
	return value
}

func (f *planFields) text(name string) string {
	value := f.value(name)
	f.ok = f.ok && value.Kind == ReplyBulk && len(value.Bulk) != 0
	return string(value.Bulk)
}

func (f *planFields) optionalText(name string) string {
	value := f.value(name)
	f.ok = f.ok && (value.Kind == ReplyBulk || value.Kind == ReplyNull)
	return string(value.Bulk)
}

func (f *planFields) boolean(name string) bool {
	value := f.value(name)
	f.ok = f.ok && value.Kind == ReplyBoolean
	return value.Bool
}

func (f *planFields) bound(name string) any {
	value := f.value(name)
	switch value.Kind {
	case ReplyBulk:
		return value.Bulk
	case ReplyBoolean:
		return value.Bool
	}
	number, ok := aggregateValue(value)
	f.ok = f.ok && ok
	return number
}
