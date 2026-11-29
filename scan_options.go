package chunkdb

import (
	"context"
	"iter"
	"strconv"
	"strings"
)

// ScanOptions selects a two-dimensional page and optional retained changes.
type ScanOptions struct {
	// Selector optionally restricts the scan to Area, Around or Blocks.
	Selector *ChunkSelector
	After    *ChunkCoord
	Limit    int
	Since    *uint64
	// Where keeps only the blocks for which the condition is true. Without
	// Since, only chunks with a matching block are listed; with Since,
	// which then needs WithData, a changed chunk without a match has a nil
	// Chunk and Deleted true. A page can hold fewer chunks than Limit, or
	// none: continue after the page's After.
	Where    *Condition
	WithData bool
	Columns  []string
	// Epoch binds a resumed scan to a previously returned table lifetime.
	Epoch string
}

// ScanOptions3D selects a three-dimensional page and optional retained changes.
type ScanOptions3D struct {
	// Selector optionally restricts the scan to Area3D, Around3D or Blocks3D.
	Selector *ChunkSelector
	After    *ChunkCoord3D
	Limit    int
	Since    *uint64
	Where    *Condition
	WithData bool
	Columns  []string
	Epoch    string
}

// ScannedChunk contains a retained version and optional decoded data.
// Deleted is nil without WITH DATA and otherwise identifies a tombstone.
type ScannedChunk struct {
	CX, CY  int64
	Version uint64
	Chunk   *Chunk
	Deleted *bool
}

// ScannedChunk3D contains a retained three-dimensional chunk identity.
type ScannedChunk3D struct {
	CX, CY, CZ int64
	Version    uint64
	Chunk      *Chunk
	Deleted    *bool
}

// ChunkScanPage includes the table lifetime and completed frontier of a page.
// Position is nil when a read-only server cannot establish its frontier.
type ChunkScanPage struct {
	Chunks []ScannedChunk
	More   bool
	// After is the last position visited by a scan with Where or Blocks.
	// Pass it as the next page's After while More is true. For other scans,
	// continue from the last chunk in Chunks.
	After                 *ChunkCoord
	Epoch                 string
	Position              *uint64
	RetainedDeletionFloor uint64
}

// ChunkScanPage3D is a page of retained three-dimensional chunk identities.
type ChunkScanPage3D struct {
	Chunks                []ScannedChunk3D
	More                  bool
	After                 *ChunkCoord3D
	Epoch                 string
	Position              *uint64
	RetainedDeletionFloor uint64
}

// scanPage stores validated entries directly in the caller's result shape.
type scanPage[T any] struct {
	Chunks                []T
	More                  bool
	After                 *ChunkCoord3D
	Epoch                 string
	Position              *uint64
	RetainedDeletionFloor uint64
}

// ScanPage3D is a page of populated three-dimensional chunk coordinates.
type ScanPage3D struct {
	Chunks []ChunkCoord3D
	More   bool
}

// ScanChunksWithOptions reads a two-dimensional page with retained versions.
// WITH DATA keeps complete chunk metadata even with a block-column projection.
func (c *Client) ScanChunksWithOptions(ctx context.Context, table string, opts ScanOptions) (ChunkScanPage, error) {
	return scanChunks2D(ctx, c, table, opts)
}

func scanChunks2D(ctx context.Context, s session, table string, opts ScanOptions) (ChunkScanPage, error) {
	page, err := scanChunks2DAs(ctx, s, table, opts, func(chunk ScannedChunk3D) ScannedChunk {
		return ScannedChunk{CX: chunk.CX, CY: chunk.CY, Version: chunk.Version, Chunk: chunk.Chunk, Deleted: chunk.Deleted}
	})
	if err != nil {
		return ChunkScanPage{}, err
	}
	return ChunkScanPage{More: page.More, After: coord2D(page.After), Epoch: page.Epoch,
		Position: page.Position, RetainedDeletionFloor: page.RetainedDeletionFloor, Chunks: page.Chunks}, nil
}

func scanCoordinates2D(ctx context.Context, c *Client, table string, opts ScanOptions) (scanPage[ChunkCoord], error) {
	return scanChunks2DAs(ctx, c, table, opts, func(chunk ScannedChunk3D) ChunkCoord {
		return ChunkCoord{CX: chunk.CX, CY: chunk.CY}
	})
}

func scanChunks2DAs[T any](ctx context.Context, s session, table string, opts ScanOptions, project func(ScannedChunk3D) T) (scanPage[T], error) {
	var after []int64
	if opts.After != nil {
		after = []int64{opts.After.CX, opts.After.CY}
	}
	return scanChunksChecked(ctx, s, table, 2, after, opts.Limit, opts.Since, opts.WithData, opts.Columns, opts.Epoch, opts.Where, opts.Selector, project)
}

// ScanChunks3DWithOptions reads a three-dimensional page with retained versions.
func (c *Client) ScanChunks3DWithOptions(ctx context.Context, table string, opts ScanOptions3D) (ChunkScanPage3D, error) {
	return scanChunks3D(ctx, c, table, opts)
}

func scanChunks3D(ctx context.Context, s session, table string, opts ScanOptions3D) (ChunkScanPage3D, error) {
	page, err := scanChunks3DAs(ctx, s, table, opts, scanEntry3D)
	return ChunkScanPage3D(page), err
}

func scanEntry3D(chunk ScannedChunk3D) ScannedChunk3D { return chunk }

func scanChunks3DAs[T any](ctx context.Context, s session, table string, opts ScanOptions3D, project func(ScannedChunk3D) T) (scanPage[T], error) {
	var after []int64
	if opts.After != nil {
		after = []int64{opts.After.CX, opts.After.CY, opts.After.CZ}
	}
	return scanChunksChecked(ctx, s, table, 3, after, opts.Limit, opts.Since, opts.WithData, opts.Columns, opts.Epoch, opts.Where, opts.Selector, project)
}

// ScanChunksWithOptions reads one page from a read-only transaction's
// two-dimensional snapshot. The server refuses Since inside a transaction.
func (tx *Tx) ScanChunksWithOptions(ctx context.Context, table string, opts ScanOptions) (ChunkScanPage, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return scanChunks2D(ctx, tx, table, opts)
}

// ScanChunks3DWithOptions reads one page from a read-only transaction's
// three-dimensional snapshot. The server refuses Since inside a transaction.
func (tx *Tx) ScanChunks3DWithOptions(ctx context.Context, table string, opts ScanOptions3D) (ChunkScanPage3D, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return scanChunks3D(ctx, tx, table, opts)
}

// ScanChunks3D lists populated chunks in ascending x, then y, then z order.
func (c *Client) ScanChunks3D(ctx context.Context, table string, after *ChunkCoord3D, limit int) (ScanPage3D, error) {
	page, err := scanChunks3DAs(ctx, c, table, ScanOptions3D{After: after, Limit: limit}, func(chunk ScannedChunk3D) ChunkCoord3D {
		return ChunkCoord3D{CX: chunk.CX, CY: chunk.CY, CZ: chunk.CZ}
	})
	return ScanPage3D{More: page.More, Chunks: page.Chunks}, err
}

func scanChunksChecked[T any](ctx context.Context, s session, table string, dims int, after []int64, limit int, since *uint64, data bool, columns []string, expectedEpoch string, where *Condition, selector *ChunkSelector, project func(ScannedChunk3D) T) (scanPage[T], error) {
	const command = "SCAN CHUNKS"
	name, err := s.tableName(command, table)
	if err != nil {
		return scanPage[T]{}, err
	}
	if limit < 0 || (len(columns) != 0 && !data) {
		return scanPage[T]{}, requestErrorf(command, "use a nonnegative limit and WITH DATA for column projections")
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return scanPage[T]{}, err
	}
	filter, err := conditionText(command, where)
	if err != nil {
		return scanPage[T]{}, err
	}
	var selection string
	filtered := where != nil
	if selector != nil {
		if selector.Chunk != nil || selector.Chunk3D != nil || selector.dims() != dims {
			return scanPage[T]{}, requestErrorf(command, "select an area, ball or block range with the scan's dimensionality")
		}
		selection, err = selector.clause(command)
		if err != nil {
			return scanPage[T]{}, err
		}
		filtered = filtered || selector.Blocks != nil || selector.Blocks3D != nil
		selection = " " + selection
	}
	if filtered && since != nil && !data {
		return scanPage[T]{}, requestErrorf(command, "WHERE or BLOCKS with SINCE needs WITH DATA")
	}
	if expectedEpoch != "" && !validEpoch(expectedEpoch) {
		return scanPage[T]{}, requestErrorf(command, "invalid table epoch")
	}
	expectedEpoch = strings.ToLower(expectedEpoch)
	page, err := withSchema(ctx, s, name, func(schema *Schema) (scanPage[T], error) {
		if schema.Dims != dims {
			err := requestErrorf(command, "table %s needs %d coordinates", name, schema.Dims)
			if expectedEpoch == "" {
				return scanPage[T]{}, &staleSchemaError{err: err, local: true}
			}
			return scanPage[T]{}, err
		}
		if expectedEpoch != "" && schema.Epoch != "" && strings.ToLower(schema.Epoch) != expectedEpoch {
			return scanPage[T]{}, requestErrorf(command, "scan position belongs to another table epoch")
		}
		if _, err := formColumns(schema, columns); err != nil {
			return scanPage[T]{}, &staleSchemaError{err: err, local: true}
		}
		statement := "SCAN CHUNKS FROM " + name + selection
		if after != nil {
			statement += " AFTER"
			for _, axis := range after {
				statement += " " + coord(axis)
			}
		}
		if since != nil {
			statement += " SINCE " + strconv.FormatUint(*since, 10)
		}
		if limit > 0 {
			statement += " LIMIT " + strconv.Itoa(limit)
		}
		statement += filter
		params, err := encodeArgs(command, schema, conditionArgs(where))
		if err != nil {
			return scanPage[T]{}, err
		}
		if data {
			statement += " WITH DATA" + columnsClause(columns)
		}
		reply, err := s.call(ctx, statement, params)
		if isStaleInvalidArgument(err) {
			return scanPage[T]{}, &staleSchemaError{err: err}
		}
		if err != nil {
			return scanPage[T]{}, err
		}
		return decodeScanPage(schema, reply, dims, after, limit, since, data, columns, expectedEpoch, filtered, project)
	})
	return page, annotate(command, err)
}

func decodeScanPage[T any](schema *Schema, reply Reply, dims int, after []int64, limit int, since *uint64, data bool, columns []string, expectedEpoch string, filtered bool, project func(ScannedChunk3D) T) (scanPage[T], error) {
	bad := func(what string) (scanPage[T], error) {
		return scanPage[T]{}, protocolErrorf("SCAN CHUNKS", "%s", what)
	}
	chunks, haveChunks := reply.Lookup("chunks")
	more, haveMore := reply.Lookup("more")
	epoch, haveEpoch := reply.Lookup("epoch")
	position, havePosition := reply.Lookup("position")
	floor, haveFloor := reply.Lookup("retained_deletion_floor")
	if reply.Kind != ReplyMap || !haveChunks || chunks.Kind != ReplyArray || !haveMore || more.Kind != ReplyBoolean || !haveEpoch || epoch.Kind != ReplyBulk || !validEpoch(string(epoch.Bulk)) || !havePosition || !haveFloor {
		return bad("expected chunks, more, epoch, position and retained_deletion_floor")
	}
	page := scanPage[T]{More: more.Bool, Epoch: strings.ToLower(string(epoch.Bulk))}
	if expectedEpoch != "" && page.Epoch != expectedEpoch {
		return bad("table epoch changed during scan")
	}
	if schema.Epoch != "" && page.Epoch != strings.ToLower(schema.Epoch) {
		_, err := bad("table epoch changed during scan")
		if expectedEpoch == "" {
			return scanPage[T]{}, &staleSchemaError{err: err}
		}
		return scanPage[T]{}, err
	}
	var ok bool
	page.RetainedDeletionFloor, ok = floor.Uint64()
	if !ok {
		return bad("invalid retained deletion floor")
	}
	if since != nil && *since < page.RetainedDeletionFloor {
		return bad("scan history precedes the retained deletion floor")
	}
	if position.Kind != ReplyNull {
		value, valid := position.Uint64()
		if !valid {
			return bad("invalid completed frontier")
		}
		page.Position = &value
	}
	if limit > 0 && len(chunks.Array) > limit {
		return bad("scan page exceeds the requested limit")
	}
	page.Chunks = make([]T, 0, len(chunks.Array))
	fields := dims + 1
	if data {
		fields++
	}
	previous := after
	var lastPoint [3]int64
	for _, item := range chunks.Array {
		if item.Kind != ReplyArray || len(item.Array) < fields {
			return bad("invalid scan entry arity")
		}
		var axes [3]int64
		point := axes[:dims]
		for i := range point {
			point[i], ok = item.Array[i].Int64()
			if !ok {
				return bad("invalid scan coordinate")
			}
		}
		if previous != nil && !scanPointLess(previous, point) {
			return bad("scan coordinates do not advance in order")
		}
		copy(lastPoint[:], point)
		previous = lastPoint[:dims]
		version, valid := item.Array[dims].Uint64()
		if !valid || version == 0 || (since != nil && version <= *since) {
			return bad("invalid retained chunk version")
		}
		entry := ScannedChunk3D{CX: point[0], CY: point[1], Version: version}
		if dims == 3 {
			entry.CZ = point[2]
		}
		if data {
			deleted := item.Array[dims+1].Kind == ReplyNull
			entry.Deleted = &deleted
			if deleted {
				if since == nil {
					return bad("ordinary scan contains a tombstone")
				}
			} else {
				form, err := expectBulk(item.Array[dims+1], "SCAN CHUNKS")
				if err != nil {
					return scanPage[T]{}, err
				}
				entry.Chunk, err = decodeSectionedChunk(schema, form, columns...)
				if err != nil {
					return scanPage[T]{}, &staleSchemaError{err: err}
				}
				if entry.Chunk.Version != version {
					return bad("chunk form and scan version differ")
				}
			}
		}
		page.Chunks = append(page.Chunks, project(entry))
	}
	if filtered {
		next, ok := reply.Lookup("after")
		if !ok {
			return bad("expected after in a filtered scan")
		}
		if next.Kind != ReplyNull {
			point, valid := scanPoint(next, dims)
			if !valid || (after != nil && !scanPointLess(after, point)) || (previous != nil && scanPointLess(point, previous)) {
				return bad("invalid after coordinate")
			}
			page.After = &ChunkCoord3D{CX: point[0], CY: point[1]}
			if dims == 3 {
				page.After.CZ = point[2]
			}
		}
		if page.More != (page.After != nil) {
			return bad("after and more disagree")
		}
		return page, nil
	}
	if page.More && len(page.Chunks) == 0 {
		return bad("empty page reports more")
	}
	return page, nil
}

func scanPointLess(left, right []int64) bool {
	for i := range left {
		if left[i] != right[i] {
			return left[i] < right[i]
		}
	}
	return false
}

// ScanChunksWithOptions reads a two-dimensional page on a leased client.
func (p *Pool) ScanChunksWithOptions(ctx context.Context, table string, opts ScanOptions) (ChunkScanPage, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (ChunkScanPage, error) {
		return c.ScanChunksWithOptions(ctx, table, opts)
	})
}

// ScanChunks3DWithOptions reads a three-dimensional page on a leased client.
func (p *Pool) ScanChunks3DWithOptions(ctx context.Context, table string, opts ScanOptions3D) (ChunkScanPage3D, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (ChunkScanPage3D, error) {
		return c.ScanChunks3DWithOptions(ctx, table, opts)
	})
}

// ScanChunks3D lists populated three-dimensional chunks on a leased client.
func (p *Pool) ScanChunks3D(ctx context.Context, table string, after *ChunkCoord3D, limit int) (ScanPage3D, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (ScanPage3D, error) {
		return c.ScanChunks3D(ctx, table, after, limit)
	})
}

func allChunks3D(ctx context.Context, table string, limit int, scan func(context.Context, string, ScanOptions3D) (ChunkScanPage3D, error)) iter.Seq2[ChunkCoord3D, error] {
	return func(yield func(ChunkCoord3D, error) bool) {
		options := ScanOptions3D{Limit: limit}
		for {
			page, err := scan(ctx, table, options)
			if err != nil {
				yield(ChunkCoord3D{}, err)
				return
			}
			if options.Epoch == "" {
				options.Epoch = page.Epoch
			}
			for _, chunk := range page.Chunks {
				point := ChunkCoord3D{CX: chunk.CX, CY: chunk.CY, CZ: chunk.CZ}
				if !yield(point, nil) {
					return
				}
				options.After = &point
			}
			if !page.More {
				return
			}
		}
	}
}

// AllChunks3D walks every populated chunk while retaining one table lifetime.
func (c *Client) AllChunks3D(ctx context.Context, table string, limit int) iter.Seq2[ChunkCoord3D, error] {
	return allChunks3D(ctx, table, limit, c.ScanChunks3DWithOptions)
}

// AllChunks3D walks every three-dimensional page using leased clients.
func (p *Pool) AllChunks3D(ctx context.Context, table string, limit int) iter.Seq2[ChunkCoord3D, error] {
	return allChunks3D(ctx, table, limit, p.ScanChunks3DWithOptions)
}

func scanPoint(r Reply, dims int) ([]int64, bool) {
	if r.Kind != ReplyArray || len(r.Array) != dims {
		return nil, false
	}
	point := make([]int64, dims)
	for i := range point {
		n, ok := r.Array[i].Int64()
		if !ok {
			return nil, false
		}
		point[i] = n
	}
	return point, true
}

func coord2D(point *ChunkCoord3D) *ChunkCoord {
	if point == nil {
		return nil
	}
	return &ChunkCoord{CX: point.CX, CY: point.CY}
}
