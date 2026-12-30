package chunkdb

import (
	"cmp"
	"context"
	"errors"
	"iter"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/chunkform"
	"github.com/chunkdb/chunkdb-go/v2/internal/rangemap"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

type areaReplyOptions struct {
	response **areaResponseControl
	wire.AreaReplyOptions
}

func limitsForArea(info *ServerInfo, options []areaReplyOptions) (*wire.AreaReplyLimits, error) {
	if info == nil || info.MaxAreaChunks <= 0 || info.MaxResponseBytes <= 0 {
		return nil, requestErrorf("GET AREA", "negotiated reply limits must be positive")
	}
	if (info.Limits.MaxAreaChunks != 0 && info.Limits.MaxAreaChunks != uint64(info.MaxAreaChunks)) || (info.Limits.MaxAreaResponseBytes != 0 && info.Limits.MaxAreaResponseBytes != uint64(info.MaxResponseBytes)) {
		return nil, requestErrorf("GET AREA", "inconsistent negotiated reply limits")
	}
	limits := &wire.AreaReplyLimits{MaxBytes: uint64(info.MaxResponseBytes), MaxChunks: uint64(info.MaxAreaChunks)}
	if len(options) != 0 {
		limits.AreaReplyOptions = options[0].AreaReplyOptions
	}
	if limits.Limit != 0 && limits.Limit < limits.MaxChunks {
		limits.MaxChunks = limits.Limit
	}
	if limits.PointRows != 0 {
		limits.MaxChunks = limits.PointRows
	}
	return limits, nil
}

// GetBlock runs [Client.GetBlock] on a leased client.
func (p *Pool) GetBlock(ctx context.Context, table string, x, y int64, columns ...string) (Record, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (Record, error) {
		return c.GetBlock(ctx, table, x, y, columns...)
	})
}

// GetArea runs [Client.GetArea] on a leased client.
func (p *Pool) GetArea(ctx context.Context, table string, cx0, cy0, cx1, cy1 int64, columns ...string) ([]AreaChunk, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) ([]AreaChunk, error) {
		return c.GetArea(ctx, table, cx0, cy0, cx1, cy1, columns...)
	})
}

// GetAreaAround runs [Client.GetAreaAround] on a leased client.
func (p *Pool) GetAreaAround(ctx context.Context, table string, cx, cy, radius int64, columns ...string) ([]AreaChunk, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) ([]AreaChunk, error) {
		return c.GetAreaAround(ctx, table, cx, cy, radius, columns...)
	})
}

// ScanChunks runs [Client.ScanChunks] on a leased client.
func (p *Pool) ScanChunks(ctx context.Context, table string, after *ChunkCoord, limit int) (ScanPage, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (ScanPage, error) {
		return c.ScanChunks(ctx, table, after, limit)
	})
}

// GetBlock3D reads a three-dimensional block on a leased client.
func (p *Pool) GetBlock3D(ctx context.Context, table string, x, y, z int64, columns ...string) (Record, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (Record, error) {
		return c.GetBlock3D(ctx, table, x, y, z, columns...)
	})
}

// GetBlock3DWithOptions reads a block and selected metadata on a leased client.
func (p *Pool) GetBlock3DWithOptions(ctx context.Context, table string, x, y, z int64, opts ReadOptions, columns ...string) (BlockRead, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (BlockRead, error) {
		return c.GetBlock3DWithOptions(ctx, table, x, y, z, opts, columns...)
	})
}

// GetBlock3DWithMetadata reads a block and both versions on a leased client.
func (p *Pool) GetBlock3DWithMetadata(ctx context.Context, table string, x, y, z int64, columns ...string) (BlockRead, error) {
	return p.GetBlock3DWithOptions(ctx, table, x, y, z, ReadOptions{WithVersion: true, WithSchema: true}, columns...)
}

// GetArea3D reads an inclusive three-dimensional box on a leased client.
func (p *Pool) GetArea3D(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, columns ...string) ([]AreaChunk3D, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) ([]AreaChunk3D, error) {
		return c.GetArea3D(ctx, table, x0, y0, z0, x1, y1, z1, columns...)
	})
}

// GetArea3DWithSchema reads a box and its schema version on a leased client.
func (p *Pool) GetArea3DWithSchema(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, columns ...string) (AreaRead3D, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaRead3D, error) {
		return c.GetArea3DWithSchema(ctx, table, x0, y0, z0, x1, y1, z1, columns...)
	})
}

// GetAreaAround3D reads a three-dimensional ball on a leased client.
func (p *Pool) GetAreaAround3D(ctx context.Context, table string, x, y, z, radius int64, columns ...string) ([]AreaChunk3D, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) ([]AreaChunk3D, error) {
		return c.GetAreaAround3D(ctx, table, x, y, z, radius, columns...)
	})
}

// GetBlock reads block (x, y) of table ("" is the default table): the named
// columns, or every column of the client's cached schema. An absent block
// returns a nil Record and no error.
func (c *Client) GetBlock(ctx context.Context, table string, x, y int64, columns ...string) (Record, error) {
	return getBlock(ctx, c, table, x, y, columns)
}

func getBlock(ctx context.Context, s session, table string, x, y int64, columns []string, z ...int64) (Record, error) {
	result, err := getBlockWithOptions(ctx, s, table, x, y, ReadOptions{}, columns, z...)
	return result.Record, err
}

func getBlockWithOptions(ctx context.Context, s session, table string, x, y int64, opts ReadOptions, columns []string, z ...int64) (BlockRead, error) {
	return onOwner(ctx, s, "GET BLOCK", table, false, targetAt(true, x, y, z...), func(ctx context.Context, s session) (BlockRead, error) {
		return getOwnedBlock(ctx, s, table, x, y, opts, columns, z)
	})
}

func getOwnedBlock(ctx context.Context, s session, table string, x, y int64, opts ReadOptions, columns []string, z []int64) (BlockRead, error) {
	const command = "GET BLOCK"
	name, err := s.tableName(command, table)
	if err != nil {
		return BlockRead{}, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return BlockRead{}, err
	}
	record, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (BlockRead, error) {
		indexes, err := formColumns(schema, columns)
		if err != nil {
			return BlockRead{}, &staleSchemaError{err: err, local: true}
		}
		names := columnNames(schema, indexes)
		reply, err := s.call(ctx, "GET BLOCK "+coordinatePoint(x, y, z...)+" FROM "+name+columnsClause(names)+opts.clauses(), nil)
		if err != nil {
			if isStaleInvalidArgument(err) {
				return BlockRead{}, &staleSchemaError{err: err}
			}
			return BlockRead{}, err
		}
		result, row, err := parseBlockEnvelope(reply, opts)
		if err != nil {
			return BlockRead{}, err
		}
		if opts.WithSchema && result.SchemaVersion != schema.Version {
			return BlockRead{}, &staleSchemaError{err: protocolErrorf(command, "schema version changed during read")}
		}
		reply = row
		if reply.Kind == ReplyNull {
			return result, nil
		}
		if reply.Kind != ReplyArray || len(reply.Array) < len(indexes) {
			return BlockRead{}, &staleSchemaError{err: protocolErrorf(command, "expected %d values", len(indexes))}
		}
		record := make(Record, len(indexes))
		for i, index := range indexes {
			column := schema.Columns[index]
			value, err := decodeValue(column.Type, reply.Array[i])
			if err != nil {
				return BlockRead{}, &staleSchemaError{err: err}
			}
			record[column.Name] = value
		}
		result.Record = record
		return result, nil
	})
	return record, annotate(command, err)
}

// GetArea reads the chunks from (cx0, cy0) to (cx1, cy1) of table ("" is the
// default table), decoded like [Client.GetChunk]. It returns only chunks with a
// present block, in ascending CX then CY. One read covers at most
// [ServerInfo.MaxAreaChunks] chunks.
func (c *Client) GetArea(ctx context.Context, table string, cx0, cy0, cx1, cy1 int64, columns ...string) ([]AreaChunk, error) {
	return getArea(ctx, c, table, areaPage2D(cx0, cy0, cx1, cy1, nil, AreaPageOptions{}), columns)
}

// GetAreaAround reads the chunks within radius chunks of (cx, cy), like
// [Client.GetArea]. To keep only the chunks inside a box, use
// [Client.GetAreaAroundPage] with Unpaged and Within.
func (c *Client) GetAreaAround(ctx context.Context, table string, cx, cy, radius int64, columns ...string) ([]AreaChunk, error) {
	area, err := areaAround(cx, cy, radius)
	if err != nil {
		return nil, err
	}
	return getArea(ctx, c, table, area, columns)
}

func areaRange(cx0, cy0, cx1, cy1 int64) string {
	return coord(cx0) + " " + coord(cy0) + " TO " + coord(cx1) + " " + coord(cy1)
}

func areaAround(cx, cy, radius int64) (areaPageRequest, error) {
	if radius < 0 {
		return areaPageRequest{}, requestErrorf("GET AREA", "the radius must not be negative")
	}
	return areaPage2D(cx, cy, cx, cy, &radius, AreaPageOptions{}), nil
}

func getArea(ctx context.Context, s session, table string, area areaPageRequest, columns []string) ([]AreaChunk, error) {
	result, err := getAreaWithSchema(ctx, s, table, area, false, columns)
	return result.Chunks, err
}

func getAreaWithSchema(ctx context.Context, s session, table string, area areaPageRequest, withMetadata bool, columns []string) (AreaRead, error) {
	var result AreaRead
	answers := 0
	err := ask(ctx, s, divideRequest("GET AREA", table, area),
		func(ctx context.Context, s session, part selection[areaPageRequest]) (AreaRead, error) {
			return getOwnedArea(ctx, s, table, part.part.clause(), withMetadata, columns)
		},
		func(_ selection[areaPageRequest], read AreaRead) error {
			if answers++; answers == 1 {
				result = read
				return nil
			}
			result.Chunks = append(result.Chunks, read.Chunks...)
			result.SchemaVersion = min(result.SchemaVersion, read.SchemaVersion)
			return nil
		})
	if err != nil {
		return AreaRead{}, err
	}
	if answers > 1 {
		slices.SortFunc(result.Chunks, func(a, b AreaChunk) int {
			return cmp.Or(cmp.Compare(a.CX, b.CX), cmp.Compare(a.CY, b.CY))
		})
	}
	return result, nil
}

func getOwnedArea(ctx context.Context, s session, table, area string, withMetadata bool, columns []string) (AreaRead, error) {
	const command = "GET AREA"
	name, err := s.tableName(command, table)
	if err != nil {
		return AreaRead{}, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return AreaRead{}, err
	}
	chunks, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (AreaRead, error) {
		indexes, err := formColumns(schema, columns)
		if err != nil {
			return AreaRead{}, &staleSchemaError{err: err, local: true}
		}
		names := columnNames(schema, indexes)
		clause := ""
		if withMetadata {
			clause = " WITH SCHEMA"
		}
		var responseControl *areaResponseControl
		reply, err := s.call(ctx, "GET AREA "+area+" FROM "+name+columnsClause(names)+clause, nil, areaReplyOptions{response: &responseControl, AreaReplyOptions: wire.AreaReplyOptions{KnownShape: true, WithSchema: withMetadata}})
		if err != nil {
			if isStaleInvalidArgument(err) {
				return AreaRead{}, &staleSchemaError{err: err}
			}
			return AreaRead{}, err
		}
		return decodeAreaResponse(responseControl, func() (AreaRead, error) {
			result := AreaRead{}
			if withMetadata {
				if reply.Kind != ReplyArray || len(reply.Array) < 2 {
					return AreaRead{}, protocolErrorf(command, "invalid schema envelope")
				}
				version, ok := reply.Array[0].Uint64()
				if !ok {
					return AreaRead{}, protocolErrorf(command, "invalid schema version")
				}
				result.SchemaVersion = version
				if version != schema.Version {
					return AreaRead{}, &staleSchemaError{err: protocolErrorf(command, "schema version changed during read")}
				}
				reply = reply.Array[1]
			}
			if reply.Kind != ReplyArray {
				return AreaRead{}, protocolErrorf(command, "expected an array, got a reply of kind %d", reply.Kind)
			}
			if err := checkAreaDecodedCells(schema, indexes, len(reply.Array)); err != nil {
				return AreaRead{}, err
			}
			chunks := make([]AreaChunk, 0, len(reply.Array))
			for _, item := range reply.Array {
				if err := responseControl.checkpoint(); err != nil {
					return AreaRead{}, err
				}
				if item.Kind != ReplyArray || len(item.Array) < 3 {
					return AreaRead{}, protocolErrorf(command, "expected [cx, cy, chunk] entries")
				}
				cx, okX := item.Array[0].Int64()
				cy, okY := item.Array[1].Int64()
				form, err := expectBulk(item.Array[2], command)
				if !okX || !okY || err != nil {
					return AreaRead{}, protocolErrorf(command, "expected [cx, cy, chunk] entries")
				}
				chunk, err := decodeAreaChunk(schema, form, names, 0, "")
				if err != nil {
					return AreaRead{}, err
				}
				chunks = append(chunks, AreaChunk{CX: cx, CY: cy, Chunk: chunk})
			}
			result.Chunks = chunks
			return result, nil
		})
	})
	return chunks, annotate(command, err)
}

// ScanChunks lists populated chunks, including metadata-only chunks, of a
// two-dimensional table ("" is the default table). It orders them by CX then
// CY. Pass after to resume a scan.
// A cold schema cache requires DESCRIBE before the scan. Limit 0 takes the
// server's default and maximum, [ServerInfo.MaxScanLimit].
func (c *Client) ScanChunks(ctx context.Context, table string, after *ChunkCoord, limit int) (ScanPage, error) {
	page, err := scanCoordinates2D(ctx, c, table, ScanOptions{After: after, Limit: limit})
	return ScanPage{More: page.More, Chunks: page.Chunks}, err
}

// AllChunks walks the populated chunks of one two-dimensional table lifetime,
// limit chunks at a time (0 takes the server's default). It stops at the first
// error, which it yields.
//
//	for coord, err := range client.AllChunks(ctx, "", 0) {
//		if err != nil {
//			return err
//		}
//		...
//	}
func (c *Client) AllChunks(ctx context.Context, table string, limit int) iter.Seq2[ChunkCoord, error] {
	return func(yield func(ChunkCoord, error) bool) {
		opts := ScanOptions{Limit: limit}
		var cursor ChunkCoord
		epochs := make(rangeEpochs)
		for {
			page, err := scanCoordinates2D(ctx, c, table, opts)
			if err == nil {
				err = epochs.check(page.Ranges)
			}
			if err != nil {
				yield(ChunkCoord{}, err)
				return
			}
			opts.Epoch = page.Epoch
			for _, chunk := range page.Chunks {
				if !yield(chunk, nil) {
					return
				}
			}
			if !page.More {
				return
			}
			cursor = page.Chunks[len(page.Chunks)-1]
			opts.After = &cursor
		}
	}
}

// ChunkCoord3D addresses a chunk in a three-dimensional table.
type ChunkCoord3D struct{ CX, CY, CZ int64 }

// AreaChunk3D contains one populated chunk of a three-dimensional area.
type AreaChunk3D struct {
	CX, CY, CZ int64
	Chunk      *Chunk
}

// AreaRead3D contains area chunks and the schema version used for their forms.
type AreaRead3D struct {
	Chunks        []AreaChunk3D
	SchemaVersion uint64
}

// GetBlock3D reads one block with explicit three-axis coordinates.
func (c *Client) GetBlock3D(ctx context.Context, table string, x, y, z int64, columns ...string) (Record, error) {
	return getBlock(ctx, c, table, x, y, columns, z)
}

// GetBlock3DWithOptions reads one three-dimensional block and selected metadata.
func (c *Client) GetBlock3DWithOptions(ctx context.Context, table string, x, y, z int64, opts ReadOptions, columns ...string) (BlockRead, error) {
	return getBlockWithOptions(ctx, c, table, x, y, opts, columns, z)
}

// GetBlock3DWithMetadata reads one block with its chunk and schema versions.
func (c *Client) GetBlock3DWithMetadata(ctx context.Context, table string, x, y, z int64, columns ...string) (BlockRead, error) {
	return c.GetBlock3DWithOptions(ctx, table, x, y, z, ReadOptions{WithVersion: true, WithSchema: true}, columns...)
}

// GetArea3D reads an inclusive box of three-dimensional chunk coordinates.
func (c *Client) GetArea3D(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, columns ...string) ([]AreaChunk3D, error) {
	result, err := getArea3D(ctx, c, table, areaPage3D(x0, y0, z0, x1, y1, z1, nil, AreaPageOptions3D{}), false, columns)
	return result.Chunks, err
}

// GetArea3DWithSchema reads a box with the schema version used by its forms.
func (c *Client) GetArea3DWithSchema(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, columns ...string) (AreaRead3D, error) {
	return getArea3D(ctx, c, table, areaPage3D(x0, y0, z0, x1, y1, z1, nil, AreaPageOptions3D{}), true, columns)
}

// GetAreaAround3D reads the ball of chunk coordinates within radius of a
// center. To keep only the chunks inside a box, use
// [Client.GetAreaAroundPage3D] with Unpaged and Within.
func (c *Client) GetAreaAround3D(ctx context.Context, table string, x, y, z, radius int64, columns ...string) ([]AreaChunk3D, error) {
	area, err := areaAround3D(x, y, z, radius)
	if err != nil {
		return nil, err
	}
	result, err := getArea3D(ctx, c, table, area, false, columns)
	return result.Chunks, err
}

func areaRange3D(x0, y0, z0, x1, y1, z1 int64) string {
	return coordinatePoint(x0, y0, z0) + " TO " + coordinatePoint(x1, y1, z1)
}

func areaAround3D(x, y, z, radius int64) (areaPageRequest, error) {
	if radius < 0 {
		return areaPageRequest{}, requestErrorf("GET AREA", "the radius must not be negative")
	}
	return areaPage3D(x, y, z, x, y, z, &radius, AreaPageOptions3D{}), nil
}

func getArea3D(ctx context.Context, s session, table string, area areaPageRequest, withSchemaVersion bool, columns []string) (AreaRead3D, error) {
	var result AreaRead3D
	answers := 0
	err := ask(ctx, s, divideRequest("GET AREA", table, area),
		func(ctx context.Context, s session, part selection[areaPageRequest]) (AreaRead3D, error) {
			return getOwnedArea3D(ctx, s, table, part.part.clause(), withSchemaVersion, columns)
		},
		func(_ selection[areaPageRequest], read AreaRead3D) error {
			if answers++; answers == 1 {
				result = read
				return nil
			}
			result.Chunks = append(result.Chunks, read.Chunks...)
			result.SchemaVersion = min(result.SchemaVersion, read.SchemaVersion)
			return nil
		})
	if err != nil {
		return AreaRead3D{}, err
	}
	if answers > 1 {
		sortChunks3D(result.Chunks)
	}
	return result, nil
}

func sortChunks3D(chunks []AreaChunk3D) {
	slices.SortFunc(chunks, func(a, b AreaChunk3D) int {
		return comparePoints(ChunkCoord3D{a.CX, a.CY, a.CZ}, ChunkCoord3D{b.CX, b.CY, b.CZ})
	})
}

func getOwnedArea3D(ctx context.Context, s session, table, area string, withSchemaVersion bool, columns []string) (AreaRead3D, error) {
	const command = "GET AREA"
	name, err := s.tableName(command, table)
	if err != nil {
		return AreaRead3D{}, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return AreaRead3D{}, err
	}
	result, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (AreaRead3D, error) {
		if schema.Dims != 3 {
			return AreaRead3D{}, requestErrorf(command, "table %s is not three-dimensional", name)
		}
		indexes, err := formColumns(schema, columns)
		if err != nil {
			return AreaRead3D{}, &staleSchemaError{err: err, local: true}
		}
		names := columnNames(schema, indexes)
		clause := ""
		if withSchemaVersion {
			clause = " WITH SCHEMA"
		}
		var responseControl *areaResponseControl
		reply, err := s.call(ctx, "GET AREA "+area+" FROM "+name+columnsClause(names)+clause, nil, areaReplyOptions{response: &responseControl, AreaReplyOptions: wire.AreaReplyOptions{KnownShape: true, WithSchema: withSchemaVersion}})
		if err != nil {
			if isStaleInvalidArgument(err) {
				return AreaRead3D{}, &staleSchemaError{err: err}
			}
			return AreaRead3D{}, err
		}
		return decodeAreaResponse(responseControl, func() (AreaRead3D, error) {
			var result AreaRead3D
			if withSchemaVersion {
				if reply.Kind != ReplyArray || len(reply.Array) < 2 {
					return AreaRead3D{}, protocolErrorf(command, "invalid schema envelope")
				}
				version, ok := reply.Array[0].Uint64()
				if !ok {
					return AreaRead3D{}, protocolErrorf(command, "invalid schema version")
				}
				if version != schema.Version {
					return AreaRead3D{}, &staleSchemaError{err: protocolErrorf(command, "schema version changed during read")}
				}
				result.SchemaVersion = version
				reply = reply.Array[1]
			}
			if reply.Kind != ReplyArray {
				return AreaRead3D{}, protocolErrorf(command, "expected an array of chunks")
			}
			if err := checkAreaDecodedCells(schema, indexes, len(reply.Array)); err != nil {
				return AreaRead3D{}, err
			}
			result.Chunks = make([]AreaChunk3D, 0, len(reply.Array))
			for _, item := range reply.Array {
				if err := responseControl.checkpoint(); err != nil {
					return AreaRead3D{}, err
				}
				if item.Kind != ReplyArray || len(item.Array) < 4 {
					return AreaRead3D{}, protocolErrorf(command, "expected [cx, cy, cz, chunk] entries")
				}
				x, okX := item.Array[0].Int64()
				y, okY := item.Array[1].Int64()
				z, okZ := item.Array[2].Int64()
				form, err := expectBulk(item.Array[3], command)
				if !okX || !okY || !okZ || err != nil {
					return AreaRead3D{}, protocolErrorf(command, "expected [cx, cy, cz, chunk] entries")
				}
				chunk, err := decodeAreaChunk(schema, form, names, 0, "")
				if err != nil {
					return AreaRead3D{}, err
				}
				result.Chunks = append(result.Chunks, AreaChunk3D{CX: x, CY: y, CZ: z, Chunk: chunk})
			}
			return result, nil
		})
	})
	return result, annotate(command, err)
}

// ChunkCoord is a chunk coordinate; chunk coordinates count chunks, not
// blocks.
type ChunkCoord struct {
	CX int64
	CY int64
}

// AreaChunk is one chunk of an area read.
type AreaChunk struct {
	CX    int64
	CY    int64
	Chunk *Chunk
}

// ScanPage is one page of [Client.ScanChunks].
type ScanPage struct {
	// Chunks are populated chunks, including chunks with only metadata,
	// in ascending CX then CY.
	Chunks []ChunkCoord
	// More reports whether chunks follow the last one; pass the last one as
	// the next call's after.
	More bool
}

// AreaPageOptions selects one bounded page of requested two-dimensional cells.
// Limit zero uses the negotiated maximum; After is the previous page's cursor.
type AreaPageOptions struct {
	Limit uint64
	// After can lie outside the selection on a server with the area_within
	// feature. The page then starts at the first selected cell after it, so one
	// cursor can continue several areas. An older server refuses such a cursor.
	After *ChunkCoord
	// Within keeps only the chunks of a round area inside this box; see
	// [Around.Within]. Only [Client.GetAreaAroundPage] takes it.
	Within *Area
	// Unpaged requests the whole selection in one reply within server limits.
	// It requires zero Limit and nil After.
	Unpaged bool
	// Scale and Reduction read each chunk downsampled: every Scale blocks on
	// each axis become one sample whose values Reduction picks from the
	// group's present blocks; a sample is present when one of them is.
	// Scale must divide every chunk side; the chunks then have Scale and
	// Reduction set. Zero and "" read full chunks. Needs the area_scale
	// feature.
	Scale     int
	Reduction Reduction
	// Where keeps only blocks that satisfy a server condition.
	Where *Condition
	// AllowScan permits a coordinate scan for rectangular [Client.GetBlocksPage] with Where.
	AllowScan bool
}

// AreaPageOptions3D selects one bounded three-dimensional area page.
type AreaPageOptions3D struct {
	Limit uint64
	// After has the same semantics as [AreaPageOptions.After].
	After *ChunkCoord3D
	// Within has the same semantics as [AreaPageOptions.Within]. Only
	// [Client.GetAreaAroundPage3D] takes it.
	Within *Area3D
	// Unpaged has the same semantics as [AreaPageOptions.Unpaged].
	Unpaged   bool
	Scale     int
	Reduction Reduction
	// Where keeps only blocks that satisfy a server condition.
	Where *Condition
	// AllowScan permits a coordinate scan for rectangular [Client.GetBlocksPage3D] with Where.
	AllowScan bool
}

// AreaPage contains populated chunks and an unfinished page's continuation cursor.
// An unfinished page can be empty; its cursor still advances over empty cells.
type AreaPage struct {
	Chunks        []AreaChunk
	More          bool
	After         *ChunkCoord
	SchemaVersion uint64
}

// AreaPage3D is a three-dimensional area page with an exact cursor.
type AreaPage3D struct {
	Chunks        []AreaChunk3D
	More          bool
	After         *ChunkCoord3D
	SchemaVersion uint64
}

// areaPageRequest selects the chunks of the box from first to last. With a
// radius only those within it of center: the box is then WITHIN, or every
// coordinate without it.
type areaPageRequest struct {
	dims        int
	first, last [3]int64
	center      [3]int64
	radius      *uint64
	within      bool
	after       *[3]int64
	limit       uint64
	unpaged     bool
	scale       int
	reduction   Reduction
	where       *Condition
	blocks      bool
	allowScan   bool
	// sizes receives the length of each chunk form of a page.
	sizes *[]int64
}

type areaResponseControl struct {
	connection *conn
	deadline   callDeadline
}

func (c *areaResponseControl) checkpoint() error {
	if c.deadline.ctx.Err() != nil {
		return c.deadline.err()
	}
	if end, exists := c.deadline.ctx.Deadline(); exists && !time.Now().Before(end) {
		return c.deadline.err()
	}
	return nil
}

func decodeAreaResponse[T any](control *areaResponseControl, decode func() (T, error)) (T, error) {
	var value T
	if control == nil {
		return value, protocolErrorf("GET AREA", "response has no validation deadline")
	}
	defer control.deadline.cancel()
	err := control.checkpoint()
	if err == nil {
		value, err = decode()
	}
	if expired := control.checkpoint(); expired != nil {
		var zero T
		value = zero
		err = expired
	}
	var typed *Error
	var stale *staleSchemaError
	var limit *areaDecodeLimitError
	if err != nil && errors.As(err, &typed) && (typed.Phase == PhaseTimeout || typed.Phase == PhaseProtocol && !errors.As(err, &stale) && !errors.As(err, &limit)) {
		_ = control.connection.shutdown(err)
	}
	return value, err
}

func decodeAreaChunk(schema *Schema, data []byte, names []string, scale int, reduction Reduction) (*Chunk, error) {
	form, err := parseSectionedForm(data, math.MaxUint32, false)
	if err != nil {
		return nil, err
	}
	if form.Header.Schema != schema.Version {
		return nil, &staleSchemaError{err: protocolErrorf("GET AREA", "chunk form schema version changed during read")}
	}
	if scale != 0 {
		actual, actualReduction, err := formScale(form, schema, schema.ChunkDepth)
		if err != nil {
			return nil, err
		}
		if actual != scale || actualReduction != reduction {
			return nil, protocolErrorf("GET AREA", "chunk form has scale %d USING %s, not the requested %d USING %s", actual, actualReduction, scale, reduction)
		}
	}
	return decodeChunkForm(schema, data, scale != 0, names)
}

func copyAreaPageOptions(options AreaPageOptions) AreaPageOptions {
	if options.After != nil {
		point := *options.After
		options.After = &point
	}
	if options.Within != nil {
		box := *options.Within
		options.Within = &box
	}
	return options
}

func copyAreaPageOptions3D(options AreaPageOptions3D) AreaPageOptions3D {
	if options.After != nil {
		point := *options.After
		options.After = &point
	}
	if options.Within != nil {
		box := *options.Within
		options.Within = &box
	}
	return options
}

func areaPage2D(x0, y0, x1, y1 int64, radius *int64, options AreaPageOptions) areaPageRequest {
	request := areaPageRequest{dims: 2, first: [3]int64{x0, y0}, last: [3]int64{x1, y1}, limit: options.Limit, unpaged: options.Unpaged, scale: options.Scale, reduction: options.Reduction, where: options.Where, allowScan: options.AllowScan}
	if radius != nil {
		request.setBall(*radius)
	}
	if box := options.Within; box != nil {
		request.within = true
		request.first, request.last = [3]int64{box.CX0, box.CY0}, [3]int64{box.CX1, box.CY1}
	}
	if options.After != nil {
		point := [3]int64{options.After.CX, options.After.CY}
		request.after = &point
	}
	return request
}

func areaPage3D(x0, y0, z0, x1, y1, z1 int64, radius *int64, options AreaPageOptions3D) areaPageRequest {
	request := areaPageRequest{dims: 3, first: [3]int64{x0, y0, z0}, last: [3]int64{x1, y1, z1}, limit: options.Limit, unpaged: options.Unpaged, scale: options.Scale, reduction: options.Reduction, where: options.Where, allowScan: options.AllowScan}
	if radius != nil {
		request.setBall(*radius)
	}
	if box := options.Within; box != nil {
		request.within = true
		request.first, request.last = [3]int64{box.CX0, box.CY0, box.CZ0}, [3]int64{box.CX1, box.CY1, box.CZ1}
	}
	if options.After != nil {
		point := [3]int64{options.After.CX, options.After.CY, options.After.CZ}
		request.after = &point
	}
	return request
}

// setBall turns the first corner into the center of a ball.
func (r *areaPageRequest) setBall(radius int64) {
	size := uint64(radius)
	r.radius, r.center = &size, r.first
	for i := range r.dims {
		r.first[i], r.last[i] = math.MinInt64, math.MaxInt64
	}
}

func (r areaPageRequest) valid(command string) error {
	if r.unpaged && (r.limit != 0 || r.after != nil) {
		return requestErrorf(command, "an unpaged selection takes no LIMIT or AFTER")
	}
	if r.radius != nil && *r.radius > math.MaxInt64 {
		return requestErrorf(command, "the radius must not be negative")
	}
	if r.within && r.radius == nil {
		return requestErrorf(command, "Within needs a center and a radius")
	}
	for i := range r.dims {
		if r.first[i] > r.last[i] {
			return requestErrorf(command, "endpoints must be ordered")
		}
	}
	return nil
}

func areaPointLess(left, right [3]int64, dims int) bool {
	for i := range dims {
		if left[i] != right[i] {
			return left[i] < right[i]
		}
	}
	return false
}

func (r areaPageRequest) contains(point [3]int64) bool {
	for i := range r.dims {
		if point[i] < r.first[i] || point[i] > r.last[i] {
			return false
		}
	}
	return r.radius == nil || r.radiusLeft(point, r.dims).Sign() >= 0
}

// radiusLeft is the square of the radius without the squared distances of
// every axis but except. It is negative if they already exceed the radius.
func (r areaPageRequest) radiusLeft(point [3]int64, except int) *big.Int {
	left := new(big.Int).SetUint64(*r.radius)
	left.Mul(left, left)
	var distance, center big.Int
	for i := range r.dims {
		if i == except {
			continue
		}
		distance.SetInt64(point[i])
		center.SetInt64(r.center[i])
		distance.Sub(&distance, &center)
		left.Sub(left, distance.Mul(&distance, &distance))
	}
	return left
}

// nearest is the cell of the box closest to the center of a ball. The ball has
// a cell in the box only if it has this one.
func (r areaPageRequest) nearest() [3]int64 {
	var point [3]int64
	for i := range r.dims {
		point[i] = min(max(r.center[i], r.first[i]), r.last[i])
	}
	return point
}

// bounds returns the lowest and highest value of axis among the cells that
// share the earlier axes of point. Such a cell must exist.
func (r areaPageRequest) bounds(point [3]int64, axis int) (int64, int64) {
	first, last := r.first[axis], r.last[axis]
	if r.radius == nil {
		return first, last
	}
	closest := r.nearest()
	copy(closest[:axis], point[:axis])
	reach := r.radiusLeft(closest, axis)
	reach.Sqrt(reach)
	center := big.NewInt(r.center[axis])
	if low := new(big.Int).Sub(center, reach); low.IsInt64() {
		first = max(first, low.Int64())
	}
	if high := new(big.Int).Add(center, reach); high.IsInt64() {
		last = min(last, high.Int64())
	}
	return first, last
}

// lowest sets the axes of point from axis on to its first cell.
func (r areaPageRequest) lowest(point [3]int64, axis int) *[3]int64 {
	for ; axis < r.dims; axis++ {
		point[axis], _ = r.bounds(point, axis)
	}
	return &point
}

// firstPoint returns the first requested cell, or nil without one.
func (r areaPageRequest) firstPoint() *[3]int64 {
	if !r.contains(r.nearest()) {
		return nil
	}
	if r.after != nil {
		return r.next(*r.after)
	}
	return r.lowest([3]int64{}, 0)
}

// next returns the first cell after point, which can lie outside the area, or
// nil without one. The area must have a cell.
func (r areaPageRequest) next(point [3]int64) *[3]int64 {
	var last [3]int64
	axis := 0
	for ; axis < r.dims; axis++ {
		var first int64
		first, last[axis] = r.bounds(point, axis)
		if point[axis] < first {
			return r.lowest(point, axis)
		}
		if point[axis] > last[axis] {
			break
		}
	}
	for axis--; axis >= 0; axis-- {
		if point[axis] < last[axis] {
			point[axis]++
			return r.lowest(point, axis+1)
		}
	}
	return nil
}

func areaPointText(point [3]int64, dims int) string {
	values := make([]string, dims)
	for i := range dims {
		values[i] = coord(point[i])
	}
	return strings.Join(values, " ")
}

func (r areaPageRequest) clause() string {
	box := areaPointText(r.first, r.dims) + " TO " + areaPointText(r.last, r.dims)
	if r.radius == nil {
		return box
	}
	ball := "AROUND " + areaPointText(r.center, r.dims) + " RADIUS " + strconv.FormatUint(*r.radius, 10)
	if r.within {
		ball += " WITHIN " + box
	}
	return ball
}

func areaReplyPoint(reply Reply, dims int) ([3]int64, error) {
	var point [3]int64
	if reply.Kind != ReplyArray || len(reply.Array) != dims {
		return point, protocolErrorf("GET AREA", "cursor has the wrong coordinate arity")
	}
	for i := range dims {
		value, ok := reply.Array[i].Int64()
		if !ok {
			return point, protocolErrorf("GET AREA", "coordinate is outside int64")
		}
		point[i] = value
	}
	return point, nil
}

func validateAreaPage(reply Reply, request areaPageRequest, maxChunks uint64, checkpoints ...func() error) ([]Reply, bool, *[3]int64, error) {
	var check func() error
	if len(checkpoints) != 0 {
		check = checkpoints[0]
	}
	if err := areaCheckpoint(check); err != nil {
		return nil, false, nil, err
	}
	bad := func(message string) ([]Reply, bool, *[3]int64, error) {
		return nil, false, nil, protocolErrorf("GET AREA", "%s", message)
	}
	chunks, more, cursor := reply, Reply{Kind: ReplyBoolean}, Reply{Kind: ReplyNull}
	if !request.unpaged {
		if reply.Kind != ReplyMap {
			return bad("expected an area page map")
		}
		fields := make(map[string]Reply, 3)
		for _, entry := range reply.Map {
			if err := areaCheckpoint(check); err != nil {
				return nil, false, nil, err
			}
			name := ""
			if entry.Key.Kind == ReplyBulk {
				name = string(entry.Key.Bulk)
			} else if entry.Key.Kind == ReplySimple {
				name = entry.Key.Text
			}
			if name == "chunks" || name == "more" || name == "after" {
				if _, exists := fields[name]; exists {
					return bad("duplicate page field")
				}
				fields[name] = entry.Value
			}
		}
		chunks, more, cursor = fields["chunks"], fields["more"], fields["after"]
	}
	if chunks.Kind != ReplyArray || more.Kind != ReplyBoolean || cursor.Kind == 0 {
		return bad("missing page fields")
	}
	limit := request.limit
	if limit == 0 {
		limit = maxChunks
	}
	if limit > maxChunks {
		return bad("page limit exceeds negotiated bound")
	}
	if uint64(len(chunks.Array)) > limit || uint64(len(chunks.Array)) > maxChunks {
		return bad("too many returned chunks")
	}
	var after *[3]int64
	if cursor.Kind != ReplyNull {
		point, err := areaReplyPoint(cursor, request.dims)
		if err != nil {
			return nil, false, nil, err
		}
		if !request.contains(point) || (request.after != nil && !areaPointLess(*request.after, point, request.dims)) {
			return bad("cursor does not advance within selector")
		}
		after = &point
	}
	if more.Bool == (after == nil) {
		return bad("only unfinished pages have a continuation cursor")
	}
	valid, err := request.validProgress(after, limit, check)
	if err != nil {
		return nil, false, nil, err
	}
	if !valid {
		return bad("continuation or completion exceeds requested cell limit")
	}
	previous := request.after
	for _, row := range chunks.Array {
		if err := areaCheckpoint(check); err != nil {
			return nil, false, nil, err
		}
		if row.Kind != ReplyArray || len(row.Array) < request.dims+1 {
			return bad("chunk row is missing fields")
		}
		point, err := areaReplyPoint(Reply{Kind: ReplyArray, Array: row.Array[:request.dims]}, request.dims)
		if err != nil {
			return nil, false, nil, err
		}
		if !request.contains(point) || (previous != nil && !areaPointLess(*previous, point, request.dims)) || (after != nil && areaPointLess(*after, point, request.dims)) {
			return bad("chunk rows are outside completed page or unordered")
		}
		if row.Array[request.dims].Kind != ReplyBulk {
			return bad("chunk form must be a bulk string")
		}
		previous = &point
	}
	return chunks.Array, more.Bool, after, nil
}

func (c *Client) areaInfo(ctx context.Context) (*ServerInfo, error) {
	cn, err := c.connection(ctx)
	if err != nil {
		return nil, err
	}
	return cn.info, nil
}

func (tx *Tx) areaInfo(ctx context.Context) (*ServerInfo, error) {
	if tx.done {
		return nil, requestErrorf("GET AREA", "the transaction has ended")
	}
	if tx.conflict != nil {
		return nil, tx.conflict
	}
	if err := tx.ready(ctx); err != nil {
		return nil, err
	}
	if err := tx.conn.terminalError(); err != nil {
		return nil, err
	}
	return tx.conn.info, nil
}

func getAreaPage(ctx context.Context, s session, table string, request areaPageRequest, columns []string) (AreaPage3D, error) {
	command := "GET AREA"
	if request.blocks {
		command = "GET BLOCKS"
	}
	c := routedClient(s)
	if c == nil || request.unpaged {
		return wholeAreaPage(ctx, s, nil, command, table, request, columns)
	}
	if err := request.valid("GET AREA"); err != nil {
		return AreaPage3D{}, err
	}
	name, err := c.tableName(command, table)
	if err != nil {
		return AreaPage3D{}, err
	}
	r := &route{client: c, command: command, table: name}
	if err := r.resolve(ctx); err != nil {
		return AreaPage3D{}, annotate(command, err)
	}
	var pieces []rangemap.Piece
	if r.known != nil {
		// Only the server refuses an invalid area.
		pieces, _ = r.known.Cover(request.chunkArea(r.shape))
	}
	if len(pieces) < 2 {
		page, err := wholeAreaPage(ctx, s, r, command, table, request, columns)
		var crossing *CrossRangeError
		if !errors.As(err, &crossing) {
			return page, err
		}
		// The area lies in several ranges since the map was read.
		if err := r.resolve(ctx); err != nil || r.known == nil {
			return AreaPage3D{}, cmp.Or(err, error(crossing))
		}
		if pieces, err = r.known.Cover(request.chunkArea(r.shape)); err != nil || len(pieces) < 2 {
			return AreaPage3D{}, crossing
		}
	}
	return mergeAreaPage(ctx, s, r, pieces, request, columns)
}

// wholeAreaPage reads an area without pages from all owners, or a page of an
// area that one of them has.
func wholeAreaPage(ctx context.Context, s session, r *route, command, table string, request areaPageRequest, columns []string) (AreaPage3D, error) {
	q := divideRequest(command, table, request)
	q.route, q.split = r, request.unpaged
	var result AreaPage3D
	answers := 0
	err := ask(ctx, s, q,
		func(ctx context.Context, s session, part selection[areaPageRequest]) (AreaPage3D, error) {
			return getOwnedAreaPage(ctx, s, table, part.part, columns)
		},
		func(_ selection[areaPageRequest], page AreaPage3D) error {
			if answers++; answers == 1 {
				result = page
				return nil
			}
			result.Chunks = append(result.Chunks, page.Chunks...)
			result.SchemaVersion = min(result.SchemaVersion, page.SchemaVersion)
			return nil
		})
	if err != nil {
		return AreaPage3D{}, err
	}
	if answers > 1 {
		sortChunks3D(result.Chunks)
	}
	return result, nil
}

// mergeAreaPage makes one page from the pages of several owners.
func mergeAreaPage(ctx context.Context, s session, r *route, pieces []rangemap.Piece, request areaPageRequest, columns []string) (AreaPage3D, error) {
	group, _ := r.known.Group(pieces[0].Group)
	peer, err := r.client.peer(ctx, group)
	if err != nil {
		return AreaPage3D{}, err
	}
	info, err := peer.areaInfo(ctx)
	if err != nil {
		return AreaPage3D{}, annotate(r.command, err)
	}
	limits, err := limitsForArea(info, nil)
	if err != nil {
		return AreaPage3D{}, err
	}
	if request.limit > limits.MaxChunks {
		return AreaPage3D{}, requestErrorf("GET AREA", "limit exceeds MaxAreaChunks")
	}
	rows := cmp.Or(request.limit, limits.MaxChunks)
	m := &merged[*Chunk]{command: r.command, r: r, s: s, limits: rangemap.Limits{Rows: int(rows), Bytes: int64(limits.MaxBytes)}}
	if request.after != nil {
		after := rangemap.Point(*request.after)
		m.after = &after
	}
	var version uint64
	m.read = func(ctx context.Context, s session, piece rangemap.Piece) (rangemap.Page[*Chunk], error) {
		var page rangemap.Page[*Chunk]
		info, err := s.areaInfo(ctx)
		if err != nil {
			return page, err
		}
		var sizes []int64
		part := request.inPiece(r.shape, piece.Area)
		part.sizes = &sizes
		part.limit = min(rows, uint64(max(1, info.MaxAreaChunks)))
		read, err := getOwnedAreaPage(ctx, s, r.table, part, columns)
		if err != nil {
			return page, err
		}
		if version == 0 || read.SchemaVersion < version {
			version = read.SchemaVersion
		}
		for i, chunk := range read.Chunks {
			page.Rows = append(page.Rows, rangemap.Row[*Chunk]{Point: rangemap.Point{chunk.CX, chunk.CY, chunk.CZ}, Size: sizes[i], Value: chunk.Chunk})
		}
		if read.After != nil {
			page.After = &rangemap.Point{read.After.CX, read.After.CY, read.After.CZ}
		}
		return page, nil
	}
	page, err := m.page(ctx, pieces)
	if err != nil {
		return AreaPage3D{}, annotate(r.command, err)
	}
	result := AreaPage3D{SchemaVersion: version, More: page.After != nil, Chunks: make([]AreaChunk3D, len(page.Rows))}
	for i, row := range page.Rows {
		result.Chunks[i] = AreaChunk3D{row.Point[0], row.Point[1], row.Point[2], row.Value}
	}
	if page.After != nil {
		after := chunkCoord(*page.After)
		result.After = &after
	}
	return result, nil
}

func getOwnedAreaPage(ctx context.Context, s session, table string, request areaPageRequest, columns []string) (AreaPage3D, error) {
	return repeatRead(ctx, s, func(ctx context.Context) (AreaPage3D, error) {
		return getMemberAreaPage(ctx, s, table, request, columns)
	})
}

func getMemberAreaPage(ctx context.Context, s session, table string, request areaPageRequest, columns []string) (AreaPage3D, error) {
	command := "GET AREA"
	if request.blocks {
		command = "GET BLOCKS"
	}
	if request.allowScan && (!request.blocks || request.where == nil) {
		return AreaPage3D{}, requestErrorf(command, "ALLOW SCAN requires GET BLOCKS with WHERE")
	}
	if err := request.valid("GET AREA"); err != nil {
		return AreaPage3D{}, err
	}
	condition, err := conditionText(command, request.where)
	if err != nil {
		return AreaPage3D{}, err
	}
	name, err := s.tableName(command, table)
	if err != nil {
		return AreaPage3D{}, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return AreaPage3D{}, err
	}
	ctx, err = pinSession(ctx, s)
	if err != nil {
		return AreaPage3D{}, err
	}
	info, err := s.areaInfo(ctx)
	if err != nil {
		return AreaPage3D{}, err
	}
	scale, err := scaleClause(request.scale, request.reduction)
	if err != nil {
		return AreaPage3D{}, err
	}
	if !request.unpaged && !info.Supports("area_paging") {
		return AreaPage3D{}, requestErrorf("GET AREA", "the server does not support area_paging")
	}
	if (request.blocks || request.where != nil) && !info.Supports("block_selection") {
		return AreaPage3D{}, requestErrorf(command, "the server does not support block_selection")
	}
	if request.within {
		if err := requireFeature(info, command, featureAreaWithin); err != nil {
			return AreaPage3D{}, err
		}
	}
	if request.allowScan && !info.Supports("block_value_lookup") {
		return AreaPage3D{}, requestErrorf(command, "the server does not support block_value_lookup")
	}
	if scale != "" && !info.Supports("area_scale") {
		return AreaPage3D{}, requestErrorf("GET AREA", "the server does not support area_scale")
	}
	limits, err := limitsForArea(info, nil)
	if err != nil {
		return AreaPage3D{}, err
	}
	if request.limit > limits.MaxChunks {
		return AreaPage3D{}, requestErrorf("GET AREA", "limit exceeds MaxAreaChunks")
	}
	limit := request.limit
	if limit == 0 {
		limit = limits.MaxChunks
	}
	result, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (AreaPage3D, error) {
		dims := schema.Dims
		if dims == 0 {
			dims = 2
		}
		if dims != request.dims {
			return AreaPage3D{}, requestErrorf("GET AREA", "selector has wrong table dimensionality")
		}
		indexes, err := formColumns(schema, columns)
		if err != nil {
			return AreaPage3D{}, &staleSchemaError{err: err, local: true}
		}
		names := columnNames(schema, indexes)
		replyRequest := request
		if request.blocks {
			for i, side := range [3]int{schema.ChunkWidth, schema.ChunkHeight, schema.ChunkDepth} {
				if i == request.dims {
					break
				}
				replyRequest.first[i], _ = floorDivMod(request.first[i], int64(side))
				replyRequest.last[i], _ = floorDivMod(request.last[i], int64(side))
			}
		}
		statement := command + " " + request.clause() + " FROM " + name + columnsClause(names)
		if !request.unpaged {
			statement += " LIMIT " + strconv.FormatUint(limit, 10)
		}
		if request.after != nil {
			statement += " AFTER " + areaPointText(*request.after, request.dims)
		}
		statement += " WITH SCHEMA" + scale + condition
		if request.allowScan {
			statement += " ALLOW SCAN"
		}
		var params [][]byte
		if request.where != nil {
			params, err = encodeArgs(command, schema, request.where.Args)
			if err != nil {
				return AreaPage3D{}, err
			}
		}
		var responseControl *areaResponseControl
		reply, err := s.call(ctx, statement, params, areaReplyOptions{response: &responseControl, AreaReplyOptions: wire.AreaReplyOptions{KnownShape: true, Page: !request.unpaged, WithSchema: true, Limit: limit}})
		if err != nil {
			if isStaleInvalidArgument(err) {
				return AreaPage3D{}, &staleSchemaError{err: err}
			}
			return AreaPage3D{}, err
		}
		return decodeAreaResponse(responseControl, func() (AreaPage3D, error) {
			if reply.Kind != ReplyArray || len(reply.Array) < 2 {
				return AreaPage3D{}, protocolErrorf("GET AREA", "invalid schema envelope")
			}
			version, ok := reply.Array[0].Uint64()
			if !ok {
				return AreaPage3D{}, protocolErrorf("GET AREA", "invalid schema version")
			}
			if version != schema.Version {
				return AreaPage3D{}, &staleSchemaError{err: protocolErrorf("GET AREA", "schema version changed during read")}
			}
			rows, more, after, err := validateAreaPage(reply.Array[1], replyRequest, limits.MaxChunks, responseControl.checkpoint)
			if err != nil {
				return AreaPage3D{}, err
			}
			if err := checkScaledAreaDecodedCells(schema, indexes, len(rows), request.scale); err != nil {
				return AreaPage3D{}, err
			}
			page := AreaPage3D{More: more, SchemaVersion: version, Chunks: make([]AreaChunk3D, 0, len(rows))}
			if after != nil {
				page.After = &ChunkCoord3D{CX: after[0], CY: after[1], CZ: after[2]}
			}
			if request.sizes != nil {
				*request.sizes = nil
			}
			for _, row := range rows {
				if err := responseControl.checkpoint(); err != nil {
					return AreaPage3D{}, err
				}
				if request.sizes != nil {
					*request.sizes = append(*request.sizes, int64(len(row.Array[request.dims].Bulk)))
				}
				point, _ := areaReplyPoint(Reply{Kind: ReplyArray, Array: row.Array[:request.dims]}, request.dims)
				chunk, err := decodeAreaChunk(schema, row.Array[request.dims].Bulk, names, request.scale, request.reduction)
				if err != nil {
					return AreaPage3D{}, err
				}
				page.Chunks = append(page.Chunks, AreaChunk3D{CX: point[0], CY: point[1], CZ: point[2], Chunk: chunk})
			}
			return page, nil
		})
	})
	return result, annotate(command, err)
}

func areaPageAs2D(page AreaPage3D, err error) (AreaPage, error) {
	if err != nil {
		return AreaPage{}, annotate("GET AREA", err)
	}
	result := AreaPage{More: page.More, SchemaVersion: page.SchemaVersion, Chunks: make([]AreaChunk, 0, len(page.Chunks))}
	if page.After != nil {
		result.After = &ChunkCoord{CX: page.After.CX, CY: page.After.CY}
	}
	for _, chunk := range page.Chunks {
		result.Chunks = append(result.Chunks, AreaChunk{CX: chunk.CX, CY: chunk.CY, Chunk: chunk.Chunk})
	}
	return result, nil
}

// GetAreaPage reads one rectangular page, including schema metadata and empty-cell progress.
func (c *Client) GetAreaPage(ctx context.Context, table string, x0, y0, x1, y1 int64, options AreaPageOptions, columns ...string) (AreaPage, error) {
	return areaPageAs2D(getAreaPage(ctx, c, table, areaPage2D(x0, y0, x1, y1, nil, options), columns))
}

// GetAreaAroundPage reads one page from an inclusive Euclidean disc.
func (c *Client) GetAreaAroundPage(ctx context.Context, table string, x, y, radius int64, options AreaPageOptions, columns ...string) (AreaPage, error) {
	return areaPageAs2D(getAreaPage(ctx, c, table, areaPage2D(x, y, x, y, &radius, options), columns))
}

// GetAreaPage3D reads one three-dimensional rectangular page.
func (c *Client) GetAreaPage3D(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	return getAreaPage(ctx, c, table, areaPage3D(x0, y0, z0, x1, y1, z1, nil, options), columns)
}

// GetAreaAroundPage3D reads one page from an inclusive Euclidean ball.
func (c *Client) GetAreaAroundPage3D(ctx context.Context, table string, x, y, z, radius int64, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	return getAreaPage(ctx, c, table, areaPage3D(x, y, z, x, y, z, &radius, options), columns)
}

// GetAreaPage reads a page within the transaction's snapshot and private writes.
func (tx *Tx) GetAreaPage(ctx context.Context, table string, x0, y0, x1, y1 int64, options AreaPageOptions, columns ...string) (AreaPage, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return areaPageAs2D(getAreaPage(ctx, tx, table, areaPage2D(x0, y0, x1, y1, nil, options), columns))
}

// GetAreaAroundPage reads a disc page within the transaction.
func (tx *Tx) GetAreaAroundPage(ctx context.Context, table string, x, y, radius int64, options AreaPageOptions, columns ...string) (AreaPage, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return areaPageAs2D(getAreaPage(ctx, tx, table, areaPage2D(x, y, x, y, &radius, options), columns))
}

// GetAreaPage3D reads a three-dimensional page within the transaction.
func (tx *Tx) GetAreaPage3D(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getAreaPage(ctx, tx, table, areaPage3D(x0, y0, z0, x1, y1, z1, nil, options), columns)
}

// GetAreaAroundPage3D reads a ball page within the transaction.
func (tx *Tx) GetAreaAroundPage3D(ctx context.Context, table string, x, y, z, radius int64, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getAreaPage(ctx, tx, table, areaPage3D(x, y, z, x, y, z, &radius, options), columns)
}

// GetAreaPage reads a page on a leased connection.
func (p *Pool) GetAreaPage(ctx context.Context, table string, x0, y0, x1, y1 int64, options AreaPageOptions, columns ...string) (AreaPage, error) {
	options = copyAreaPageOptions(options)
	columns = slices.Clone(columns)
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaPage, error) {
		return c.GetAreaPage(ctx, table, x0, y0, x1, y1, options, columns...)
	})
}

// GetAreaAroundPage reads a disc page on a leased connection.
func (p *Pool) GetAreaAroundPage(ctx context.Context, table string, x, y, radius int64, options AreaPageOptions, columns ...string) (AreaPage, error) {
	options = copyAreaPageOptions(options)
	columns = slices.Clone(columns)
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaPage, error) {
		return c.GetAreaAroundPage(ctx, table, x, y, radius, options, columns...)
	})
}

// GetAreaPage3D reads a three-dimensional page on a leased connection.
func (p *Pool) GetAreaPage3D(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	options = copyAreaPageOptions3D(options)
	columns = slices.Clone(columns)
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaPage3D, error) {
		return c.GetAreaPage3D(ctx, table, x0, y0, z0, x1, y1, z1, options, columns...)
	})
}

// GetAreaAroundPage3D reads a ball page on a leased connection.
func (p *Pool) GetAreaAroundPage3D(ctx context.Context, table string, x, y, z, radius int64, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	options = copyAreaPageOptions3D(options)
	columns = slices.Clone(columns)
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaPage3D, error) {
		return c.GetAreaAroundPage3D(ctx, table, x, y, z, radius, options, columns...)
	})
}

func blockPage2D(bounds BlockRange, options AreaPageOptions) areaPageRequest {
	request := areaPage2D(bounds.X0, bounds.Y0, bounds.X1, bounds.Y1, nil, options)
	request.blocks = true
	return request
}

func blockPage3D(bounds BlockRange3D, options AreaPageOptions3D) areaPageRequest {
	request := areaPage3D(bounds.X0, bounds.Y0, bounds.Z0, bounds.X1, bounds.Y1, bounds.Z1, nil, options)
	request.blocks = true
	return request
}

// GetBlocksPage reads one GET BLOCKS page. Bounds are in block coordinates;
// the returned chunks and cursor use chunk coordinates. Presence is clipped
// to the bounds and to the optional Where condition.
func (c *Client) GetBlocksPage(ctx context.Context, table string, bounds BlockRange, options AreaPageOptions, columns ...string) (AreaPage, error) {
	return areaPageAs2D(getAreaPage(ctx, c, table, blockPage2D(bounds, options), columns))
}

// GetBlocksPage3D is [Client.GetBlocksPage] for a three-dimensional table.
func (c *Client) GetBlocksPage3D(ctx context.Context, table string, bounds BlockRange3D, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	return getAreaPage(ctx, c, table, blockPage3D(bounds, options), columns)
}

// GetBlocksPage reads a clipped page within the transaction.
func (tx *Tx) GetBlocksPage(ctx context.Context, table string, bounds BlockRange, options AreaPageOptions, columns ...string) (AreaPage, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return areaPageAs2D(getAreaPage(ctx, tx, table, blockPage2D(bounds, options), columns))
}

// GetBlocksPage3D reads a three-dimensional clipped page within the transaction.
func (tx *Tx) GetBlocksPage3D(ctx context.Context, table string, bounds BlockRange3D, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getAreaPage(ctx, tx, table, blockPage3D(bounds, options), columns)
}

// GetBlocksPage runs [Client.GetBlocksPage] on a leased client.
func (p *Pool) GetBlocksPage(ctx context.Context, table string, bounds BlockRange, options AreaPageOptions, columns ...string) (AreaPage, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaPage, error) {
		return c.GetBlocksPage(ctx, table, bounds, options, columns...)
	})
}

// GetBlocksPage3D runs [Client.GetBlocksPage3D] on a leased client.
func (p *Pool) GetBlocksPage3D(ctx context.Context, table string, bounds BlockRange3D, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaPage3D, error) {
		return c.GetBlocksPage3D(ctx, table, bounds, options, columns...)
	})
}

func areaCheckpoint(check func() error) error {
	if check != nil {
		return check()
	}
	return nil
}

func (r areaPageRequest) boxRank(point [3]int64) *big.Int {
	rank := new(big.Int)
	for axis := range r.dims {
		width := new(big.Int).Sub(big.NewInt(r.last[axis]), big.NewInt(r.first[axis]))
		width.Add(width, big.NewInt(1))
		offset := new(big.Int).Sub(big.NewInt(point[axis]), big.NewInt(r.first[axis]))
		rank.Mul(rank, width).Add(rank, offset)
	}
	return rank
}

// boxProgress reports whether at most limit cells lie from start to end.
func (r areaPageRequest) boxProgress(start, end [3]int64, limit uint64) bool {
	before := new(big.Int).Sub(r.boxRank(end), r.boxRank(start))
	return before.Cmp(new(big.Int).SetUint64(limit)) < 0
}

func (r areaPageRequest) lastPoint() [3]int64 {
	var point [3]int64
	for axis := range r.dims {
		_, point[axis] = r.bounds(point, axis)
	}
	return point
}

// ballProgress is boxProgress for a ball. Each step admits a complete
// fastest-axis interval, never one cell at a time.
func (r areaPageRequest) ballProgress(point, end [3]int64, limit uint64, check func() error) (bool, error) {
	remaining := new(big.Int).SetUint64(limit)
	for {
		if err := areaCheckpoint(check); err != nil {
			return false, err
		}
		rowEnd := point
		_, rowEnd[r.dims-1] = r.bounds(point, r.dims-1)
		sameRow := true
		for axis := 0; axis < r.dims-1; axis++ {
			if point[axis] != end[axis] {
				sameRow = false
				break
			}
		}
		if sameRow {
			rowEnd[r.dims-1] = end[r.dims-1]
		}
		width := new(big.Int).Sub(big.NewInt(rowEnd[r.dims-1]), big.NewInt(point[r.dims-1]))
		width.Add(width, big.NewInt(1))
		if width.Sign() <= 0 || width.Cmp(remaining) > 0 {
			return false, nil
		}
		remaining.Sub(remaining, width)
		if rowEnd == end {
			return true, nil
		}
		next := r.next(rowEnd)
		if next == nil {
			return false, nil
		}
		point = *next
	}
}

// validProgress reports whether a page of at most limit cells can end at cursor
// with cells left after it, or without a cursor at the end of the area.
func (r areaPageRequest) validProgress(cursor *[3]int64, limit uint64, check func() error) (bool, error) {
	if err := areaCheckpoint(check); err != nil {
		return false, err
	}
	if cursor != nil && !r.contains(*cursor) {
		return false, nil
	}
	start := r.firstPoint()
	valid := cursor == nil
	var err error
	if start != nil {
		var end [3]int64
		if cursor == nil {
			end = r.lastPoint()
		} else if end = *cursor; areaPointLess(end, *start, r.dims) || r.next(end) == nil {
			return false, nil
		}
		if r.radius == nil {
			valid = r.boxProgress(*start, end, limit)
		} else {
			valid, err = r.ballProgress(*start, end, limit, check)
		}
	}
	if err != nil {
		return false, err
	}
	if err := areaCheckpoint(check); err != nil {
		return false, err
	}
	return valid, nil
}

// Reduction picks the value of each sample of a downsampled area read; see
// [AreaPageOptions.Scale].
type Reduction string

// The reductions of GET AREA ... SCALE k USING. MAX and MIN take integer,
// bool and float columns, MODE integer, bool and bits columns, and FIRST and
// ANY every column.
const (
	ReduceMax   Reduction = "MAX"
	ReduceMin   Reduction = "MIN"
	ReduceMode  Reduction = "MODE"
	ReduceFirst Reduction = "FIRST"
	ReduceAny   Reduction = "ANY"
)

// DecodeScaledChunk decodes a GET AREA SCALE form using the source schema and
// the requested block-column projection. The returned chunk contains samples
// and carries the form's scale and reduction along with its chunk metadata.
func DecodeScaledChunk(schema *Schema, form []byte, columns ...string) (*Chunk, error) {
	return decodeChunkForm(schema, form, true, columns)
}

var reductionCodes = map[uint16]Reduction{1: ReduceMax, 2: ReduceMin, 3: ReduceMode, 4: ReduceFirst, 5: ReduceAny}

func (r Reduction) valid() bool {
	for _, known := range reductionCodes {
		if r == known {
			return true
		}
	}
	return false
}

// scaleClause is " SCALE k USING r", or nothing for a full-resolution read.
func scaleClause(scale int, reduction Reduction) (string, error) {
	if scale == 0 && reduction == "" {
		return "", nil
	}
	if scale < 1 || !reduction.valid() {
		return "", requestErrorf("GET AREA", "SCALE needs a positive factor and one of MAX, MIN, MODE, FIRST or ANY")
	}
	return " SCALE " + strconv.Itoa(scale) + " USING " + string(reduction), nil
}

// formScale reads section 7 of a form: the scale and reduction of a
// downsampled form, or zero and "" for a form without it.
func formScale(form chunkform.Form, schema *Schema, depth int) (int, Reduction, error) {
	body := form.Section(chunkform.Scale)
	if body == nil {
		return 0, "", nil
	}
	bad := func(what string) (int, Reduction, error) {
		return 0, "", protocolErrorf("", "chunk form of table %s: %s", schema.Table, what)
	}
	scale, code, err := chunkform.ParseScale(body)
	if err != nil {
		return bad(err.Error())
	}
	reduction, ok := reductionCodes[code]
	if !ok || uint64(scale) > uint64(schema.ChunkWidth) || !scaleDividesChunk(schema, depth, int(scale)) {
		return bad("scale does not divide the chunk")
	}
	return int(scale), reduction, nil
}

func scaleDividesChunk(schema *Schema, depth, scale int) bool {
	return scale > 0 && schema.ChunkWidth%scale == 0 && schema.ChunkHeight%scale == 0 &&
		(schema.Dims != 3 || depth%scale == 0)
}

// ReadOptions selects metadata captured with a block's row.
type ReadOptions struct{ WithVersion, WithSchema bool }

func (o ReadOptions) clauses() string {
	clause := ""
	if o.WithVersion {
		clause += " WITH VERSION"
	}
	if o.WithSchema {
		clause += " WITH SCHEMA"
	}
	return clause
}

// BlockRead holds a row and its requested metadata. Record is nil for an
// absent block. Version is nil for a chunk without any retained commit or a transaction-private
// modified chunk; an absent block with a retained commit still has its version.
type BlockRead struct {
	Record        Record
	Version       *uint64
	SchemaVersion uint64
}

// AreaRead holds area chunks and their schema version, including an empty area.
type AreaRead struct {
	Chunks        []AreaChunk
	SchemaVersion uint64
}

// BlockPoint names a two-dimensional absolute block coordinate.
type BlockPoint struct{ X, Y int64 }

// BlockPoint3D names a three-dimensional absolute block coordinate.
type BlockPoint3D struct{ X, Y, Z int64 }

func (p BlockPoint) cql() string   { return coordinatePoint(p.X, p.Y) }
func (p BlockPoint3D) cql() string { return coordinatePoint(p.X, p.Y, p.Z) }

// BlockBatchRead holds one entry per requested point, in request order.
// SchemaVersion is set when WithSchema was requested.
type BlockBatchRead struct {
	Blocks        []BlockRead
	SchemaVersion uint64
}

// GetBlockPoints reads up to 1024 points in one statement. Missing blocks
// have a nil Record, and repeated points keep their original positions. For a
// sharded table the client sends one statement to each range.
func (c *Client) GetBlockPoints(ctx context.Context, table string, points []BlockPoint, opts ReadOptions, columns ...string) (BlockBatchRead, error) {
	return getBlockPoints(ctx, c, table, points, opts, columns)
}

// GetBlockPoints3D reads a list of three-dimensional points.
func (c *Client) GetBlockPoints3D(ctx context.Context, table string, points []BlockPoint3D, opts ReadOptions, columns ...string) (BlockBatchRead, error) {
	return getBlockPoints(ctx, c, table, points, opts, columns)
}

// GetBlockPoints reads points from the transaction's snapshot and staged writes.
func (tx *Tx) GetBlockPoints(ctx context.Context, table string, points []BlockPoint, opts ReadOptions, columns ...string) (BlockBatchRead, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getBlockPoints(ctx, tx, table, points, opts, columns)
}

// GetBlockPoints3D reads three-dimensional points in the transaction.
func (tx *Tx) GetBlockPoints3D(ctx context.Context, table string, points []BlockPoint3D, opts ReadOptions, columns ...string) (BlockBatchRead, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getBlockPoints(ctx, tx, table, points, opts, columns)
}

// GetBlockPoints runs [Client.GetBlockPoints] on a leased client.
func (p *Pool) GetBlockPoints(ctx context.Context, table string, points []BlockPoint, opts ReadOptions, columns ...string) (BlockBatchRead, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (BlockBatchRead, error) {
		return c.GetBlockPoints(ctx, table, points, opts, columns...)
	})
}

// GetBlockPoints3D runs [Client.GetBlockPoints3D] on a leased client.
func (p *Pool) GetBlockPoints3D(ctx context.Context, table string, points []BlockPoint3D, opts ReadOptions, columns ...string) (BlockBatchRead, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (BlockBatchRead, error) {
		return c.GetBlockPoints3D(ctx, table, points, opts, columns...)
	})
}

type blockPoint interface {
	BlockPoint | BlockPoint3D
	cql() string
}

func getBlockPoints[P blockPoint](ctx context.Context, s session, table string, points []P, opts ReadOptions, columns []string) (BlockBatchRead, error) {
	const command = "GET BLOCKS"
	if len(points) == 0 || len(points) > wire.MaxBlockBatchPoints {
		return BlockBatchRead{}, requestErrorf(command, "expected 1 to %d points", wire.MaxBlockBatchPoints)
	}
	// A part of the list is a list of indexes.
	all := make([]int, len(points))
	for i := range all {
		all[i] = i
	}
	chunkAt := func(shape tableShape, i int) rangemap.Area { return targetOf(points[i]).area(shape) }
	q := question[[]int]{command: command, table: table, whole: all, split: true, width: readWidth,
		areas: func(shape tableShape, part []int) []rangemap.Area {
			areas := make([]rangemap.Area, len(part))
			for i, index := range part {
				areas[i] = chunkAt(shape, index)
			}
			return areas
		},
		clip: func(shape tableShape, part []int, pieces []rangemap.Piece) []int {
			chunks := make(map[rangemap.Point]bool, len(pieces))
			for _, piece := range pieces {
				chunks[piece.Area.Box.First] = true
			}
			return slices.DeleteFunc(slices.Clone(part), func(i int) bool { return !chunks[chunkAt(shape, i).Box.First] })
		}}
	var result BlockBatchRead
	err := ask(ctx, s, q,
		func(ctx context.Context, s session, part selection[[]int]) (BlockBatchRead, error) {
			selected := points
			if len(part.part) != len(points) {
				selected = make([]P, len(part.part))
				for i, index := range part.part {
					selected[i] = points[index]
				}
			}
			return getOwnedBlockPoints(ctx, s, table, selected, opts, columns)
		},
		func(part selection[[]int], read BlockBatchRead) error {
			if result.Blocks == nil {
				result = BlockBatchRead{make([]BlockRead, len(points)), read.SchemaVersion}
			}
			result.SchemaVersion = min(result.SchemaVersion, read.SchemaVersion)
			for i, index := range part.part {
				result.Blocks[index] = read.Blocks[i]
			}
			return nil
		})
	if err != nil {
		return BlockBatchRead{}, err
	}
	return result, nil
}

func targetOf[P blockPoint](point P) target {
	if p, ok := any(point).(BlockPoint3D); ok {
		return targetAt(true, p.X, p.Y, p.Z)
	}
	p := any(point).(BlockPoint)
	return targetAt(true, p.X, p.Y)
}

func getOwnedBlockPoints[P blockPoint](ctx context.Context, s session, table string, points []P, opts ReadOptions, columns []string) (BlockBatchRead, error) {
	const command = "GET BLOCKS"
	name, err := s.tableName(command, table)
	if err != nil {
		return BlockBatchRead{}, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return BlockBatchRead{}, err
	}
	var statement strings.Builder
	statement.WriteString(command + " ")
	for i, point := range points {
		if i != 0 {
			statement.WriteString(", ")
		}
		statement.WriteString("(" + point.cql() + ")")
	}
	statement.WriteString(" FROM " + name)
	return withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (BlockBatchRead, error) {
		indexes, err := formColumns(schema, columns)
		if err != nil {
			return BlockBatchRead{}, &staleSchemaError{err: err, local: true}
		}
		var control *areaResponseControl
		wireOpts := ReadOptions{WithVersion: opts.WithVersion, WithSchema: true}
		line := statement.String() + columnsClause(columnNames(schema, indexes)) + wireOpts.clauses()
		reply, err := s.call(ctx, line, nil, areaReplyOptions{response: &control, AreaReplyOptions: wire.AreaReplyOptions{
			KnownShape: true, WithSchema: true, PointRows: uint64(len(points)),
		}})
		if err != nil {
			if isStaleInvalidArgument(err) {
				return BlockBatchRead{}, &staleSchemaError{err: err}
			}
			return BlockBatchRead{}, err
		}
		return decodeAreaResponse(control, func() (BlockBatchRead, error) {
			return decodeBlockBatch(reply, schema, indexes, len(points), opts, control.checkpoint)
		})
	})
}

func decodeBlockBatch(reply Reply, schema *Schema, indexes []int, count int, opts ReadOptions, checkpoint func() error) (BlockBatchRead, error) {
	const command = "GET BLOCKS"
	var result BlockBatchRead
	if reply.Kind != ReplyArray || len(reply.Array) < 2 {
		return result, protocolErrorf(command, "invalid batch schema envelope")
	}
	version, ok := reply.Array[0].Uint64()
	if !ok {
		return result, protocolErrorf(command, "invalid batch schema version")
	}
	if version != schema.Version {
		return result, &staleSchemaError{err: protocolErrorf(command, "schema version changed during read")}
	}
	if opts.WithSchema {
		result.SchemaVersion = version
	}
	reply = reply.Array[1]
	if reply.Kind != ReplyArray || len(reply.Array) != count {
		return BlockBatchRead{}, protocolErrorf(command, "expected %d point entries", count)
	}
	result.Blocks = make([]BlockRead, 0, count)
	for _, entry := range reply.Array {
		if err := checkpoint(); err != nil {
			return BlockBatchRead{}, err
		}
		block, row, err := parseBlockEnvelopeFor(command, entry, ReadOptions{WithVersion: opts.WithVersion})
		if err != nil {
			return BlockBatchRead{}, err
		}
		block.SchemaVersion = result.SchemaVersion
		if row.Kind != ReplyNull {
			if row.Kind != ReplyArray || len(row.Array) < len(indexes) {
				return BlockBatchRead{}, &staleSchemaError{err: protocolErrorf(command, "expected %d values", len(indexes))}
			}
			block.Record = make(Record, len(indexes))
			for i, index := range indexes {
				column := schema.Columns[index]
				value, err := decodeValue(column.Type, row.Array[i])
				if err != nil {
					return BlockBatchRead{}, &staleSchemaError{err: annotate(command, err)}
				}
				block.Record[column.Name] = value
			}
		}
		result.Blocks = append(result.Blocks, block)
	}
	return result, nil
}

func parseBlockEnvelope(reply Reply, opts ReadOptions) (BlockRead, Reply, error) {
	return parseBlockEnvelopeFor("GET BLOCK", reply, opts)
}

func parseBlockEnvelopeFor(command string, reply Reply, opts ReadOptions) (BlockRead, Reply, error) {
	var result BlockRead
	if !opts.WithVersion && !opts.WithSchema {
		return result, reply, nil
	}
	fields := 1
	if opts.WithVersion {
		fields++
	}
	if opts.WithSchema {
		fields++
	}
	bad := func() (BlockRead, Reply, error) {
		return BlockRead{}, Reply{}, protocolErrorf(command, "invalid metadata envelope")
	}
	if reply.Kind != ReplyArray || len(reply.Array) < fields {
		return bad()
	}
	index := 0
	if opts.WithVersion {
		if reply.Array[index].Kind != ReplyNull {
			n, ok := reply.Array[index].Uint64()
			if !ok {
				return bad()
			}
			result.Version = &n
		}
		index++
	}
	if opts.WithSchema {
		n, ok := reply.Array[index].Uint64()
		if !ok {
			return bad()
		}
		result.SchemaVersion = n
		index++
	}
	return result, reply.Array[index], nil
}

// GetBlockWithOptions reads a block with individually selected metadata.
func (c *Client) GetBlockWithOptions(ctx context.Context, table string, x, y int64, opts ReadOptions, columns ...string) (BlockRead, error) {
	return getBlockWithOptions(ctx, c, table, x, y, opts, columns)
}

// GetBlockWithMetadata reads a block with both chunk and schema versions.
func (c *Client) GetBlockWithMetadata(ctx context.Context, table string, x, y int64, columns ...string) (BlockRead, error) {
	return c.GetBlockWithOptions(ctx, table, x, y, ReadOptions{WithVersion: true, WithSchema: true}, columns...)
}

// GetBlockWithOptions reads snapshot or private rows with selected metadata.
func (tx *Tx) GetBlockWithOptions(ctx context.Context, table string, x, y int64, opts ReadOptions, columns ...string) (BlockRead, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getBlockWithOptions(ctx, tx, table, x, y, opts, columns)
}

// GetBlockWithMetadata reads a transaction's row and both versions.
func (tx *Tx) GetBlockWithMetadata(ctx context.Context, table string, x, y int64, columns ...string) (BlockRead, error) {
	return tx.GetBlockWithOptions(ctx, table, x, y, ReadOptions{WithVersion: true, WithSchema: true}, columns...)
}

// GetBlockWithOptions runs Client.GetBlockWithOptions on a leased client.
func (p *Pool) GetBlockWithOptions(ctx context.Context, table string, x, y int64, opts ReadOptions, columns ...string) (BlockRead, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (BlockRead, error) {
		return c.GetBlockWithOptions(ctx, table, x, y, opts, columns...)
	})
}

// GetBlockWithMetadata runs Client.GetBlockWithMetadata on a leased client.
func (p *Pool) GetBlockWithMetadata(ctx context.Context, table string, x, y int64, columns ...string) (BlockRead, error) {
	return p.GetBlockWithOptions(ctx, table, x, y, ReadOptions{WithVersion: true, WithSchema: true}, columns...)
}

// GetAreaWithSchema reads an area and the schema version used for its forms.
func (c *Client) GetAreaWithSchema(ctx context.Context, table string, cx0, cy0, cx1, cy1 int64, columns ...string) (AreaRead, error) {
	return getAreaWithSchema(ctx, c, table, areaPage2D(cx0, cy0, cx1, cy1, nil, AreaPageOptions{}), true, columns)
}

// GetAreaWithSchema reads transaction snapshot or private chunks and schema.
func (tx *Tx) GetAreaWithSchema(ctx context.Context, table string, cx0, cy0, cx1, cy1 int64, columns ...string) (AreaRead, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getAreaWithSchema(ctx, tx, table, areaPage2D(cx0, cy0, cx1, cy1, nil, AreaPageOptions{}), true, columns)
}

// GetAreaWithSchema runs Client.GetAreaWithSchema on a leased client.
func (p *Pool) GetAreaWithSchema(ctx context.Context, table string, cx0, cy0, cx1, cy1 int64, columns ...string) (AreaRead, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaRead, error) {
		return c.GetAreaWithSchema(ctx, table, cx0, cy0, cx1, cy1, columns...)
	})
}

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
	// Range scans only this range of a sharded table, by its ID in a [RangeMap].
	// Since and Epoch belong to one range, so there they need it. If the range is
	// split or moved, the page fails with [ErrRangeEnded]. Without Range the scan
	// goes over all ranges.
	Range uint64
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
	// Range has the same semantics as [ScanOptions.Range].
	Range uint64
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
	After *ChunkCoord
	// Epoch, Position and RetainedDeletionFloor are empty in a scan of a sharded
	// table without [ScanOptions.Range]. Ranges has them for each range that
	// this page read, also for one without a chunk in it.
	Epoch                 string
	Position              *uint64
	RetainedDeletionFloor uint64
	Ranges                []ScanRange
}

// ChunkScanPage3D is a page of retained three-dimensional chunk identities.
type ChunkScanPage3D struct {
	Chunks                []ScannedChunk3D
	More                  bool
	After                 *ChunkCoord3D
	Epoch                 string
	Position              *uint64
	RetainedDeletionFloor uint64
	Ranges                []ScanRange
}

// scanPage stores validated entries directly in the caller's result shape.
type scanPage[T any] struct {
	Chunks                []T
	More                  bool
	After                 *ChunkCoord3D
	Epoch                 string
	Position              *uint64
	RetainedDeletionFloor uint64
	Ranges                []ScanRange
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
		Position: page.Position, RetainedDeletionFloor: page.RetainedDeletionFloor, Ranges: page.Ranges, Chunks: page.Chunks}, nil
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
	return scanTable(ctx, s, scanRequest{table, 2, opts.Range, after, opts.Limit, opts.Since, opts.WithData, opts.Columns, opts.Epoch, opts.Where, opts.Selector}, scanDecoded(project))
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
	return scanTable(ctx, s, scanRequest{table, 3, opts.Range, after, opts.Limit, opts.Since, opts.WithData, opts.Columns, opts.Epoch, opts.Where, opts.Selector}, scanDecoded(project))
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

// scanEntry turns a scanned chunk into the result of the caller. The form is
// nil without WITH DATA and for a tombstone.
type scanEntry[T any] func(schema *Schema, columns []string, chunk ScannedChunk3D, form []byte) (T, error)

// scanDecoded decodes each form before it projects the chunk.
func scanDecoded[T any](project func(ScannedChunk3D) T) scanEntry[T] {
	return func(schema *Schema, columns []string, chunk ScannedChunk3D, form []byte) (T, error) {
		if chunk.Deleted != nil && !*chunk.Deleted {
			var err error
			chunk.Chunk, err = decodeSectionedChunk(schema, form, columns...)
			if err != nil {
				var zero T
				return zero, &staleSchemaError{err: err}
			}
			if chunk.Chunk.Version != chunk.Version {
				var zero T
				return zero, protocolErrorf("SCAN CHUNKS", "chunk form and scan version differ")
			}
		}
		return project(chunk), nil
	}
}

// scanRequest is one page of a scan in either number of dimensions.
type scanRequest struct {
	table    string
	dims     int
	rng      uint64
	after    []int64
	limit    int
	since    *uint64
	data     bool
	columns  []string
	epoch    string
	where    *Condition
	selector *ChunkSelector
}

func (r scanRequest) chunks() areaPageRequest {
	if r.selector == nil {
		return wholeTable(r.dims)
	}
	return r.selector.request()
}

// scanTable reads a page from the ranges of a table. A table that is not sharded
// has one owner and no range.
func scanTable[T any](ctx context.Context, s session, request scanRequest, entry scanEntry[T]) (scanPage[T], error) {
	const command = "SCAN CHUNKS"
	scan := func(ctx context.Context, s session, request scanRequest) (scanPage[T], error) {
		return scanChunksChecked(ctx, s, request, entry)
	}
	if request.rng != 0 {
		page, err := onRange(ctx, s, command, request.table, request.rng, func(ctx context.Context, s session) (scanPage[T], error) { return scan(ctx, s, request) })
		if err == nil {
			page.Ranges = []ScanRange{{request.rng, page.Epoch, page.Position, page.RetainedDeletionFloor}}
		}
		return page, err
	}
	// one reads a page from the owner of one range, or of a whole table.
	one := func(request scanRequest, r *route) (scanPage[T], error) {
		q := divideRequest(command, request.table, request.chunks())
		q.route, q.split = r, false
		var result scanPage[T]
		err := ask(ctx, s, q, func(ctx context.Context, s session, part selection[areaPageRequest]) (scanPage[T], error) {
			if part.rng == 0 {
				return scan(ctx, s, request)
			}
			return scanPart(ctx, s, request, part.rng, scan)
		}, func(_ selection[areaPageRequest], page scanPage[T]) error {
			result = page
			return nil
		})
		return result, err
	}
	c := routedClient(s)
	if c == nil || request.chunks().valid(command) != nil {
		return one(request, nil)
	}
	name, err := c.tableName(command, request.table)
	if err != nil {
		return scanPage[T]{}, err
	}
	r := &route{client: c, command: command, table: name}
	if err := r.resolve(ctx); err != nil {
		return scanPage[T]{}, annotate(command, err)
	}
	var pieces []rangemap.Piece
	if r.known != nil {
		pieces, _ = r.known.Cover(request.chunks().chunkArea(r.shape))
	}
	if len(pieces) < 2 {
		page, err := one(request, r)
		var crossing *CrossRangeError
		if !errors.As(err, &crossing) {
			return page, err
		}
		// The table has several ranges since the map was read.
		if err := r.resolve(ctx); err != nil || r.known == nil {
			return scanPage[T]{}, cmp.Or(err, error(crossing))
		}
		if pieces, err = r.known.Cover(request.chunks().chunkArea(r.shape)); err != nil || len(pieces) < 2 {
			return scanPage[T]{}, crossing
		}
	}
	return mergeScanPage(ctx, s, r, pieces, request, entry)
}

var errRangeNumbers = requestErrorf("SCAN CHUNKS", "Since and Epoch of a sharded table belong to one range; set Range, and scan each range of the RangeMap")

// scanPart scans one range for a caller who asked for the whole table, so the
// numbers of the range do not stand for the table.
func scanPart[T any](ctx context.Context, s session, request scanRequest, rng uint64, scan func(context.Context, session, scanRequest) (scanPage[T], error)) (scanPage[T], error) {
	if request.since != nil || request.epoch != "" {
		return scanPage[T]{}, errRangeNumbers
	}
	if request.selector == nil {
		request.rng = rng
	}
	page, err := scan(ctx, s, request)
	page.Ranges = []ScanRange{{rng, page.Epoch, page.Position, page.RetainedDeletionFloor}}
	page.Epoch, page.Position, page.RetainedDeletionFloor = "", nil, 0
	return page, err
}

func mergeScanPage[T any](ctx context.Context, s session, r *route, pieces []rangemap.Piece, request scanRequest, entry scanEntry[T]) (scanPage[T], error) {
	group, _ := r.known.Group(pieces[0].Group)
	peer, err := r.client.peer(ctx, group)
	if err != nil {
		return scanPage[T]{}, err
	}
	info, err := peer.areaInfo(ctx)
	if err != nil {
		return scanPage[T]{}, annotate(r.command, err)
	}
	m := &merged[T]{command: r.command, r: r, s: s, limits: rangemap.Limits{Rows: request.limit, Bytes: int64(info.MaxResponseBytes)}}
	if request.limit == 0 {
		m.limits.Rows = info.MaxScanLimit
	}
	if request.after != nil {
		after := rangemap.Point{}
		copy(after[:], request.after)
		m.after = &after
	}
	var result scanPage[T]
	m.read = func(ctx context.Context, s session, piece rangemap.Piece) (rangemap.Page[T], error) {
		part := request
		if part.selector != nil {
			selector := part.selector.inPiece(r.shape, piece.Area)
			part.selector = &selector
		}
		read, err := scanPart(ctx, s, part, piece.Range, func(ctx context.Context, s session, part scanRequest) (scanPage[rangemap.Row[T]], error) {
			return scanChunksChecked(ctx, s, part, func(schema *Schema, columns []string, chunk ScannedChunk3D, form []byte) (rangemap.Row[T], error) {
				value, err := entry(schema, columns, chunk, form)
				return rangemap.Row[T]{Point: rangemap.Point{chunk.CX, chunk.CY, chunk.CZ}, Size: int64(len(form)), Value: value}, err
			})
		})
		page := rangemap.Page[T]{Rows: read.Chunks}
		if err != nil {
			return page, err
		}
		switch {
		case !read.More:
		case read.After != nil:
			page.After = &rangemap.Point{read.After.CX, read.After.CY, read.After.CZ}
		default:
			page.After = &page.Rows[len(page.Rows)-1].Point
		}
		result.Ranges = append(result.Ranges, read.Ranges...)
		return page, nil
	}
	page, err := m.page(ctx, pieces)
	if err != nil {
		return scanPage[T]{}, annotate(r.command, err)
	}
	result.More = page.After != nil
	result.Chunks = make([]T, len(page.Rows))
	for i, row := range page.Rows {
		result.Chunks[i] = row.Value
	}
	if page.After != nil && request.filtered() {
		after := chunkCoord(*page.After)
		result.After = &after
	}
	return result, nil
}

// filtered reports a scan whose pages name the last position that they visited.
func (r scanRequest) filtered() bool {
	return r.where != nil || r.selector != nil && (r.selector.Blocks != nil || r.selector.Blocks3D != nil)
}

func scanChunksChecked[T any](ctx context.Context, s session, request scanRequest, entry scanEntry[T]) (scanPage[T], error) {
	const command = "SCAN CHUNKS"
	table, dims, after, limit, since := request.table, request.dims, request.after, request.limit, request.since
	data, columns, expectedEpoch, where, selector := request.data, request.columns, request.epoch, request.where, request.selector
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
	filtered := request.filtered()
	if selector != nil {
		if selector.Chunk != nil || selector.Chunk3D != nil || selector.dims() != dims {
			return scanPage[T]{}, requestErrorf(command, "select an area, ball or block range with the scan's dimensionality")
		}
		selection, err = selector.clause(command)
		if err != nil {
			return scanPage[T]{}, err
		}
		if err := selector.supported(ctx, s, command); err != nil {
			return scanPage[T]{}, err
		}
		selection = " " + selection
	}
	if request.rng != 0 {
		selection = " RANGE " + strconv.FormatUint(request.rng, 10) + selection
	}
	if filtered && since != nil && !data {
		return scanPage[T]{}, requestErrorf(command, "WHERE or BLOCKS with SINCE needs WITH DATA")
	}
	if expectedEpoch != "" && !wire.ValidEpoch(expectedEpoch) {
		return scanPage[T]{}, requestErrorf(command, "invalid table epoch")
	}
	expectedEpoch = strings.ToLower(expectedEpoch)
	page, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (scanPage[T], error) {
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
		return decodeScanPage(schema, reply, dims, after, limit, since, data, columns, expectedEpoch, filtered, entry)
	})
	return page, annotate(command, err)
}

func decodeScanPage[T any](schema *Schema, reply Reply, dims int, after []int64, limit int, since *uint64, data bool, columns []string, expectedEpoch string, filtered bool, convert scanEntry[T]) (scanPage[T], error) {
	bad := func(what string) (scanPage[T], error) {
		return scanPage[T]{}, protocolErrorf("SCAN CHUNKS", "%s", what)
	}
	chunks, haveChunks := reply.Lookup("chunks")
	more, haveMore := reply.Lookup("more")
	epoch, haveEpoch := reply.Lookup("epoch")
	position, havePosition := reply.Lookup("position")
	floor, haveFloor := reply.Lookup("retained_deletion_floor")
	if reply.Kind != ReplyMap || !haveChunks || chunks.Kind != ReplyArray || !haveMore || more.Kind != ReplyBoolean || !haveEpoch || epoch.Kind != ReplyBulk || !wire.ValidEpoch(string(epoch.Bulk)) || !havePosition || !haveFloor {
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
		var form []byte
		if data {
			deleted := item.Array[dims+1].Kind == ReplyNull
			entry.Deleted = &deleted
			if deleted {
				if since == nil {
					return bad("ordinary scan contains a tombstone")
				}
			} else {
				var err error
				form, err = expectBulk(item.Array[dims+1], "SCAN CHUNKS")
				if err != nil {
					return scanPage[T]{}, err
				}
			}
		}
		converted, err := convert(schema, columns, entry, form)
		if err != nil {
			return scanPage[T]{}, err
		}
		page.Chunks = append(page.Chunks, converted)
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
		epochs := make(rangeEpochs)
		for {
			page, err := scan(ctx, table, options)
			if err == nil {
				err = epochs.check(page.Ranges)
			}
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

// AggregateOp is the function of one AGGREGATE result.
type AggregateOp string

// AGGREGATE functions.
const (
	AggregateCount AggregateOp = "COUNT"
	AggregateSum   AggregateOp = "SUM"
	AggregateMin   AggregateOp = "MIN"
	AggregateMax   AggregateOp = "MAX"
	AggregateAvg   AggregateOp = "AVG"
)

// AggregateFunction is one function of an AGGREGATE statement. Column is
// empty for COUNT(*) and names a block column otherwise, which has an integer
// or float type for every function but COUNT.
type AggregateFunction struct {
	Op     AggregateOp
	Column string
}

// CountAll counts the present blocks: COUNT(*).
func CountAll() AggregateFunction { return AggregateFunction{Op: AggregateCount} }

// CountOf counts the present blocks whose value in column is not NULL.
func CountOf(column string) AggregateFunction { return AggregateFunction{AggregateCount, column} }

// SumOf sums column, skipping NULL values.
func SumOf(column string) AggregateFunction { return AggregateFunction{AggregateSum, column} }

// MinOf returns the smallest value of column.
func MinOf(column string) AggregateFunction { return AggregateFunction{AggregateMin, column} }

// MaxOf returns the largest value of column.
func MaxOf(column string) AggregateFunction { return AggregateFunction{AggregateMax, column} }

// AvgOf averages column as a float64.
func AvgOf(column string) AggregateFunction { return AggregateFunction{AggregateAvg, column} }

// Name returns the lowercase result name the server uses, such as "count(*)" or "sum(height)".
func (f AggregateFunction) Name() string {
	if f.Op == AggregateCount && f.Column == "" {
		return "count(*)"
	}
	return strings.ToLower(string(f.Op)) + "(" + f.Column + ")"
}

const featureAreaWithin = "area_within"

// Around is a two-dimensional ball of chunks: every chunk within Radius of CX, CY.
type Around struct {
	CX, CY, Radius int64
	// Within keeps only the chunks inside this box, corners included. Limits
	// and transaction reads count only these chunks. If none is left, nothing
	// is selected. The server must report the area_within capability.
	Within *Area
}

// Around3D is a three-dimensional ball of chunks.
type Around3D struct {
	CX, CY, CZ, Radius int64
	// Within has the same semantics as [Around.Within].
	Within *Area3D
}

// BlockRange is an inclusive rectangle in block coordinates.
type BlockRange struct{ X0, Y0, X1, Y1 int64 }

// BlockRange3D is an inclusive box in block coordinates.
type BlockRange3D struct{ X0, Y0, Z0, X1, Y1, Z1 int64 }

// ChunkSelector selects chunks or a clipped block range. Set exactly one field.
type ChunkSelector struct {
	Chunk    *ChunkCoord
	Chunk3D  *ChunkCoord3D
	Area     *Area
	Area3D   *Area3D
	Around   *Around
	Around3D *Around3D
	Blocks   *BlockRange
	Blocks3D *BlockRange3D
}

func (s ChunkSelector) clause(command string) (string, error) {
	var clauses []string
	if c := s.Chunk; c != nil {
		clauses = append(clauses, "CHUNK "+coord(c.CX)+" "+coord(c.CY))
	}
	if c := s.Chunk3D; c != nil {
		clauses = append(clauses, "CHUNK "+coord(c.CX)+" "+coord(c.CY)+" "+coord(c.CZ))
	}
	if a := s.Area; a != nil {
		clauses = append(clauses, "AREA "+areaRange(a.CX0, a.CY0, a.CX1, a.CY1))
	}
	if a := s.Area3D; a != nil {
		clauses = append(clauses, "AREA "+areaRange3D(a.CX0, a.CY0, a.CZ0, a.CX1, a.CY1, a.CZ1))
	}
	if a := s.Around; a != nil {
		ball := areaPage2D(a.CX, a.CY, a.CX, a.CY, &a.Radius, AreaPageOptions{Within: a.Within})
		if err := ball.valid(command); err != nil {
			return "", err
		}
		clauses = append(clauses, "AREA "+ball.clause())
	}
	if a := s.Around3D; a != nil {
		ball := areaPage3D(a.CX, a.CY, a.CZ, a.CX, a.CY, a.CZ, &a.Radius, AreaPageOptions3D{Within: a.Within})
		if err := ball.valid(command); err != nil {
			return "", err
		}
		clauses = append(clauses, "AREA "+ball.clause())
	}
	if b := s.Blocks; b != nil {
		if b.X0 > b.X1 || b.Y0 > b.Y1 {
			return "", requestErrorf(command, "inverted BLOCKS range")
		}
		clauses = append(clauses, "BLOCKS "+areaRange(b.X0, b.Y0, b.X1, b.Y1))
	}
	if b := s.Blocks3D; b != nil {
		if b.X0 > b.X1 || b.Y0 > b.Y1 || b.Z0 > b.Z1 {
			return "", requestErrorf(command, "inverted BLOCKS range")
		}
		clauses = append(clauses, "BLOCKS "+areaRange3D(b.X0, b.Y0, b.Z0, b.X1, b.Y1, b.Z1))
	}
	if len(clauses) != 1 {
		return "", requestErrorf(command, "select exactly one chunk, area, ball or block range")
	}
	return clauses[0], nil
}

// supported refuses a selector that the server of s cannot read.
func (s ChunkSelector) supported(ctx context.Context, session session, command string) error {
	if (s.Around == nil || s.Around.Within == nil) && (s.Around3D == nil || s.Around3D.Within == nil) {
		return nil
	}
	ctx, err := pinSession(ctx, session)
	if err != nil {
		return err
	}
	info, err := session.areaInfo(ctx)
	if err != nil {
		return err
	}
	return requireFeature(info, command, featureAreaWithin)
}

// AggregateResult holds one AGGREGATE result per function, in request order.
// A value is nil (no value), int64, *big.Int (an integer outside the int64
// range), or float64.
type AggregateResult struct {
	Names  []string
	Values []any
}

// Value returns the result named like [AggregateFunction.Name].
func (r AggregateResult) Value(name string) (any, bool) {
	for i, n := range r.Names {
		if n == name {
			return r.Values[i], true
		}
	}
	return nil, false
}

// AggregateRow is the result of one chunk of AGGREGATE ... BY CHUNK. CZ is
// zero for two-dimensional tables. Values follow the request order and use
// the types of [AggregateResult].
type AggregateRow struct {
	CX, CY, CZ int64
	Values     []any
}

func aggregateStatement(table string, selector ChunkSelector, functions []AggregateFunction, where *Condition, byChunk bool) (string, error) {
	const command = "AGGREGATE"
	selectorText, err := selector.clause(command)
	if err != nil {
		return "", err
	}
	if len(functions) == 0 {
		return "", requestErrorf(command, "name at least one function")
	}
	parts := make([]string, len(functions))
	for i, f := range functions {
		switch f.Op {
		case AggregateCount, AggregateSum, AggregateMin, AggregateMax, AggregateAvg:
			if f.Op == AggregateCount && f.Column == "" {
				parts[i] = "COUNT(*)"
				continue
			}
			if err := checkNames(command, "column", f.Column); err != nil {
				return "", err
			}
			parts[i] = string(f.Op) + "(" + f.Column + ")"
		default:
			return "", requestErrorf(command, "unknown function %q", f.Op)
		}
	}
	filter, err := conditionText(command, where)
	if err != nil {
		return "", err
	}
	statement := command + " " + selectorText + " FROM " + table + " " + strings.Join(parts, ", ") + filter
	if byChunk {
		statement += " BY CHUNK"
	}
	return statement, nil
}

func aggregateValue(r Reply) (any, bool) {
	switch r.Kind {
	case ReplyNull:
		return nil, true
	case ReplyDouble:
		return r.Double, true
	case ReplyBigNumber:
		if r.BigNumber == nil {
			return nil, false
		}
		return new(big.Int).Set(r.BigNumber), true
	case ReplyInteger:
		if n, ok := r.Int64(); ok {
			return n, true
		}
		return r.BigInt()
	}
	return nil, false
}

func parseAggregate(reply Reply, functions []AggregateFunction) (AggregateResult, error) {
	const command = "AGGREGATE"
	if reply.Kind != ReplyMap || len(reply.Map) != len(functions) {
		return AggregateResult{}, protocolErrorf(command, "expected a map with one entry per function")
	}
	result := AggregateResult{Names: make([]string, len(functions)), Values: make([]any, len(functions))}
	for i, entry := range reply.Map {
		name := functions[i].Name()
		if entry.Key.Kind != ReplyBulk || string(entry.Key.Bulk) != name {
			return AggregateResult{}, protocolErrorf(command, "expected result %s", name)
		}
		value, ok := aggregateValue(entry.Value)
		if !ok {
			return AggregateResult{}, protocolErrorf(command, "invalid value of %s", name)
		}
		result.Names[i], result.Values[i] = name, value
	}
	return result, nil
}

func parseAggregateRows(reply Reply, dims, functions int) ([]AggregateRow, error) {
	const command = "AGGREGATE"
	if reply.Kind != ReplyArray {
		return nil, protocolErrorf(command, "expected an array of rows")
	}
	rows := make([]AggregateRow, 0, len(reply.Array))
	for _, item := range reply.Array {
		if item.Kind != ReplyArray || len(item.Array) != dims+functions {
			return nil, protocolErrorf(command, "invalid row")
		}
		var axes [3]int64
		for i := range dims {
			n, ok := item.Array[i].Int64()
			if !ok || item.Array[i].Kind != ReplyInteger {
				return nil, protocolErrorf(command, "invalid chunk coordinate")
			}
			axes[i] = n
		}
		row := AggregateRow{CX: axes[0], CY: axes[1], CZ: axes[2], Values: make([]any, functions)}
		for i := range functions {
			value, ok := aggregateValue(item.Array[dims+i])
			if !ok {
				return nil, protocolErrorf(command, "invalid row value")
			}
			row.Values[i] = value
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (s ChunkSelector) dims() int {
	if s.Chunk3D != nil || s.Area3D != nil || s.Around3D != nil || s.Blocks3D != nil {
		return 3
	}
	return 2
}

// Aggregate counts and summarizes the present blocks of the selected chunks
// with AGGREGATE. Each function appears at most once; it requires READ.
//
// Over several ranges of a sharded table the client combines the results of
// their servers. There is no common snapshot of them, and the last digits of a
// float sum can differ from those of one server.
func (c *Client) Aggregate(ctx context.Context, table string, selector ChunkSelector, functions ...AggregateFunction) (AggregateResult, error) {
	return c.AggregateWhere(ctx, table, selector, nil, functions...)
}

// AggregateWhere is [Client.Aggregate] over only the present blocks for which
// where is true; nil aggregates every present block.
func (c *Client) AggregateWhere(ctx context.Context, table string, selector ChunkSelector, where *Condition, functions ...AggregateFunction) (AggregateResult, error) {
	return aggregateSummary(ctx, c, table, selector, where, functions)
}

func aggregateSummary(ctx context.Context, s session, table string, selector ChunkSelector, where *Condition, functions []AggregateFunction) (AggregateResult, error) {
	const command = "AGGREGATE"
	// An average does not combine, but its sum and its count do.
	var parts []AggregateFunction
	for _, f := range functions {
		wanted := []AggregateFunction{f}
		if f.Op == AggregateAvg {
			wanted = []AggregateFunction{SumOf(f.Column), CountOf(f.Column)}
		}
		for _, part := range wanted {
			if !slices.Contains(parts, part) {
				parts = append(parts, part)
			}
		}
	}
	var whole *AggregateResult
	totals := make(map[AggregateFunction]any)
	err := ask(ctx, s, divideSelector(command, table, selector),
		func(ctx context.Context, s session, part selection[ChunkSelector]) (AggregateResult, error) {
			asked := functions
			if part.divided {
				asked = parts
			}
			reply, err := aggregate(ctx, s, table, part.part, asked, where, false)
			if err != nil {
				return AggregateResult{}, err
			}
			return parseAggregate(reply, asked)
		},
		func(part selection[ChunkSelector], result AggregateResult) error {
			if !part.divided {
				whole = &result
				return nil
			}
			for i, f := range parts {
				value := result.Values[i]
				if known, ok := totals[f]; ok {
					var err error
					if value, err = combineAggregates(f, known, value); err != nil {
						return err
					}
				}
				totals[f] = value
			}
			return nil
		})
	if err != nil {
		return AggregateResult{}, err
	}
	if whole != nil {
		return *whole, nil
	}
	result := AggregateResult{Names: make([]string, len(functions)), Values: make([]any, len(functions))}
	for i, f := range functions {
		result.Names[i], result.Values[i] = f.Name(), totals[f]
		if f.Op == AggregateAvg {
			value, err := rangemap.Average(totals[SumOf(f.Column)], totals[CountOf(f.Column)])
			if err != nil {
				return AggregateResult{}, protocolErrorf(command, "%s of different ranges: %s", f.Name(), err)
			}
			result.Values[i] = value
		}
	}
	return result, nil
}

// AggregateByChunk runs AGGREGATE ... BY CHUNK: one row for each selected
// chunk with a present block, in coordinate order.
func (c *Client) AggregateByChunk(ctx context.Context, table string, selector ChunkSelector, functions ...AggregateFunction) ([]AggregateRow, error) {
	return c.AggregateByChunkWhere(ctx, table, selector, nil, functions...)
}

// AggregateByChunkWhere is [Client.AggregateByChunk] over only the present
// blocks for which where is true: a chunk without a matching block has no row.
func (c *Client) AggregateByChunkWhere(ctx context.Context, table string, selector ChunkSelector, where *Condition, functions ...AggregateFunction) ([]AggregateRow, error) {
	return aggregateChunks(ctx, c, table, selector, where, functions)
}

func aggregateChunks(ctx context.Context, s session, table string, selector ChunkSelector, where *Condition, functions []AggregateFunction) ([]AggregateRow, error) {
	var rows []AggregateRow
	answers := 0
	err := ask(ctx, s, divideSelector("AGGREGATE", table, selector),
		func(ctx context.Context, s session, part selection[ChunkSelector]) ([]AggregateRow, error) {
			reply, err := aggregate(ctx, s, table, part.part, functions, where, true)
			if err != nil {
				return nil, err
			}
			return parseAggregateRows(reply, selector.dims(), len(functions))
		},
		func(_ selection[ChunkSelector], part []AggregateRow) error {
			if answers++; answers == 1 {
				rows = part
			} else {
				rows = append(rows, part...)
			}
			return nil
		})
	if err != nil {
		return nil, err
	}
	if answers > 1 {
		slices.SortFunc(rows, func(a, b AggregateRow) int {
			return comparePoints(ChunkCoord3D{a.CX, a.CY, a.CZ}, ChunkCoord3D{b.CX, b.CY, b.CZ})
		})
	}
	return rows, nil
}

// Aggregate summarizes a transaction's snapshot and its own staged writes.
func (tx *Tx) Aggregate(ctx context.Context, table string, selector ChunkSelector, functions ...AggregateFunction) (AggregateResult, error) {
	return tx.AggregateWhere(ctx, table, selector, nil, functions...)
}

// AggregateWhere summarizes matching blocks in the transaction's view.
func (tx *Tx) AggregateWhere(ctx context.Context, table string, selector ChunkSelector, where *Condition, functions ...AggregateFunction) (AggregateResult, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return aggregateSummary(ctx, tx, table, selector, where, functions)
}

// AggregateByChunk summarizes the transaction's view one row per chunk.
func (tx *Tx) AggregateByChunk(ctx context.Context, table string, selector ChunkSelector, functions ...AggregateFunction) ([]AggregateRow, error) {
	return tx.AggregateByChunkWhere(ctx, table, selector, nil, functions...)
}

// AggregateByChunkWhere summarizes matching blocks for each chunk in the transaction's view.
func (tx *Tx) AggregateByChunkWhere(ctx context.Context, table string, selector ChunkSelector, where *Condition, functions ...AggregateFunction) ([]AggregateRow, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return aggregateChunks(ctx, tx, table, selector, where, functions)
}

func aggregate(ctx context.Context, s session, table string, selector ChunkSelector, functions []AggregateFunction, where *Condition, byChunk bool) (Reply, error) {
	const command = "AGGREGATE"
	name, err := s.tableName(command, table)
	if err != nil {
		return Reply{}, err
	}
	statement, err := aggregateStatement(name, selector, functions, where, byChunk)
	if err != nil {
		return Reply{}, err
	}
	if err := selector.supported(ctx, s, command); err != nil {
		return Reply{}, err
	}
	args := conditionArgs(where)
	if len(args) == 0 {
		return s.call(ctx, statement, nil)
	}
	reply, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
		params, err := encodeArgs(command, schema, args)
		if err != nil {
			return Reply{}, err
		}
		reply, err := s.call(ctx, statement, params)
		if isStaleInvalidArgument(err) {
			return Reply{}, &staleSchemaError{err: err}
		}
		return reply, err
	})
	return reply, annotate(command, err)
}

// AggregateWhere runs [Client.AggregateWhere] on a leased client.
func (p *Pool) AggregateWhere(ctx context.Context, table string, selector ChunkSelector, where *Condition, functions ...AggregateFunction) (AggregateResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AggregateResult, error) {
		return c.AggregateWhere(ctx, table, selector, where, functions...)
	})
}

// AggregateByChunkWhere runs [Client.AggregateByChunkWhere] on a leased client.
func (p *Pool) AggregateByChunkWhere(ctx context.Context, table string, selector ChunkSelector, where *Condition, functions ...AggregateFunction) ([]AggregateRow, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) ([]AggregateRow, error) {
		return c.AggregateByChunkWhere(ctx, table, selector, where, functions...)
	})
}

// Aggregate runs [Client.Aggregate] on a leased client.
func (p *Pool) Aggregate(ctx context.Context, table string, selector ChunkSelector, functions ...AggregateFunction) (AggregateResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AggregateResult, error) {
		return c.Aggregate(ctx, table, selector, functions...)
	})
}

// AggregateByChunk runs [Client.AggregateByChunk] on a leased client.
func (p *Pool) AggregateByChunk(ctx context.Context, table string, selector ChunkSelector, functions ...AggregateFunction) ([]AggregateRow, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) ([]AggregateRow, error) {
		return c.AggregateByChunk(ctx, table, selector, functions...)
	})
}

const maxBlockLookupRows = 1024

// BlockLookupOptions selects a GET BLOCKS WHERE page without a spatial selector.
type BlockLookupOptions struct {
	// Limit counts rows. Zero uses the server default of 1024.
	Limit int
	// After is the opaque cursor from the previous page. Empty starts a lookup.
	// Both scan and indexed cursors are tied to the table identity and schema
	// version. Clear After and start again if either changes.
	After string
	// AllowScan sends ALLOW SCAN. It is required on the first page if no index
	// is selected or the selected index is unavailable. The server tries only
	// the selected index. A scan cursor always requires AllowScan to continue.
	//
	// In a transaction, AllowScan also permits a scan with the same After
	// when the index candidate limit is exceeded. An indexed continuation
	// requires the same usable index slot, column and prefix length. If the
	// server returns reason=index_unavailable, clear After and restart with
	// AllowScan to permit a scan.
	AllowScan bool
	// Dims is the expected number of coordinate fields, 2 or 3. Zero checks
	// the minimum prefix common to both dimensions.
	Dims int
	// Range searches only this range of a sharded table, by its ID in a
	// [RangeMap]. Without it a lookup reads one range after another, and After
	// goes on in the next one. If the range of After was split or moved, the page
	// fails with [ErrRangeEnded]: start the lookup again.
	Range uint64
}

// BlockLookupPage holds one page from [Client.GetBlocksWhereRaw]. Each row
// contains the coordinates, then the projected values in server order, as
// RESP replies. More can be true even when Rows is empty. Pass After to continue.
type BlockLookupPage struct {
	Rows  [][]Reply
	More  bool
	After string
}

// GetBlocksWhere runs a value lookup with typed WHERE parameters and no
// spatial selector. See [BlockLookupOptions.AllowScan] for scan permission.
// Rows retain their RESP values because the reply has no schema identity.
func (c *Client) GetBlocksWhere(ctx context.Context, table string, where *Condition, opts BlockLookupOptions, columns ...string) (BlockLookupPage, error) {
	return getBlocksWhere(ctx, c, table, where, opts, columns)
}

// GetBlocksWhere searches the transaction's snapshot and staged writes.
// It can use an index. See [BlockLookupOptions.AllowScan] for scan permission.
func (tx *Tx) GetBlocksWhere(ctx context.Context, table string, where *Condition, opts BlockLookupOptions, columns ...string) (BlockLookupPage, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getBlocksWhere(ctx, tx, table, where, opts, columns)
}

// GetBlocksWhere runs [Client.GetBlocksWhere] on a leased client.
func (p *Pool) GetBlocksWhere(ctx context.Context, table string, where *Condition, opts BlockLookupOptions, columns ...string) (BlockLookupPage, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (BlockLookupPage, error) {
		return c.GetBlocksWhere(ctx, table, where, opts, columns...)
	})
}

func getBlocksWhere(ctx context.Context, s session, table string, where *Condition, opts BlockLookupOptions, columns []string) (BlockLookupPage, error) {
	if where == nil {
		return BlockLookupPage{}, requestErrorf("GET BLOCKS", "a WHERE condition is required")
	}
	if len(where.Args) == 0 {
		return getBlocksWhereRaw(ctx, s, table, where.Text, nil, opts, columns)
	}
	return lookupBlocks(ctx, s, table, opts, func(ctx context.Context, s session, opts BlockLookupOptions) (BlockLookupPage, error) {
		return getTypedBlocksWhere(ctx, s, table, where, opts, columns)
	})
}

func getTypedBlocksWhere(ctx context.Context, s session, table string, where *Condition, opts BlockLookupOptions, columns []string) (BlockLookupPage, error) {
	const command = "GET BLOCKS"
	name, err := s.tableName(command, table)
	if err != nil {
		return BlockLookupPage{}, err
	}
	return withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (BlockLookupPage, error) {
		params, err := encodeArgs(command, schema, where.Args)
		if err != nil {
			return BlockLookupPage{}, err
		}
		page, err := getOwnedBlocksWhere(ctx, s, name, where.Text, params, opts, columns)
		if isStaleInvalidArgument(err) {
			return BlockLookupPage{}, &staleSchemaError{err: err}
		}
		return page, err
	})
}

// GetBlocksWhereRaw finds present blocks by value, without a spatial selector.
// A read-only server can use an index if it loaded the definition when it
// opened the table and the persisted runs cover the visible chunk state.
// See [BlockLookupOptions.AllowScan] for scan permission.
// Use trusted CQL for where and supply already encoded parameter frames. With
// no projection the server returns all block columns in schema order. The
// server supplies no schema identity for these rows, so values stay as RESP
// replies. Continue with the same condition, parameters and projection.
func (c *Client) GetBlocksWhereRaw(ctx context.Context, table, where string, params [][]byte, opts BlockLookupOptions, columns ...string) (BlockLookupPage, error) {
	return getBlocksWhereRaw(ctx, c, table, where, params, opts, columns)
}

// GetBlocksWhereRaw finds blocks in the transaction's snapshot and staged
// writes. It can use an index. See [BlockLookupOptions.AllowScan] for scan permission.
func (tx *Tx) GetBlocksWhereRaw(ctx context.Context, table, where string, params [][]byte, opts BlockLookupOptions, columns ...string) (BlockLookupPage, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getBlocksWhereRaw(ctx, tx, table, where, params, opts, columns)
}

// GetBlocksWhereRaw runs [Client.GetBlocksWhereRaw] on a leased client.
func (p *Pool) GetBlocksWhereRaw(ctx context.Context, table, where string, params [][]byte, opts BlockLookupOptions, columns ...string) (BlockLookupPage, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (BlockLookupPage, error) {
		return c.GetBlocksWhereRaw(ctx, table, where, params, opts, columns...)
	})
}

func getBlocksWhereRaw(ctx context.Context, s session, table, where string, params [][]byte, opts BlockLookupOptions, columns []string) (BlockLookupPage, error) {
	return lookupBlocks(ctx, s, table, opts, func(ctx context.Context, s session, opts BlockLookupOptions) (BlockLookupPage, error) {
		return getOwnedBlocksWhere(ctx, s, table, where, params, opts, columns)
	})
}

// lookupBlocks reads a page of a lookup from one range of a sharded table after
// another. Rows of different ranges have no order among them.
func lookupBlocks(ctx context.Context, s session, table string, opts BlockLookupOptions, read func(ctx context.Context, s session, opts BlockLookupOptions) (BlockLookupPage, error)) (BlockLookupPage, error) {
	const command = "GET BLOCKS"
	if opts.Range != 0 {
		return onRange(ctx, s, command, table, opts.Range, func(ctx context.Context, s session) (BlockLookupPage, error) { return read(ctx, s, opts) })
	}
	c := routedClient(s)
	if tx, ok := connectedSession(s).(*Tx); ok && tx.scope != nil {
		// A transaction sees one range, so the table must not have another one.
		q := question[struct{}]{command: command, table: table, areas: func(shape tableShape, _ struct{}) []rangemap.Area {
			return []rangemap.Area{wholeTable(shape.dims).chunkArea(shape)}
		}}
		var page BlockLookupPage
		err := askInTransaction(ctx, tx, &q, func(part selection[struct{}]) error {
			opts.Range = part.rng
			var err error
			page, err = read(ctx, s, opts)
			return err
		})
		return page, err
	}
	if c == nil {
		return read(ctx, s, opts)
	}
	name, err := c.tableName(command, table)
	if err != nil {
		return BlockLookupPage{}, err
	}
	r := &route{client: c, command: command, table: name}
	for {
		if err := r.resolve(ctx); err != nil {
			return BlockLookupPage{}, annotate(command, err)
		}
		if r.known == nil {
			page, err := read(ctx, s, opts)
			if !r.learn(ctx, refusal{err: err}) {
				return page, err
			}
			continue
		}
		parts := r.known.Parts()
		cursor, at := lookupCursor{}, 0
		if opts.After != "" {
			var ok bool
			if cursor, ok = parseLookupCursor(opts.After); !ok {
				return BlockLookupPage{}, requestErrorf(command, "After is no cursor of a lookup over all ranges of table %s", name)
			}
			// The ranges keep their order when one of them is divided, so the lookup
			// goes on at the lowest chunk of a range that it has not begun.
			present := r.known.Find(cursor.first)
			at = slices.IndexFunc(parts, func(p rangemap.Part) bool { return p.Range == present.Range })
			if cursor.after != "" && present.Range != cursor.rng {
				return BlockLookupPage{}, rangeEndedf(command, "range %d of the cursor was split or moved; start the lookup again", cursor.rng)
			}
		}
		part := parts[at]
		group, _ := r.known.Group(part.Group)
		peer, err := c.peer(ctx, group)
		if err != nil {
			return BlockLookupPage{}, err
		}
		inner := opts
		inner.Range, inner.After = part.Range, cursor.after
		page, err := read(ctx, onClient(s, peer), inner)
		if err != nil {
			if r.learn(ctx, refusal{err, part.Range}) {
				continue
			}
			return page, err
		}
		switch {
		case page.More:
			page.After = lookupCursor{part.Range, part.Box.First, page.After}.String()
		case at+1 < len(parts):
			next := parts[at+1]
			page.More, page.After = true, lookupCursor{next.Range, next.Box.First, ""}.String()
		}
		return page, nil
	}
}

func getOwnedBlocksWhere(ctx context.Context, s session, table, where string, params [][]byte, opts BlockLookupOptions, columns []string) (BlockLookupPage, error) {
	return repeatRead(ctx, s, func(ctx context.Context) (BlockLookupPage, error) {
		return getMemberBlocksWhere(ctx, s, table, where, params, opts, columns)
	})
}

func getMemberBlocksWhere(ctx context.Context, s session, table, where string, params [][]byte, opts BlockLookupOptions, columns []string) (BlockLookupPage, error) {
	const command = "GET BLOCKS"
	condition, err := conditionText(command, &Condition{Text: where})
	if err != nil {
		return BlockLookupPage{}, err
	}
	name, err := s.tableName(command, table)
	if err != nil {
		return BlockLookupPage{}, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return BlockLookupPage{}, err
	}
	dims := opts.Dims
	switch dims {
	case 0:
		dims = 2
	case 2, 3:
	default:
		return BlockLookupPage{}, requestErrorf(command, "dimensions must be 2 or 3, or zero to use the common prefix")
	}
	limit := opts.Limit
	if limit < 0 || limit > maxBlockLookupRows {
		return BlockLookupPage{}, requestErrorf(command, "limit must be between 1 and %d or zero for the default", maxBlockLookupRows)
	}
	statement := command + " FROM " + name
	if opts.Range != 0 {
		statement += " RANGE " + strconv.FormatUint(opts.Range, 10)
	}
	statement += condition + columnsClause(columns)
	if limit != 0 {
		statement += " LIMIT " + strconv.Itoa(limit)
	} else {
		limit = maxBlockLookupRows
	}
	if opts.After != "" {
		cursor, err := quoteName(command, "cursor", opts.After)
		if err != nil {
			return BlockLookupPage{}, err
		}
		statement += " AFTER " + cursor
	}
	if opts.AllowScan {
		statement += " ALLOW SCAN"
	}
	ctx, err = pinSession(ctx, s)
	if err != nil {
		return BlockLookupPage{}, err
	}
	info, err := s.areaInfo(ctx)
	if err != nil {
		return BlockLookupPage{}, err
	}
	if !info.Supports("block_value_lookup") {
		return BlockLookupPage{}, requestErrorf(command, "the server does not support block_value_lookup")
	}
	var control *areaResponseControl
	reply, err := s.call(ctx, statement, params, areaReplyOptions{response: &control, AreaReplyOptions: wire.AreaReplyOptions{LookupRows: uint64(limit)}})
	if err != nil {
		return BlockLookupPage{}, err
	}
	return decodeAreaResponse(control, func() (BlockLookupPage, error) {
		return decodeBlockLookupPage(reply, dims, len(columns), limit, control.checkpoint)
	})
}

func decodeBlockLookupPage(reply Reply, dims, columns, limit int, check func() error) (BlockLookupPage, error) {
	const command = "GET BLOCKS"
	rows, _ := reply.Lookup("rows")
	more, _ := reply.Lookup("more")
	cursor, hasCursor := reply.Lookup("after")
	if reply.Kind != ReplyMap || rows.Kind != ReplyArray || len(rows.Array) > limit || more.Kind != ReplyBoolean || !hasCursor ||
		(more.Bool && (cursor.Kind != ReplyBulk || len(cursor.Bulk) == 0)) || (!more.Bool && cursor.Kind != ReplyNull) {
		return BlockLookupPage{}, protocolErrorf(command, "invalid block lookup page")
	}
	page := BlockLookupPage{Rows: make([][]Reply, 0, len(rows.Array)), More: more.Bool, After: string(cursor.Bulk)}
	for _, item := range rows.Array {
		if err := check(); err != nil {
			return BlockLookupPage{}, err
		}
		if item.Kind != ReplyArray || len(item.Array) < dims+columns {
			return BlockLookupPage{}, protocolErrorf(command, "truncated block lookup row")
		}
		for _, axis := range item.Array[:dims] {
			if _, ok := axis.Int64(); !ok {
				return BlockLookupPage{}, protocolErrorf(command, "invalid block lookup coordinate")
			}
		}
		page.Rows = append(page.Rows, item.Array)
	}
	return page, nil
}
