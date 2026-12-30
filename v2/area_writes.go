package chunkdb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/chunkdb/chunkdb-go/v2/internal/rangemap"
)

const featureAreaWrites = "area_writes"

// AreaWriteOptions configures [Client.SetArea] and [Client.DeleteArea].
type AreaWriteOptions struct {
	// Where selects the blocks to write. Without it SET updates the present
	// blocks and DELETE removes them. With it SET also creates a block at each
	// absent position where the condition is true; there block columns read as
	// NULL. Start the condition with "EXISTS AND" to keep to present blocks.
	Where *Condition
	// Args gives the $n parameters of [Expr] values. They are numbered after
	// the parameters of Where: with two of those, Args[0] is $3.
	Args []Arg
	// Returning asks for the changed blocks. DELETE takes only Old.
	Returning *Returning
	// Tag attaches a write tag. An empty non-nil slice sends an explicit empty
	// tag, and nil keeps the session's default_tag.
	Tag []byte
	// AllowSplit permits one commit for each range of a sharded table. Without it
	// a write over several ranges is refused with a [*CrossRangeError] before
	// anything is sent, because it cannot be one commit. If a part fails after
	// others were committed, the call returns their result with a
	// [*SplitWriteError]. A transaction ignores AllowSplit.
	AllowSplit bool
}

// ChunkVersion is the version of one chunk after a write. CZ is zero in a
// two-dimensional table.
type ChunkVersion struct {
	CX, CY, CZ int64
	Version    uint64
}

// AreaWriteResult is the reply of [Client.SetArea], [Client.DeleteArea],
// [Client.CopyArea], [Client.MoveArea] and [Client.SetChunks].
//
// If the reply acknowledges the write but its rows cannot be decoded, the
// method returns the other fields together with an error.
type AreaWriteResult struct {
	// Chunks counts the chunks that took a new version, and Blocks the block
	// positions created, changed or deleted.
	Chunks, Blocks uint64
	// Versions lists each changed chunk in coordinate order. All of them share
	// one version, or one for each range after a split write. It is nil inside a
	// transaction, where COMMIT assigns it.
	Versions []ChunkVersion
	// Rows holds the blocks requested with Returning.
	Rows []ReturnedRow
}

// SetArea updates blocks of the selected chunks in one commit: an area, a
// ball of chunks or a clipped block range. Values take the types of
// [Client.SetBlock], including [Expr]. Every assignment and the condition read
// the blocks as they were before the statement. A failure writes nothing.
//
// The server must report the area_writes capability. The selection must fit
// [ServerLimits.MaxAreaChunks] and [ServerLimits.TxnMaxWrittenChunks].
// The statement takes no ID: to repeat it safely after a lost reply, run
// [Tx.SetArea] in a transaction with [TxID].
func (c *Client) SetArea(ctx context.Context, table string, selector ChunkSelector, values Record, opts AreaWriteOptions) (AreaWriteResult, error) {
	return writeArea(ctx, c, "SET", table, selector, values, opts)
}

// DeleteArea deletes the present blocks of the selected chunks, or those for
// which opts.Where is true, in one commit. See [Client.SetArea].
func (c *Client) DeleteArea(ctx context.Context, table string, selector ChunkSelector, opts AreaWriteOptions) (AreaWriteResult, error) {
	return writeArea(ctx, c, "DELETE", table, selector, nil, opts)
}

// SetArea is [Client.SetArea] within the transaction. The counts and rows
// describe the staged change. COMMIT depends on every selected chunk,
// including those the statement leaves unchanged.
func (tx *Tx) SetArea(ctx context.Context, table string, selector ChunkSelector, values Record, opts AreaWriteOptions) (AreaWriteResult, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return writeArea(ctx, tx, "SET", table, selector, values, opts)
}

// DeleteArea is [Client.DeleteArea] within the transaction; see [Tx.SetArea].
func (tx *Tx) DeleteArea(ctx context.Context, table string, selector ChunkSelector, opts AreaWriteOptions) (AreaWriteResult, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return writeArea(ctx, tx, "DELETE", table, selector, nil, opts)
}

// SetArea runs [Client.SetArea] on a leased client.
func (p *Pool) SetArea(ctx context.Context, table string, selector ChunkSelector, values Record, opts AreaWriteOptions) (AreaWriteResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaWriteResult, error) {
		return c.SetArea(ctx, table, selector, values, opts)
	})
}

// DeleteArea runs [Client.DeleteArea] on a leased client.
func (p *Pool) DeleteArea(ctx context.Context, table string, selector ChunkSelector, opts AreaWriteOptions) (AreaWriteResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaWriteResult, error) {
		return c.DeleteArea(ctx, table, selector, opts)
	})
}

// areaWrite is an acknowledged write. unread is the error of a reply that the
// client cannot decode.
type areaWrite struct {
	AreaWriteResult
	unread error
}

// writeParts sends one write for each range, one after another, and adds up
// their results.
func writeParts[P any](ctx context.Context, s session, q question[P], write func(ctx context.Context, s session, part P) (areaWrite, error)) (AreaWriteResult, error) {
	var result AreaWriteResult
	committed, divided := 0, false
	q.write = true
	err := ask(ctx, s, q, func(ctx context.Context, s session, part selection[P]) (areaWrite, error) {
		return write(ctx, s, part.part)
	}, func(part selection[P], done areaWrite) error {
		divided = part.divided
		if committed++; committed == 1 {
			result = done.AreaWriteResult
			return done.unread
		}
		result.Chunks += done.Chunks
		result.Blocks += done.Blocks
		result.Versions = append(result.Versions, done.Versions...)
		result.Rows = append(result.Rows, done.Rows...)
		return done.unread
	})
	if committed > 1 {
		slices.SortFunc(result.Versions, func(a, b ChunkVersion) int {
			return comparePoints(ChunkCoord3D{a.CX, a.CY, a.CZ}, ChunkCoord3D{b.CX, b.CY, b.CZ})
		})
	}
	if err != nil && divided {
		err = &SplitWriteError{Command: q.command, Table: q.table, Committed: committed, Err: err}
	}
	return result, err
}

func writeArea(ctx context.Context, s session, verb, table string, selector ChunkSelector, values Record, opts AreaWriteOptions) (AreaWriteResult, error) {
	q := divideSelector(areaCommand(verb, selector), table, selector)
	q.split, q.width = opts.AllowSplit, 1
	return writeParts(ctx, s, q, func(ctx context.Context, s session, part ChunkSelector) (areaWrite, error) {
		return writeOwnedArea(ctx, s, verb, table, part, values, opts)
	})
}

func writeOwnedArea(ctx context.Context, s session, verb, table string, selector ChunkSelector, values Record, opts AreaWriteOptions) (areaWrite, error) {
	var result areaWrite
	command := areaCommand(verb, selector)
	name, err := s.tableName(command, table)
	if err != nil {
		return result, err
	}
	selection, err := areaSelection(command, selector)
	if err != nil {
		return result, err
	}
	isDelete := verb == "DELETE"
	if !isDelete && len(values) == 0 {
		return result, requestErrorf(command, "the write needs at least one column")
	}
	names := slices.Sorted(maps.Keys(values))
	if err := checkNames(command, "column", names...); err != nil {
		return result, err
	}
	if isDelete && len(opts.Args) != 0 {
		return result, requestErrorf(command, "a delete takes its parameters in Where")
	}
	suffix, returned, err := areaOptions(command, isDelete, opts.Where, opts.Returning, opts.Tag)
	if err != nil {
		return result, err
	}
	args := slices.Concat(conditionArgs(opts.Where), opts.Args)

	send := func(ctx context.Context, schema *Schema) (Reply, error) {
		info, err := s.areaInfo(ctx)
		if err != nil {
			return Reply{}, err
		}
		if err := requireFeature(info, command, featureAreaWrites); err != nil {
			return Reply{}, err
		}
		if err := selector.supported(ctx, s, command); err != nil {
			return Reply{}, err
		}
		var params [][]byte
		if len(args) != 0 {
			if params, err = encodeArgs(command, schema, args); err != nil {
				return Reply{}, err
			}
		}
		var statement strings.Builder
		if isDelete {
			statement.WriteString("DELETE " + selection + " FROM " + name)
		} else {
			statement.WriteString("SET " + selection + " IN " + name + " ")
			if params, err = appendAssignments(&statement, command, name, schema, names, values, params); err != nil {
				return Reply{}, err
			}
		}
		line, params := appendTag(statement.String()+suffix, params, opts.Tag)
		reply, err := s.call(ctx, line, params)
		if isStaleInvalidArgument(err) {
			return Reply{}, &staleSchemaError{err: err}
		}
		return reply, err
	}
	var used *Schema
	var reply Reply
	if isDelete && len(args) == 0 && opts.Returning == nil {
		reply, err = send(ctx, nil)
	} else {
		reply, err = withWriteSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
			used = schema
			return send(ctx, schema)
		})
	}
	if err != nil {
		var stale *staleSchemaError
		if errors.As(err, &stale) {
			err = stale.err
		}
		return result, annotate(command, err)
	}
	_, staged := s.(*Tx)
	result.AreaWriteResult, result.unread = parseAreaWrite(command, reply, staged, used, opts.Returning != nil, returned)
	return result, nil
}

func areaCommand(verb string, selector ChunkSelector) string {
	if selector.Blocks != nil || selector.Blocks3D != nil {
		return verb + " BLOCKS"
	}
	return verb + " AREA"
}

func areaSelection(command string, selector ChunkSelector) (string, error) {
	if selector.Chunk != nil || selector.Chunk3D != nil {
		return "", requestErrorf(command, "select an area, a ball or a block range; one chunk is an area with equal corners")
	}
	return selector.clause(command)
}

// areaOptions checks the options that all area writes share. It returns the
// WHERE and RETURNING clauses and the columns of the returned rows.
func areaOptions(command string, isDelete bool, where *Condition, returning *Returning, tag []byte) (suffix string, columns []string, err error) {
	if suffix, err = conditionText(command, where); err != nil {
		return "", nil, err
	}
	if returning != nil {
		text, err := returning.clause(command, isDelete)
		if err != nil {
			return "", nil, err
		}
		suffix += text
		columns = returning.Columns
	}
	return suffix, columns, validateTag(command, tag)
}

func parseAreaWrite(command string, reply Reply, staged bool, schema *Schema, returning bool, names []string) (AreaWriteResult, error) {
	var result AreaWriteResult
	bad := func(field string) (AreaWriteResult, error) {
		return result, protocolErrorf(command, "the write result has an invalid %s", field)
	}
	if reply.Kind != ReplyMap {
		return bad("shape")
	}
	for key, target := range map[string]*uint64{"chunks": &result.Chunks, "blocks": &result.Blocks} {
		value, _ := reply.Lookup(key)
		n, ok := value.Uint64()
		if !ok {
			return bad(key)
		}
		*target = n
	}
	versions, ok := reply.Lookup("versions")
	switch {
	case ok && staged && versions.Kind == ReplyNull:
	case ok && !staged && versions.Kind == ReplyArray && uint64(len(versions.Array)) == result.Chunks:
		result.Versions = make([]ChunkVersion, 0, len(versions.Array))
		for _, item := range versions.Array {
			dims := len(item.Array) - 1
			if item.Kind != ReplyArray || (dims != 2 && dims != 3) {
				return bad("versions")
			}
			x, y, z, coordsOK := replicationCoordinates(item.Array[:dims])
			version, versionOK := item.Array[dims].Uint64()
			if !coordsOK || !versionOK {
				return bad("versions")
			}
			entry := ChunkVersion{CX: x, CY: y, Version: version}
			if z != nil {
				entry.CZ = *z
			}
			result.Versions = append(result.Versions, entry)
		}
	default:
		return bad("versions")
	}
	if !returning {
		return result, nil
	}
	rows, _ := reply.Lookup("rows")
	if rows.Kind != ReplyArray {
		return bad("rows")
	}
	decoded, err := decodeReturnedRows(command, schema, names, rows)
	result.Rows = decoded
	return result, err
}

// ChunkWrite replaces one chunk in [Client.SetChunks]. Set CZ in a
// three-dimensional table, and either Chunk or Form. Form is a full chunk form
// of the current schema, as [Client.GetChunkRaw] reads it.
type ChunkWrite struct {
	CX, CY int64
	CZ     *int64
	Chunk  *Chunk
	Form   []byte
	// IfVersion requires the chunk's current version. A chunk that was never
	// written has version zero.
	IfVersion *uint64
	// IfAbsent requires that no populated chunk exists. It excludes IfVersion.
	IfAbsent bool
}

// SetChunks replaces several whole chunks of a table in one commit. If any
// condition fails nothing is written: the [*VersionMismatchError] carries that
// chunk's current version, and its Metadata.Chunk the coordinates.
//
// The server must report the area_writes capability. Of the write options
// only [WithTag] and [AllowSplit] apply. IfVersion needs a direct,
// single-address client.
// To repeat the write safely after a lost reply, run [Tx.SetChunks] in a
// transaction with [TxID].
func (c *Client) SetChunks(ctx context.Context, table string, writes []ChunkWrite, opts ...WriteOption) (AreaWriteResult, error) {
	return setChunks(ctx, c, table, writes, opts)
}

// SetChunks stages the replacement of several chunks. It takes no IfVersion
// or IfAbsent: COMMIT checks every chunk the transaction read or wrote.
func (tx *Tx) SetChunks(ctx context.Context, table string, writes []ChunkWrite, opts ...WriteOption) (AreaWriteResult, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return setChunks(ctx, tx, table, writes, opts)
}

// SetChunks runs [Client.SetChunks] on a leased client.
func (p *Pool) SetChunks(ctx context.Context, table string, writes []ChunkWrite, opts ...WriteOption) (AreaWriteResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaWriteResult, error) {
		return c.SetChunks(ctx, table, writes, opts...)
	})
}

// AllowSplit permits [Client.SetChunks] to make one commit for each range of a
// sharded table. See [AreaWriteOptions.AllowSplit].
func AllowSplit() WriteOption { return func(o *writeOptions) { o.allowSplit = true } }

func setChunks(ctx context.Context, s session, table string, writes []ChunkWrite, opts []WriteOption) (AreaWriteResult, error) {
	const command = "SET CHUNKS"
	if len(writes) == 0 {
		return AreaWriteResult{}, requestErrorf(command, "expected at least one chunk")
	}
	chunkAt := func(shape tableShape, w ChunkWrite) rangemap.Area {
		if w.CZ != nil {
			return targetAt(false, w.CX, w.CY, *w.CZ).area(shape)
		}
		return targetAt(false, w.CX, w.CY).area(shape)
	}
	q := question[[]ChunkWrite]{command: command, table: table, whole: writes, split: resolveWriteOptions(opts).allowSplit, width: 1,
		areas: func(shape tableShape, part []ChunkWrite) []rangemap.Area {
			areas := make([]rangemap.Area, len(part))
			for i, w := range part {
				areas[i] = chunkAt(shape, w)
			}
			return areas
		},
		clip: func(shape tableShape, part []ChunkWrite, pieces []rangemap.Piece) []ChunkWrite {
			chunks := make(map[rangemap.Point]bool, len(pieces))
			for _, piece := range pieces {
				chunks[piece.Area.Box.First] = true
			}
			return slices.DeleteFunc(slices.Clone(part), func(w ChunkWrite) bool { return !chunks[chunkAt(shape, w).Box.First] })
		}}
	return writeParts(ctx, s, q, func(ctx context.Context, s session, part []ChunkWrite) (areaWrite, error) {
		return setOwnedChunks(ctx, s, table, part, opts)
	})
}

func setOwnedChunks(ctx context.Context, s session, table string, writes []ChunkWrite, opts []WriteOption) (areaWrite, error) {
	const command = "SET CHUNKS"
	var none areaWrite
	name, err := s.tableName(command, table)
	if err != nil {
		return none, err
	}
	_, staged := s.(*Tx)
	options := resolveWriteOptions(opts)
	if options.id != nil || options.idRetries > 0 {
		return none, requestErrorf(command, "the statement takes no ID; run it in a transaction with TxID")
	}
	if options.ifVersion != nil || options.versionParameter != nil || options.ifAbsent || options.condition != nil || len(options.args) != 0 || options.publish != nil {
		return none, requestErrorf(command, "only WithTag is supported; conditions belong to each ChunkWrite")
	}
	if err := validateTag(command, options.tag); err != nil {
		return none, err
	}
	typed := false
	seen := make(map[[3]int64]bool, len(writes))
	items := make([]string, len(writes))
	for i, w := range writes {
		at, point := [3]int64{w.CX, w.CY}, coordinatePoint(w.CX, w.CY)
		if w.CZ != nil {
			at[2], point = *w.CZ, coordinatePoint(w.CX, w.CY, *w.CZ)
		}
		if (w.CZ == nil) != (writes[0].CZ == nil) || seen[at] {
			return none, requestErrorf(command, "chunk %s is repeated or has other dimensions than the first", point)
		}
		seen[at] = true
		if (w.Chunk == nil) == (w.Form == nil) {
			return none, requestErrorf(command, "chunk %s needs either Chunk or Form", point)
		}
		typed = typed || w.Chunk != nil
		condition := ""
		switch {
		case w.IfVersion != nil && w.IfAbsent:
			return none, requestErrorf(command, "chunk %s has both IfVersion and IfAbsent", point)
		case staged && (w.IfVersion != nil || w.IfAbsent):
			return none, requestErrorf(command, "a transaction takes no IfVersion or IfAbsent: COMMIT checks every chunk it read or wrote")
		case w.IfVersion != nil:
			condition = " IF VERSION " + strconv.FormatUint(*w.IfVersion, 10)
		case w.IfAbsent:
			condition = " IF ABSENT"
		}
		items[i] = "(" + point + " $" + strconv.Itoa(i+1) + condition + ")"
	}
	statement := "SET CHUNKS IN " + name + " " + strings.Join(items, ", ")
	reply, err := withWriteSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
		info, err := s.areaInfo(ctx)
		if err != nil {
			return Reply{}, err
		}
		if err := requireFeature(info, command, featureAreaWrites); err != nil {
			return Reply{}, err
		}
		limit, err := chunkFormLimit(schema)
		if err != nil {
			return Reply{}, err
		}
		// Admission depends on the stored size, which only the server knows.
		writeSchema := *schema
		writeSchema.Options.VarMaxChunkBytes = maxSectionedVariableBytes
		params := make([][]byte, len(writes), len(writes)+1)
		for i, w := range writes {
			if w.Chunk != nil {
				if params[i], err = EncodeChunk(&writeSchema, w.Chunk); err != nil {
					return Reply{}, annotate(command, err)
				}
				continue
			}
			if uint64(len(w.Form)) > limit {
				return Reply{}, requestErrorf(command, "chunk form for table %s takes at most %d bytes, got %d", name, limit, len(w.Form))
			}
			if _, err := parseSectionedForm(w.Form, limit, true); err != nil {
				return Reply{}, annotate(command, err)
			}
			params[i] = w.Form
		}
		line, params := appendTag(statement, params, options.tag)
		reply, err := s.call(ctx, line, params)
		if typed && errors.Is(err, ErrSchemaMismatch) {
			return Reply{}, &staleSchemaError{err: err}
		}
		return reply, err
	})
	if err != nil {
		return none, annotate(command, err)
	}
	result, err := parseAreaWrite(command, reply, staged, nil, false, nil)
	return areaWrite{result, err}, nil
}
