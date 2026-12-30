package chunkdb

import (
	"context"
	"errors"
	"math/big"

	"github.com/chunkdb/chunkdb-go/v2/internal/rangemap"
)

const featureAreaCopy = "area_copy"

// AreaCopyOptions configures [Client.CopyArea] and [Client.MoveArea].
type AreaCopyOptions struct {
	// ClearAbsent deletes the target block of each absent block of the
	// selection, so the target box becomes an exact copy. Without it an absent
	// block leaves its target position alone.
	ClearAbsent bool
	// Where selects from the present blocks of the source. Its parameters take
	// the column types of the source table. ClearAbsent does not clear the
	// target of a block that the condition refuses.
	Where *Condition
	// Returning asks for the changed blocks of the target table, at their
	// target positions.
	Returning *Returning
	// Tag attaches a write tag. An empty non-nil slice sends an explicit empty
	// tag, and nil keeps the session's default_tag.
	Tag []byte
	// AllowSplit permits one commit for each range, as
	// [AreaWriteOptions.AllowSplit] does. Each block has to stay in its range.
	AllowSplit bool
}

// CopyArea places the selected blocks of source at another position of
// target, in one commit. The two tables can be the same one. at names the
// block of target that receives the lowest corner of the selection's box; for
// a ball of chunks that is the lowest block of the center chunk minus the
// radius on every axis, also with [Around.Within]. Leave at.Z zero with a two-dimensional selector.
//
// Every value is read as it was before the statement, also if the two areas
// overlap. Columns pair by name: each column of source must exist in target
// with the same type, or the server refuses the statement with
// [ReasonIncompatibleColumns]. The result describes target.
//
// The server must report the area_copy capability. The selection must fit
// [ServerLimits.MaxAreaChunks], and the changed chunks of target
// [ServerLimits.TxnMaxWrittenChunks]. If a table is dropped or replaced
// meanwhile the call returns a [*ConflictError] and changes nothing. The
// statement takes no ID: to repeat it safely after a lost reply, run
// [Tx.CopyArea] in a transaction with [TxID].
//
// In sharded tables the selected and the target chunks have to lie in one
// range, and both tables have to use one range map. Otherwise the call returns
// a [*CrossRangeError].
func (c *Client) CopyArea(ctx context.Context, source, target string, selector ChunkSelector, at BlockPoint3D, opts AreaCopyOptions) (AreaWriteResult, error) {
	return copyArea(ctx, c, "COPY", source, target, selector, at, opts)
}

// MoveArea places the selected blocks at another position of the same table
// and removes them from their old place, in one commit. A block that
// opts.Where refuses stays. The counts include the emptied positions. See
// [Client.CopyArea].
func (c *Client) MoveArea(ctx context.Context, table string, selector ChunkSelector, at BlockPoint3D, opts AreaCopyOptions) (AreaWriteResult, error) {
	return copyArea(ctx, c, "MOVE", table, table, selector, at, opts)
}

// CopyArea is [Client.CopyArea] within the transaction. The counts and rows
// describe the staged change. COMMIT depends on every chunk that the
// statement read or could write.
func (tx *Tx) CopyArea(ctx context.Context, source, target string, selector ChunkSelector, at BlockPoint3D, opts AreaCopyOptions) (AreaWriteResult, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return copyArea(ctx, tx, "COPY", source, target, selector, at, opts)
}

// MoveArea is [Client.MoveArea] within the transaction; see [Tx.CopyArea].
func (tx *Tx) MoveArea(ctx context.Context, table string, selector ChunkSelector, at BlockPoint3D, opts AreaCopyOptions) (AreaWriteResult, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return copyArea(ctx, tx, "MOVE", table, table, selector, at, opts)
}

// CopyArea runs [Client.CopyArea] on a leased client.
func (p *Pool) CopyArea(ctx context.Context, source, target string, selector ChunkSelector, at BlockPoint3D, opts AreaCopyOptions) (AreaWriteResult, error) {
	run := func(ctx context.Context, c *Client) (AreaWriteResult, error) {
		return c.CopyArea(ctx, source, target, selector, at, opts)
	}
	if source == "" {
		return withPooledTableClient(ctx, p, source, run)
	}
	return withPooledTableClient(ctx, p, target, run)
}

// MoveArea runs [Client.MoveArea] on a leased client.
func (p *Pool) MoveArea(ctx context.Context, table string, selector ChunkSelector, at BlockPoint3D, opts AreaCopyOptions) (AreaWriteResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaWriteResult, error) {
		return c.MoveArea(ctx, table, selector, at, opts)
	})
}

// areaCopy is a selection and the block of the target for its lowest corner.
type areaCopy struct {
	selector ChunkSelector
	at       BlockPoint3D
}

// inPiece keeps the place of each block. The corner of a ball stays that of the
// whole ball.
func (c areaCopy) inPiece(shape tableShape, piece rangemap.Area) areaCopy {
	part := areaCopy{c.selector.inPiece(shape, piece), c.at}
	whole, divided := c.selector.request(), part.selector.request()
	if whole.radius != nil {
		return part
	}
	var moved rangemap.Point
	for axis := range whole.dims {
		moved[axis] = divided.first[axis] - whole.first[axis]
		if !whole.blocks {
			moved[axis] *= shape.sides[axis]
		}
	}
	part.at.X, part.at.Y, part.at.Z = c.at.X+moved[0], c.at.Y+moved[1], c.at.Z+moved[2]
	return part
}

// checkSplitCopy refuses a copy that cannot be split, before a part of it is
// committed: a block would go to another range.
func checkSplitCopy(ctx context.Context, c *Client, command, source, target string, whole areaCopy) error {
	from, to := &route{client: c, command: command, table: source}, &route{client: c, command: command, table: target}
	for _, r := range []*route{from, to} {
		name, err := c.tableName(command, r.table)
		if err != nil {
			return err
		}
		r.table = name
		if err := r.resolve(ctx); err != nil {
			return annotate(command, err)
		}
	}
	if from.known == nil {
		return nil // The server decides.
	}
	if to.known == nil || to.known.Name != from.known.Name {
		return &CrossRangeError{Command: command, Table: to.table}
	}
	request := whole.selector.request()
	pieces, err := from.known.Cover(request.chunkArea(from.shape))
	if err != nil || len(pieces) < 2 {
		return nil
	}
	at := rangemap.Point{whole.at.X, whole.at.Y, whole.at.Z}
	for _, piece := range pieces {
		part := request.inPiece(from.shape, piece.Area)
		image := rangemap.Box{}
		for axis := range request.dims {
			side := big.NewInt(from.shape.sides[axis])
			first, last, corner := big.NewInt(part.first[axis]), big.NewInt(part.last[axis]), big.NewInt(request.first[axis])
			if request.radius != nil {
				first, last = big.NewInt(piece.Area.Box.First[axis]), big.NewInt(piece.Area.Box.Last[axis])
				corner.Sub(big.NewInt(request.center[axis]), new(big.Int).SetUint64(*request.radius))
			}
			if !request.blocks {
				first.Mul(first, side)
				last.Add(last, big.NewInt(1)).Mul(last, side).Sub(last, big.NewInt(1))
				corner.Mul(corner, side)
			}
			shift := new(big.Int).Sub(big.NewInt(at[axis]), corner)
			if !first.Add(first, shift).IsInt64() || !last.Add(last, shift).IsInt64() {
				return requestErrorf(command, "the target lies outside the coordinates")
			}
			image.First[axis], image.Last[axis] = first.Int64(), last.Int64()
		}
		image.First, image.Last = chunkOf(to.shape, image.First), chunkOf(to.shape, image.Last)
		placed, err := to.known.Cover(rangemap.Area{Dims: request.dims, Box: image})
		if err != nil {
			return requestErrorf(command, "invalid target: %s", err)
		}
		for _, target := range placed {
			if target.Range != piece.Range {
				return &CrossRangeError{Command: command, Table: to.table, Ranges: []uint64{piece.Range, target.Range}}
			}
		}
	}
	return nil
}

func copyArea(ctx context.Context, s session, verb, source, target string, selector ChunkSelector, at BlockPoint3D, opts AreaCopyOptions) (AreaWriteResult, error) {
	command, whole := areaCommand(verb, selector), areaCopy{selector, at}
	if c := routedClient(s); c != nil && opts.AllowSplit {
		if err := checkSplitCopy(ctx, c, command, source, target, whole); err != nil {
			return AreaWriteResult{}, err
		}
	}
	q := question[areaCopy]{command: command, table: source, whole: whole, split: opts.AllowSplit, width: 1, strict: true,
		areas: func(shape tableShape, part areaCopy) []rangemap.Area {
			return []rangemap.Area{part.selector.request().chunkArea(shape)}
		},
		clip: func(shape tableShape, part areaCopy, pieces []rangemap.Piece) areaCopy {
			return part.inPiece(shape, pieces[0].Area)
		}}
	return writeParts(ctx, s, q, func(ctx context.Context, s session, part areaCopy) (areaWrite, error) {
		return copyOwnedArea(ctx, s, verb, source, target, part.selector, part.at, opts)
	})
}

func copyOwnedArea(ctx context.Context, s session, verb, source, target string, selector ChunkSelector, at BlockPoint3D, opts AreaCopyOptions) (areaWrite, error) {
	var none areaWrite
	command := areaCommand(verb, selector)
	source, err := s.tableName(command, source)
	if err != nil {
		return none, err
	}
	if target, err = s.tableName(command, target); err != nil {
		return none, err
	}
	selection, err := areaSelection(command, selector)
	if err != nil {
		return none, err
	}
	point := at.cql()
	if selector.Area3D == nil && selector.Around3D == nil && selector.Blocks3D == nil {
		if at.Z != 0 {
			return none, requestErrorf(command, "a two-dimensional selection takes a position without Z")
		}
		point = coordinatePoint(at.X, at.Y)
	}
	suffix, returned, err := areaOptions(command, false, opts.Where, opts.Returning, opts.Tag)
	if err != nil {
		return none, err
	}
	statement := verb + " " + selection + " FROM " + source + " INTO " + target + " AT " + point
	if verb == "MOVE" {
		statement = verb + " " + selection + " IN " + source + " AT " + point
	}
	if opts.ClearAbsent {
		statement += " CLEAR ABSENT"
	}
	statement += suffix
	args := conditionArgs(opts.Where)

	// The condition reads the source, and the returned rows are of the target.
	var rows *Schema
	send := func(ctx context.Context, schema *Schema) (Reply, error) {
		info, err := s.areaInfo(ctx)
		if err != nil {
			return Reply{}, err
		}
		if err := requireFeature(info, command, featureAreaCopy); err != nil {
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
		if opts.Returning != nil {
			rows = schema
			if len(args) != 0 && source != target {
				if rows, _, err = s.schemaOf(ctx, target); err != nil {
					return Reply{}, err
				}
			}
		}
		line, params := appendTag(statement, params, opts.Tag)
		reply, err := s.call(ctx, line, params)
		if len(args) != 0 && isStaleInvalidArgument(err) {
			return Reply{}, &staleSchemaError{err: err}
		}
		return reply, err
	}
	var reply Reply
	switch {
	case len(args) != 0:
		reply, err = withWriteSchema(ctx, s, source, send)
	case opts.Returning != nil:
		reply, err = withWriteSchema(ctx, s, target, send)
	default:
		reply, err = send(ctx, nil)
	}
	if err != nil {
		var stale *staleSchemaError
		if errors.As(err, &stale) {
			err = stale.err
		}
		var conflict *ConflictError
		if errors.As(err, &conflict) && conflict.Reason == ConflictTableChanged {
			s.forgetSchema(source, target)
		}
		return none, annotate(command, err)
	}
	_, staged := s.(*Tx)
	result, err := parseAreaWrite(command, reply, staged, rows, opts.Returning != nil, returned)
	if err != nil && opts.Returning != nil {
		// Only a DESCRIBE can repair a schema that does not match the rows.
		s.forgetSchema(target)
	}
	return areaWrite{result, err}, nil
}
