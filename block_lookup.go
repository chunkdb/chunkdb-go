package chunkdb

import (
	"context"
	"strconv"
)

const maxBlockLookupRows = 1024

// BlockLookupOptions selects a table-wide GET BLOCKS page.
type BlockLookupOptions struct {
	// Limit counts rows. Zero uses the server default of 1024.
	Limit int
	// After is the opaque cursor from the previous page. Empty starts a lookup.
	After string
	// AllowScan permits a scan when an index cannot serve the lookup.
	// Keep it enabled when continuing a scanned page.
	AllowScan bool
	// Dims is the expected number of coordinate fields, 2 or 3. Zero checks
	// the minimum prefix common to both dimensions.
	Dims int
}

// BlockLookupPage holds one page from [Client.GetBlocksWhereRaw]. Each row
// contains the coordinates, then the projected values in server order, as
// RESP replies. More can be true even when Rows is empty. Pass After to continue.
type BlockLookupPage struct {
	Rows  [][]Reply
	More  bool
	After string
}

// GetBlocksWhereRaw finds present blocks by value, without a spatial selector.
// The server chooses an index or requires explicit [BlockLookupOptions.AllowScan].
// Use trusted CQL for where and supply already encoded parameter frames. With
// no projection the server returns all block columns in schema order. The
// server supplies no schema identity for these rows, so values stay as RESP
// replies. Continue with the same condition, parameters and projection.
func (c *Client) GetBlocksWhereRaw(ctx context.Context, table, where string, params [][]byte, opts BlockLookupOptions, columns ...string) (BlockLookupPage, error) {
	return getBlocksWhereRaw(ctx, c, table, where, params, opts, columns)
}

// GetBlocksWhereRaw finds blocks in the transaction's snapshot and staged
// writes. Set [BlockLookupOptions.AllowScan] to permit this scan.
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
	statement := command + " FROM " + name + condition + columnsClause(columns)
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
	reply, err := s.call(ctx, statement, params, areaReplyOptions{response: &control, lookupRows: uint64(limit)})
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
