package chunkdb

import "context"

// IndexDef is a secondary index in a table's DESCRIBE or catalog data.
type IndexDef struct {
	Name, Column string
	// Prefix is zero when the server reports NULL (a full-column index).
	Prefix uint64
	State  string
}

// CreateIndex builds a secondary index on one fixed-width block column.
// It requires ADMIN on the table and activation of secondary_indexes.
// An empty table uses the default table. [IfNotExists] accepts an existing name.
func (c *Client) CreateIndex(ctx context.Context, table, index, column string, guard ...Guard) error {
	const command = "CREATE INDEX"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	clause, err := guardClause(command, IfNotExists, guard)
	if err != nil {
		return err
	}
	if err := checkIndexName(command, index); err != nil {
		return err
	}
	if err := checkNames(command, "column", column); err != nil {
		return err
	}
	return c.tableStatement(ctx, name, command+clause+" "+index+" ON "+name+" ("+column+")")
}

// DropIndex removes the index definition from a table. An empty table uses
// the default table. [IfExists] accepts an absent index.
func (c *Client) DropIndex(ctx context.Context, table, index string, guard ...Guard) error {
	const command = "DROP INDEX"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	clause, err := guardClause(command, IfExists, guard)
	if err != nil {
		return err
	}
	if err := checkIndexName(command, index); err != nil {
		return err
	}
	return c.tableStatement(ctx, name, command+clause+" "+index+" ON "+name)
}

func checkIndexName(command, name string) error {
	if len(name) > 63 {
		return requestErrorf(command, "index name exceeds 63 bytes")
	}
	return checkNames(command, "index", name)
}

func parseIndexes(reply Reply) ([]IndexDef, error) {
	const command = "DESCRIBE"
	if reply.Kind != ReplyArray {
		return nil, protocolErrorf(command, "invalid indexes array")
	}
	indexes := make([]IndexDef, 0, len(reply.Array))
	for _, entry := range reply.Array {
		name, _ := entry.Lookup("name")
		column, _ := entry.Lookup("column")
		state, _ := entry.Lookup("state")
		prefix, hasPrefix := entry.Lookup("prefix")
		if entry.Kind != ReplyMap || name.Kind != ReplyBulk || column.Kind != ReplyBulk || state.Kind != ReplyBulk || !hasPrefix {
			return nil, protocolErrorf(command, "invalid index definition")
		}
		index := IndexDef{Name: string(name.Bulk), Column: string(column.Bulk), State: string(state.Bulk)}
		if prefix.Kind != ReplyNull {
			n, ok := prefix.Uint64()
			if !ok || n == 0 {
				return nil, protocolErrorf(command, "invalid index prefix")
			}
			index.Prefix = n
		}
		indexes = append(indexes, index)
	}
	return indexes, nil
}

// CreateIndex runs [Client.CreateIndex] on a leased client.
func (p *Pool) CreateIndex(ctx context.Context, table, index, column string, guard ...Guard) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error {
		return c.CreateIndex(ctx, table, index, column, guard...)
	})
}

// DropIndex runs [Client.DropIndex] on a leased client.
func (p *Pool) DropIndex(ctx context.Context, table, index string, guard ...Guard) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error {
		return c.DropIndex(ctx, table, index, guard...)
	})
}
