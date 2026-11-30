package chunkdb

import (
	"context"

	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// PromotionResult identifies the promoted table's new epoch and the last
// applied position in its previous epoch.
type PromotionResult struct {
	Table, Epoch string
	Parent       Position
}

// PromoteTable durably makes a follower writable under the same name.
// Fence the former primary and stop incoming replication first. This needs
// ADMIN on the table and a direct, single-address client for the follower.
// An empty table uses the default table.
func (c *Client) PromoteTable(ctx context.Context, table string) (PromotionResult, error) {
	const command = "PROMOTE TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return PromotionResult{}, err
	}
	reply, err := c.schemaStatement(ctx, command+" "+name, nil, name)
	if err != nil {
		return PromotionResult{}, err
	}
	gotTable, _ := reply.Lookup("table")
	epoch, _ := reply.Lookup("epoch")
	parent, _ := reply.Lookup("parent_epoch")
	fork, _ := reply.Lookup("fork_revision")
	revision, ok := fork.Uint64()
	if reply.Kind != ReplyMap || gotTable.Kind != ReplyBulk || string(gotTable.Bulk) != name ||
		epoch.Kind != ReplyBulk || parent.Kind != ReplyBulk || !ok ||
		!wire.ValidEpoch(string(epoch.Bulk)) || !wire.ValidEpoch(string(parent.Bulk)) {
		return PromotionResult{}, protocolErrorf(command, "invalid promotion result")
	}
	return PromotionResult{Table: name, Epoch: string(epoch.Bulk), Parent: Position{Epoch: string(parent.Bulk), Revision: revision}}, nil
}

// PromoteTable runs [Client.PromoteTable] on a leased direct client.
func (p *Pool) PromoteTable(ctx context.Context, table string) (PromotionResult, error) {
	if p.routed {
		return PromotionResult{}, requestErrorf("PROMOTE TABLE", "promotion requires a direct, single-address client")
	}
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (PromotionResult, error) {
		return c.PromoteTable(ctx, table)
	})
}
