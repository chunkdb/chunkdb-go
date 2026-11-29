package chunkdb

import "context"

// ChunkDamage describes a chunk whose image or WAL failed a file check.
type ChunkDamage struct {
	// Chunk holds the chunk coordinates in axis order.
	Chunk              []int64
	File, Code, Detail string
}

// SkippedChunk identifies a damaged chunk omitted from a backup.
type SkippedChunk struct {
	Table string
	ChunkDamage
}

// CheckTableResult reports how many chunks with files were checked and what
// damage the server found.
type CheckTableResult struct {
	Chunks  uint64
	Damaged []ChunkDamage
}

// CheckTable verifies the live files of a table. Omit the selector to check
// the whole table, or select one chunk, area or ball in chunk coordinates.
// CHECK TABLE requires ADMIN on the table or MONITOR on the server.
func (c *Client) CheckTable(ctx context.Context, table string, selectors ...ChunkSelector) (CheckTableResult, error) {
	const command = "CHECK TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return CheckTableResult{}, err
	}
	statement := command + " " + name
	switch len(selectors) {
	case 0:
	case 1:
		selector := selectors[0]
		if selector.Blocks != nil || selector.Blocks3D != nil {
			return CheckTableResult{}, requestErrorf(command, "use a selector in chunk coordinates")
		}
		clause, err := selector.clause(command)
		if err != nil {
			return CheckTableResult{}, err
		}
		statement += " " + clause
	default:
		return CheckTableResult{}, requestErrorf(command, "at most one selector is allowed")
	}
	reply, err := c.call(ctx, statement, nil)
	if err != nil {
		return CheckTableResult{}, err
	}
	chunks, _ := reply.Lookup("chunks")
	damaged, _ := reply.Lookup("damaged")
	count, ok := chunks.Uint64()
	if reply.Kind != ReplyMap || !ok || damaged.Kind != ReplyArray || uint64(len(damaged.Array)) > count {
		return CheckTableResult{}, protocolErrorf(command, "invalid check result")
	}
	result := CheckTableResult{Chunks: count, Damaged: make([]ChunkDamage, 0, len(damaged.Array))}
	for _, item := range damaged.Array {
		damage, err := parseChunkDamage(command, item)
		if err != nil {
			return CheckTableResult{}, err
		}
		result.Damaged = append(result.Damaged, damage)
	}
	return result, nil
}

// CheckTable runs [Client.CheckTable] on a leased client.
func (p *Pool) CheckTable(ctx context.Context, table string, selectors ...ChunkSelector) (CheckTableResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (CheckTableResult, error) {
		return c.CheckTable(ctx, table, selectors...)
	})
}

func parseChunkDamage(command string, item Reply) (ChunkDamage, error) {
	chunk, _ := item.Lookup("chunk")
	file, _ := item.Lookup("file")
	code, _ := item.Lookup("code")
	detail, _ := item.Lookup("detail")
	if item.Kind != ReplyMap || chunk.Kind != ReplyArray || (len(chunk.Array) != 2 && len(chunk.Array) != 3) ||
		file.Kind != ReplyBulk || code.Kind != ReplyBulk || detail.Kind != ReplyBulk {
		return ChunkDamage{}, protocolErrorf(command, "invalid chunk damage")
	}
	coords := make([]int64, len(chunk.Array))
	for i, value := range chunk.Array {
		coord, ok := value.Int64()
		if !ok {
			return ChunkDamage{}, protocolErrorf(command, "invalid damaged chunk coordinate")
		}
		coords[i] = coord
	}
	return ChunkDamage{Chunk: coords, File: string(file.Bulk), Code: string(code.Bulk), Detail: string(detail.Bulk)}, nil
}
