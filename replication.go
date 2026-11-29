package chunkdb

import (
	"context"
	"strconv"
	"strings"

	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// WatchReplication opens a dedicated stream of single-table commits, schema
// changes and tombstone events. A non-nil after resumes from that position.
// It needs the REPLICATION server right and the replication_watch capability.
// With several addresses, primary discovery also needs READ on the table,
// MONITOR on *, or ADMIN on *.
func (c *Client) WatchReplication(ctx context.Context, table string, after *Position) (*Watch, error) {
	const command = "WATCH"
	name, err := resolveTableName(command, table, c.opts.table)
	if err != nil {
		return nil, err
	}
	statement := "WATCH " + name + " REPLICATION"
	if after != nil && !wire.ValidEpoch(after.Epoch) {
		return nil, requestErrorf(command, "epoch must be 32 hex digits")
	}
	return c.openWatchWithoutDescribe(ctx, name, statement, "replication_watch", after)
}

// WatchReplication opens a dedicated connection without consuming a pool lease.
func (p *Pool) WatchReplication(ctx context.Context, table string, after *Position) (*Watch, error) {
	return p.openDedicatedWatch(ctx, func(c *Client, ctx context.Context) (*Watch, error) {
		return c.WatchReplication(ctx, table, after)
	})
}

// ReplicationEvent is one commit from [Client.WatchReplication].
type ReplicationEvent struct {
	Position      Position
	CommitTimeMs  uint64
	User          *string
	SchemaVersion uint64
	Chunks        []ReplicationChunk
}

func (e *ReplicationEvent) GetPosition() Position { return e.Position }

// ApplyBytes encodes this commit for [Client.Apply]. The chunk forms and
// parameter bytes are carried through as received by Watch.Next.
func (e *ReplicationEvent) ApplyBytes() []byte {
	out := []byte(">10\r\n")
	out = appendReplicationBulk(out, []byte("replication"))
	out = appendReplicationBulk(out, []byte(e.Position.Epoch))
	out = appendReplicationNumber(out, ':', e.Position.Revision)
	out = appendReplicationNumber(out, ':', e.CommitTimeMs)
	if e.User == nil {
		out = appendReplicationBulk(out, nil)
	} else {
		out = appendReplicationBulk(out, []byte(*e.User))
	}
	out = appendReplicationNumber(out, ':', e.SchemaVersion)
	out = appendReplicationNumber(out, '*', uint64(len(e.Chunks)))
	for _, chunk := range e.Chunks {
		out = appendReplicationCoords(out, 3, chunk.CX, chunk.CY, chunk.CZ)
		out = appendReplicationNumber(out, ':', chunk.Version)
		out = appendReplicationBulk(out, []byte(chunk.Kind))
		if chunk.Kind == "form" {
			out = appendReplicationBulk(out, chunk.Form)
			continue
		}
		out = append(out, "*2\r\n"...)
		out = appendReplicationNumber(out, '*', uint64(len(chunk.Blocks)))
		for _, block := range chunk.Blocks {
			out = appendReplicationCoords(out, 1, block.X, block.Y, block.Z)
			out = appendReplicationRow(out, block.After)
		}
		out = appendReplicationRow(out, chunk.ChunkRow)
	}
	return append(out, "_\r\n_\r\n_\r\n"...)
}

func appendReplicationNumber(out []byte, prefix byte, n uint64) []byte {
	out = strconv.AppendUint(append(out, prefix), n, 10)
	return append(out, '\r', '\n')
}

func appendReplicationBulk(out, value []byte) []byte {
	if value == nil {
		return append(out, "_\r\n"...)
	}
	out = appendReplicationNumber(out, '$', uint64(len(value)))
	out = append(out, value...)
	return append(out, '\r', '\n')
}

func appendReplicationCoords(out []byte, extra uint64, x, y int64, z *int64) []byte {
	arity := 2 + extra
	if z != nil {
		arity++
	}
	out = appendReplicationNumber(out, '*', arity)
	out = strconv.AppendInt(append(out, ':'), x, 10)
	out = strconv.AppendInt(append(out, '\r', '\n', ':'), y, 10)
	if z != nil {
		out = strconv.AppendInt(append(out, '\r', '\n', ':'), *z, 10)
	}
	return append(out, '\r', '\n')
}

func appendReplicationRow(out []byte, row [][]byte) []byte {
	if row == nil {
		return append(out, "_\r\n"...)
	}
	out = appendReplicationNumber(out, '*', uint64(len(row)))
	for _, value := range row {
		out = appendReplicationBulk(out, value)
	}
	return out
}

// ReplicationChunk contains either a whole chunk form (Kind "form") or
// changed rows (Kind "rows"). A nil Form means the write emptied the chunk.
// A nil ChunkRow means the chunk columns were unchanged. A nil value within
// a row is NULL. Non-null values are raw CQL parameter bytes in schema order.
type ReplicationChunk struct {
	CX, CY   int64
	CZ       *int64
	Version  uint64
	Kind     string
	Form     []byte
	Blocks   []ReplicationBlock
	ChunkRow [][]byte
}

// ReplicationBlock contains signed absolute coordinates and the full row
// after the write. A nil After means the block was deleted.
type ReplicationBlock struct {
	X, Y  int64
	Z     *int64
	After [][]byte
}

// ReplicationSchemaEvent supplies a schema and the changes that produced it.
type ReplicationSchemaEvent struct {
	SchemaEvent
	Checks []Check
	Steps  []ReplicationSchemaStep
}

// ReplicationSchemaStep describes a column or CHECK change. Default is in
// parameter encoding, and Conversion is present for retype operations.
// Check is set for add_check and drop_check.
type ReplicationSchemaStep struct {
	Kind       string
	ColumnID   uint32
	Default    []byte
	Conversion string
	Check      *Check
}

// ReplicationCollectEvent records the durable collection of empty chunks.
type ReplicationCollectEvent struct {
	Position Position
	Chunks   []CollectedChunk
}

func (e *ReplicationCollectEvent) GetPosition() Position { return e.Position }

// CollectedChunk retains the version and commit time of the write that emptied it.
type CollectedChunk struct {
	CX, CY       int64
	CZ           *int64
	Version      uint64
	CommitTimeMs uint64
}

// ReplicationCompactEvent reports the exclusive tombstone version bound.
type ReplicationCompactEvent struct {
	Position Position
	Before   uint64
}

func (e *ReplicationCompactEvent) GetPosition() Position { return e.Position }

func decodeReplicationPush(r Reply) (Event, error) {
	bad := func() (Event, error) { return nil, protocolErrorf("WATCH", "malformed replication push") }
	a := r.Array
	if len(a) < 4 || a[1].Kind != ReplyBulk || !wire.ValidEpoch(string(a[1].Bulk)) {
		return bad()
	}
	revision, ok := a[2].Uint64()
	if !ok {
		return bad()
	}
	pos := Position{string(a[1].Bulk), revision}
	switch string(a[0].Bulk) {
	case "replication":
		commitTime, timeOK := a[3].Uint64()
		if len(a) != 10 || !timeOK || a[6].Kind != ReplyArray ||
			a[7].Kind != ReplyNull || a[8].Kind != ReplyNull || a[9].Kind != ReplyNull {
			return bad()
		}
		schema, schemaOK := a[5].Uint64()
		user, err := nullableText(a[4])
		if !schemaOK || err != nil {
			return bad()
		}
		e := &ReplicationEvent{Position: pos, CommitTimeMs: commitTime, User: user, SchemaVersion: schema}
		e.Chunks = make([]ReplicationChunk, 0, len(a[6].Array))
		for _, item := range a[6].Array {
			chunk, ok := decodeReplicationChunk(item)
			if !ok || chunk.Version != revision {
				return bad()
			}
			e.Chunks = append(e.Chunks, chunk)
		}
		return e, nil
	case "collect":
		if len(a) != 4 || a[3].Kind != ReplyArray {
			return bad()
		}
		e := &ReplicationCollectEvent{Position: pos, Chunks: make([]CollectedChunk, 0, len(a[3].Array))}
		for _, item := range a[3].Array {
			values := item.Array
			dims := len(values) - 2
			if item.Kind != ReplyArray || (dims != 2 && dims != 3) {
				return bad()
			}
			x, y, z, coordOK := replicationCoordinates(values[:dims])
			version, versionOK := values[dims].Uint64()
			ms, timeOK := values[dims+1].Uint64()
			if !coordOK || !versionOK || !timeOK {
				return bad()
			}
			e.Chunks = append(e.Chunks, CollectedChunk{CX: x, CY: y, CZ: z, Version: version, CommitTimeMs: ms})
		}
		return e, nil
	case "compact":
		before, ok := a[3].Uint64()
		if len(a) != 4 || !ok {
			return bad()
		}
		return &ReplicationCompactEvent{Position: pos, Before: before}, nil
	}
	return bad()
}

func decodeReplicationChunk(r Reply) (ReplicationChunk, bool) {
	var chunk ReplicationChunk
	values := r.Array
	dims := len(values) - 3
	if r.Kind != ReplyArray || (dims != 2 && dims != 3) || values[dims+1].Kind != ReplyBulk {
		return chunk, false
	}
	var coordOK, versionOK bool
	chunk.CX, chunk.CY, chunk.CZ, coordOK = replicationCoordinates(values[:dims])
	chunk.Version, versionOK = values[dims].Uint64()
	if !coordOK || !versionOK {
		return chunk, false
	}
	chunk.Kind = string(values[dims+1].Bulk)
	data := values[dims+2]
	switch chunk.Kind {
	case "form":
		chunk.Form = data.Bulk
		return chunk, data.Kind == ReplyNull || data.Kind == ReplyBulk
	case "rows":
		if data.Kind != ReplyArray || len(data.Array) != 2 || data.Array[0].Kind != ReplyArray {
			return chunk, false
		}
		var rowOK bool
		chunk.ChunkRow, rowOK = replicationRow(data.Array[1])
		if !rowOK {
			return chunk, false
		}
		chunk.Blocks = make([]ReplicationBlock, 0, len(data.Array[0].Array))
		for _, item := range data.Array[0].Array {
			if item.Kind != ReplyArray || len(item.Array) != dims+1 {
				return chunk, false
			}
			x, y, z, coordOK := replicationCoordinates(item.Array[:dims])
			after, rowOK := replicationRow(item.Array[dims])
			if !coordOK || !rowOK {
				return chunk, false
			}
			chunk.Blocks = append(chunk.Blocks, ReplicationBlock{X: x, Y: y, Z: z, After: after})
		}
		return chunk, true
	}
	return chunk, false
}

func replicationCoordinates(coords []Reply) (x, y int64, z *int64, ok bool) {
	x, xOK := coords[0].Int64()
	y, yOK := coords[1].Int64()
	if len(coords) == 3 {
		axis, zOK := coords[2].Int64()
		return x, y, &axis, xOK && yOK && zOK
	}
	return x, y, nil, xOK && yOK
}

func replicationRow(r Reply) ([][]byte, bool) {
	if r.Kind == ReplyNull {
		return nil, true
	}
	if r.Kind != ReplyArray {
		return nil, false
	}
	row := make([][]byte, len(r.Array))
	for i, v := range r.Array {
		if v.Kind != ReplyNull && v.Kind != ReplyBulk {
			return nil, false
		}
		row[i] = v.Bulk
	}
	return row, true
}

func decodeReplicationSchema(schema SchemaEvent, payload Reply) (Event, error) {
	const command = "WATCH"
	checks, _ := payload.Lookup("checks")
	steps, _ := payload.Lookup("step")
	if checks.Kind != ReplyArray || steps.Kind != ReplyArray {
		return nil, protocolErrorf(command, "invalid replication schema")
	}
	e := &ReplicationSchemaEvent{SchemaEvent: schema, Checks: make([]Check, 0, len(checks.Array)), Steps: make([]ReplicationSchemaStep, 0, len(steps.Array))}
	for _, item := range checks.Array {
		check, ok := replicationCheck(item)
		if !ok {
			return nil, protocolErrorf(command, "invalid replication check")
		}
		e.Checks = append(e.Checks, check)
	}
	for _, item := range steps.Array {
		step, ok := replicationSchemaStep(item)
		if !ok {
			return nil, protocolErrorf(command, "invalid replication schema step")
		}
		e.Steps = append(e.Steps, step)
	}
	return e, nil
}

func replicationCheck(r Reply) (Check, bool) {
	name, _ := r.Lookup("name")
	expr, _ := r.Lookup("expression")
	if r.Kind != ReplyMap || name.Kind != ReplyBulk || expr.Kind != ReplyBulk {
		return Check{}, false
	}
	return Check{Name: string(name.Bulk), Expression: string(expr.Bulk)}, true
}

func replicationSchemaStep(r Reply) (ReplicationSchemaStep, bool) {
	var step ReplicationSchemaStep
	kind, _ := r.Lookup("kind")
	if r.Kind != ReplyMap || kind.Kind != ReplyBulk {
		return step, false
	}
	step.Kind = string(kind.Bulk)
	switch step.Kind {
	case "add_check", "drop_check":
		data, _ := r.Lookup("check")
		check, ok := replicationCheck(data)
		step.Check = &check
		return step, ok
	}
	id, _ := r.Lookup("column_id")
	def, _ := r.Lookup("default")
	n, ok := id.Uint64()
	if !ok || n > 1<<32-1 || (def.Kind != ReplyNull && def.Kind != ReplyBulk) {
		return step, false
	}
	step.ColumnID, step.Default = uint32(n), def.Bulk
	switch strings.TrimPrefix(step.Kind, "chunk_") {
	case "add", "drop", "rename", "attributes":
		return step, true
	case "retype":
		conversion, _ := r.Lookup("conversion")
		step.Conversion = string(conversion.Bulk)
		return step, conversion.Kind == ReplyBulk
	}
	return step, false
}
