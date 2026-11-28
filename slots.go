package chunkdb

import (
	"context"
	"strings"
	"unicode/utf8"
)

// Slot is one durable consumer position returned by SHOW SLOTS.
type Slot struct {
	Table, Name, Epoch string
	Acked              uint64
	RetainedBytes      uint64
	// Lost means retained history or a projected column became unavailable.
	// Rebuild consumer state,
	// drop the slot, and create it again before resuming.
	Lost bool
	// Filters is nil for legacy servers that do not report persisted filters.
	Filters *SlotFilters
	// LostReason preserves diagnostic strings, including future reasons.
	LostReason *string
	// Owner is the user the slot belongs to. It is nil when the slot has no
	// recorded owner, when the viewer is neither that user nor a user who
	// manages users on a server that requires logins, or for servers that do
	// not report owners.
	Owner *string
	// Revision is the durable revision recorded for the table's slots,
	// LagRevisions how far Acked is below it, and Attached whether a watch
	// holds the slot. They are zero for servers that do not report them.
	Revision     uint64
	LagRevisions uint64
	Attached     bool
	// Peer is the attached watch's client endpoint, when visible to the caller.
	// LastAckMS measures the time since that watch's last accepted ACK.
	// Both are nil for an unattached slot or when the server omits them.
	// LastAckMS is also nil before the watch acknowledges a revision.
	Peer      *string
	LastAckMS *uint64
	Fields    map[string]Reply
}

func slotName(command, name string) error {
	if len(name) > 63 {
		return requestErrorf(command, "slot name exceeds 63 bytes")
	}
	return checkNames(command, "slot", name)
}

// CreateSlot creates a durable slot at the table's current frontier. An empty
// table uses the default table. This needs ADMIN on the table.
func (c *Client) CreateSlot(ctx context.Context, table, name string) error {
	return c.slotStatement(ctx, "CREATE SLOT", "", table, name)
}

// DropSlot removes a slot and invalidates its active watch. An empty table
// uses the default table. This needs ADMIN on the table. With [IfExists] an
// absent slot is not an error; the table must exist.
func (c *Client) DropSlot(ctx context.Context, table, name string, guard ...Guard) error {
	clause, err := guardClause("DROP SLOT", IfExists, guard)
	if err != nil {
		return err
	}
	return c.slotStatement(ctx, "DROP SLOT", clause, table, name)
}

// slotStatement sends command, then guard (a guard clause or ""), the slot
// name and its table.
func (c *Client) slotStatement(ctx context.Context, command, guard, table, name string) error {
	if err := slotName(command, name); err != nil {
		return err
	}
	table, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	reply, err := c.call(ctx, command+guard+" '"+name+"' ON "+table, nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, command, "OK")
}

// Slots lists durable slots, including lost ones. An empty table lists all
// tables visible to the user; otherwise it runs SHOW SLOTS ON table.
func (c *Client) Slots(ctx context.Context, table string) ([]Slot, error) {
	return c.SlotsWithPrefix(ctx, table, "")
}

// SlotsWithPrefix is [Client.Slots] listing only slots whose names start with
// prefix (SHOW SLOTS ... PREFIX); an empty prefix lists every slot.
func (c *Client) SlotsWithPrefix(ctx context.Context, table, prefix string) ([]Slot, error) {
	const command = "SHOW SLOTS"
	statement := command
	if table != "" {
		name, err := c.tableName(command, table)
		if err != nil {
			return nil, err
		}
		statement += " ON " + name
	}
	if prefix != "" {
		if err := slotName(command, prefix); err != nil {
			return nil, err
		}
		statement += " PREFIX '" + prefix + "'"
	}
	reply, err := c.call(ctx, statement, nil)
	if err != nil {
		return nil, err
	}
	if reply.Kind != ReplyArray {
		return nil, protocolErrorf(command, "expected an array")
	}
	slots := make([]Slot, 0, len(reply.Array))
	for _, item := range reply.Array {
		if item.Kind != ReplyMap {
			return nil, protocolErrorf(command, "expected a map per slot")
		}
		seen := make(map[string]bool, len(item.Map))
		for _, pair := range item.Map {
			if pair.Key.Kind != ReplyBulk || seen[string(pair.Key.Bulk)] {
				return nil, protocolErrorf(command, "invalid or duplicate slot field")
			}
			seen[string(pair.Key.Bulk)] = true
		}
		t, _ := item.Lookup("table")
		n, _ := item.Lookup("name")
		e, _ := item.Lookup("epoch")
		a, _ := item.Lookup("acked")
		b, _ := item.Lookup("retained_bytes")
		l, _ := item.Lookup("lost")
		acked, ae := a.Uint64()
		bytes, be := b.Uint64()
		if t.Kind != ReplyBulk || !isName(string(t.Bulk)) || n.Kind != ReplyBulk || slotName(command, string(n.Bulk)) != nil || e.Kind != ReplyBulk || !validEpoch(string(e.Bulk)) || !ae || !be || l.Kind != ReplyBoolean {
			return nil, protocolErrorf(command, "malformed slot fields")
		}
		slot := Slot{Table: string(t.Bulk), Name: string(n.Bulk), Epoch: string(e.Bulk), Acked: acked, RetainedBytes: bytes, Lost: l.Bool}
		slot.Fields = make(map[string]Reply, len(item.Map))
		for _, pair := range item.Map {
			slot.Fields[string(pair.Key.Bulk)] = cloneReply(pair.Value)
		}
		filters, hasFilters := item.Lookup("filters")
		reason, hasReason := item.Lookup("lost_reason")
		if hasFilters {
			slot.Filters, err = parseSlotFilters(filters)
			if err != nil {
				return nil, err
			}
		}
		if hasReason {
			if reason.Kind == ReplyBulk {
				text := string(reason.Bulk)
				slot.LostReason = &text
			} else if reason.Kind != ReplyNull {
				return nil, protocolErrorf(command, "invalid lost_reason")
			}
			if (!slot.Lost && slot.LostReason != nil) || (slot.Lost && slot.LostReason == nil) {
				return nil, protocolErrorf(command, "lost_reason contradicts lost")
			}
		}
		if hasFilters != hasReason {
			return nil, protocolErrorf(command, "incomplete slot metadata")
		}
		if revision, has := item.Lookup("revision"); has {
			lag, _ := item.Lookup("lag_revisions")
			attached, _ := item.Lookup("attached")
			var okRevision, okLag bool
			slot.Revision, okRevision = revision.Uint64()
			slot.LagRevisions, okLag = lag.Uint64()
			if !okRevision || !okLag || attached.Kind != ReplyBoolean {
				return nil, protocolErrorf(command, "invalid revision, lag_revisions or attached")
			}
			slot.Attached = attached.Bool
		}
		if prefix != "" && !strings.HasPrefix(slot.Name, prefix) {
			return nil, protocolErrorf(command, "slot %s does not start with the prefix", slot.Name)
		}
		if owner, hasOwner := item.Lookup("owner"); hasOwner {
			if owner.Kind == ReplyBulk && isName(string(owner.Bulk)) {
				name := string(owner.Bulk)
				slot.Owner = &name
			} else if owner.Kind != ReplyNull {
				return nil, protocolErrorf(command, "invalid owner")
			}
		}
		if peer, exists := item.Lookup("peer"); exists && peer.Kind != ReplyNull {
			if peer.Kind != ReplyBulk || !utf8.Valid(peer.Bulk) {
				return nil, protocolErrorf(command, "invalid peer")
			}
			name := string(peer.Bulk)
			slot.Peer = &name
		}
		if lastAck, exists := item.Lookup("last_ack_ms"); exists && lastAck.Kind != ReplyNull {
			elapsed, ok := lastAck.Uint64()
			if !ok {
				return nil, protocolErrorf(command, "invalid last_ack_ms")
			}
			slot.LastAckMS = &elapsed
		}
		slots = append(slots, slot)
	}
	return slots, nil
}

// CreateSlot runs Client.CreateSlot on a leased client.
func (p *Pool) CreateSlot(ctx context.Context, table, name string) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.CreateSlot(ctx, table, name) })
}

// DropSlot runs Client.DropSlot on a leased client.
func (p *Pool) DropSlot(ctx context.Context, table, name string, guard ...Guard) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.DropSlot(ctx, table, name, guard...) })
}

// Slots runs Client.Slots on a leased client.
func (p *Pool) Slots(ctx context.Context, table string) ([]Slot, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) ([]Slot, error) { return c.Slots(ctx, table) })
}

// SlotsWithPrefix runs Client.SlotsWithPrefix on a leased client.
func (p *Pool) SlotsWithPrefix(ctx context.Context, table, prefix string) ([]Slot, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) ([]Slot, error) { return c.SlotsWithPrefix(ctx, table, prefix) })
}
