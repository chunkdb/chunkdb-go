package chunkdb

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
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
	// Peer is the sole attached watch's endpoint, when visible to the caller.
	// LastAckMS measures the time since the latest accepted ACK of any holder.
	// Both are nil for an unattached slot or when the server omits them.
	// LastAckMS is also nil before any holder acknowledges a revision.
	Peer      *string
	LastAckMS *uint64
	// Partitions is nil for older servers that omit partition status.
	Partitions []SlotPartition
	Fields     map[string]Reply
}

// SlotPartition reports the acknowledgement and current holder of one
// zero-based partition. Peer and LastAckMS are nullable like [Slot.Peer] and
// [Slot.LastAckMS].
type SlotPartition struct {
	Partition int
	Acked     uint64
	Attached  bool
	Peer      *string
	LastAckMS *uint64
}

const maxSlotPartitions = 256

func slotName(command, name string) error {
	if len(name) > 63 {
		return requestErrorf(command, "slot name exceeds 63 bytes")
	}
	return checkNames(command, "slot", name)
}

// CreateSlot creates a durable slot at the table's current frontier. An empty
// table uses the default table. This needs ADMIN on the table.
func (c *Client) CreateSlot(ctx context.Context, table, name string) error {
	return c.CreateSlotWithOptions(ctx, table, name, SlotOptions{})
}

// DropSlot removes a slot and invalidates its active watch. An empty table
// uses the default table. This needs ADMIN on the table. With [IfExists] an
// absent slot is not an error; the table must exist.
func (c *Client) DropSlot(ctx context.Context, table, name string, guard ...Guard) error {
	clause, err := guardClause("DROP SLOT", IfExists, guard)
	if err != nil {
		return err
	}
	return c.dropSlot(ctx, table, name, clause, "")
}

// DropSlotOptions selects existence and epoch guards for DROP SLOT.
type DropSlotOptions struct {
	IfExists bool
	// IfEpoch requires this table epoch before removing the slot.
	IfEpoch string
}

// DropSlotWithOptions removes a slot with optional existence and epoch guards.
func (c *Client) DropSlotWithOptions(ctx context.Context, table, name string, opts DropSlotOptions) error {
	guard := ""
	if opts.IfExists {
		guard = " IF EXISTS"
	}
	return c.dropSlot(ctx, table, name, guard, opts.IfEpoch)
}

func (c *Client) dropSlot(ctx context.Context, table, name, guard, epoch string) error {
	const command = "DROP SLOT"
	if err := slotName(command, name); err != nil {
		return err
	}
	table, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	epochClause, err := slotEpochClause(command, epoch)
	if err != nil {
		return err
	}
	reply, err := c.call(ctx, command+guard+" '"+name+"' ON "+table+epochClause, nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, command, "OK")
}

func slotEpochClause(command, epoch string) (string, error) {
	if epoch == "" {
		return "", nil
	}
	if !wire.ValidEpoch(epoch) {
		return "", requestErrorf(command, "epoch must be 32 hex digits")
	}
	return " IF EPOCH '" + epoch + "'", nil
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
		if t.Kind != ReplyBulk || !isName(string(t.Bulk)) || n.Kind != ReplyBulk || slotName(command, string(n.Bulk)) != nil || e.Kind != ReplyBulk || !wire.ValidEpoch(string(e.Bulk)) || !ae || !be || l.Kind != ReplyBoolean {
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
		if partitions, exists := item.Lookup("partitions"); exists {
			slot.Partitions, err = parseSlotPartitions(partitions)
			if err != nil {
				return nil, err
			}
		}
		slots = append(slots, slot)
	}
	return slots, nil
}

func parseSlotPartitions(r Reply) ([]SlotPartition, error) {
	const command = "SHOW SLOTS"
	if r.Kind != ReplyArray || len(r.Array) == 0 || len(r.Array) > maxSlotPartitions {
		return nil, protocolErrorf(command, "invalid partitions")
	}
	partitions := make([]SlotPartition, 0, len(r.Array))
	for i, entry := range r.Array {
		number, _ := entry.Lookup("partition")
		acked, _ := entry.Lookup("acked")
		attached, _ := entry.Lookup("attached")
		peer, _ := entry.Lookup("peer")
		lastAck, _ := entry.Lookup("last_ack_ms")
		id, idOK := number.Uint64()
		revision, revOK := acked.Uint64()
		endpoint, peerErr := nullableText(peer)
		age, ageErr := nullableUint64(lastAck)
		if entry.Kind != ReplyMap || !idOK || id != uint64(i) || !revOK || attached.Kind != ReplyBoolean ||
			peerErr != nil || (endpoint != nil && !utf8.ValidString(*endpoint)) || ageErr != nil {
			return nil, protocolErrorf(command, "invalid partition status")
		}
		partitions = append(partitions, SlotPartition{Partition: i, Acked: revision, Attached: attached.Bool, Peer: endpoint, LastAckMS: age})
	}
	return partitions, nil
}

// CreateSlot runs Client.CreateSlot on a leased client.
func (p *Pool) CreateSlot(ctx context.Context, table, name string) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.CreateSlot(ctx, table, name) })
}

// DropSlot runs Client.DropSlot on a leased client.
func (p *Pool) DropSlot(ctx context.Context, table, name string, guard ...Guard) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.DropSlot(ctx, table, name, guard...) })
}

// DropSlotWithOptions runs [Client.DropSlotWithOptions] on a leased client.
func (p *Pool) DropSlotWithOptions(ctx context.Context, table, name string, opts DropSlotOptions) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error {
		return c.DropSlotWithOptions(ctx, table, name, opts)
	})
}

// Slots runs Client.Slots on a leased client.
func (p *Pool) Slots(ctx context.Context, table string) ([]Slot, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) ([]Slot, error) { return c.Slots(ctx, table) })
}

// SlotsWithPrefix runs Client.SlotsWithPrefix on a leased client.
func (p *Pool) SlotsWithPrefix(ctx context.Context, table, prefix string) ([]Slot, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) ([]Slot, error) { return c.SlotsWithPrefix(ctx, table, prefix) })
}

// SlotFilters reports persisted identity separately from current display names.
// Each area has lower coordinates followed by upper coordinates. Area is set
// when there is exactly one area. Areas contains all distinct areas in server order.
// Columns and ColumnIDs are both nil for all columns. A nil name retains the
// position of a dropped ID; IDs never change when a column is renamed.
type SlotFilters struct {
	Area             []int64
	Areas            [][]int64
	Columns          []*string
	ColumnIDs        []uint64
	NoBefore, Chunks bool
	// Channels lists distinct persisted channels in lexical order. It is nil
	// when there is no channel filter or the server omits it.
	Channels []string
	Fields   map[string]Reply
}

func parseSlotFilters(r Reply) (*SlotFilters, error) {
	bad := func() (*SlotFilters, error) { return nil, protocolErrorf("SHOW SLOTS", "invalid persisted filters") }
	if r.Kind != ReplyMap {
		return bad()
	}
	filters := &SlotFilters{Fields: make(map[string]Reply, len(r.Map))}
	for _, pair := range r.Map {
		if pair.Key.Kind != ReplyBulk {
			return bad()
		}
		filters.Fields[string(pair.Key.Bulk)] = cloneReply(pair.Value)
	}
	area, exists := r.Lookup("area")
	if !exists {
		return bad()
	}
	if area.Kind != ReplyNull {
		filters.Area = parseSlotArea(area)
		if filters.Area == nil {
			return bad()
		}
	}
	areas, hasAreas := r.Lookup("areas")
	if !hasAreas {
		if filters.Area != nil {
			filters.Areas = [][]int64{slices.Clone(filters.Area)}
		}
	} else if areas.Kind == ReplyArray {
		if len(areas.Array) == 0 || len(areas.Array) > 64 {
			return bad()
		}
		filters.Areas = make([][]int64, 0, len(areas.Array))
		for _, item := range areas.Array {
			bounds := parseSlotArea(item)
			if bounds == nil {
				return bad()
			}
			if n := len(filters.Areas); n != 0 {
				previous := filters.Areas[n-1]
				if len(previous) != len(bounds) || slices.Compare(previous, bounds) >= 0 {
					return bad()
				}
			}
			filters.Areas = append(filters.Areas, bounds)
		}
		if (len(filters.Areas) == 1 && !slices.Equal(filters.Area, filters.Areas[0])) ||
			(len(filters.Areas) > 1 && filters.Area != nil) {
			return bad()
		}
	} else if areas.Kind != ReplyNull || filters.Area != nil {
		return bad()
	}
	names, hasNames := r.Lookup("columns")
	ids, hasIDs := r.Lookup("column_ids")
	if !hasNames || !hasIDs {
		return bad()
	}
	if names.Kind == ReplyNull || ids.Kind == ReplyNull {
		if names.Kind != ReplyNull || ids.Kind != ReplyNull {
			return bad()
		}
	} else {
		if names.Kind != ReplyArray || ids.Kind != ReplyArray || len(names.Array) == 0 || len(names.Array) != len(ids.Array) {
			return bad()
		}
		filters.Columns = make([]*string, len(names.Array))
		filters.ColumnIDs = make([]uint64, len(ids.Array))
		seen := map[uint64]bool{}
		for i, value := range names.Array {
			if value.Kind != ReplyNull {
				if value.Kind != ReplyBulk || !isName(string(value.Bulk)) {
					return bad()
				}
				name := string(value.Bulk)
				filters.Columns[i] = &name
			}
			n, ok := ids.Array[i].Uint64()
			if !ok || n == 0 || seen[n] {
				return bad()
			}
			seen[n] = true
			filters.ColumnIDs[i] = n
		}
	}
	for key, target := range map[string]*bool{"no_before": &filters.NoBefore, "chunks": &filters.Chunks} {
		value, exists := r.Lookup(key)
		if !exists || value.Kind != ReplyBoolean {
			return bad()
		}
		*target = value.Bool
	}
	if channels, exists := r.Lookup("channels"); exists && channels.Kind != ReplyNull {
		if channels.Kind != ReplyArray || len(channels.Array) == 0 || len(channels.Array) > maxFeedChannels {
			return bad()
		}
		filters.Channels = make([]string, len(channels.Array))
		for i, value := range channels.Array {
			name := string(value.Bulk)
			if value.Kind != ReplyBulk || !validMessageChannel(name) || (i > 0 && filters.Channels[i-1] >= name) {
				return bad()
			}
			filters.Channels[i] = name
		}
	}
	return filters, nil
}

func parseSlotArea(r Reply) []int64 {
	if r.Kind != ReplyArray || (len(r.Array) != 4 && len(r.Array) != 6) {
		return nil
	}
	area := make([]int64, len(r.Array))
	for i, value := range r.Array {
		n, ok := value.Int64()
		if !ok {
			return nil
		}
		area[i] = n
	}
	dims := len(area) / 2
	for i := range dims {
		if area[i] > area[dims+i] {
			return nil
		}
	}
	return area
}

// SlotOptions persists a consumer's fixed filters. Changing them requires a
// new slot. Columns retain their declared order; nil selects every column.
type SlotOptions struct {
	Area   *Area
	Area3D *Area3D
	// Areas and Areas3D add same-dimensional areas to Area or Area3D.
	Areas       []Area
	Areas3D     []Area3D
	Columns     []string
	NoBefore    bool
	Chunks      bool
	IfNotExists bool
	// IfEpoch requires this table epoch before creating the slot.
	IfEpoch string
	// Channels persists a filter for mutations publishing on any listed
	// channel. An empty list creates the slot without a channel filter.
	Channels []string
	// Owner is the user the slot belongs to; the user need not exist yet.
	// Empty leaves it to the server: the user running CREATE SLOT, or no
	// owner on a server started with --auth none.
	Owner string
	// Partitions splits the slot into 1 to 256 partitions. Zero omits the
	// clause, which creates a slot with one partition.
	Partitions int
}

// CreateSlotWithOptions creates a durable slot with fixed filters. A watch
// omitting filters inherits them; explicit watch filters must match them.
// IF NOT EXISTS also requires matching filters on an existing slot, and the
// same partition count and the same owner when Owner is set.
func (c *Client) CreateSlotWithOptions(ctx context.Context, table, name string, opts SlotOptions) error {
	const command = "CREATE SLOT"
	if err := slotName(command, name); err != nil {
		return err
	}
	table, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	epoch, err := slotEpochClause(command, opts.IfEpoch)
	if err != nil {
		return err
	}
	filters, err := feedFilterClause(command, append(optionalArea(opts.Area), opts.Areas...), append(optionalArea(opts.Area3D), opts.Areas3D...), opts.Columns, opts.NoBefore, opts.Chunks, opts.Channels)
	if err != nil {
		return err
	}
	if opts.Owner != "" {
		if err := checkNames(command, "user", opts.Owner); err != nil {
			return err
		}
		filters += " OWNER " + opts.Owner
	}
	if opts.Partitions < 0 || opts.Partitions > maxSlotPartitions {
		return requestErrorf(command, "partition count must be between 1 and %d", maxSlotPartitions)
	}
	if opts.Partitions != 0 {
		filters += " PARTITIONS " + strconv.Itoa(opts.Partitions)
	}
	statement := command
	if opts.IfNotExists {
		statement += " IF NOT EXISTS"
	}
	statement += " '" + name + "' ON " + table + epoch + filters
	reply, err := c.call(ctx, statement, nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, command, "OK")
}

// CreateSlotWithOptions runs Client.CreateSlotWithOptions on a leased client.
func (p *Pool) CreateSlotWithOptions(ctx context.Context, table, name string, opts SlotOptions) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.CreateSlotWithOptions(ctx, table, name, opts) })
}

const maxMemberAckTimeout = (1<<31 - 1) * time.Millisecond

// SlotAssignment identifies the partitions owned by one member watch.
// Generation is scoped to that watch and to the writer that issued it.
type SlotAssignment struct {
	Generation string
	Partitions []int
}

// MemberAssignment returns the assignment from the member's WATCH reply.
// Its partition list is a copy. The Boolean is false for other watches.
func (w *Watch) MemberAssignment() (SlotAssignment, bool) {
	assignment := w.assignment
	assignment.Partitions = slices.Clone(assignment.Partitions)
	return assignment, w.member
}

// RebalanceEvent ends a member watch. Position is the lowest saved position
// among its former partitions. Use [Watch.Rejoin] to receive a new assignment.
//
// In a managed group a member watch also ends with this event when its leader
// changes or its connection is lost. Position is then where the watch started,
// and [Watch.Rejoin] connects to the leader. In both cases changes that are not
// saved as acknowledged come again, to this worker or another one.
type RebalanceEvent struct{ Position Position }

func (e *RebalanceEvent) GetPosition() Position { return e.Position }

// Rejoin opens a replacement member watch on the same socket after Next
// returns a [RebalanceEvent]. The replacement uses the same member name,
// timeout and filters and owns the connection after a successful rejoin.
// Close the returned watch when finished. The old watch's ACK stays closed.
//
// In a managed group Rejoin connects again if the leader or the connection is
// gone. It tries for up to 30 seconds and one AckTimeout, because the server
// keeps the place of a lost member for that long. It can be called again after
// an error.
func (w *Watch) Rejoin(ctx context.Context) (*Watch, error) {
	const command = "WATCH"
	if !w.rebalanceSeen.Load() {
		return nil, requestErrorf(command, "rejoin requires a delivered rebalance event")
	}
	select {
	case w.controlGate <- struct{}{}:
	case <-ctx.Done():
		return nil, timeoutErrorf(command, ctx.Err(), "%s", ctx.Err())
	case <-w.closing:
		return nil, closedError(command)
	}
	defer func() { <-w.controlGate }()
	select {
	case <-w.closing:
		return nil, closedError(command)
	default:
	}
	if w.memberRejoined {
		return nil, closedError(command)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopClose := context.AfterFunc(w.ackContext, cancel)
	defer stopClose()
	// Use the returned socket for the next request. The server reads from it
	// after releasing the old claim, even if the caller has already written.
	next, err := w.rejoinOn(ctx, w.conn)
	if w.moves() && leaderLost(err) {
		err = w.untilMoved(ctx, func(ctx context.Context) error {
			cn, err := w.client.connection(ctx)
			if err == nil {
				next, err = w.rejoinOn(ctx, cn)
			}
			return err
		})
	}
	if err != nil {
		return nil, err
	}
	w.memberRejoined = true
	return next, nil
}

func (w *Watch) rejoinOn(ctx context.Context, cn *conn) (*Watch, error) {
	schema, err := w.describeOn(ctx, cn)
	if err != nil {
		_ = cn.shutdown(err)
		return nil, err
	}
	next := newWatchOn(w.client, w.table, w.slot, "slot_members")
	next.member, next.ackTimeout, next.idleMoves = true, w.ackTimeout, w.idleMoves
	next.memberStatement = w.memberStatement
	next.columnNames = slices.Clone(w.columnNames)
	projected, err := next.seedWatchSchema(schema)
	if err != nil {
		next.ackCancel()
		return nil, err
	}
	start, subscription, err := next.attach(ctx, cn, next.memberStatement, "slot_members")
	if err == nil && next.columnNames != nil {
		err = next.verifyProjection(ctx, cn, start, projected, nil)
	}
	if err != nil {
		next.ackCancel()
		if lost := cn.terminalError(); lost != nil && w.moves() {
			err = lost
		}
		_ = cn.shutdown(err)
		return nil, err
	}
	next.useSubscription(cn, subscription)
	next.start = start
	next.attachedTo(start)
	return next, nil
}

func parseSlotAssignment(reply Reply) (SlotAssignment, error) {
	const command = "WATCH"
	bad := func() (SlotAssignment, error) {
		return SlotAssignment{}, protocolErrorf(command, "invalid member assignment")
	}
	generation, _ := reply.Lookup("generation")
	parts, _ := reply.Lookup("partitions")
	if generation.Kind != ReplyBulk || parts.Kind != ReplyArray || len(parts.Array) == 0 || len(parts.Array) > maxSlotPartitions {
		return bad()
	}
	token := string(generation.Bulk)
	if token == "" || strings.ContainsAny(token, "\r\n\x00") {
		return bad()
	}
	assignment := SlotAssignment{Generation: token, Partitions: make([]int, len(parts.Array))}
	for i, part := range parts.Array {
		n, ok := part.Uint64()
		if !ok || n >= maxSlotPartitions || (i > 0 && int(n) <= assignment.Partitions[i-1]) {
			return bad()
		}
		assignment.Partitions[i] = int(n)
	}
	return assignment, nil
}
