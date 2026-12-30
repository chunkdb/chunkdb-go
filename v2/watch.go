package chunkdb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// Area is an inclusive rectangle of chunk coordinates.
type Area struct{ CX0, CY0, CX1, CY1 int64 }

// Area3D is an inclusive box of three-dimensional chunk coordinates.
type Area3D struct{ CX0, CY0, CZ0, CX1, CY1, CZ1 int64 }

// Position identifies a point in a table or catalog change stream.
// Epoch identifies the stream's lifetime and Revision orders changes within it.
type Position struct {
	Epoch    string
	Revision uint64
}

// WatchOptions select a slot, filters and an optional position to resume after.
type WatchOptions struct {
	// Slot selects a durable consumer. Empty keeps an in-memory watch.
	Slot string
	// Member joins a partitioned slot's member group. It requires AckTimeout
	// and excludes Partitions, After and Takeover. The server assigns partitions.
	Member string
	// Partitions selects zero-based partitions of Slot. An empty list holds all of them.
	Partitions []int
	Area       *Area
	// Area3D selects an explicit three-axis box and cannot be combined with Area.
	Area3D *Area3D
	// Areas selects up to 64 two-dimensional areas; a change inside any of
	// them is delivered. It adds to Area. A slot watch accepts several
	// areas only when they match the slot’s areas, in any order and with repeats.
	Areas []Area
	// Areas3D is the three-dimensional form of Areas and adds to Area3D.
	Areas3D []Area3D
	// After is the last applied position. A slot starting ahead of it
	// returns [ErrProtocol] so the consumer can rebuild before acknowledging.
	After *Position
	// Columns selects block columns in order. Nil inherits slot filters.
	// Explicit projections require a stable epoch and schema version through setup.
	Columns  []string
	NoBefore bool
	Chunks   bool
	// Channels selects mutations that publish to any of up to 64 listed
	// channels. An empty list omits the filter and inherits a slot's channels.
	Channels []string
	// Takeover closes the current watch holding the requested slot partitions.
	Takeover bool
	// AckTimeout requires a slot and a positive whole number of milliseconds.
	// Zero disables this watch's acknowledgement deadline.
	AckTimeout time.Duration
}

// Coordinate is an absolute int64 block coordinate, or a ChunkOffset when
// the absolute address does not fit int64.
type Coordinate = any

// ChunkOffset preserves an axis outside the int64 range without rounding.
type ChunkOffset struct {
	Chunk  int64
	Offset uint32
}

// Event is a change, schema change, or a request to rebuild local state.
type Event interface{ GetPosition() Position }

// BlockChange contains the selected columns before and after a changed block.
// Nil rows denote absence; a nil field within a row denotes NULL.
type BlockChange struct {
	X, Y          Coordinate
	Z             Coordinate
	Before, After Record
}

// ChangeEvent is one committed write or transaction, in revision order.
type ChangeEvent struct {
	Position      Position
	CommitTimeMs  uint64
	User          *string
	SchemaVersion uint64
	Blocks        []BlockChange
	// Tag is nil for an untagged commit and non-nil for an explicit empty tag.
	Tag []byte
	// Txn identifies a transaction that wrote several tables, and is nil for
	// any other commit. TxnTables then lists every table it changed. The push
	// of each table arrives on that table's own watch with the same Txn.
	Txn          *uint64
	ChunkChanges []ChunkChange
	Messages     []Message
	TxnTables    []TxnTable
}

// TxnTable is a table changed by a transaction over several tables, with its
// name at the commit and its epoch.
type TxnTable struct {
	Table, Epoch string
}

func (e *ChangeEvent) GetPosition() Position { return e.Position }

// SchemaEvent supplies the columns for subsequent events of Version.
type SchemaEvent struct {
	Position     Position
	Version      uint64
	Columns      []Column
	Dims         int
	ChunkColumns []Column
}

func (e *SchemaEvent) GetPosition() Position { return e.Position }

// ResyncEvent asks the consumer to rebuild state. A multi-address table watch
// must be reopened from the rebuilt position to restore automatic reconnect.
// On a [Client.WatchCatalog] stream, rebuild from the next snapshot.
type ResyncEvent struct {
	Position     Position
	ParentEpoch  *string
	ForkRevision *uint64
}

func (e *ResyncEvent) GetPosition() Position { return e.Position }

type watchSchemaKey struct {
	epoch   string
	version uint64
}

// Watch owns a dedicated logged-in connection. Next calls are serialized;
// Close can interrupt a pending Next. Closing the originating Client or Pool
// does not close a Watch: callers must close each watch themselves.
type Watch struct {
	client          *Client
	metadataMu      sync.Mutex
	metadataCancel  context.CancelFunc
	metadata        *Client
	conn            *conn
	table           string
	start           Position
	schemaDetails   map[watchSchemaKey]*Schema
	schemaOrder     []watchSchemaKey
	columnNames     []string
	columnIDs       []uint32
	columnEpoch     string
	resyncEpoch     string // epoch of a resync owed before data, under nextGate
	pushes          chan Reply
	closing, done   chan struct{}
	nextGate        chan struct{}
	closeOnce       sync.Once
	closeErr        error
	slot            string
	partitions      []int
	partitionFloors []uint64
	controlGate     chan struct{}
	ackContext      context.Context
	ackCancel       context.CancelFunc
	ackMu           sync.Mutex
	delivered       Position
	resume          *watchResume

	// The fields below serve a slot watch that moves to the next leader of a
	// managed group. ackMu protects acked and sentAck, nextGate the others.
	acked, sentAck uint64
	moved          bool
	idleMoves      int
	attachedAt     time.Time
	ackTimeout     time.Duration
	// searching is closed while Next looks for the next leader and holds
	// controlGate. ackMu protects the field.
	searching chan struct{}

	member          bool
	assignment      SlotAssignment
	rebalanced      atomic.Bool
	rebalanceSeen   atomic.Bool
	memberStatement string
	memberRejoined  bool // under controlGate
	// catalog marks a WATCH CATALOG stream, which has no table schema.
	catalog bool
	// replication marks a WATCH REPLICATION stream, which uses parameter rows.
	replication bool
	// areaCuts makes Next return an areaCutEvent where the areas changed.
	areaCuts bool
}

// areaCutEvent marks the end of the pushes for the old areas of a watch.
type areaCutEvent struct{ position Position }

func (e *areaCutEvent) GetPosition() Position { return e.position }

// Watch opens a stream with the client's endpoints, TLS options and login.
// It uses a dedicated connection. Managed watches open on the leader. A slot
// watch moves to the next leader by itself: see [ResumedEvent], and
// [RebalanceEvent] for a member. Any other managed watch can reconnect only to
// the same member. After a leader change reopen it with the last processed
// position.
func (c *Client) Watch(ctx context.Context, table string, opts WatchOptions) (*Watch, error) {
	watch, err := c.openWatch(ctx, table, opts, nil, false)
	if opts.Slot != "" && c.opts.group != nil && leaderRefusal(err) {
		// Only the leader delivers a slot. Look for it once more, as for a write.
		return c.openWatch(ctx, table, opts, nil, false)
	}
	return watch, err
}

// watchProjection holds the column IDs of an earlier watch. They name the
// same columns after a rename, within the epoch that assigned them.
type watchProjection struct {
	epoch string
	ids   []uint32
}

func (c *Client) openWatch(ctx context.Context, table string, opts WatchOptions, projection *watchProjection, areaCuts bool) (*Watch, error) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, closedError("WATCH")
	}
	name, err := resolveTableName("WATCH", table, c.opts.table)
	if err != nil {
		return nil, err
	}
	statement := "WATCH " + name
	var feature string
	if opts.Slot != "" {
		if err := slotName("WATCH", opts.Slot); err != nil {
			return nil, err
		}
		statement += " SLOT '" + opts.Slot + "'"
	}
	if opts.Member != "" {
		if opts.Slot == "" || opts.AckTimeout <= 0 || opts.AckTimeout > maxMemberAckTimeout {
			return nil, requestErrorf("WATCH", "MEMBER requires a slot and ACK TIMEOUT from 1 through 2147483647 milliseconds")
		}
		if len(opts.Partitions) != 0 || opts.After != nil || opts.Takeover {
			return nil, requestErrorf("WATCH", "MEMBER cannot be combined with PARTITION, AFTER or TAKEOVER")
		}
		if err := slotName("WATCH", opts.Member); err != nil {
			return nil, err
		}
		statement += " MEMBER '" + opts.Member + "'"
		feature = "slot_members"
	}
	if len(opts.Partitions) != 0 {
		if opts.Slot == "" {
			return nil, requestErrorf("WATCH", "PARTITION requires a slot")
		}
		if len(opts.Partitions) > maxSlotPartitions {
			return nil, requestErrorf("WATCH", "at most %d partitions are allowed", maxSlotPartitions)
		}
		var seen [maxSlotPartitions]bool
		partitions := make([]string, 0, len(opts.Partitions))
		for _, id := range opts.Partitions {
			if id < 0 || id >= maxSlotPartitions || seen[id] {
				return nil, requestErrorf("WATCH", "invalid or duplicate partition %d", id)
			}
			seen[id] = true
			partitions = append(partitions, strconv.Itoa(id))
		}
		statement += " PARTITION " + strings.Join(partitions, ", ")
	}
	areas, err := feedFilterClause("WATCH", append(optionalArea(opts.Area), opts.Areas...), append(optionalArea(opts.Area3D), opts.Areas3D...), nil, false, false, nil)
	if err != nil {
		return nil, err
	}
	columns, err := feedFilterClause("WATCH", nil, nil, opts.Columns, false, false, nil)
	if err != nil {
		return nil, err
	}
	filters, err := feedFilterClause("WATCH", nil, nil, nil, opts.NoBefore, opts.Chunks, opts.Channels)
	if err != nil {
		return nil, err
	}
	takeover := ""
	if opts.Takeover {
		if opts.Slot == "" {
			return nil, requestErrorf("WATCH", "TAKEOVER requires a slot")
		}
		takeover = " TAKEOVER"
	}
	ackTimeout := ""
	if opts.AckTimeout != 0 {
		if opts.Slot == "" || opts.AckTimeout < 0 || opts.AckTimeout%time.Millisecond != 0 {
			return nil, requestErrorf("WATCH", "ACK TIMEOUT requires a slot and positive whole milliseconds")
		}
		ackTimeout = " ACK TIMEOUT " + strconv.FormatInt(int64(opts.AckTimeout/time.Millisecond), 10)
	}

	if opts.After != nil && !wire.ValidEpoch(opts.After.Epoch) {
		return nil, requestErrorf("WATCH", "epoch must be 32 hex digits")
	}
	w := c.newWatch(name, opts.Slot, feature)
	w.partitions = append([]int(nil), opts.Partitions...)
	w.member = opts.Member != ""
	w.ackTimeout = opts.AckTimeout
	w.areaCuts = areaCuts
	w.columnNames = append([]string(nil), opts.Columns...)
	opened := false
	defer func() {
		if !opened {
			w.ackCancel()
			_ = w.client.Close()
		}
	}()
	// Seed before WATCH, so schema changes racing with setup are retained in
	// the stream rather than decoded with a later DESCRIBE's columns.
	var cn *conn
	var schema *Schema
	if len(w.client.opts.addresses) != 0 {
		cn, err = w.client.connection(ctx)
		if err == nil {
			schema, err = w.describeOn(ctx, cn)
		}
	} else {
		schema, err = w.describe(ctx, nil)
	}
	if err != nil {
		return nil, err
	}
	if projection != nil && projection.epoch == schema.Epoch {
		if w.columnNames, err = columnNamesByID(schema, projection.ids); err != nil {
			return nil, err
		}
		if columns, err = feedFilterClause("WATCH", nil, nil, w.columnNames, false, false, nil); err != nil {
			return nil, err
		}
	}
	schema, err = w.seedWatchSchema(schema)
	if err != nil {
		return nil, err
	}
	if cn == nil {
		cn, err = w.client.connection(ctx)
		if err != nil {
			return nil, err
		}
	}
	watchStatement := watchAfter(statement+areas+columns+filters+takeover+ackTimeout, opts.After)
	if w.member {
		w.memberStatement = watchStatement
	}
	start, subscription, err := w.attach(ctx, cn, watchStatement, feature)
	if err != nil {
		return nil, err
	}
	if opts.Slot != "" && !w.member {
		if err := w.verifySlotStart(ctx, cn, start, opts.After); err != nil {
			return nil, err
		}
	}
	if w.columnNames != nil {
		after := opts.After
		if opts.Slot != "" {
			after = nil
		}
		if err := w.verifyProjection(ctx, cn, start, schema, after); err != nil {
			return nil, err
		}
	}
	w.useSubscription(cn, subscription)
	w.start = start
	w.attachedTo(start)
	if !w.member {
		w.enableResume(statement, areas, filters+ackTimeout, "", opts.After)
	}
	opened = true
	return w, nil
}

func columnNamesByID(schema *Schema, ids []uint32) ([]string, error) {
	names := make([]string, len(ids))
	for i, id := range ids {
		at := slices.IndexFunc(schema.Columns, func(column Column) bool { return column.ID == id })
		if at < 0 {
			return nil, protocolErrorf("WATCH", "projected column %d unavailable; resume or rebuild state", id)
		}
		names[i] = schema.Columns[at].Name
	}
	return names, nil
}

func (w *Watch) seedWatchSchema(schema *Schema) (*Schema, error) {
	for _, name := range w.columnNames {
		column, ok := schema.Column(name)
		if !ok {
			return nil, requestErrorf("WATCH", "table %s has no column %s", w.table, name)
		}
		w.columnIDs = append(w.columnIDs, column.ID)
	}
	w.columnEpoch = schema.Epoch
	schema, err := w.projectSchema(schema, schema.Epoch)
	if err != nil {
		return nil, err
	}
	w.cacheSchema(schema)
	return schema, nil
}

func (c *Client) copyOptions() *Client {
	c.loginMu.Lock()
	opts := c.opts
	c.loginMu.Unlock()
	// A watch or a backup has a connection of its own and requires no position.
	opts.single = false
	if c.positions.carry {
		opts.sessionOptions = maps.Clone(opts.sessionOptions)
		delete(opts.sessionOptions, positionsOption)
	}
	return &Client{opts: opts, positions: &positionState{}, slots: make(chan struct{}, opts.pipelineDepth), dialGate: make(chan struct{}, 1), txGate: make(chan struct{}, 1), schemas: make(map[string]*Schema)}
}

// Watch opens a dedicated connection without consuming a pool lease.
func (p *Pool) Watch(ctx context.Context, table string, opts WatchOptions) (*Watch, error) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return nil, closedError("WATCH")
	}
	c, err := p.dedicatedClient()
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return c.Watch(ctx, table, opts)
}

// Start returns the position established when the subscription opens.
func (w *Watch) Start() Position { return w.start }

// Next waits for an event. Cancellation while waiting leaves the stream open,
// and a schema lookup for an event runs to its end whatever ctx does;
// lookup or decoding failures end it. Multi-address watches can resume after
// a lost connection. A slot watch in a managed group also moves to the next
// leader and then returns a [ResumedEvent]. It looks for that leader for up to
// 30 seconds in each call, and a later call goes on after an error. After a
// [RebalanceEvent], use [Watch.Rejoin] to open a replacement member watch.
// Idle watches have no command timeout.
func (w *Watch) Next(ctx context.Context) (Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, timeoutErrorf("WATCH", err, "%s", err)
	}
	select {
	case w.nextGate <- struct{}{}:
	case <-ctx.Done():
		return nil, timeoutErrorf("WATCH", ctx.Err(), "%s", ctx.Err())
	case <-w.closing:
		return nil, closedError("WATCH")
	}
	defer func() { <-w.nextGate }()
	select {
	case <-w.closing:
		return nil, closedError("WATCH")
	default:
	}
	if w.resume != nil && w.resume.failure != nil {
		return nil, w.resume.failure
	}
	if w.resume != nil && w.resume.refreshCatalog {
		// An incomplete inventory may never receive a correcting delta.
		// Discard its queued pushes and request another snapshot.
		_ = w.conn.shutdown(connectionErrorf("WATCH", nil, "catalog snapshot incomplete"))
		if err := w.resumeWatch(ctx); err != nil {
			return nil, err
		}
		return &ResyncEvent{Position: w.resume.catalogStart}, nil
	}
	resumed := false
	for {
		select {
		case reply := <-w.pushes:
			if reply.Kind == ReplyError {
				return nil, replyError(PhaseResponse, "ACK", reply)
			}
			if w.areaCuts && reply.Kind == ReplyMap {
				position, err := parsePositionMap(reply)
				return &areaCutEvent{position}, err
			}
			event, err := w.decode(ctx, reply)
			select {
			case <-w.closing:
				return nil, closedError("WATCH")
			default:
			}
			if err != nil {
				if w.moves() && leaderLost(err) {
					// The lookup of a schema failed with the leader. The
					// slot has this event again at the next one.
					_ = w.conn.shutdown(err)
					continue
				}
				w.stopResume()
				_ = w.conn.shutdown(err)
			} else {
				w.recordWatchPosition(event)
				if w.moves() && !w.member && w.repeatAck(ctx, event) {
					continue
				}
				if _, ok := event.(*RebalanceEvent); ok {
					w.rebalanceSeen.Store(true)
				}
			}
			return event, err
		case <-ctx.Done():
			return nil, timeoutErrorf("WATCH", ctx.Err(), "%s", ctx.Err())
		case <-w.closing:
			return nil, closedError("WATCH")
		case <-w.done:
			if w.rebalanced.Load() {
				return nil, closedError("WATCH")
			}
			terminal := w.conn.terminalError()
			if w.moves() {
				return w.move(ctx, terminal)
			}
			if resumed || !w.canResume(terminal) {
				return nil, terminal
			}
			if err := w.resumeWatch(ctx); err != nil {
				return nil, err
			}
			if w.catalog {
				return &ResyncEvent{Position: w.resume.catalogStart}, nil
			}
			resumed = true
		}
	}
}

// Close ends the subscription, drains queued events, and closes its connections.
// It discards recoverable ACK rejections received while closing.
// Close cancels an in-flight [Watch.Ack]; an interrupted write closes the connection.
// Both calls then report the write or connection error.
//
// Caller cancellation and command deadlines still report [ErrTimeout].
// CommandTimeout bounds draining; five seconds applies when that timeout is disabled.
// Close is idempotent.
func (w *Watch) Close() error {
	w.closeOnce.Do(func() {
		close(w.closing)
		w.ackCancel()
		w.controlGate <- struct{}{}
		defer func() { <-w.controlGate }()
		if w.memberRejoined {
			return // The replacement watch owns the socket.
		}
		w.metadataMu.Lock()
		lookupCancel := w.metadataCancel
		w.metadataMu.Unlock()
		if lookupCancel != nil {
			lookupCancel()
		}
		ctx, cancel := context.WithTimeout(context.Background(), DefaultTimeout)
		if w.client.opts.commandTimeout > 0 {
			cancel()
			ctx, cancel = context.WithTimeout(context.Background(), w.client.opts.commandTimeout)
		}
		defer cancel()
		if !w.rebalanced.Load() {
			if terminal := w.conn.terminalError(); terminal != nil {
				w.closeErr = terminal
			} else {
				reply, err := w.client.execOn(ctx, w.conn, "UNWATCH", "UNWATCH", nil)
				if err == nil && (reply.Kind != ReplySimple || reply.Text != "OK") {
					err = protocolErrorf("UNWATCH", "expected +OK")
				}
				if held, waits := w.heldAck(); err == nil && waits {
					err = connectionErrorf("UNWATCH", nil, "the acknowledgement of revision %d did not reach the new leader; the slot delivers its changes again", held)
				}
				w.closeErr = err
			}
			if w.rebalanced.Load() {
				w.closeErr = nil
			}
		}
		_ = w.client.Close()
		w.metadataMu.Lock()
		metadata := w.metadata
		w.metadataMu.Unlock()
		if metadata != nil {
			_ = metadata.Close()
		}
	})
	return w.closeErr
}

func decodeCoordinate(r Reply) (Coordinate, error) {
	if n, ok := r.Int64(); ok {
		return n, nil
	}
	if r.Kind == ReplyArray && len(r.Array) >= 2 {
		chunk, ok := r.Array[0].Int64()
		offset, okOffset := r.Array[1].Uint64()
		if ok && okOffset && offset <= 1<<32-1 {
			return ChunkOffset{Chunk: chunk, Offset: uint32(offset)}, nil
		}
	}
	return nil, protocolErrorf("WATCH", "invalid block coordinate")
}

func decodeWatchRow(columns []Column, r Reply) (Record, error) {
	if r.Kind == ReplyNull {
		return nil, nil
	}
	if r.Kind != ReplyArray || len(r.Array) < len(columns) {
		return nil, protocolErrorf("WATCH", "row does not match schema columns")
	}
	out := make(Record, len(columns))
	for i, col := range columns {
		v, err := decodeValue(col.Type, r.Array[i])
		if err != nil {
			return nil, annotate("WATCH", err)
		}
		out[col.Name] = v
	}
	return out, nil
}

// Describe connections are short-lived: idle ordinary connections occupy
// statement workers, so holding one would starve WATCH setup on small servers.
func (w *Watch) describe(ctx context.Context, cn *conn) (*Schema, error) {
	return watchMetadata(ctx, w, cn, func(ctx context.Context, metadata *Client) (*Schema, error) {
		return metadata.Describe(ctx, w.table)
	})
}

func watchMetadata[T any](ctx context.Context, w *Watch, cn *conn, read func(context.Context, *Client) (T, error)) (T, error) {
	lookupCtx, cancel := context.WithCancel(ctx)
	metadata := w.client.copyOptions()
	if cn != nil && len(metadata.opts.addresses) != 0 {
		// Fetch missing schema from the same endpoint that sent the event.
		metadata.opts.addresses = nil
		metadata.opts.group = nil
		metadata.opts.uri.setAddresses([]string{cn.address})
	}
	w.metadataMu.Lock()
	select {
	case <-w.closing:
		w.metadataMu.Unlock()
		cancel()
		_ = metadata.Close()
		var zero T
		return zero, closedError("WATCH")
	default:
	}
	w.metadata = metadata
	w.metadataCancel = cancel
	w.metadataMu.Unlock()
	defer func() {
		cancel()
		_ = metadata.Close()
		w.metadataMu.Lock()
		if w.metadata == metadata {
			w.metadata = nil
			w.metadataCancel = nil
		}
		w.metadataMu.Unlock()
	}()
	if cn != nil && w.client.opts.group != nil {
		// The same address may now serve another member. Check the login
		// and pin the lookup to that exact socket, without a redial.
		var zero T
		source, err := metadata.connection(lookupCtx)
		if err != nil {
			return zero, err
		}
		if !source.info.Supports("quorum_failover") || !source.info.ReplicationGroup.sameSession(cn.info.ReplicationGroup) {
			return zero, newError(KindProtocol, PhaseProtocol, "WATCH", "group member or term changed during schema lookup", errMemberChanged)
		}
		metadata.mu.Lock()
		metadata.lease = source
		metadata.mu.Unlock()
	}
	return read(lookupCtx, metadata)
}

// DESCRIBE supplies every block column, whereas explicit watch projections
// decode rows in their requested order. Stable IDs belong to one table epoch.
func (w *Watch) projectSchema(schema *Schema, epoch string) (*Schema, error) {
	if w.columnNames == nil {
		return schema, nil
	}
	ids := w.columnIDs
	if w.columnEpoch != epoch {
		ids = make([]uint32, 0, len(w.columnNames))
		for _, name := range w.columnNames {
			column, ok := schema.Column(name)
			if !ok {
				return nil, protocolErrorf("WATCH", "projected column %s unavailable in the new epoch; resume or rebuild state", name)
			}
			ids = append(ids, column.ID)
		}
	}
	projected := schema.clone()
	projected.Columns = make([]Column, 0, len(ids))
	for _, id := range ids {
		found := false
		for _, column := range schema.Columns {
			if column.ID == id {
				projected.Columns = append(projected.Columns, column)
				found = true
				break
			}
		}
		if !found {
			return nil, protocolErrorf("WATCH", "projected column %d unavailable; resume or rebuild state", id)
		}
	}
	w.columnIDs, w.columnEpoch = ids, epoch
	return projected, nil
}

func (w *Watch) bindProjectionSchema(epoch string, columns []Column) {
	if w.columnNames == nil || w.columnEpoch == epoch {
		return
	}
	ids := make([]uint32, len(columns))
	for i, column := range columns {
		ids[i] = column.ID
	}
	w.columnIDs, w.columnEpoch = ids, epoch
}

// ReplaceAreas replaces the areas of an open two-dimensional table watch.
// Keep calling Next concurrently so that pushes for the old areas can drain.
// The returned position marks the transition to the new areas.
func (w *Watch) ReplaceAreas(ctx context.Context, areas ...Area) (Position, error) {
	return w.replaceAreas(ctx, areas, nil)
}

// ReplaceAreas3D is [Watch.ReplaceAreas] for a three-dimensional table.
func (w *Watch) ReplaceAreas3D(ctx context.Context, areas ...Area3D) (Position, error) {
	return w.replaceAreas(ctx, nil, areas)
}

func (w *Watch) replaceAreas(ctx context.Context, areas []Area, areas3D []Area3D) (Position, error) {
	const command = "WATCH AREA"
	if w.catalog || w.replication || w.slot != "" {
		return Position{}, requestErrorf(command, "requires an ordinary table watch without a slot")
	}
	if len(areas)+len(areas3D) == 0 {
		return Position{}, requestErrorf(command, "requires at least one area")
	}
	clause, err := feedFilterClause(command, areas, areas3D, nil, false, false, nil)
	if err != nil {
		return Position{}, err
	}
	select {
	case w.controlGate <- struct{}{}:
	case <-ctx.Done():
		return Position{}, timeoutErrorf(command, ctx.Err(), "%s", ctx.Err())
	case <-w.closing:
		return Position{}, closedError(command)
	}
	defer func() { <-w.controlGate }()
	controlCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopClose := context.AfterFunc(w.ackContext, cancel)
	defer stopClose()
	if err := controlCtx.Err(); err != nil {
		return Position{}, timeoutErrorf(command, err, "%s", err)
	}
	select {
	case <-w.closing:
		return Position{}, closedError(command)
	default:
	}
	if !w.conn.info.Supports("watch_area_replace") {
		return Position{}, requestErrorf(command, "the server does not support watch_area_replace")
	}
	statement := "WATCH" + clause
	if err := checkLimits(w.conn.info, command, statement, nil); err != nil {
		return Position{}, err
	}
	timeout := w.client.opts.commandTimeout
	var expired atomic.Bool
	if w.areaCuts && timeout > 0 {
		controlCtx = context.WithValue(controlCtx, ownDeadline{}, true)
		done := make(chan struct{})
		defer close(done)
		go w.timeAreaReply(timeout, done, func() { expired.Store(true); cancel() })
	}
	reply, err := w.client.execOn(controlCtx, w.conn, command, statement, nil)
	if err != nil {
		if expired.Load() {
			err = timeoutErrorf(command, context.DeadlineExceeded, "command timeout after %s", timeout)
		}
		return Position{}, err
	}
	position, err := parsePositionMap(reply)
	if err != nil {
		_ = w.conn.shutdown(err)
	} else if w.resume != nil {
		w.resume.areas = clause
		w.resume.areaCut = position
	}
	return position, err
}

// The reply follows the pushes of the old areas. While a slow consumer blocks
// the reader, the server is not late, so that time does not count.
func (w *Watch) timeAreaReply(timeout time.Duration, done <-chan struct{}, expire func()) {
	tick := max(min(timeout/20, 100*time.Millisecond), time.Millisecond)
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for left := timeout; left > 0; {
		select {
		case <-ticker.C:
			if !w.conn.watchBlocked.Load() {
				left -= tick
			}
		case <-done:
			return
		}
	}
	expire()
}

// Ack acknowledges applied work on a slot watch.
// It returns after writing the request, before persistence; success has no reply.
// [Watch.Next] reports asynchronous rejections. INVALID_ARGUMENT and admission
// refusals for statements_per_sec or user_admission_memory leave the stream open.
//
// The client rejects revisions beyond the last change, chunks or progress event returned by Next, or Start before the first change.
// Schema and resync events do not advance that bound.
// The server validates decreasing revisions because writing does not confirm acceptance.
//
// If a slot watch in a managed group has lost its leader, Ack keeps the revision and returns nil at once.
// The watch acknowledges it on the next leader once that leader has sent the changes up to it again.
// A member watch returns [ErrClosed] instead, as after a rebalance, because its partitions can go to another worker.
//
// [Watch.Close] persists accepted acknowledgements unless it interrupts an in-flight write.
// See Close for cancellation and error handling.
func (w *Watch) Ack(ctx context.Context, revision uint64) error {
	if err := ctx.Err(); err != nil {
		return timeoutErrorf("ACK", err, "%s", err)
	}
	if kept, err := w.lockAck(ctx, revision); kept || err != nil {
		return err
	}
	defer func() { <-w.controlGate }()
	select {
	case <-w.closing:
		return closedError("ACK")
	default:
	}
	if w.rebalanced.Load() {
		return closedError("ACK")
	}
	if w.slot == "" {
		return requestErrorf("ACK", "ACK requires a slot watch")
	}
	valid, held := w.takeAck(revision)
	if !valid {
		return errAckBeyond()
	}
	if held {
		return nil
	}
	err := w.sendAck(ctx, revision)
	if err != nil && w.moves() && ctx.Err() == nil && leaderLost(err) {
		if w.member {
			return closedError("ACK")
		}
		return nil
	}
	return err
}

// sendAck writes one ACK on the present connection. The caller holds
// controlGate.
func (w *Watch) sendAck(ctx context.Context, revision uint64) error {
	statement := "ACK " + strconv.FormatUint(revision, 10)
	if w.member {
		statement += " GENERATION " + literal(w.assignment.Generation)
	}
	if err := checkLimits(w.conn.info, "ACK", statement, nil); err != nil {
		return err
	}
	frame, err := wire.EncodeRequest("ACK", statement, nil)
	if err != nil {
		return frameError(err)
	}
	ackCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stopClose := context.AfterFunc(w.ackContext, func() { cancel(ErrClosed) })
	defer stopClose()
	deadline := w.client.commandDeadline(ackCtx, "ACK")
	defer deadline.cancel()
	interruptionError := func() error {
		if ctx.Err() != nil {
			return timeoutErrorf("ACK", ctx.Err(), "%s", ctx.Err())
		}
		if context.Cause(deadline.ctx) == ErrClosed {
			return newError(KindConnection, PhaseRequest, "ACK", "write request interrupted by Close", ErrClosed)
		}
		return deadline.err()
	}
	cn := w.conn
	if !cn.lockWrite(deadline.ctx) {
		return interruptionError()
	}
	defer cn.unlockWrite()
	if w.rebalanced.Load() {
		return closedError("ACK")
	}
	if err := cn.terminalError(); err != nil {
		return err
	}
	if deadline.ctx.Err() != nil {
		return interruptionError()
	}
	if at, ok := deadline.ctx.Deadline(); ok {
		_ = cn.netConn.SetWriteDeadline(at)
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(deadline.ctx, func() { _ = cn.netConn.SetWriteDeadline(time.Now()); close(interrupted) })
	_, err = cn.writer.Write(frame)
	if err == nil {
		err = cn.writer.Flush()
	}
	if !stop() {
		<-interrupted
	}
	_ = cn.netConn.SetWriteDeadline(time.Time{})
	if err != nil {
		var wrapped error
		if deadline.ctx.Err() != nil {
			wrapped = interruptionError()
		} else {
			wrapped = newError(KindConnection, PhaseRequest, "ACK", "write request: "+err.Error(), err)
		}
		_ = cn.shutdown(wrapped)
		return wrapped
	}
	w.ackMu.Lock()
	w.sentAck = max(w.sentAck, revision)
	w.ackMu.Unlock()
	return nil
}

// ProgressEvent reports the completed frontier after filtered-out changes or while idle.
// Returning it from Next makes that position eligible for acknowledgement.
type ProgressEvent struct{ Position Position }

func (e *ProgressEvent) GetPosition() Position { return e.Position }

// ApplyBytes encodes the position for [Client.Apply] on a replication watch,
// as [Client.ApplyProgress] does.
func (e *ProgressEvent) ApplyBytes() []byte { return encodeProgressPush(e.Position) }

// ChunkChange contains chunk-column rows before and after a commit.
type ChunkChange struct {
	CX, CY        int64
	CZ            *int64
	Before, After Record
}

// ChunkFrame contains a committed whole-chunk form, or nil for deletion.
// Form remains raw so future form formats do not require guessed decoding.
type ChunkFrame struct {
	CX, CY  int64
	CZ      *int64
	Version uint64
	Form    []byte
}

// ChunksEvent reports whole-chunk changes in one completed commit.
type ChunksEvent struct {
	Position      Position
	CommitTimeMs  uint64
	User          *string
	SchemaVersion uint64
	Chunks        []ChunkFrame
	Messages      []Message
	// Tag is nil for an untagged commit and non-nil for an explicit empty tag.
	Tag []byte
	// Txn and TxnTables are those of [ChangeEvent].
	Txn       *uint64
	TxnTables []TxnTable
}

func (e *ChunksEvent) GetPosition() Position { return e.Position }

// CatalogChange is one entry of a [CatalogEvent]: Kind is table, user or
// slot, Action is create, alter or drop, Table names the table of a slot and
// is nil otherwise, and Data is the object after the change, a null reply for
// a drop. [CatalogChange.TableSchema], [CatalogChange.UserData] and
// [CatalogChange.SlotData] decode Data.
type CatalogChange struct {
	Kind, Action, Name, Table *string
	Data                      Reply
}

// CatalogEvent is one event of [Client.WatchCatalog]. User names the user
// whose statement sent it, and is nil in a snapshot and for a watch
// without MANAGES USERS. Txn is nil.
type CatalogEvent struct {
	Position     Position
	CommitTimeMs uint64
	User         *string
	Events       []CatalogChange
	Txn          *uint64
	// Whole reports that this snapshot includes every table identity.
	// It is false for incremental events, incomplete snapshots and legacy replies.
	Whole bool
	// Marker distinguishes snapshot, delta and incomplete. Older servers
	// may omit it, and future servers can report additional markers.
	Marker     string
	applyFrame []Reply
}

func (e *CatalogEvent) GetPosition() Position { return e.Position }

// ApplyBytes encodes the received catalog event for [Client.ApplyCatalog].
// It returns nil for an incomplete snapshot or a frame without a supported
// replay marker. Stop forwarding at that event and resume with a complete
// snapshot before sending any later progress.
func (e *CatalogEvent) ApplyBytes() []byte {
	if len(e.applyFrame) == 0 {
		return nil
	}
	return wire.AppendPush(nil, e.applyFrame)
}

func parsePositionMap(r Reply) (Position, error) {
	return parsePositionMapFor("WATCH", r)
}

func parsePositionMapFor(command string, r Reply) (Position, error) {
	epoch, _ := r.Lookup("epoch")
	revision, _ := r.Lookup("revision")
	n, ok := revision.Uint64()
	if r.Kind != ReplyMap || epoch.Kind != ReplyBulk || !wire.ValidEpoch(string(epoch.Bulk)) || !ok {
		return Position{}, protocolErrorf(command, "invalid position map")
	}
	return Position{string(epoch.Bulk), n}, nil
}

func watchColumns(r Reply, nonempty bool) ([]Column, error) {
	if r.Kind != ReplyArray || (nonempty && len(r.Array) == 0) {
		return nil, protocolErrorf("WATCH", "invalid schema columns")
	}
	columns := make([]Column, 0, len(r.Array))
	names := map[string]bool{}
	ids := map[uint32]bool{}
	for _, entry := range r.Array {
		col, err := parseColumn(entry)
		if err != nil {
			return nil, annotate("WATCH", err)
		}
		if names[col.Name] || ids[col.ID] {
			return nil, protocolErrorf("WATCH", "duplicate schema column")
		}
		names[col.Name] = true
		ids[col.ID] = true
		columns = append(columns, col)
	}
	return columns, nil
}

func nullableText(r Reply) (*string, error) {
	if r.Kind == ReplyNull {
		return nil, nil
	}
	if r.Kind != ReplyBulk {
		return nil, protocolErrorf("WATCH", "expected nullable text")
	}
	s := string(r.Bulk)
	return &s, nil
}

func nullableTag(r Reply) ([]byte, error) {
	if r.Kind == ReplyNull {
		return nil, nil
	}
	if r.Kind != ReplyBulk || len(r.Bulk) > maxWriteTagBytes {
		return nil, protocolErrorf("WATCH", "invalid tag")
	}
	return append([]byte{}, r.Bulk...), nil
}

// Keep a small history for interleaved schema and change pushes. A miss
// requires an exact DESCRIBE match or the consumer must rebuild.
const watchSchemaHistory = 8

func (w *Watch) cacheSchema(schema *Schema) {
	if w.schemaDetails == nil {
		w.schemaDetails = make(map[watchSchemaKey]*Schema)
	}
	key := watchSchemaKey{schema.Epoch, schema.Version}
	if w.schemaDetails[key] == nil {
		if len(w.schemaOrder) == watchSchemaHistory {
			delete(w.schemaDetails, w.schemaOrder[0])
			w.schemaOrder = w.schemaOrder[1:]
		}
		w.schemaOrder = append(w.schemaOrder, key)
	}
	w.schemaDetails[key] = schema
}

func (w *Watch) eventSchema(ctx context.Context, epoch string, version uint64) (*Schema, error) {
	// Empty-epoch DESCRIBE is the legacy representation, without epoch proof.
	// Prefer the actual event epoch whenever the server supplied ownership.
	for _, key := range []watchSchemaKey{{epoch, version}, {"", version}} {
		if schema := w.schemaDetails[key]; schema != nil {
			return schema, nil
		}
	}
	// The push is already taken from the stream, so the caller's cancellation
	// must not end the lookup and with it the stream; the command timeout and
	// Close still do.
	schema, err := w.describe(context.WithoutCancel(ctx), w.conn)
	if err != nil {
		return nil, err
	}
	if schema.Version != version {
		return nil, protocolErrorf("WATCH", "schema version %d unavailable (DESCRIBE returned %d); resume or rebuild state", version, schema.Version)
	}
	if schema.Epoch != "" && schema.Epoch != epoch {
		return nil, protocolErrorf("WATCH", "schema epoch %s unavailable (DESCRIBE returned %s); resume or rebuild state", epoch, schema.Epoch)
	}
	schema, err = w.projectSchema(schema, epoch)
	if err != nil {
		return nil, err
	}
	w.cacheSchema(schema)
	return schema, nil
}

func (w *Watch) decode(ctx context.Context, r Reply) (Event, error) {
	bad := func() (Event, error) { return nil, protocolErrorf("WATCH", "malformed push") }
	if r.Kind != ReplyPush || len(r.Array) == 0 || r.Array[0].Kind != ReplyBulk {
		return bad()
	}
	a := r.Array
	kind := string(a[0].Bulk)
	if w.resyncEpoch != "" {
		if kind != "resync" || len(a) < 2 || a[1].Kind != ReplyBulk || string(a[1].Bulk) != w.resyncEpoch {
			return nil, projectionChanged()
		}
		w.resyncEpoch = ""
	}
	if w.catalog && kind != "catalog" && kind != "progress" && kind != "resync" {
		return bad()
	}
	if w.replication && kind != "schema" && kind != "progress" && kind != "resync" {
		return decodeReplicationPush(r)
	}
	if kind == "schema" && len(a) >= 2 && a[1].Kind == ReplyMap {
		payload := a[1]
		pos, err := parsePositionMap(payload)
		if err != nil {
			return nil, err
		}
		v, _ := payload.Lookup("schema_version")
		version, ok := v.Uint64()
		if !ok {
			return bad()
		}
		d, _ := payload.Lookup("dims")
		dims, ok := d.Int64()
		if !ok || (dims != 2 && dims != 3) {
			return bad()
		}
		cols, _ := payload.Lookup("columns")
		columns, err := watchColumns(cols, true)
		if err != nil {
			return nil, err
		}
		chunks, _ := payload.Lookup("chunk_columns")
		chunkColumns, err := watchColumns(chunks, false)
		if err != nil {
			return nil, err
		}
		schema := SchemaEvent{Position: pos, Version: version, Dims: int(dims), Columns: columns, ChunkColumns: chunkColumns}
		if w.replication {
			return decodeReplicationSchema(schema, payload)
		}
		w.bindProjectionSchema(pos.Epoch, columns)
		w.cacheSchema(&Schema{Epoch: pos.Epoch, Version: version, Dims: int(dims), Columns: columns, ChunkColumns: chunkColumns})
		schema.Columns, schema.ChunkColumns = cloneColumns(columns), cloneColumns(chunkColumns)
		return &schema, nil
	}
	if len(a) < 3 || a[1].Kind != ReplyBulk || !wire.ValidEpoch(string(a[1].Bulk)) {
		return bad()
	}
	revision, ok := a[2].Uint64()
	if !ok {
		return bad()
	}
	pos := Position{string(a[1].Bulk), revision}
	switch kind {
	case "rebalance":
		if !w.member || pos.Epoch != w.start.Epoch {
			return bad()
		}
		return &RebalanceEvent{Position: pos}, nil
	case "progress":
		return &ProgressEvent{pos}, nil
	case "resync":
		if len(a) < 5 {
			return bad()
		}
		parent, err := nullableText(a[3])
		if err != nil || (parent != nil && !wire.ValidEpoch(*parent)) {
			return bad()
		}
		var fork *uint64
		if a[4].Kind != ReplyNull {
			n, ok := a[4].Uint64()
			if !ok {
				return bad()
			}
			fork = &n
		}
		if (parent == nil) != (fork == nil) {
			return bad()
		}
		return &ResyncEvent{Position: pos, ParentEpoch: parent, ForkRevision: fork}, nil
	case "change", "chunks":
		minimum := 10
		if kind == "chunks" {
			minimum = 9
		}
		if len(a) < minimum {
			return bad()
		}
		var messages []Message
		if len(a) > minimum && w.conn != nil && w.conn.info.Supports("messages") {
			var err error
			messages, err = parseMessages(a[minimum])
			if err != nil {
				return nil, err
			}
		}
		var txnTables []TxnTable
		if len(a) > minimum+1 && w.conn != nil && w.conn.info.Supports("feed_transactions") {
			var ok bool
			if txnTables, ok = parseTxnTables(a[minimum+1]); !ok {
				return bad()
			}
		}
		ms, ok := a[3].Uint64()
		if !ok {
			return bad()
		}
		user, err := nullableText(a[4])
		if err != nil {
			return nil, err
		}
		version, ok := a[5].Uint64()
		if !ok || a[6].Kind != ReplyArray {
			return bad()
		}
		schema, err := w.eventSchema(ctx, pos.Epoch, version)
		if err != nil {
			return nil, err
		}
		tag, err := nullableTag(a[7])
		if err != nil {
			return nil, err
		}
		txn, err := nullableUint64(a[8])
		if err != nil {
			return nil, err
		}
		if kind == "chunks" {
			frames := make([]ChunkFrame, 0, len(a[6].Array))
			for _, entry := range a[6].Array {
				if entry.Kind != ReplyArray || len(entry.Array) < schema.Dims+2 {
					return bad()
				}
				b := entry.Array
				x, xok := b[0].Int64()
				y, yok := b[1].Int64()
				if !xok || !yok {
					return bad()
				}
				frame := ChunkFrame{CX: x, CY: y}
				if schema.Dims == 3 {
					z, ok := b[2].Int64()
					if !ok {
						return bad()
					}
					frame.CZ = &z
				}
				v, ok := b[schema.Dims].Uint64()
				if !ok {
					return bad()
				}
				frame.Version = v
				form := b[schema.Dims+1]
				if form.Kind == ReplyBulk {
					frame.Form = append([]byte{}, form.Bulk...)
				} else if form.Kind != ReplyNull {
					return bad()
				}
				frames = append(frames, frame)
			}
			return &ChunksEvent{Position: pos, CommitTimeMs: ms, User: user, SchemaVersion: version, Chunks: frames, Messages: messages, Tag: tag, Txn: txn, TxnTables: txnTables}, nil
		}
		blocks := make([]BlockChange, 0, len(a[6].Array))
		for _, entry := range a[6].Array {
			if entry.Kind != ReplyArray || len(entry.Array) < schema.Dims+2 {
				return bad()
			}
			b := entry.Array
			x, err := decodeCoordinate(b[0])
			if err != nil {
				return nil, err
			}
			y, err := decodeCoordinate(b[1])
			if err != nil {
				return nil, err
			}
			block := BlockChange{X: x, Y: y}
			if schema.Dims == 3 {
				block.Z, err = decodeCoordinate(b[2])
				if err != nil {
					return nil, err
				}
			}
			block.Before, err = decodeWatchRow(schema.Columns, b[schema.Dims])
			if err != nil {
				return nil, err
			}
			block.After, err = decodeWatchRow(schema.Columns, b[schema.Dims+1])
			if err != nil {
				return nil, err
			}
			blocks = append(blocks, block)
		}
		if a[9].Kind != ReplyArray {
			return bad()
		}
		changes := make([]ChunkChange, 0, len(a[9].Array))
		for _, entry := range a[9].Array {
			if entry.Kind != ReplyArray || len(entry.Array) < schema.Dims+2 {
				return bad()
			}
			b := entry.Array
			x, xok := b[0].Int64()
			y, yok := b[1].Int64()
			if !xok || !yok {
				return bad()
			}
			change := ChunkChange{CX: x, CY: y}
			if schema.Dims == 3 {
				z, ok := b[2].Int64()
				if !ok {
					return bad()
				}
				change.CZ = &z
			}
			change.Before, err = decodeWatchRow(schema.ChunkColumns, b[schema.Dims])
			if err != nil {
				return nil, err
			}
			change.After, err = decodeWatchRow(schema.ChunkColumns, b[schema.Dims+1])
			if err != nil {
				return nil, err
			}
			changes = append(changes, change)
		}
		return &ChangeEvent{Position: pos, CommitTimeMs: ms, User: user, SchemaVersion: version, Blocks: blocks, Tag: tag, Txn: txn, ChunkChanges: changes, Messages: messages, TxnTables: txnTables}, nil
	case "catalog":
		if len(a) < 7 || a[5].Kind != ReplyArray {
			return bad()
		}
		ms, ok := a[3].Uint64()
		if !ok {
			return bad()
		}
		user, err := nullableText(a[4])
		if err != nil {
			return nil, err
		}
		events := make([]CatalogChange, 0, len(a[5].Array))
		for _, entry := range a[5].Array {
			if entry.Kind != ReplyMap {
				return bad()
			}
			change := CatalogChange{}
			for key, target := range map[string]**string{"kind": &change.Kind, "action": &change.Action, "name": &change.Name, "table": &change.Table} {
				value, exists := entry.Lookup(key)
				if !exists {
					return bad()
				}
				*target, err = nullableText(value)
				if err != nil {
					return nil, err
				}
			}
			data, exists := entry.Lookup("data")
			if !exists || (data.Kind != ReplyMap && data.Kind != ReplyNull) {
				return bad()
			}
			change.Data = cloneReply(data)
			events = append(events, change)
		}
		txn, err := nullableUint64(a[6])
		if err != nil {
			return nil, err
		}
		event := &CatalogEvent{Position: pos, CommitTimeMs: ms, User: user, Events: events, Txn: txn}
		markerIndex := 7
		if len(a) >= 8 && a[7].Kind == ReplyBoolean {
			event.Whole = a[7].Bool
			markerIndex++
		}
		if len(a) > markerIndex && a[markerIndex].Kind == ReplyBulk {
			event.Marker = string(a[markerIndex].Bulk)
			switch event.Marker {
			case "snapshot", "delta", "incomplete":
				whole := event.Marker == "snapshot"
				if markerIndex == 8 && event.Whole != whole {
					return bad()
				}
				event.Whole = whole
				if event.Marker != "incomplete" {
					event.applyFrame = a[:markerIndex+1]
				}
			}
		} else if len(a) >= 8 && markerIndex == 7 {
			return bad()
		}
		return event, nil
	}
	return bad()
}

func parseTxnTables(r Reply) ([]TxnTable, bool) {
	if r.Kind != ReplyArray || len(r.Array) == 0 {
		return nil, false
	}
	tables := make([]TxnTable, 0, len(r.Array))
	for _, item := range r.Array {
		if item.Kind != ReplyArray || len(item.Array) != 2 || item.Array[0].Kind != ReplyBulk ||
			item.Array[1].Kind != ReplyBulk || !wire.ValidEpoch(string(item.Array[1].Bulk)) {
			return nil, false
		}
		tables = append(tables, TxnTable{Table: string(item.Array[0].Bulk), Epoch: string(item.Array[1].Bulk)})
	}
	return tables, true
}

func nullableUint64(r Reply) (*uint64, error) {
	if r.Kind == ReplyNull {
		return nil, nil
	}
	n, ok := r.Uint64()
	if !ok {
		return nil, protocolErrorf("WATCH", "expected nullable unsigned integer")
	}
	return &n, nil
}

// WatchCatalog opens a stream of catalog changes (WATCH CATALOG): tables,
// columns, CHECK constraints, users, grants and slots. It needs MONITOR or
// ADMIN on *; users, grants and slot owners appear only with MANAGES USERS.
// The server must advertise the watch_catalog feature; otherwise it returns an
// [ErrProtocol] error before WATCH is sent.
//
// [Watch.Start] is the catalog epoch and revision. [Watch.Next] returns
// [*CatalogEvent] values; the first is a snapshot of available visible
// tables, users and slots. After a [ResyncEvent], discard the old catalog.
// Wait for a complete snapshot before saving progress or applying deltas.
// Multi-address watches signal resync on reconnect and request a fresh
// snapshot on the next call after an incomplete inventory. On a direct
// connection, reopen the watch after an incomplete snapshot.
// A catalog watch has no slot, so [Watch.Ack] is refused.
func (c *Client) WatchCatalog(ctx context.Context) (*Watch, error) {
	return c.openWatchWithoutDescribe(ctx, "", "WATCH CATALOG", "watch_catalog", nil)
}

// WatchCatalogAfter resumes a catalog view from a saved position. An epoch
// mismatch or unavailable history produces a resync and a fresh catalog.
// Resume only a complete view with unchanged identity and permissions.
// Otherwise start a new view with [Client.WatchCatalog].
// With the catalog_revision storage feature, the current position survives a restart.
func (c *Client) WatchCatalogAfter(ctx context.Context, after Position) (*Watch, error) {
	if !wire.ValidEpoch(after.Epoch) {
		return nil, requestErrorf("WATCH CATALOG", "epoch must be 32 hex digits")
	}
	return c.openWatchWithoutDescribe(ctx, "", "WATCH CATALOG", "watch_catalog", &after)
}

func (c *Client) openWatchWithoutDescribe(ctx context.Context, table, statement, feature string, after *Position) (*Watch, error) {
	const command = "WATCH"
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, closedError(command)
	}
	w := c.newWatch(table, "", feature)
	cn, err := w.client.connection(ctx)
	var subscription *watchSubscription
	if err == nil {
		w.start, subscription, err = w.attach(ctx, cn, watchAfter(statement, after), feature)
	}
	if err != nil {
		w.ackCancel()
		_ = w.client.Close()
		return nil, err
	}
	w.useSubscription(cn, subscription)
	w.delivered = w.start
	w.enableResume(statement, "", "", feature, after)
	return w, nil
}

// WatchCatalog opens a catalog watch on a dedicated connection without
// consuming a pool lease; see [Client.WatchCatalog].
func (p *Pool) WatchCatalog(ctx context.Context) (*Watch, error) {
	return p.openDedicatedWatch(ctx, (*Client).WatchCatalog)
}

// WatchCatalogAfter opens a dedicated connection as in [Client.WatchCatalogAfter].
func (p *Pool) WatchCatalogAfter(ctx context.Context, after Position) (*Watch, error) {
	return p.openDedicatedWatch(ctx, func(c *Client, ctx context.Context) (*Watch, error) {
		return c.WatchCatalogAfter(ctx, after)
	})
}

func (p *Pool) openDedicatedWatch(ctx context.Context, open func(*Client, context.Context) (*Watch, error)) (*Watch, error) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return nil, closedError("WATCH")
	}
	c, err := p.dedicatedClient()
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return open(c, ctx)
}

// TableSchema decodes the data of a table entry: its DESCRIBE map without
// revision. It returns nil for a drop and an error for an entry of another
// kind.
func (c CatalogChange) TableSchema() (*Schema, error) {
	if err := c.expectKind("table"); err != nil || c.Data.Kind == ReplyNull {
		return nil, err
	}
	schema, err := parseSchema(c.Data)
	if err != nil {
		return nil, annotate("WATCH", err)
	}
	return schema, nil
}

// UserData decodes the data of a user entry: its SHOW USERS map. It returns nil
// for a drop and an error for an entry of another kind.
func (c CatalogChange) UserData() (*User, error) {
	if err := c.expectKind("user"); err != nil || c.Data.Kind == ReplyNull {
		return nil, err
	}
	user, err := parseUser("WATCH", c.Data)
	if err != nil {
		return nil, err
	}
	return &user, nil
}

// CatalogSlot is the data of a slot entry of a catalog event.
type CatalogSlot struct {
	// Filters are the slot's persisted filters, as SHOW SLOTS reports them.
	Filters *SlotFilters
	// Owner is the user the slot belongs to; nil without MANAGES USERS or for
	// a slot without a recorded owner.
	Owner *string
}

// SlotData decodes the data of a slot entry: its SHOW SLOTS filters and owner.
// The entry's Table names the slot's table. It returns nil for a drop and an
// error for an entry of another kind.
func (c CatalogChange) SlotData() (*CatalogSlot, error) {
	if err := c.expectKind("slot"); err != nil || c.Data.Kind == ReplyNull {
		return nil, err
	}
	filters, hasFilters := c.Data.Lookup("filters")
	owner, hasOwner := c.Data.Lookup("owner")
	if c.Data.Kind != ReplyMap || !hasFilters || !hasOwner {
		return nil, protocolErrorf("WATCH", "a catalog slot needs filters and owner")
	}
	parsed, err := parseSlotFilters(filters)
	if err != nil {
		return nil, annotate("WATCH", err)
	}
	slot := &CatalogSlot{Filters: parsed}
	if slot.Owner, err = nullableText(owner); err != nil {
		return nil, err
	}
	return slot, nil
}

func (c CatalogChange) expectKind(kind string) error {
	if c.Kind == nil || *c.Kind != kind {
		return requestErrorf("WATCH", "the catalog entry is not a %s", kind)
	}
	return nil
}

func feedFilterClause(command string, areas []Area, areas3D []Area3D, columns []string, noBefore, chunks bool, channels []string) (string, error) {
	clause := ""
	if len(areas)+len(areas3D) > 64 {
		return "", requestErrorf(command, "at most 64 areas are allowed")
	}
	if len(areas) > 0 && len(areas3D) > 0 {
		return "", requestErrorf(command, "AREA needs either two or three dimensions")
	}
	for _, area3D := range areas3D {
		if len(clause) > 0 {
			clause += ","
		}
		if area3D.CX0 > area3D.CX1 || area3D.CY0 > area3D.CY1 || area3D.CZ0 > area3D.CZ1 {
			return "", requestErrorf(command, "inverted area")
		}
		clause += " AREA " + areaRange3D(area3D.CX0, area3D.CY0, area3D.CZ0, area3D.CX1, area3D.CY1, area3D.CZ1)
	}
	for _, area := range areas {
		if len(clause) > 0 {
			clause += ","
		}
		if area.CX0 > area.CX1 || area.CY0 > area.CY1 {
			return "", requestErrorf(command, "inverted area")
		}
		clause += " AREA " + areaRange(area.CX0, area.CY0, area.CX1, area.CY1)
	}
	if columns != nil {
		if len(columns) == 0 {
			return "", requestErrorf(command, "COLUMNS requires at least one column")
		}
		if err := checkNames(command, "column", columns...); err != nil {
			return "", err
		}
		seen := map[string]bool{}
		for _, column := range columns {
			if seen[column] {
				return "", requestErrorf(command, "duplicate column %s", column)
			}
			seen[column] = true
		}
		clause += " COLUMNS (" + strings.Join(columns, ", ") + ")"
	}
	if noBefore {
		clause += " NO BEFORE"
	}
	if chunks {
		clause += " CHUNKS"
	}
	if len(channels) > maxFeedChannels {
		return "", requestErrorf(command, "at most %d channels are allowed", maxFeedChannels)
	}
	for i, channel := range channels {
		if !validMessageChannel(channel) {
			return "", requestErrorf(command, "invalid CHANNEL name %q", channel)
		}
		if i == 0 {
			clause += " CHANNEL "
		} else {
			clause += ", "
		}
		clause += "'" + channel + "'"
	}
	return clause, nil
}

func optionalArea[T any](area *T) []T {
	if area == nil {
		return nil
	}
	return []T{*area}
}

const (
	maxFeedChannels     = 64
	maxFeedMessageBytes = 16384
)

// Message is an application payload delivered with a committed change.
type Message struct {
	Channel string
	Payload []byte
}

// WithPublish adds a message to a SET BLOCK, DELETE BLOCK or SET CHUNK commit.
// The payload must be non-nil and may be empty. The table must have the
// messages feature. A transaction can publish at most one message.
func WithPublish(channel string, payload []byte) WriteOption {
	return func(o *writeOptions) {
		o.publish = &Message{Channel: channel, Payload: payload}
	}
}

func validMessageChannel(channel string) bool {
	if len(channel) == 0 || len(channel) > 63 {
		return false
	}
	for i := range len(channel) {
		c := channel[i]
		if c != '_' && (c < 'a' || c > 'z') && (i == 0 || (c != '.' && (c < '0' || c > '9'))) {
			return false
		}
	}
	return true
}

func validatePublish(command string, message *Message) error {
	if message == nil {
		return nil
	}
	if !validMessageChannel(message.Channel) {
		return requestErrorf(command, "invalid PUBLISH channel")
	}
	if message.Payload == nil || len(message.Payload) > maxFeedMessageBytes {
		return requestErrorf(command, "PUBLISH needs a non-NULL payload of at most %d bytes", maxFeedMessageBytes)
	}
	return nil
}

func callWrite(ctx context.Context, s session, statement string, params [][]byte, clause blockClause) (Reply, error) {
	statement, params = appendWriteMetadata(statement, params, clause)
	return sendWrite(ctx, s, statement, params, clause)
}

func appendWriteMetadata(statement string, params [][]byte, clause blockClause) (string, [][]byte) {
	if message := clause.publish; message != nil {
		statement += " PUBLISH '" + message.Channel + "' $" + strconv.Itoa(len(params)+1)
		params = append(params, message.Payload)
	}
	statement, params = appendTag(statement, params, clause.tag)
	return appendID(statement, params, clause.id)
}

func parseMessages(r Reply) ([]Message, error) {
	if r.Kind != ReplyArray {
		return nil, protocolErrorf("WATCH", "invalid messages array")
	}
	messages := make([]Message, 0, len(r.Array))
	for _, item := range r.Array {
		if item.Kind != ReplyArray || len(item.Array) != 2 || item.Array[0].Kind != ReplyBulk ||
			!validMessageChannel(string(item.Array[0].Bulk)) || item.Array[1].Kind != ReplyBulk || len(item.Array[1].Bulk) > maxFeedMessageBytes {
			return nil, protocolErrorf("WATCH", "invalid published message")
		}
		messages = append(messages, Message{Channel: string(item.Array[0].Bulk), Payload: append([]byte{}, item.Array[1].Bulk...)})
	}
	return messages, nil
}

func txChunkClause(opts []WriteOption) (blockClause, error) {
	resolved := resolveWriteOptions(opts)
	if resolved.ifAbsent || resolved.ifVersion != nil || resolved.versionParameter != nil || resolved.condition != nil || len(resolved.args) != 0 {
		return blockClause{}, requestErrorf("SET CHUNK", "only PUBLISH and TAG are supported on transaction chunk writes")
	}
	if err := refuseTxID("SET CHUNK", resolved); err != nil {
		return blockClause{}, err
	}
	return resolved.clause("SET CHUNK", ""), validateWriteMetadata("SET CHUNK", resolved)
}

// Each connection owns its push and retirement channels. Retiring an old
// connection cannot close the channels of a replacement subscription.
type watchSubscription struct {
	*Watch
	pushes chan Reply
	done   chan struct{}
}

type watchResume struct {
	// controlGate protects the current areas and their transition.
	prefix, areas, suffix string
	feature               string
	areaCut               Position

	// ackMu protects the resume position.
	position Position
	stopped  bool

	failure error // terminal resume validation error, under nextGate
	// Catalog positions carry no permission information. Always replace
	// the view on reconnect, including after a manual initial AFTER.
	catalogStart                    Position
	awaitingCatalog, refreshCatalog bool
}

func (c *Client) newWatch(table, slot, feature string) *Watch {
	client := c.copyOptions()
	if table != "" && len(client.opts.addresses) != 0 {
		client.opts.table = table
		client.opts.uri.Path = "/" + table
	}
	return newWatchOn(client, table, slot, feature)
}

func newWatchOn(client *Client, table, slot, feature string) *Watch {
	w := &Watch{
		client: client, table: table, slot: slot,
		catalog: feature == "watch_catalog", replication: feature == "replication_watch",
		closing: make(chan struct{}), nextGate: make(chan struct{}, 1), controlGate: make(chan struct{}, 1),
		searching: make(chan struct{}),
	}
	w.ackContext, w.ackCancel = context.WithCancel(context.Background())
	return w
}

func (w *Watch) attach(ctx context.Context, cn *conn, statement, feature string) (Position, *watchSubscription, error) {
	const command = "WATCH"
	if feature != "" && !cn.info.Supports(feature) {
		return Position{}, nil, requestErrorf(command, "the server does not support %s", feature)
	}
	if err := checkLimits(cn.info, command, statement, nil); err != nil {
		return Position{}, nil, err
	}
	subscription := &watchSubscription{Watch: w, pushes: make(chan Reply), done: make(chan struct{})}
	cn.mu.Lock()
	if cn.failed {
		err := cn.termErr
		cn.mu.Unlock()
		return Position{}, nil, err
	}
	cn.watch = subscription
	cn.watchStarted = false
	cn.mu.Unlock()
	reply, err := w.client.execOn(ctx, cn, command, statement, nil)
	if err != nil {
		return Position{}, nil, err
	}
	start, err := parsePositionMap(reply)
	if err != nil {
		return Position{}, nil, err
	}
	if w.member {
		w.assignment, err = parseSlotAssignment(reply)
	}
	return start, subscription, err
}

// Publish the accepted subscription only after validating its resume state.
func (w *Watch) useSubscription(cn *conn, subscription *watchSubscription) {
	w.conn, w.pushes, w.done = cn, subscription.pushes, subscription.done
}

func (w *Watch) describeOn(ctx context.Context, cn *conn) (*Schema, error) {
	const command = "DESCRIBE"
	statement := command + " " + w.table
	if err := checkLimits(cn.info, command, statement, nil); err != nil {
		return nil, err
	}
	reply, err := w.client.execOn(ctx, cn, command, statement, nil)
	if err != nil {
		return nil, err
	}
	return parseSchema(reply)
}

// resumeProjection resolves saved IDs in the epoch that assigned them. The
// server takes names in WATCH and has no epoch or schema guard for projections.
func (w *Watch) resumeProjection(ctx context.Context, cn *conn) (string, *Schema, error) {
	if w.columnNames == nil {
		return "", nil, nil
	}
	schema, err := w.describeOn(ctx, cn)
	if err != nil {
		return "", nil, err
	}
	if schema.Epoch == "" || schema.Epoch != w.columnEpoch {
		return "", nil, protocolErrorf("WATCH", "projected columns cannot be verified in table epoch %s; rebuild and reopen the watch", schema.Epoch)
	}
	projected, err := w.projectSchema(schema, schema.Epoch)
	if err != nil {
		return "", nil, err
	}
	names := make([]string, len(projected.Columns))
	for i, column := range projected.Columns {
		names[i] = column.Name
	}
	return " COLUMNS (" + strings.Join(names, ", ") + ")", projected, nil
}

// A schema change between resolving IDs and opening WATCH could bind a reused
// name to a different ID. Verify on the same endpoint before delivering pushes.
// For a position the table cannot continue from, such as one of a replaced
// table, WATCH repeats requested and then sends a resync. That resync must
// confirm the epoch before any other event.
func (w *Watch) verifyProjection(ctx context.Context, cn *conn, start Position, before *Schema, requested *Position) error {
	after, err := w.describe(ctx, cn)
	if err != nil {
		return err
	}
	w.resyncEpoch = ""
	if start.Epoch != before.Epoch {
		if requested == nil || start.Revision != requested.Revision || !strings.EqualFold(start.Epoch, requested.Epoch) {
			return projectionChanged()
		}
		w.resyncEpoch = before.Epoch
	}
	if before.Epoch == "" || before.Epoch != after.Epoch || before.Version != after.Version {
		return projectionChanged()
	}
	return nil
}

func projectionChanged() error {
	return protocolErrorf("WATCH", "table schema changed while opening its projected watch; reopen the watch")
}

func checkSlotResumeStart(start, requested Position) error {
	if start.Revision > requested.Revision {
		return protocolErrorf("WATCH", "slot starts at %s revision %d, ahead of requested %s revision %d; rebuild state",
			start.Epoch, start.Revision, requested.Epoch, requested.Revision)
	}
	return nil
}

// WATCH reports the minimum over the held partitions. After acquiring
// them, check the individual floors on the same endpoint before any ACK.
func (w *Watch) verifySlotStart(ctx context.Context, cn *conn, start Position, after *Position) error {
	if after != nil {
		if err := checkSlotResumeStart(start, *after); err != nil {
			return err
		}
	} else if len(w.client.opts.addresses) == 0 {
		return nil // No local position and no automatic reconnect.
	}
	if len(w.partitions) == 1 || (len(w.partitions) == 0 && !cn.info.Supports("slot_partitions") && w.partitionFloors == nil) {
		return nil
	}
	slots, err := watchMetadata(ctx, w, cn, func(ctx context.Context, c *Client) ([]Slot, error) {
		return c.SlotsWithPrefix(ctx, w.table, w.slot)
	})
	if err != nil {
		return err
	}
	for _, slot := range slots {
		if slot.Table != w.table || slot.Name != w.slot {
			continue
		}
		if slot.Lost || slot.Epoch != start.Epoch || len(slot.Partitions) == 0 ||
			(w.partitionFloors != nil && len(w.partitionFloors) != len(slot.Partitions)) {
			break
		}
		floors := make([]uint64, len(slot.Partitions))
		held := 0
		for i, part := range slot.Partitions {
			if len(w.partitions) != 0 && !slices.Contains(w.partitions, i) {
				continue
			}
			held++
			if after == nil {
				floors[i] = part.Acked
				continue
			}
			floor := after.Revision
			if w.partitionFloors != nil {
				floor = max(floor, w.partitionFloors[i])
			}
			if part.Acked > floor {
				return protocolErrorf("WATCH", "slot partition %d starts at revision %d, ahead of requested revision %d; rebuild state", i, part.Acked, floor)
			}
			floors[i] = floor
		}
		if len(w.partitions) != 0 && held != len(w.partitions) {
			break
		}
		w.partitionFloors = floors
		return nil
	}
	return protocolErrorf("WATCH", "cannot verify slot partitions for %s; rebuild state", w.slot)
}

func watchAfter(statement string, after *Position) string {
	if after == nil || after.Epoch == "" {
		return statement
	}
	return statement + " AFTER " + after.Epoch + " " + strconv.FormatUint(after.Revision, 10)
}

func (w *Watch) enableResume(prefix, areas, suffix, feature string, after *Position) {
	if len(w.client.opts.addresses) == 0 {
		return
	}
	w.resume = &watchResume{prefix: prefix, areas: areas, suffix: suffix, feature: feature}
	if w.catalog {
		w.resume.awaitingCatalog = after == nil
	} else if after != nil {
		w.resume.position = *after
	} else if w.slot == "" {
		w.resume.position = w.start
	}
	// Slots without AFTER may still owe the consumer a restore resync.
}

func (r *watchResume) advance(position Position) {
	if !r.stopped && (position.Epoch != r.position.Epoch || position.Revision > r.position.Revision) {
		r.position = position
	}
}

func (w *Watch) recordWatchPosition(event Event) {
	if w.catalog {
		if r := w.resume; r != nil {
			switch e := event.(type) {
			case *ResyncEvent:
				r.awaitingCatalog = true
			case *CatalogEvent:
				r.refreshCatalog = e.Marker == "incomplete" || (r.awaitingCatalog && !e.Whole)
				r.awaitingCatalog = false
			}
		}
		return
	}
	position := event.GetPosition()
	switch event.(type) {
	case *ChangeEvent, *ProgressEvent, *ChunksEvent:
		w.ackMu.Lock()
		if w.resume == nil || position.Epoch != w.resume.position.Epoch || position.Revision > w.resume.position.Revision {
			w.idleMoves = 0 // This connection delivers something new.
		}

		if position.Epoch == w.delivered.Epoch && position.Revision > w.delivered.Revision {
			w.delivered = position
		}
		if w.resume != nil {
			w.resume.advance(position)
		}
		w.ackMu.Unlock()
	case *SchemaEvent, *ReplicationSchemaEvent, *ReplicationEvent, *ReplicationCollectEvent, *ReplicationCompactEvent:
		// Slots can send schema metadata at the same position as a
		// still-undelivered commit.
		if w.resume != nil && w.slot == "" {
			w.ackMu.Lock()
			w.resume.advance(position)
			w.ackMu.Unlock()
		}
	case *ResyncEvent:
		if w.moves() {
			// The slot repeats the resync until a later revision is acknowledged.
			w.ackMu.Lock()
			w.acked = 0
			if w.resume != nil {
				w.resume.advance(position)
			}
			w.ackMu.Unlock()
			return
		}
		w.stopResume()
	}
}

func (w *Watch) stopResume() {
	if w.resume != nil {
		w.ackMu.Lock()
		w.resume.stopped = true
		w.ackMu.Unlock()
	}
}

func (w *Watch) canResume(err error) bool {
	if w.resume == nil || errors.Is(err, ErrClosed) {
		return false
	}
	w.ackMu.Lock()
	stopped := w.resume.stopped
	w.ackMu.Unlock()
	if stopped {
		return false
	}
	if isTransportFailure(err) {
		return true
	}
	var serverErr *Error
	if !errors.As(err, &serverErr) || serverErr.ServerCode != CodeInternal {
		return false
	}
	reason := serverErr.Metadata.Reason
	return reason == "watch_feed_failed" || (w.slot != "" && reason == "slot_watch_failed")
}

// Next holds nextGate here. controlGate keeps the socket swap ordered with
// ACK, WATCH AREA and Close, all of which use the current watch connection.
func (w *Watch) resumeWatch(ctx context.Context) error {
	resumeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(w.ackContext, cancel)
	defer stop()
	if w.moves() {
		defer w.beginSearch()()
	}
	select {
	case w.controlGate <- struct{}{}:
	case <-w.closing:
		return closedError("WATCH")
	case <-ctx.Done():
		return timeoutErrorf("WATCH", ctx.Err(), "%s", ctx.Err())
	}
	defer func() { <-w.controlGate }()

	w.ackMu.Lock()
	position := w.resume.position
	w.ackMu.Unlock()
	// An area reply can precede a resync if the server dropped buffered
	// old-area pushes. Until a delivered event reaches the transition, we
	// cannot replay the missing interval with just the new filter.
	if cut := w.resume.areaCut; cut.Epoch != "" && (position.Epoch != cut.Epoch || position.Revision < cut.Revision) {
		w.stopResume()
		return connectionErrorf("WATCH", w.conn.terminalError(), "watch disconnected before reaching its area change at revision %d; resume or rebuild state", cut.Revision)
	}
	attach := func(ctx context.Context) error { return w.reattach(ctx, position) }
	var err error
	if w.moves() {
		err = w.untilMoved(resumeCtx, attach)
	} else {
		err = attach(resumeCtx)
	}
	if err == nil {
		w.resume.areaCut = Position{}
	}
	select {
	case <-w.closing:
		return closedError("WATCH")
	default:
		return err
	}
}

func (w *Watch) reattach(ctx context.Context, position Position) (err error) {
	cn, err := w.client.connection(ctx)
	if err != nil {
		return err
	}
	if w.client.opts.group != nil && !w.moves() && cn.info.ReplicationGroup.Identity != w.conn.info.ReplicationGroup.Identity {
		_ = cn.shutdown(closedError("WATCH"))
		w.resume.failure = connectionErrorf("WATCH", nil, "group leader changed from %s (%s) to %s (%s); reopen the watch from the last processed position",
			w.conn.info.ReplicationGroup.MemberID, w.conn.info.ReplicationGroup.Identity, cn.info.ReplicationGroup.MemberID, cn.info.ReplicationGroup.Identity)
		return w.resume.failure
	}
	defer func() {
		if err != nil {
			if lost := cn.terminalError(); lost != nil && w.moves() {
				// A check fails for no other reason if the leader has gone.
				err = lost
			}
			_ = cn.shutdown(err)
			if errors.Is(err, ErrProtocol) && !(w.moves() && leaderLost(err)) {
				w.resume.failure = err
			}
		}
	}()
	columns, projected, err := w.resumeProjection(ctx, cn)
	if err != nil {
		return err
	}
	statement := w.resume.prefix + w.resume.areas + columns + w.resume.suffix
	after := position
	if w.moves() {
		// The new leader knows what was acknowledged. An ACK on its way to the
		// old one can be lost, so the changes after that come again.
		after = Position{}
	}
	start, subscription, err := w.attach(ctx, cn, watchAfter(statement, &after), w.resume.feature)
	if err != nil {
		return err
	}
	if w.slot != "" {
		if w.moves() && position.Epoch != "" && start.Epoch != position.Epoch {
			return protocolErrorf("WATCH", "slot %s belongs to another table now, epoch %s instead of %s; rebuild state and open a new watch", w.slot, start.Epoch, position.Epoch)
		}
		if position.Epoch == "" {
			// Reattach without AFTER so the server still reports a pending
			// slot restore resync. The original start bounds this attach.
			position = w.start
			if start.Epoch != position.Epoch {
				return protocolErrorf("WATCH", "slot epoch changed before a position was delivered; rebuild state")
			}
		}
		if err := w.verifySlotStart(ctx, cn, start, &position); err != nil {
			return err
		}
	}
	if projected != nil {
		after := &position
		if w.slot != "" {
			after = nil
		}
		if err := w.verifyProjection(ctx, cn, start, projected, after); err != nil {
			return err
		}
		w.cacheSchema(projected)
	}
	w.useSubscription(cn, subscription)
	if w.catalog {
		w.resume.catalogStart = start
		w.resume.awaitingCatalog = true
		w.resume.refreshCatalog = false
	}
	if w.moves() {
		w.moved = true
		w.attachedTo(start)
	} else if w.slot != "" {
		w.ackMu.Lock()
		if start.Epoch != w.delivered.Epoch {
			w.delivered = Position{Epoch: start.Epoch}
		}
		w.ackMu.Unlock()
	}
	return nil
}
