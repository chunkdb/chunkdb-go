package chunkdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// Describe runs [Client.Describe] on a leased client.
func (p *Pool) Describe(ctx context.Context, table string) (*Schema, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (*Schema, error) { return c.Describe(ctx, table) })
}

// Tables runs [Client.Tables] on a leased client.
func (p *Pool) Tables(ctx context.Context) ([]string, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) ([]string, error) { return c.Tables(ctx) })
}

// isStaleInvalidArgument reports INVALID_ARGUMENT, which a schema older than
// the table causes for a column it no longer has or a value of another size.
// A follower refusal is definitive. Other nonterminal INVALID_ARGUMENT replies
// can trigger a schema refresh and retry when the schema is newer.
func isStaleInvalidArgument(err error) bool {
	var typed *Error
	if !errors.As(err, &typed) || typed.ServerCode != CodeInvalidArgument {
		return false
	}
	reason, keyed := typed.ServerKeys["reason"]
	if groupRefusal(reason) {
		return false
	}
	switch reason {
	case followerReason, "no_index", "index_unavailable", "index_candidate_limit",
		"feature_disabled", ReasonIDReused, ReasonIDResultTooLarge, ReasonIncompatibleColumns,
		ReasonPositionGroup, ReasonPositionVersion, ReasonPositionUnknown, "position_invalid",
		ReasonRangeMoved, ReasonRangeNotHere, ReasonCrossRange, ReasonRangeRequired:
		return false
	default:
		return !terminalErrorReply(typed.Command, typed.ServerCode, reason, keyed)
	}
}

// isMalformed reports a reply that does not fit the schema it was decoded
// with.
func isMalformed(err error) bool {
	var typed *Error
	return errors.As(err, &typed) && typed.Kind == KindProtocol && typed.Phase == PhaseProtocol
}

// staleSchemaError marks a failure that a schema newer than the cached one
// may avoid.
type staleSchemaError struct {
	err error
	// local is set when the client found the mismatch without asking the
	// server; a schema fetched for this very call cannot be newer then.
	local bool
}

func (e *staleSchemaError) Error() string { return e.err.Error() }

func (e *staleSchemaError) Unwrap() error { return e.err }

func (c *Client) schemaOf(ctx context.Context, table string) (*Schema, bool, error) {
	if schema := c.cachedSchema(table, schemaConnection(ctx, c)); schema != nil {
		return schema, false, nil
	}
	schema, err := c.fetchSchema(ctx, table)
	return schema, true, err
}

func (c *Client) refetchSchema(ctx context.Context, table string, _ error) (*Schema, error) {
	return c.fetchSchema(ctx, table)
}

// A schema-dependent operation must finish before a mutation can replace
// the layout it used. Readers can pipeline together. Waiting for either side
// is cancellable because the other side may be waiting on the network.
type schemaGate struct {
	mu                      sync.Mutex
	readers, writersWaiting int
	writing                 bool
	changed                 chan struct{}
}

func (c *Client) schemaGate() *schemaGate {
	if c.pool != nil {
		return &c.pool.schemaOps
	}
	return &c.schemaOps
}

func (g *schemaGate) notify() {
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
}

func (g *schemaGate) enter(ctx context.Context, write bool) (func(), error) {
	g.mu.Lock()
	if write {
		g.writersWaiting++
	}
	for g.writing || (write && g.readers > 0) || (!write && g.writersWaiting > 0) {
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-changed:
			g.mu.Lock()
		case <-ctx.Done():
			if write {
				g.mu.Lock()
				g.writersWaiting--
				g.notify()
				g.mu.Unlock()
			}
			return nil, timeoutErrorf("", ctx.Err(), "%s", ctx.Err())
		}
	}
	if write {
		g.writersWaiting--
		g.writing = true
	} else {
		g.readers++
	}
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		if write {
			g.writing = false
		} else {
			g.readers--
		}
		if g.readers == 0 {
			g.notify()
		}
		g.mu.Unlock()
	}, nil
}

// The value records whether the operation holding the slot is a mutation.
type schemaSlotKey struct{ client *Client }

// Take a pipeline slot before the gate, in the same order as DDL. A
// transaction owns all slots already and enters only for each statement.
func reserveSchema(ctx context.Context, s session, command string, write bool) (context.Context, func(), error) {
	if tx, ok := connectedSession(s).(*Tx); ok {
		release, err := tx.client.schemaGate().enter(ctx, write)
		return ctx, release, err
	}
	c := connectedSession(s).(*Client)
	release, err := c.acquireSlot(ctx, command)
	if err != nil {
		return ctx, nil, err
	}
	unlock, err := c.schemaGate().enter(ctx, write)
	if err != nil {
		release()
		return ctx, nil, annotate(command, err)
	}
	ctx = context.WithValue(ctx, schemaSlotKey{c}, write)
	return ctx, func() {
		unlock()
		release()
	}, nil
}

// withSchema runs fn with the schema of table, fetching it when none is
// cached. When fn reports a stale schema, it fetches the schema again and runs
// fn once more. A read that a member could not serve runs again on another one.
func withSchema[T any](ctx context.Context, s session, table string, fn func(context.Context, *Schema) (T, error)) (T, error) {
	return repeatRead(ctx, s, func(ctx context.Context) (T, error) { return withMemberSchema(ctx, s, table, fn) })
}

func withMemberSchema[T any](ctx context.Context, s session, table string, fn func(context.Context, *Schema) (T, error)) (T, error) {
	ctx, release, err := reserveSchema(ctx, s, "DESCRIBE", false)
	if err != nil {
		var zero T
		return zero, err
	}
	defer release()
	ctx, err = pinSession(ctx, s)
	if err != nil {
		var zero T
		return zero, err
	}
	schema, fresh, err := s.schemaOf(ctx, table)
	if err != nil {
		var zero T
		return zero, err
	}
	value, err := fn(ctx, schema)
	if err == nil {
		return value, nil
	}
	var stale *staleSchemaError
	if !errors.As(err, &stale) {
		forgetSchemaOnFramingError(s, table, err)
		return value, err
	}
	if fresh && stale.local {
		return value, stale.err
	}
	used := schema
	if schema, err = s.refetchSchema(ctx, table, stale.err); err != nil {
		return value, err
	}
	// The same schema again would fail the same way.
	if schema.Epoch == used.Epoch && schema.Version == used.Version && schema.ID == used.ID && schema.DefinitionKey == used.DefinitionKey {
		return value, stale.err
	}
	value, err = fn(ctx, schema)
	if err != nil {
		if errors.As(err, &stale) {
			err = stale.err
		}
		forgetSchemaOnFramingError(s, table, err)
	}
	return value, err
}

// A closing framing error can come from a parameter encoded for a wider
// column. Refresh the cache on the next call, leaving this refusal visible.
func forgetSchemaOnFramingError(s session, table string, err error) {
	var reply *Error
	if !errors.As(err, &reply) || (reply.ServerCode != CodeProtocol && reply.ServerCode != CodeBadRequest) {
		return
	}
	reason, keyed := reply.ServerKeys["reason"]
	if terminalErrorReply(reply.Command, reply.ServerCode, reason, keyed) {
		s.forgetSchema(table)
	}
}

// Schema returns the client's cached schema of table ("" is the default
// table), asking the server with DESCRIBE when none is cached. The client
// refreshes a table's schema with [Client.Describe], after table changes
// through this client or its pool, and when a statement shows the cached
// schema is out of date. The result is a copy.
func (c *Client) Schema(ctx context.Context, table string) (*Schema, error) {
	name, err := c.tableName("DESCRIBE", table)
	if err != nil {
		return nil, err
	}
	schema, err := repeatRead(ctx, c, func(ctx context.Context) (*Schema, error) {
		ctx, err := c.pinSchemaConnection(ctx)
		if err != nil {
			return nil, err
		}
		if schema := c.cachedSchema(name, schemaConnection(ctx, c)); schema != nil {
			return schema, nil
		}
		return c.fetchSchema(ctx, name)
	})
	return schema.clone(), err
}

// Describe asks the server for table's schema ("" is the default table) and
// replaces the client's cached one with it. The result is a copy.
func (c *Client) Describe(ctx context.Context, table string) (*Schema, error) {
	name, err := c.tableName("DESCRIBE", table)
	if err != nil {
		return nil, err
	}
	schema, err := repeatRead(ctx, c, func(ctx context.Context) (*Schema, error) { return c.fetchSchema(ctx, name) })
	return schema.clone(), err
}

func (c *Client) fetchSchema(ctx context.Context, table string) (*Schema, error) {
	ctx, err := c.pinSchemaConnection(ctx)
	if err != nil {
		return nil, err
	}
	generation := c.beginSchemaFetch(table)
	reply, err := c.call(ctx, "DESCRIBE "+table, nil)
	return c.keepSchema(table, generation, reply, err, schemaConnection(ctx, c))
}

// resetSchemas invalidates outstanding DESCRIBEs as well as cached replies.
func (c *Client) resetSchemas(cn *conn) {
	c.schemaMu.Lock()
	defer c.schemaMu.Unlock()
	c.schemaConn = cn
	c.clearSchemasLocked()
}

func (c *Client) forgetAllSchemas() {
	c.schemaMu.Lock()
	defer c.schemaMu.Unlock()
	c.clearSchemasLocked()
}

func (c *Client) invalidateSchemas(tables []string) {
	invalidate := func(client *Client) {
		if len(tables) == 0 {
			client.forgetAllSchemas()
		} else {
			client.forgetSchema(tables...)
		}
	}
	if c.pool == nil {
		invalidate(c)
		return
	}
	c.pool.mu.Lock()
	defer c.pool.mu.Unlock()
	for client := range c.pool.clients {
		invalidate(client)
	}
}

func (c *Client) clearSchemasLocked() {
	clear(c.schemas)
	for table, state := range c.schemaFetches {
		state.generation++
		c.schemaFetches[table] = state
	}
}

// A generation stays live while any DESCRIBE for this table can still
// complete. Invalidation need not retain entries for absent tables.
type schemaFetchState struct {
	generation uint64
	active     int
}

func (c *Client) beginSchemaFetch(table string) uint64 {
	c.schemaMu.Lock()
	defer c.schemaMu.Unlock()
	if c.schemaFetches == nil {
		c.schemaFetches = make(map[string]schemaFetchState)
	}
	state := c.schemaFetches[table]
	state.active++
	c.schemaFetches[table] = state
	return state.generation
}

// keepSchema only publishes a DESCRIBE result from the current generation.
func (c *Client) keepSchema(table string, generation uint64, reply Reply, err error, source ...*conn) (*Schema, error) {
	missing := err != nil && IsCode(err, CodeNoTable)
	var schema *Schema
	if err == nil {
		schema, err = parseSchema(reply)
	}
	if err == nil && c.cluster != nil {
		c.cluster.describe(table, schema)
	}
	c.schemaMu.Lock()
	state := c.schemaFetches[table]
	if state.generation == generation && (c.schemaConn == nil || len(source) == 0 || c.schemaConn == source[0]) {
		if err == nil {
			c.schemas[table] = schema
		} else if missing {
			delete(c.schemas, table)
			state.generation++
		}
	}
	state.active--
	if state.active == 0 {
		delete(c.schemaFetches, table)
	} else {
		c.schemaFetches[table] = state
	}
	c.schemaMu.Unlock()
	return schema, err
}

func (c *Client) cachedSchema(table string, connection ...*conn) *Schema {
	c.schemaMu.Lock()
	defer c.schemaMu.Unlock()
	if c.schemaConn != nil && len(connection) != 0 && c.schemaConn != connection[0] {
		return nil
	}
	return c.schemas[table]
}

func (c *Client) forgetSchema(tables ...string) {
	c.schemaMu.Lock()
	defer c.schemaMu.Unlock()
	for _, table := range tables {
		delete(c.schemas, table)
		if state, ok := c.schemaFetches[table]; ok {
			state.generation++
			c.schemaFetches[table] = state
		}
	}
}

func columnNames(schema *Schema, indexes []int) []string {
	names := make([]string, len(indexes))
	for i, index := range indexes {
		names[i] = schema.Columns[index].Name
	}
	return names
}

// TableOptions are the options of a table. In a [TableSpec], a zero field
// takes the server's default.
type TableOptions struct {
	// DurabilityMode is "relaxed", "fsync-wal" or "fsync-checkpoint".
	DurabilityMode        string
	CheckpointUpdates     uint64
	CheckpointWalBytes    uint64
	WalGroupCommitUpdates uint64
	// CheckpointCompression is "none" or "zrle".
	CheckpointCompression string
	// VarMaxChunkBytes is the shared encoded variable-value budget for block and chunk columns, counting 12 bytes per stored value.
	VarMaxChunkBytes uint64
	// FeedBufferBytes is the table's in-memory change-feed byte budget.
	FeedBufferBytes uint64
	// SlotMaxBytes is the table's durable-slot retained byte budget.
	SlotMaxBytes uint64
	// MaxDiskBytes caps the bytes in table files; zero leaves it unset.
	MaxDiskBytes uint64
	// ExpireColumn names the u64 block column that holds expiry times.
	ExpireColumn string
}

// ColumnDef is a column of [TableSpec] or [Client.AddColumn].
type ColumnDef struct {
	Name string
	Type ColumnType
	// Null lets the column hold NULL.
	Null bool
	// Required makes a new block give the column a value.
	Required bool
	// Default is the value a new block takes when it does not give one; nil
	// means none. It takes the Go types [EncodeValue] lists.
	Default any
	// DefaultCommitTime stamps a non-null u64 block column on commit.
	// It excludes Default.
	DefaultCommitTime bool
	// Checks adds inline constraints in CREATE TABLE. An unnamed check uses
	// this column's name. Expressions are trusted CQL text.
	Checks []Check
}

// TableSpec describes a new table for [Client.CreateTable].
type TableSpec struct {
	Columns []ColumnDef
	// ChunkColumns describes one row of values attached to each chunk.
	ChunkColumns []ColumnDef
	// ChunkWidth and ChunkHeight are the blocks of a chunk; both zero
	// use the server default for a two-dimensional table.
	ChunkWidth  int
	ChunkHeight int
	// ChunkDepth selects three dimensions when positive; zero selects two.
	ChunkDepth int
	// LargeWidth and LargeHeight are the chunks of a large chunk (one file
	// group on disk); zero takes the server's default.
	LargeWidth  int
	LargeHeight int
	LargeDepth  int
	Options     TableOptions
	// FollowerEpoch creates a follower with this primary table epoch.
	FollowerEpoch string
	// Checks adds table-level constraints. Expressions are trusted CQL text.
	Checks []Check
}

// Conversion is how [Client.AlterColumnType] converts stored values that the
// new type cannot hold.
type Conversion int

const (
	// ConvertNone widens, or narrows after the server checked every stored
	// value; the first value that does not fit fails the statement.
	ConvertNone Conversion = iota
	// ConvertClamp converts numbers to the nearest value.
	ConvertClamp
	// ConvertDefault converts to the column's default.
	ConvertDefault
	// ConvertTruncate cuts text, bytes and bits.
	ConvertTruncate
)

// Tables lists the table names (SHOW TABLES).
func (c *Client) Tables(ctx context.Context) ([]string, error) {
	const command = "SHOW TABLES"
	reply, err := c.call(ctx, command, nil)
	if err != nil {
		return nil, err
	}
	if reply.Kind != ReplyArray {
		return nil, protocolErrorf(command, "expected an array, got a reply of kind %d", reply.Kind)
	}
	names := make([]string, 0, len(reply.Array))
	for _, item := range reply.Array {
		name, err := expectBulk(item, command)
		if err != nil {
			return nil, err
		}
		names = append(names, string(name))
	}
	return names, nil
}

// CreateTable creates table ("" is the default table). Its chunk and
// large-chunk sizes are fixed once it exists; its columns and options change
// with the ALTER methods. With [IfNotExists] an existing table of that name
// is left as it is, whatever its definition.
func (c *Client) CreateTable(ctx context.Context, table string, spec TableSpec, guard ...Guard) error {
	const command = "CREATE TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	clause, err := guardClause(command, IfNotExists, guard)
	if err != nil {
		return err
	}
	if len(spec.Columns) == 0 {
		return requestErrorf(command, "a table needs at least one column")
	}
	if spec.ChunkWidth < 0 || spec.ChunkHeight < 0 || (spec.ChunkWidth == 0) != (spec.ChunkHeight == 0) ||
		spec.ChunkDepth < 0 || (spec.ChunkWidth == 0 && spec.ChunkDepth != 0) {
		return requestErrorf(command, "the chunk size must be positive, got %dx%d", spec.ChunkWidth, spec.ChunkHeight)
	}
	if spec.LargeWidth < 0 || spec.LargeHeight < 0 || (spec.LargeWidth == 0) != (spec.LargeHeight == 0) {
		return requestErrorf(command, "the large-chunk size must be both zero or both positive, got %dx%d",
			spec.LargeWidth, spec.LargeHeight)
	}
	if spec.LargeDepth < 0 || (spec.ChunkDepth == 0 && spec.LargeDepth != 0) ||
		(spec.ChunkDepth > 0 && (spec.LargeWidth == 0) != (spec.LargeDepth == 0)) {
		return requestErrorf(command, "large-chunk dimensions must match the chunk dimensions")
	}
	definitions := make([]string, 0, len(spec.Columns))
	for _, column := range spec.Columns {
		definition, err := columnDefinition(column)
		if err != nil {
			return annotate(command, err)
		}
		for _, check := range column.Checks {
			text, err := checkDefinition(command, check)
			if err != nil {
				return err
			}
			definition += " " + text
		}
		definitions = append(definitions, definition)
	}
	statement := "CREATE TABLE" + clause + " " + name + " (" + strings.Join(definitions, ", ") + ")"
	if spec.ChunkWidth != 0 {
		statement += " CHUNK " + strconv.Itoa(spec.ChunkWidth) + " x " + strconv.Itoa(spec.ChunkHeight)
		if spec.ChunkDepth > 0 {
			statement += " x " + strconv.Itoa(spec.ChunkDepth)
		}
	}
	if spec.LargeWidth > 0 {
		statement += " LARGE " + strconv.Itoa(spec.LargeWidth) + " x " + strconv.Itoa(spec.LargeHeight)
		if spec.ChunkDepth > 0 {
			statement += " x " + strconv.Itoa(spec.LargeDepth)
		}
	}
	if len(spec.ChunkColumns) != 0 {
		metadata := make([]string, 0, len(spec.ChunkColumns))
		for _, column := range spec.ChunkColumns {
			if column.DefaultCommitTime {
				return requestErrorf(command, "chunk columns cannot use DEFAULT COMMIT_TIME")
			}
			if len(column.Checks) != 0 {
				return requestErrorf(command, "chunk columns cannot declare CHECK constraints")
			}
			definition, err := columnDefinition(column)
			if err != nil {
				return annotate(command, err)
			}
			metadata = append(metadata, definition)
		}
		statement += " CHUNK COLUMNS (" + strings.Join(metadata, ", ") + ")"
	}
	for _, check := range spec.Checks {
		text, err := checkDefinition(command, check)
		if err != nil {
			return err
		}
		statement += " " + text
	}
	options := optionAssignments(spec.Options)
	if spec.Options.ExpireColumn != "" {
		if err := checkNames(command, "expiry column", spec.Options.ExpireColumn); err != nil {
			return err
		}
	}
	if spec.FollowerEpoch != "" {
		if !wire.ValidEpoch(spec.FollowerEpoch) {
			return requestErrorf(command, "follower epoch must be 32 hex digits")
		}
		options = append(options, "follower = "+literal(spec.FollowerEpoch))
	}
	if len(options) > 0 {
		statement += " WITH " + strings.Join(options, ", ")
	}
	return c.tableStatement(ctx, name, statement)
}

// columnDefinition formats a column of CREATE TABLE or ADD COLUMN.
func columnDefinition(column ColumnDef) (string, error) {
	if err := checkNames("", "column", column.Name); err != nil {
		return "", err
	}
	if err := column.Type.validate(); err != nil {
		return "", err
	}
	definition := column.Name + " " + column.Type.String()
	if column.Null {
		definition += " NULL"
	}
	if column.Required {
		definition += " REQUIRED"
	}
	if column.DefaultCommitTime {
		if column.Default != nil || column.Null || column.Type.Kind != ColumnUnsigned || column.Type.Size != 64 {
			return "", requestErrorf("", "DEFAULT COMMIT_TIME requires a non-null u64 column without a literal default")
		}
		definition += " DEFAULT COMMIT_TIME"
	} else if column.Default != nil {
		value, err := normalize(column.Name, column.Type, column.Default)
		if err != nil {
			return "", err
		}
		definition += " DEFAULT " + literal(value)
	}
	return definition, nil
}

func optionAssignments(options TableOptions) []string {
	var out []string
	text := func(name, value string) {
		if value != "" {
			out = append(out, name+" = "+literal(value))
		}
	}
	number := func(name string, value uint64) {
		if value != 0 {
			out = append(out, name+" = "+strconv.FormatUint(value, 10))
		}
	}
	text("durability_mode", options.DurabilityMode)
	number("checkpoint_updates", options.CheckpointUpdates)
	number("checkpoint_wal_bytes", options.CheckpointWalBytes)
	number("wal_group_commit_updates", options.WalGroupCommitUpdates)
	text("checkpoint_compression", options.CheckpointCompression)
	number("var_max_chunk_bytes", options.VarMaxChunkBytes)
	number("feed_buffer_bytes", options.FeedBufferBytes)
	number("slot_max_bytes", options.SlotMaxBytes)
	number("max_disk_bytes", options.MaxDiskBytes)
	text("expire_column", options.ExpireColumn)
	return out
}

// AddColumn adds a column to table ("" is the default table). A REQUIRED
// column needs a default when the table has present blocks. Chunks written
// before take its default, or NULL. With [IfNotExists] an existing column of
// that name is left as it is.
func (c *Client) AddColumn(ctx context.Context, table string, column ColumnDef, guard ...Guard) error {
	const command = "ALTER TABLE"
	if len(column.Checks) != 0 {
		return requestErrorf(command, "use AddCheck to add constraints to an existing table")
	}
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	clause, err := guardClause(command, IfNotExists, guard)
	if err != nil {
		return err
	}
	definition, err := columnDefinition(column)
	if err != nil {
		return annotate(command, err)
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" ADD COLUMN"+clause+" "+definition)
}

// DropColumn drops a column of table ("" is the default table). The last
// fixed-width column cannot be dropped. With [IfExists] an absent column is
// not an error.
func (c *Client) DropColumn(ctx context.Context, table, column string, guard ...Guard) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	clause, err := guardClause(command, IfExists, guard)
	if err != nil {
		return err
	}
	if err := checkNames(command, "column", column); err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" DROP COLUMN"+clause+" "+column)
}

// RenameColumn renames a column of table ("" is the default table).
func (c *Client) RenameColumn(ctx context.Context, table, column, newName string) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	if err := checkNames(command, "column", column, newName); err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" RENAME COLUMN "+column+" TO "+newName)
}

// AlterColumnType changes the type of a column of table ("" is the default
// table) within its family (integers, floats, text, bytes, bits). A type that
// holds every value changes at once; for a narrower one, conversion says what
// happens to stored values that do not fit ([ConvertNone] fails on the first).
func (c *Client) AlterColumnType(ctx context.Context, table, column string, t ColumnType, conversion Conversion) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	if err := checkNames(command, "column", column); err != nil {
		return err
	}
	if err := t.validate(); err != nil {
		return annotate(command, err)
	}
	statement := "ALTER TABLE " + name + " ALTER COLUMN " + column + " TYPE " + t.String()
	switch conversion {
	case ConvertNone:
	case ConvertClamp:
		statement += " USING CLAMP"
	case ConvertDefault:
		statement += " USING DEFAULT"
	case ConvertTruncate:
		statement += " USING TRUNCATE"
	default:
		return requestErrorf(command, "unknown conversion %d", conversion)
	}
	return c.tableStatement(ctx, name, statement)
}

// SetTableOption sets one option of table ("" is the default table), by its
// name as [TableOptions] documents it (for example "durability_mode" or
// "var_max_chunk_bytes"). value is a string or a non-negative integer.
func (c *Client) SetTableOption(ctx context.Context, table, option string, value any) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	if err := checkNames(command, "option", option); err != nil {
		return err
	}
	var text string
	if reflect.ValueOf(value).Kind() == reflect.String {
		text = literal(reflect.ValueOf(value).String())
	} else if negative, magnitude, ok := integerOf(value); ok && !negative {
		text = strconv.FormatUint(magnitude, 10)
	} else {
		return requestErrorf(command, "option %s takes a string or a non-negative integer, got %T", option, value)
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" SET "+option+" = "+text)
}

// DropTable drops table ("" is the default table) and its data. With
// [IfExists] an absent table is not an error.
func (c *Client) DropTable(ctx context.Context, table string, guard ...Guard) error {
	name, err := c.tableName("DROP TABLE", table)
	if err != nil {
		return err
	}
	clause, err := guardClause("DROP TABLE", IfExists, guard)
	if err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "DROP TABLE"+clause+" "+name)
}

// tableStatement sends a statement that changes table and drops the cached
// schema of it, whatever the outcome.
func (c *Client) tableStatement(ctx context.Context, table, statement string, otherTables ...string) error {
	reply, err := c.schemaStatement(ctx, statement, nil, append([]string{table}, otherTables...)...)
	if err != nil {
		return err
	}
	return expectSimple(reply, routing.Command(statement), "OK")
}

// Column is one column of a [Schema].
type Column struct {
	// ID is the column's id, which text and bytes values in a chunk form
	// carry. It is never reused within a table.
	ID   uint32
	Name string
	Type ColumnType
	// Null reports whether the column holds NULL.
	Null bool
	// Required reports whether a new block must give the column a value.
	Required bool
	// Default is the value a new block takes when it gives none, in the Go
	// type of the column's values, or nil for none.
	Default any
	// DefaultCommitTime reports a server-stamped default.
	DefaultCommitTime bool
}

// Schema is a table as DESCRIBE reports it.
type Schema struct {
	Table string
	// Epoch identifies the table lifetime. Revision is its completed commit
	// frontier, or nil when a read-only open cannot establish that frontier.
	// A sharded table has both for each range only, so here they are empty.
	Epoch    string
	Revision *uint64
	// Map is the range map of a sharded table, see [Client.RangeMap]. It is
	// empty for every other table, as the next three fields are.
	Map string
	// ID identifies a sharded table in all groups of the cluster.
	ID string
	// Definition counts the changes of its definition, and DefinitionKey is
	// equal in groups that have the same one.
	Definition    uint64
	DefinitionKey string
	// Dims is the number of coordinate axes.
	Dims int
	// ChunkColumns describe rows attached to chunks.
	ChunkColumns []Column
	// Version is the schema version; every column change raises it.
	Version uint64
	// Columns are in schema order.
	Columns []Column
	// ChunkWidth, ChunkHeight and ChunkDepth are the blocks on each axis.
	// ChunkDepth is one for a two-dimensional table.
	ChunkWidth  int
	ChunkHeight int
	ChunkDepth  int
	// LargeWidth, LargeHeight and LargeDepth are the chunks on each axis.
	LargeWidth  int
	LargeHeight int
	LargeDepth  int
	Options     TableOptions
	// Follower reports whether the table receives writes through APPLY.
	Follower bool
	// Checks are the table's CHECK constraints; nil without any.
	Checks []Check
	// Indexes are the table's secondary indexes, or nil when omitted.
	Indexes []IndexDef
	// Fenced is the reason a fenced table is out of service until RECOVER
	// TABLE, nil for a table in service; its Revision is then nil.
	Fenced *string
}

// Column returns the column called name.
func (s *Schema) Column(name string) (Column, bool) {
	if i := s.columnIndex(name); i >= 0 {
		return s.Columns[i], true
	}
	return Column{}, false
}

func (s *Schema) columnIndex(name string) int {
	return slices.IndexFunc(s.Columns, func(c Column) bool { return c.Name == name })
}

// BlockCount is the blocks of one chunk.
func (s *Schema) BlockCount() int {
	depth := 1
	if s.Dims == 3 {
		depth = s.ChunkDepth
	}
	if s.ChunkWidth <= 0 || s.ChunkHeight <= 0 || depth <= 0 ||
		s.ChunkWidth > 4096 || s.ChunkHeight > 4096 || depth > 4096 {
		return 0
	}
	count := uint64(s.ChunkWidth) * uint64(s.ChunkHeight) * uint64(depth)
	if count > 1048576 {
		return 0
	}
	return int(count)
}

// Locate3D returns the chunk and local block coordinates, with floor
// division for negative coordinates of a three-dimensional table.
func (s *Schema) Locate3D(x, y, z int64) (cx, cy, cz int64, lx, ly, lz int) {
	cx, lx = floorDivMod(x, int64(s.ChunkWidth))
	cy, ly = floorDivMod(y, int64(s.ChunkHeight))
	cz, lz = floorDivMod(z, int64(s.ChunkDepth))
	return
}

// Locate returns the chunk holding block (x, y) and the block's local
// coordinates in it, as [Chunk.Index] takes them.
func (s *Schema) Locate(x, y int64) (cx, cy int64, lx, ly int) {
	cx, lx = floorDivMod(x, int64(s.ChunkWidth))
	cy, ly = floorDivMod(y, int64(s.ChunkHeight))
	return cx, cy, lx, ly
}

func floorDivMod(v, size int64) (int64, int) {
	q, r := v/size, v%size
	if r < 0 {
		q--
		r += size
	}
	return q, int(r)
}

func (s *Schema) clone() *Schema {
	if s == nil {
		return nil
	}
	out := *s
	if s.Revision != nil {
		revision := *s.Revision
		out.Revision = &revision
	}
	if s.Fenced != nil {
		reason := *s.Fenced
		out.Fenced = &reason
	}
	out.ChunkColumns = cloneColumns(s.ChunkColumns)
	out.Indexes = slices.Clone(s.Indexes)
	out.Columns = make([]Column, len(s.Columns))
	for i, column := range s.Columns {
		column.Default = cloneValue(column.Default)
		out.Columns[i] = column
	}
	return &out
}

func cloneColumns(columns []Column) []Column {
	out := slices.Clone(columns)
	for i := range out {
		out[i].Default = cloneValue(out[i].Default)
	}
	return out
}

func cloneValue(v any) any {
	switch value := v.(type) {
	case []byte:
		return bytes.Clone(value)
	case Bits:
		return Bits{N: value.N, Bytes: bytes.Clone(value.Bytes)}
	}
	return v
}

// parseSchema reads a DESCRIBE reply.
func parseSchema(reply Reply) (*Schema, error) {
	const command = "DESCRIBE"
	bad := func(what string) (*Schema, error) {
		return nil, protocolErrorf(command, "malformed DESCRIBE reply: %s", what)
	}
	if reply.Kind != ReplyMap {
		return bad("not a map")
	}
	schema := &Schema{Dims: 2}

	table, ok := reply.Lookup("table")
	if !ok || table.Kind != ReplyBulk {
		return bad("table")
	}
	schema.Table = string(table.Bulk)
	version, ok := reply.Lookup("version")
	if schema.Version, ok = version.Uint64(); !ok {
		return bad("version")
	}

	for _, key := range []string{"epoch", "revision", "map", "id", "definition", "definition_key", "dims", "chunk_columns", "checks", "indexes", "fenced"} {
		value, exists := reply.Lookup(key)
		if !exists {
			continue
		}
		switch key {
		case "epoch":
			// A sharded table has one for each range.
			if rangeMap, _ := reply.Lookup("map"); value.Kind == ReplyNull && rangeMap.Kind == ReplyBulk {
				break
			}
			if value.Kind != ReplyBulk || !wire.ValidEpoch(string(value.Bulk)) {
				return bad(key)
			}
			schema.Epoch = string(value.Bulk)
		case "map", "id", "definition_key":
			if value.Kind == ReplyNull {
				break
			}
			if value.Kind != ReplyBulk {
				return bad(key)
			}
			*map[string]*string{"map": &schema.Map, "id": &schema.ID, "definition_key": &schema.DefinitionKey}[key] = string(value.Bulk)
		case "definition":
			if value.Kind == ReplyNull {
				break
			}
			n, valid := value.Uint64()
			if !valid {
				return bad(key)
			}
			schema.Definition = n
		case "revision":
			if value.Kind == ReplyNull {
				break
			}
			n, valid := value.Uint64()
			if !valid {
				return bad(key)
			}
			schema.Revision = &n
		case "dims":
			n, valid := value.Int64()
			if !valid || (n != 2 && n != 3) {
				return bad(key)
			}
			schema.Dims = int(n)
		case "checks":
			if value.Kind != ReplyArray {
				return bad(key)
			}
			for _, entry := range value.Array {
				name, _ := entry.Lookup("name")
				expression, _ := entry.Lookup("expression")
				if name.Kind != ReplyBulk || expression.Kind != ReplyBulk {
					return bad(key)
				}
				schema.Checks = append(schema.Checks, Check{Name: string(name.Bulk), Expression: string(expression.Bulk)})
			}
		case "indexes":
			indexes, err := parseIndexes(value)
			if err != nil {
				return nil, err
			}
			schema.Indexes = indexes
		case "fenced":
			if value.Kind != ReplyBulk {
				return bad(key)
			}
			reason := string(value.Bulk)
			schema.Fenced = &reason
		case "chunk_columns":
			if value.Kind != ReplyArray {
				return bad(key)
			}
			for _, entry := range value.Array {
				column, err := parseColumn(entry)
				if err != nil {
					return nil, err
				}
				if column.DefaultCommitTime {
					return bad("chunk-column default")
				}
				schema.ChunkColumns = append(schema.ChunkColumns, column)
			}
		}
	}
	columns, ok := reply.Lookup("columns")
	if !ok || columns.Kind != ReplyArray || len(columns.Array) == 0 {
		return bad("columns")
	}
	for _, item := range columns.Array {
		column, err := parseColumn(item)
		if err != nil {
			return nil, err
		}
		schema.Columns = append(schema.Columns, column)
	}

	var err error
	if schema.ChunkWidth, schema.ChunkHeight, err = parsePair(reply, "chunk"); err != nil {
		return nil, err
	}
	if schema.LargeWidth, schema.LargeHeight, err = parsePair(reply, "large"); err != nil {
		return nil, err
	}
	schema.ChunkDepth, schema.LargeDepth = 1, 1
	if schema.Dims == 3 {
		for _, axis := range []struct {
			key         string
			destination *int
		}{{"chunk", &schema.ChunkDepth}, {"large", &schema.LargeDepth}} {
			axes, _ := reply.Lookup(axis.key)
			if len(axes.Array) < 3 {
				return bad(axis.key + " depth")
			}
			depth, valid := axes.Array[2].Int64()
			if !valid || depth <= 0 || depth > math.MaxInt32 {
				return bad(axis.key + " depth")
			}
			*axis.destination = int(depth)
		}
	}
	if schema.BlockCount() == 0 {
		return bad("chunk geometry")
	}
	for _, side := range []int{schema.LargeWidth, schema.LargeHeight, schema.LargeDepth} {
		if side <= 0 || side > 1000000 {
			return bad("large geometry")
		}
	}

	options, ok := reply.Lookup("options")
	if !ok || options.Kind != ReplyMap {
		return bad("options")
	}
	for _, entry := range options.Map {
		if entry.Key.Kind != ReplyBulk {
			return bad("option name")
		}
		value := entry.Value
		number, validNumber := value.Uint64()
		text := string(value.Bulk)
		switch string(entry.Key.Bulk) {
		case "durability_mode", "checkpoint_compression":
			if value.Kind != ReplyBulk {
				return bad("option value")
			}
		case "checkpoint_updates", "checkpoint_wal_bytes", "wal_group_commit_updates", "var_max_chunk_bytes", "feed_buffer_bytes", "slot_max_bytes", "max_disk_bytes":
			if !validNumber {
				return bad("option value")
			}
		}
		switch string(entry.Key.Bulk) {
		case "durability_mode":
			schema.Options.DurabilityMode = text
		case "checkpoint_compression":
			schema.Options.CheckpointCompression = text
		case "checkpoint_updates":
			schema.Options.CheckpointUpdates = number
		case "checkpoint_wal_bytes":
			schema.Options.CheckpointWalBytes = number
		case "wal_group_commit_updates":
			schema.Options.WalGroupCommitUpdates = number
		case "var_max_chunk_bytes":
			schema.Options.VarMaxChunkBytes = number
		case "feed_buffer_bytes":
			schema.Options.FeedBufferBytes = number
		case "slot_max_bytes":
			schema.Options.SlotMaxBytes = number
		case "max_disk_bytes":
			schema.Options.MaxDiskBytes = number
		case "expire_column":
			if value.Kind != ReplyBulk || !isName(text) {
				return bad("expiry column")
			}
			schema.Options.ExpireColumn = text
		case "follower":
			if value.Kind != ReplyBoolean || !value.Bool {
				return bad("follower")
			}
			schema.Follower = true
		}
	}
	return schema, nil
}

func parseColumn(item Reply) (Column, error) {
	bad := func(what string) (Column, error) {
		return Column{}, protocolErrorf("DESCRIBE", "malformed DESCRIBE column: %s", what)
	}
	if item.Kind != ReplyMap {
		return bad("not a map")
	}
	var column Column
	id, ok := item.Lookup("id")
	value, okID := id.Uint64()
	if !ok || !okID || value == 0 || value > math.MaxUint32 {
		return bad("id")
	}
	column.ID = uint32(value)
	name, ok := item.Lookup("name")
	if !ok || name.Kind != ReplyBulk {
		return bad("name")
	}
	column.Name = string(name.Bulk)
	typeName, ok := item.Lookup("type")
	if !ok || typeName.Kind != ReplyBulk || len(typeName.Bulk) == 0 {
		return bad("type")
	}
	t, err := ParseColumnType(string(typeName.Bulk))
	if err != nil {
		t = ColumnType{Kind: ColumnUnknown, RawType: string(typeName.Bulk)}
	}
	column.Type = t
	null, ok := item.Lookup("null")
	if !ok || null.Kind != ReplyBoolean {
		return bad("null")
	}
	column.Null = null.Bool
	required, ok := item.Lookup("required")
	if !ok || required.Kind != ReplyBoolean {
		return bad("required")
	}
	column.Required = required.Bool
	def, ok := item.Lookup("default")
	if !ok {
		return bad("default")
	}
	if t.Kind == ColumnUnsigned && def.Kind == ReplyBulk && string(def.Bulk) == "COMMIT_TIME" {
		if t.Size != 64 || column.Null {
			return bad("commit-time default")
		}
		column.DefaultCommitTime = true
	} else if column.Default, err = decodeValue(t, def); err != nil {
		return bad("default of " + column.Name)
	}
	return column, nil
}

func parsePair(reply Reply, key string) (int, int, error) {
	pair, ok := reply.Lookup(key)
	if !ok || pair.Kind != ReplyArray || len(pair.Array) < 2 {
		return 0, 0, protocolErrorf("DESCRIBE", "malformed DESCRIBE reply: %s", key)
	}
	width, okWidth := pair.Array[0].Int64()
	height, okHeight := pair.Array[1].Int64()
	if !okWidth || !okHeight || width <= 0 || height <= 0 || width > math.MaxInt32 || height > math.MaxInt32 {
		return 0, 0, protocolErrorf("DESCRIBE", "malformed DESCRIBE reply: %s", key)
	}
	return int(width), int(height), nil
}

// isName reports whether name is a CQL table, column or option name:
// [a-z_][a-z0-9_]*.
func isName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if c == '_' || (c >= 'a' && c <= 'z') || (i > 0 && c >= '0' && c <= '9') {
			continue
		}
		return false
	}
	return true
}

func checkNames(command, what string, names ...string) error {
	for _, name := range names {
		if !isName(name) {
			return requestErrorf(command, "invalid %s name %q: names are [a-z_][a-z0-9_]*", what, name)
		}
	}
	return nil
}

func (c *Client) schemaStatement(ctx context.Context, statement string, params [][]byte, tables ...string) (Reply, error) {
	return c.callStatement(ctx, statement, params, tables)
}

// tableStatementTargets reads the names needed for cache invalidation. The
// server still parses the statement. Quoted values are one token so an AS
// inside a backup path or a semicolon inside a migration value has no effect.
func tableStatementTargets(statement string) []string {
	verb := strings.ToUpper(routing.TakeToken(&statement))
	if verb != "MIGRATE" {
		return schemaTargets(verb, &statement)
	}
	routing.TakeToken(&statement) // Migration name.
	var tables []string
	for statement != "" {
		step := statement
		verb := strings.ToUpper(routing.TakeToken(&step))
		tables = append(tables, schemaTargets(verb, &step)...)
		for statement != "" && routing.TakeToken(&statement) != ";" {
		}
	}
	return tables
}

func schemaTargets(verb string, statement *string) []string {
	var object string
	switch verb {
	case "CREATE", "ALTER", "DROP", "RESTORE", "RECOVER", "PROMOTE":
		object = "TABLE"
	case "SWAP":
		object = "TABLES"
	default:
		return nil
	}
	token := routing.TakeToken(statement)
	index := (verb == "CREATE" || verb == "DROP") && strings.EqualFold(token, "INDEX")
	if !index && !strings.EqualFold(token, object) {
		return nil
	}
	table := routing.TakeToken(statement)
	if (verb == "CREATE" || verb == "DROP") && strings.EqualFold(table, "IF") {
		// The server reads IF as a guard only before NOT or EXISTS;
		// otherwise it is the name of the table or index.
		rest := *statement
		next := routing.TakeToken(&rest)
		if strings.EqualFold(next, "NOT") || strings.EqualFold(next, "EXISTS") {
			if (verb == "CREATE") != strings.EqualFold(next, "NOT") {
				return nil
			}
			if verb == "CREATE" && !strings.EqualFold(routing.TakeToken(&rest), "EXISTS") {
				return nil
			}
			*statement = rest
			table = routing.TakeToken(statement)
		}
	}
	if index {
		if !isName(table) || !strings.EqualFold(routing.TakeToken(statement), "ON") {
			return nil
		}
		table = routing.TakeToken(statement)
	}
	if !isName(table) {
		return nil
	}
	var second string
	switch verb {
	case "ALTER":
		if strings.EqualFold(routing.TakeToken(statement), "RENAME") && strings.EqualFold(routing.TakeToken(statement), "TO") {
			second = routing.TakeToken(statement)
		}
	case "SWAP":
		if routing.TakeToken(statement) == "," {
			second = routing.TakeToken(statement)
		}
	case "RESTORE":
		if strings.EqualFold(routing.TakeToken(statement), "FROM") && routing.TakeToken(statement) != "" && strings.EqualFold(routing.TakeToken(statement), "AS") {
			if target := routing.TakeToken(statement); isName(target) {
				return []string{target}
			}
		}
	}
	if isName(second) {
		return []string{table, second}
	}
	return []string{table}
}

// ChunkColumn returns a named column of the row attached to a chunk.
func (s *Schema) ChunkColumn(name string) (Column, bool) {
	for _, column := range s.ChunkColumns {
		if column.Name == name {
			return column, true
		}
	}
	return Column{}, false
}

// AddChunkColumn adds a field to the row attached to every chunk. With
// [IfNotExists] an existing field of that name is left as it is.
func (c *Client) AddChunkColumn(ctx context.Context, table string, column ColumnDef, guard ...Guard) error {
	if column.DefaultCommitTime {
		return requestErrorf("ALTER TABLE", "chunk columns cannot use DEFAULT COMMIT_TIME")
	}
	if len(column.Checks) != 0 {
		return requestErrorf("ALTER TABLE", "chunk columns cannot declare CHECK constraints")
	}
	name, err := c.tableName("ALTER TABLE", table)
	if err != nil {
		return err
	}
	clause, err := guardClause("ALTER TABLE", IfNotExists, guard)
	if err != nil {
		return err
	}
	definition, err := columnDefinition(column)
	if err != nil {
		return annotate("ALTER TABLE", err)
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" ADD CHUNK COLUMN"+clause+" "+definition)
}

// DropChunkColumn removes a chunk field and its values. With [IfExists] an
// absent field is not an error.
func (c *Client) DropChunkColumn(ctx context.Context, table, column string, guard ...Guard) error {
	name, err := c.tableName("ALTER TABLE", table)
	if err != nil {
		return err
	}
	clause, err := guardClause("ALTER TABLE", IfExists, guard)
	if err != nil {
		return err
	}
	if err := checkNames("ALTER TABLE", "column", column); err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" DROP CHUNK COLUMN"+clause+" "+column)
}

// RenameChunkColumn changes a chunk field's name while preserving its ID.
func (c *Client) RenameChunkColumn(ctx context.Context, table, oldName, newName string) error {
	name, err := c.tableName("ALTER TABLE", table)
	if err != nil {
		return err
	}
	if err := checkNames("ALTER TABLE", "column", oldName, newName); err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" RENAME CHUNK COLUMN "+oldName+" TO "+newName)
}

// AddChunkColumn runs Client.AddChunkColumn on a leased client.
func (p *Pool) AddChunkColumn(ctx context.Context, table string, column ColumnDef, guard ...Guard) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.AddChunkColumn(ctx, table, column, guard...) })
}

// DropChunkColumn runs Client.DropChunkColumn on a leased client.
func (p *Pool) DropChunkColumn(ctx context.Context, table, column string, guard ...Guard) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.DropChunkColumn(ctx, table, column, guard...) })
}

// RenameChunkColumn runs Client.RenameChunkColumn on a leased client.
func (p *Pool) RenameChunkColumn(ctx context.Context, table, oldName, newName string) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.RenameChunkColumn(ctx, table, oldName, newName) })
}

// Check is a CHECK constraint of a table: a condition over a block's columns
// and position that no present block may make false; NULL passes.
type Check struct {
	Name, Expression string
}

func (c *Client) alterColumn(ctx context.Context, table, column, clause string) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	if err := checkNames(command, "column", column); err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" ALTER COLUMN "+column+" "+clause)
}

// SetColumnDefault sets the default of a column of table ("" is the default
// table), the value a new block takes when a write gives none. The value is
// checked against the column type of the client's cached schema.
func (c *Client) SetColumnDefault(ctx context.Context, table, column string, value any) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	if value == nil {
		return requestErrorf(command, "a default needs a value; DropColumnDefault removes it")
	}
	ctx, release, err := reserveSchema(ctx, c, command, true)
	if err != nil {
		return err
	}
	defer release()
	apply := func() (Reply, error) {
		ctx, err := c.pinConnection(ctx, false)
		if err != nil {
			return Reply{}, err
		}
		schema, err := c.Schema(ctx, name)
		if err != nil {
			return Reply{}, err
		}
		target, ok := schema.Column(column)
		if !ok {
			return Reply{}, requestErrorf(command, "table %s has no column %s", name, column)
		}
		normalized, err := normalize(column, target.Type, value)
		if err != nil {
			return Reply{}, err
		}
		return Reply{}, c.alterColumn(ctx, name, column, "SET DEFAULT "+literal(normalized))
	}
	if c.opts.group != nil && schemaConnection(ctx, c) == nil {
		_, err = c.followLeader(ctx, apply)
	} else {
		_, err = apply()
	}
	return err
}

// SetColumnDefaultCommitTime stamps a non-null u64 block column when a
// commit creates a block or changes another value in it.
func (c *Client) SetColumnDefaultCommitTime(ctx context.Context, table, column string) error {
	return c.alterColumn(ctx, table, column, "SET DEFAULT COMMIT_TIME")
}

// SetExpiryColumn sets the u64 block column used for expiry in Unix milliseconds.
// An empty column disables expiry.
func (c *Client) SetExpiryColumn(ctx context.Context, table, column string) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	value := "NULL"
	if column != "" {
		if err := checkNames(command, "expiry column", column); err != nil {
			return err
		}
		value = literal(column)
	}
	return c.tableStatement(ctx, name, command+" "+name+" SET expire_column = "+value)
}

// SetMaxDiskBytes caps the space used by the table's files. Zero removes the cap.
func (c *Client) SetMaxDiskBytes(ctx context.Context, table string, limit uint64) error {
	return c.SetTableOption(ctx, table, "max_disk_bytes", limit)
}

// DropColumnDefault removes the default of a column.
func (c *Client) DropColumnDefault(ctx context.Context, table, column string) error {
	return c.alterColumn(ctx, table, column, "DROP DEFAULT")
}

// SetColumnNull lets a column hold NULL (SET NULL), or no longer (DROP NULL,
// refused while a present block holds NULL in it).
func (c *Client) SetColumnNull(ctx context.Context, table, column string, null bool) error {
	if null {
		return c.alterColumn(ctx, table, column, "SET NULL")
	}
	return c.alterColumn(ctx, table, column, "DROP NULL")
}

// SetColumnRequired makes every write of a new block give the column (SET
// REQUIRED), or no longer (DROP REQUIRED).
func (c *Client) SetColumnRequired(ctx context.Context, table, column string, required bool) error {
	if required {
		return c.alterColumn(ctx, table, column, "SET REQUIRED")
	}
	return c.alterColumn(ctx, table, column, "DROP REQUIRED")
}

// AddCheck adds a CHECK constraint (ALTER TABLE ... ADD CHECK) to table, named
// name or by the server when name is empty. It is refused when a present
// block makes the condition false; later writes that would are refused with
// [CodeCheckFailed]. The condition is CQL text sent as it is, not a
// parameter: never build it from untrusted input.
func (c *Client) AddCheck(ctx context.Context, table, name, condition string) error {
	const command = "ALTER TABLE"
	tableName, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	check, err := checkDefinition(command, Check{Name: name, Expression: condition})
	if err != nil {
		return err
	}
	return c.tableStatement(ctx, tableName, command+" "+tableName+" ADD "+check)
}

func checkDefinition(command string, check Check) (string, error) {
	if strings.TrimSpace(check.Expression) == "" {
		return "", requestErrorf(command, "a CHECK needs a condition")
	}
	name := ""
	if check.Name != "" {
		if err := checkNames(command, "check", check.Name); err != nil {
			return "", err
		}
		name = check.Name + " "
	}
	return "CHECK " + name + "(" + check.Expression + ")", nil
}

// DropCheck drops a CHECK constraint by name; with ifExists an absent one is
// no error.
func (c *Client) DropCheck(ctx context.Context, table, name string, ifExists bool) error {
	const command = "ALTER TABLE"
	tableName, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	if err := checkNames(command, "check", name); err != nil {
		return err
	}
	statement := "ALTER TABLE " + tableName + " DROP CHECK "
	if ifExists {
		statement += "IF EXISTS "
	}
	return c.tableStatement(ctx, tableName, statement+name)
}

// RenameTable renames table (ALTER TABLE ... RENAME TO). Its specific grants
// move to the new name; it needs ADMIN on the table and on the new name.
func (c *Client) RenameTable(ctx context.Context, table, newName string) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	if err := checkNames(command, "table", newName); err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" RENAME TO "+newName, newName)
}

// SetColumnDefault runs [Client.SetColumnDefault] on a leased client.
func (p *Pool) SetColumnDefault(ctx context.Context, table, column string, value any) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.SetColumnDefault(ctx, table, column, value) })
}

// DropColumnDefault runs [Client.DropColumnDefault] on a leased client.
func (p *Pool) DropColumnDefault(ctx context.Context, table, column string) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.DropColumnDefault(ctx, table, column) })
}

// SetColumnNull runs [Client.SetColumnNull] on a leased client.
func (p *Pool) SetColumnNull(ctx context.Context, table, column string, null bool) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.SetColumnNull(ctx, table, column, null) })
}

// SetColumnRequired runs [Client.SetColumnRequired] on a leased client.
func (p *Pool) SetColumnRequired(ctx context.Context, table, column string, required bool) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error {
		return c.SetColumnRequired(ctx, table, column, required)
	})
}

// AddCheck runs [Client.AddCheck] on a leased client.
func (p *Pool) AddCheck(ctx context.Context, table, name, condition string) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.AddCheck(ctx, table, name, condition) })
}

// DropCheck runs [Client.DropCheck] on a leased client.
func (p *Pool) DropCheck(ctx context.Context, table, name string, ifExists bool) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.DropCheck(ctx, table, name, ifExists) })
}

// RenameTable runs [Client.RenameTable] on a leased client.
func (p *Pool) RenameTable(ctx context.Context, table, newName string) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.RenameTable(ctx, table, newName) })
}

// SetColumnDefaultCommitTime runs [Client.SetColumnDefaultCommitTime] on a leased client.
func (p *Pool) SetColumnDefaultCommitTime(ctx context.Context, table, column string) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error {
		return c.SetColumnDefaultCommitTime(ctx, table, column)
	})
}

// SetExpiryColumn runs [Client.SetExpiryColumn] on a leased client.
func (p *Pool) SetExpiryColumn(ctx context.Context, table, column string) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error {
		return c.SetExpiryColumn(ctx, table, column)
	})
}

// SetMaxDiskBytes runs [Client.SetMaxDiskBytes] on a leased client.
func (p *Pool) SetMaxDiskBytes(ctx context.Context, table string, limit uint64) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error {
		return c.SetMaxDiskBytes(ctx, table, limit)
	})
}

// Guard is the optional existence clause of a create, add or drop helper.
// [IfNotExists] skips an object that already exists, and [IfExists] one that
// is absent; the server answers OK either way, still checks rights, and does
// not compare definitions.
type Guard string

const (
	// IfNotExists is the guard of CreateTable, AddColumn, AddChunkColumn and
	// CreateUser.
	IfNotExists Guard = "IF NOT EXISTS"
	// IfExists is the guard of DropTable, DropColumn, DropChunkColumn,
	// DropUser and DropSlot.
	IfExists Guard = "IF EXISTS"
)

// guardClause returns " IF NOT EXISTS" or " IF EXISTS" when guards holds the
// one guard the statement takes, and "" when it holds none.
func guardClause(command string, want Guard, guards []Guard) (string, error) {
	switch {
	case len(guards) == 0:
		return "", nil
	case len(guards) == 1 && guards[0] == want:
		return " " + string(want), nil
	}
	return "", requestErrorf(command, "%s takes no guard but %s, once", command, want)
}

// IndexDef is a secondary index in a table's DESCRIBE or catalog data.
type IndexDef struct {
	Name, Column string
	// Prefix is zero when the server reports NULL (a full-column index).
	Prefix uint64
	State  string
	// ChunksDone and ChunksTotal report progress for a building index.
	// Both are zero when DESCRIBE omits progress.
	ChunksDone, ChunksTotal uint64
}

// IndexOptions selects a secondary index key. Prefix zero uses the full
// fixed-width value. Text and bytes require a prefix of 1 to 256 bytes.
type IndexOptions struct{ Prefix uint64 }

// CreateIndex builds a secondary index on one fixed-width block column.
// It requires ADMIN on the table and activation of secondary_indexes.
// An empty table uses the default table. [IfNotExists] accepts an existing name.
func (c *Client) CreateIndex(ctx context.Context, table, index, column string, guard ...Guard) error {
	return c.CreateIndexWithOptions(ctx, table, index, column, IndexOptions{}, guard...)
}

// CreateIndexWithOptions builds a secondary index with an optional byte prefix.
func (c *Client) CreateIndexWithOptions(ctx context.Context, table, index, column string, opts IndexOptions, guard ...Guard) error {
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
	if opts.Prefix > 256 {
		return requestErrorf(command, "index prefix exceeds 256 bytes")
	}
	if opts.Prefix != 0 {
		column += " PREFIX " + strconv.FormatUint(opts.Prefix, 10)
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
		done, hasDone := entry.Lookup("chunks_done")
		total, hasTotal := entry.Lookup("chunks_total")
		if hasDone || hasTotal {
			completed, completeOK := done.Uint64()
			estimated, estimateOK := total.Uint64()
			if !completeOK || !estimateOK {
				return nil, protocolErrorf(command, "invalid index build progress")
			}
			index.ChunksDone, index.ChunksTotal = completed, estimated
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

// CreateIndexWithOptions runs [Client.CreateIndexWithOptions] on a leased client.
func (p *Pool) CreateIndexWithOptions(ctx context.Context, table, index, column string, opts IndexOptions, guard ...Guard) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error {
		return c.CreateIndexWithOptions(ctx, table, index, column, opts, guard...)
	})
}

// DropIndex runs [Client.DropIndex] on a leased client.
func (p *Pool) DropIndex(ctx context.Context, table, index string, guard ...Guard) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error {
		return c.DropIndex(ctx, table, index, guard...)
	})
}

// Migration is one named schema or rights change. Name is [a-z_][a-z0-9_]*, at most
// 63 bytes. Statement is CQL without parameters. Use [Client.MigrateUnit]
// to assemble multiple steps under one name.
type Migration struct {
	Name, Statement string
}

// MigrationResult reports a completed step. Status is "applied" or "skipped".
type MigrationResult struct {
	Name, Status string
}

// MigrationError identifies the first failed step of Migrate. Index is zero
// based. Err preserves the underlying server, validation, or transport error
// for errors.Is and errors.As. Earlier results are returned alongside it.
type MigrationError struct {
	Index int
	Name  string
	Err   error
}

func (e *MigrationError) Error() string {
	return fmt.Sprintf("chunkdb: migration %d %q: %v", e.Index+1, e.Name, e.Err)
}

func (e *MigrationError) Unwrap() error { return e.Err }

// Migrate runs steps in order and stops at the first error.
// Repeat the same list at startup; completed names with unchanged text are skipped.
// Changed text returns MIGRATION_MISMATCH; leading and trailing spaces and tabs are trimmed.
// Interior spacing and case remain significant.
//
// Each step is independently durable; earlier successes remain after later failures.
// Retry identical names and text after transport failure because the outcome can be unknown.
// Recovery-required errors need a server restart first.
//
// Inner statements require their normal rights.
// Migrations require one read-write server process and cannot run inside a transaction.
func (c *Client) Migrate(ctx context.Context, steps []Migration) ([]MigrationResult, error) {
	results := make([]MigrationResult, 0, len(steps))
	for i, step := range steps {
		status, err := c.migrateStep(ctx, step)
		if err != nil {
			return results, &MigrationError{Index: i, Name: step.Name, Err: err}
		}
		results = append(results, MigrationResult{Name: step.Name, Status: status})
	}
	return results, nil
}

// MigrateUnit applies up to 64 CQL statements as one named and durable
// migration. Each step must target the same table or grant target and follow
// the server's migration rules. Retry with the same steps in the same order.
func (c *Client) MigrateUnit(ctx context.Context, name string, statements ...string) (MigrationResult, error) {
	if len(statements) == 0 || len(statements) > 64 {
		return MigrationResult{}, requestErrorf("MIGRATE", "a unit needs 1 to 64 statements")
	}
	steps := make([]string, len(statements))
	for i, statement := range statements {
		steps[i] = strings.Trim(statement, " 	")
		if steps[i] == "" || strings.ContainsAny(steps[i], "\r\n\x00") {
			return MigrationResult{}, requestErrorf("MIGRATE", "statement %d must be a nonempty single line without NUL", i+1)
		}
	}
	status, err := c.migrateStep(ctx, Migration{Name: name, Statement: strings.Join(steps, "; ")})
	if err != nil {
		return MigrationResult{}, err
	}
	return MigrationResult{Name: name, Status: status}, nil
}

// MigrateUnit runs [Client.MigrateUnit] on a leased client.
func (p *Pool) MigrateUnit(ctx context.Context, name string, statements ...string) (MigrationResult, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (MigrationResult, error) {
		return c.MigrateUnit(ctx, name, statements...)
	})
}

func (c *Client) migrateStep(ctx context.Context, step Migration) (string, error) {
	const command = "MIGRATE"
	if len(step.Name) > 63 {
		return "", requestErrorf(command, "migration name exceeds 63 bytes")
	}
	if err := checkNames(command, "migration", step.Name); err != nil {
		return "", err
	}
	statement := strings.Trim(step.Statement, " \t")
	if statement == "" || strings.ContainsAny(statement, "\r\n\x00") {
		return "", requestErrorf(command, "migration statement must be a nonempty single line without NUL")
	}
	reply, err := c.Do(ctx, "MIGRATE '"+step.Name+"' "+statement)
	if err != nil {
		return "", err
	}
	if reply.Kind != ReplySimple || (reply.Text != "applied" && reply.Text != "skipped") {
		return "", protocolErrorf(command, "expected applied or skipped simple string")
	}
	return reply.Text, nil
}

// Migrate runs Client.Migrate on one leased client for the whole list.
func (p *Pool) Migrate(ctx context.Context, steps []Migration) ([]MigrationResult, error) {
	if len(steps) == 0 {
		return []MigrationResult{}, nil
	}
	results, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) ([]MigrationResult, error) {
		return c.Migrate(ctx, steps)
	})
	if err != nil && results == nil {
		return results, &MigrationError{Index: 0, Name: steps[0].Name, Err: err}
	}
	return results, err
}

// SwapTables exchanges the names of two tables in one atomic step. It
// requires ADMIN on both tables.
func (c *Client) SwapTables(ctx context.Context, first, second string) error {
	const command = "SWAP TABLES"
	if err := checkNames(command, "table", first, second); err != nil {
		return err
	}
	return c.tableStatement(ctx, first, command+" "+first+", "+second, second)
}

// MigrationRecord is one applied migration of SHOW MIGRATIONS.
type MigrationRecord struct {
	Name string
	// AppliedMS is the application time in Unix milliseconds.
	AppliedMS uint64
	// User is the applying user; empty when you lack MANAGES USERS.
	User      string
	Statement string
	// Outcome is "applied" when reported by the server.
	Outcome string
	// Steps holds the ordered statement text, including for a one-step unit.
	// It is nil if the server omits it or cannot parse an older record.
	Steps []string
}

func parseMigrations(reply Reply) ([]MigrationRecord, error) {
	const command = "SHOW MIGRATIONS"
	if reply.Kind != ReplyArray {
		return nil, protocolErrorf(command, "expected an array")
	}
	records := make([]MigrationRecord, 0, len(reply.Array))
	for _, item := range reply.Array {
		fields, err := replyFields(command, item)
		if err != nil {
			return nil, err
		}
		var record MigrationRecord
		if record.Name, err = fieldText(command, fields, "name"); err != nil {
			return nil, err
		}
		if record.AppliedMS, err = fieldUint64(command, fields, "applied_ms"); err != nil {
			return nil, err
		}
		if user := fields["user"]; user.Kind != ReplyNull {
			if record.User, err = fieldText(command, fields, "user"); err != nil {
				return nil, err
			}
		}
		if record.Statement, err = fieldText(command, fields, "statement"); err != nil {
			return nil, err
		}
		if _, exists := fields["outcome"]; exists {
			if record.Outcome, err = fieldText(command, fields, "outcome"); err != nil {
				return nil, err
			}
		}
		if steps, exists := fields["steps"]; exists && steps.Kind != ReplyNull {
			if steps.Kind != ReplyArray {
				return nil, protocolErrorf(command, "invalid steps")
			}
			record.Steps = make([]string, 0, len(steps.Array))
			for _, step := range steps.Array {
				if step.Kind != ReplyBulk {
					return nil, protocolErrorf(command, "invalid step")
				}
				record.Steps = append(record.Steps, string(step.Bulk))
			}
		}
		records = append(records, record)
	}
	return records, nil
}

// Migrations lists applied migrations within your rights, in applied order.
func (c *Client) Migrations(ctx context.Context) ([]MigrationRecord, error) {
	reply, err := c.call(ctx, "SHOW MIGRATIONS", nil)
	if err != nil {
		return nil, err
	}
	return parseMigrations(reply)
}

// SwapTables runs [Client.SwapTables] on a leased client.
func (p *Pool) SwapTables(ctx context.Context, first, second string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.SwapTables(ctx, first, second)
	})
	return err
}

// Migrations runs [Client.Migrations] on a leased client.
func (p *Pool) Migrations(ctx context.Context) ([]MigrationRecord, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) ([]MigrationRecord, error) { return c.Migrations(ctx) })
}
