package chunkdb

import (
	"context"
	"errors"
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// WriteOption configures a write.
type WriteOption func(*writeOptions)

type writeOptions struct {
	ifVersion *uint64
	ifAbsent  bool
	condition *string
	args      []Arg
	publish   *Message
	tag       []byte
}

// IfVersion makes a write conditional: it applies only while the chunk is
// still at version, and fails with a [*VersionMismatchError] otherwise. The
// version belongs to the whole chunk, so a block write also fails when
// another block of the chunk changed.
// Use a direct, single-address client for this numeric condition.
func IfVersion(version uint64) WriteOption {
	return func(o *writeOptions) { o.ifVersion = &version }
}

// IfAbsent applies a chunk write only when no populated chunk exists.
// Tombstones count as absent, while metadata-only populated chunks remain present.
// It cannot be combined with IfVersion or used for block writes.
func IfAbsent() WriteOption { return func(o *writeOptions) { o.ifAbsent = true } }

func resolveWriteOptions(opts []WriteOption) writeOptions {
	var resolved writeOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&resolved)
		}
	}
	return resolved
}

// Do sends one CQL statement with encoded parameters and returns its decoded reply.
// Use [EncodeValue] for parameters; nil means NULL.
// Statements containing CR or LF are rejected before sending.
// Server rejections return [Error] or a specialized permission, version, schema, or conflict error.
//
// BACKUP TO paths refer to the server's filesystem. Use [Client.BackupStream]
// for BACKUP STREAM.
// Table statements invalidate the affected cached schemas, including renames,
// swaps, restores and table changes inside MIGRATE.
func (c *Client) Do(ctx context.Context, statement string, params ...[]byte) (Reply, error) {
	return c.schemaStatement(ctx, statement, params, tableStatementTargets(statement)...)
}

// call runs one statement: it reserves a pipeline slot, sends the statement
// with its parameters, and returns the reply.
func (c *Client) call(ctx context.Context, statement string, params [][]byte, options ...areaReplyOptions) (Reply, error) {
	command := commandOf(statement)
	if len(c.opts.addresses) != 0 {
		if err := checkRoutedStatement(command, statement); err != nil {
			return Reply{}, err
		}
	}
	release, err := c.acquireSlot(ctx, command)
	if err != nil {
		return Reply{}, err
	}
	defer release()
	return c.exec(ctx, command, statement, params, options...)
}

// commandOf names a statement for errors: its verb, and the object for verbs
// that take one ("SET BLOCK").
func commandOf(statement string) string {
	fields := strings.Fields(strings.ToUpper(statement))
	if len(fields) == 0 {
		return ""
	}
	switch fields[0] {
	case "GET", "SET", "DELETE", "CREATE", "ALTER", "DROP", "SHOW", "FLUSH", "SCAN", "CHECK", "PROMOTE":
		if len(fields) > 1 {
			return fields[0] + " " + fields[1]
		}
	}
	return fields[0]
}

// annotate names the command in a client-side error that has none.
func annotate(command string, err error) error {
	if typed, ok := err.(*Error); ok && typed.Command == "" {
		named := *typed
		named.Command = command
		return &named
	}
	return err
}

// tableName resolves a table argument: "" is the default table.
func (c *Client) tableName(command, table string) (string, error) {
	table, err := resolveTableName(command, table, c.opts.table)
	if err != nil {
		return "", err
	}
	if len(c.opts.addresses) != 0 && table != c.opts.table {
		return "", requestErrorf(command, "this address list resolves the primary for table %s; use a client configured for %s", c.opts.table, table)
	}
	return table, nil
}

func resolveTableName(command, table, defaultTable string) (string, error) {
	if table == "" {
		table = defaultTable
	}
	if table == "" {
		return "", requestErrorf(command, "select a table explicitly or through Options.Table or the URI path")
	}
	if err := checkNames(command, "table", table); err != nil {
		return "", err
	}
	return table, nil
}

func writeClause(command string, opts []WriteOption, chunk bool) (blockClause, error) {
	options := resolveWriteOptions(opts)
	if err := validateWriteMetadata(command, options); err != nil {
		return blockClause{}, err
	}
	text, err := writeConditionClause(command, options, chunk)
	return blockClause{text: text, publish: options.publish, tag: options.tag}, err
}

func writeConditionClause(command string, options writeOptions, chunk bool) (string, error) {
	if chunk && (options.condition != nil || len(options.args) > 0) {
		return "", requestErrorf(command, "an IF condition and parameters need a block write")
	}
	if options.ifAbsent {
		if !chunk || options.ifVersion != nil {
			return "", requestErrorf(command, "IF ABSENT needs a chunk write without IF VERSION")
		}
		return " IF ABSENT", nil
	}
	if options.ifVersion != nil {
		return " IF VERSION " + strconv.FormatUint(*options.ifVersion, 10), nil
	}
	return "", nil
}

func coordinatePoint(x, y int64, z ...int64) string {
	point := coord(x) + " " + coord(y)
	for _, axis := range z {
		point += " " + coord(axis)
	}
	return point
}

func columnsClause(names []string) string {
	if len(names) == 0 {
		return ""
	}
	return " COLUMNS " + strings.Join(names, ", ")
}

func coord(v int64) string { return strconv.FormatInt(v, 10) }

// versionOf reads the chunk version a write answers.
func versionOf(reply Reply, command string) (uint64, error) {
	version, ok := reply.Uint64()
	if !ok {
		return 0, protocolErrorf(command, "expected a chunk version, got a reply of kind %d", reply.Kind)
	}
	return version, nil
}

func expectSimple(reply Reply, command, want string) error {
	if reply.Kind != ReplySimple || reply.Text != want {
		return protocolErrorf(command, "expected +%s, got a reply of kind %d %q", want, reply.Kind, reply.Text)
	}
	return nil
}

func expectBulk(reply Reply, command string) ([]byte, error) {
	if reply.Kind != ReplyBulk {
		return nil, protocolErrorf(command, "expected a bulk string, got a reply of kind %d", reply.Kind)
	}
	return reply.Bulk, nil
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
	switch reason {
	case followerReason, "no_index", "index_unavailable", "index_candidate_limit":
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

// session runs the block, chunk and area statements and supplies the schemas
// they encode and decode values with: a [Client], or a [Tx], which sends on
// its transaction's connection and cannot ask DESCRIBE inside it.
type session interface {
	areaInfo(ctx context.Context) (*ServerInfo, error)
	call(ctx context.Context, statement string, params [][]byte, options ...areaReplyOptions) (Reply, error)
	tableName(command, table string) (string, error)
	// schemaOf returns the schema of table, and whether it was fetched from
	// the server for this call.
	schemaOf(ctx context.Context, table string) (schema *Schema, fresh bool, err error)
	// refetchSchema returns a newer schema of table after fn reported stale,
	// the error the stale schema caused, or fails.
	refetchSchema(ctx context.Context, table string, stale error) (*Schema, error)
	forgetSchema(tables ...string)
}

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

// withSchema runs fn with the schema of table, fetching it when none is
// cached. When fn reports a stale schema, it fetches the schema again and runs
// fn once more.
func withSchema[T any](ctx context.Context, s session, table string, fn func(context.Context, *Schema) (T, error)) (T, error) {
	ctx, err := pinSession(ctx, s)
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
	if schema.Epoch == used.Epoch && schema.Version == used.Version {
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
// refreshes a table's schema with [Client.Describe], after a table statement it
// sent for that table, and when a statement shows the cached one is out of
// date. The result is a copy.
func (c *Client) Schema(ctx context.Context, table string) (*Schema, error) {
	name, err := c.tableName("DESCRIBE", table)
	if err != nil {
		return nil, err
	}
	ctx, err = c.pinSchemaConnection(ctx)
	if err != nil {
		return nil, err
	}
	if schema := c.cachedSchema(name, schemaConnection(ctx, c)); schema != nil {
		return schema.clone(), nil
	}
	schema, err := c.fetchSchema(ctx, name)
	return schema.clone(), err
}

// Describe asks the server for table's schema ("" is the default table) and
// replaces the client's cached one with it. The result is a copy.
func (c *Client) Describe(ctx context.Context, table string) (*Schema, error) {
	name, err := c.tableName("DESCRIBE", table)
	if err != nil {
		return nil, err
	}
	schema, err := c.fetchSchema(ctx, name)
	return schema.clone(), err
}

func (c *Client) fetchSchema(ctx context.Context, table string) (*Schema, error) {
	ctx, err := c.pinSchemaConnection(ctx)
	if err != nil {
		return nil, err
	}
	generation := c.beginSchemaFetch(table)
	reply, err := c.call(ctx, "DESCRIBE "+table, nil)
	return c.keepSchema(table, generation, reply, err)
}

// resetSchemas invalidates outstanding DESCRIBEs as well as cached replies.
func (c *Client) resetSchemas(cn *conn) {
	c.schemaMu.Lock()
	defer c.schemaMu.Unlock()
	c.schemaConn = cn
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
func (c *Client) keepSchema(table string, generation uint64, reply Reply, err error) (*Schema, error) {
	missing := err != nil && IsCode(err, CodeNoTable)
	var schema *Schema
	if err == nil {
		schema, err = parseSchema(reply)
	}
	c.schemaMu.Lock()
	state := c.schemaFetches[table]
	if state.generation == generation {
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

// GetBlock reads block (x, y) of table ("" is the default table): the named
// columns, or every column of the client's cached schema. An absent block
// returns a nil Record and no error.
func (c *Client) GetBlock(ctx context.Context, table string, x, y int64, columns ...string) (Record, error) {
	return getBlock(ctx, c, table, x, y, columns)
}

func getBlock(ctx context.Context, s session, table string, x, y int64, columns []string, z ...int64) (Record, error) {
	result, err := getBlockWithOptions(ctx, s, table, x, y, ReadOptions{}, columns, z...)
	return result.Record, err
}

func getBlockWithOptions(ctx context.Context, s session, table string, x, y int64, opts ReadOptions, columns []string, z ...int64) (BlockRead, error) {
	const command = "GET BLOCK"
	name, err := s.tableName(command, table)
	if err != nil {
		return BlockRead{}, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return BlockRead{}, err
	}
	record, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (BlockRead, error) {
		indexes, err := formColumns(schema, columns)
		if err != nil {
			return BlockRead{}, &staleSchemaError{err: err, local: true}
		}
		names := columnNames(schema, indexes)
		reply, err := s.call(ctx, "GET BLOCK "+coordinatePoint(x, y, z...)+" FROM "+name+columnsClause(names)+opts.clauses(), nil)
		if err != nil {
			if isStaleInvalidArgument(err) {
				return BlockRead{}, &staleSchemaError{err: err}
			}
			return BlockRead{}, err
		}
		result, row, err := parseBlockEnvelope(reply, opts)
		if err != nil {
			return BlockRead{}, err
		}
		if opts.WithSchema && result.SchemaVersion != schema.Version {
			return BlockRead{}, &staleSchemaError{err: protocolErrorf(command, "schema version changed during read")}
		}
		reply = row
		if reply.Kind == ReplyNull {
			return result, nil
		}
		if reply.Kind != ReplyArray || len(reply.Array) < len(indexes) {
			return BlockRead{}, &staleSchemaError{err: protocolErrorf(command, "expected %d values", len(indexes))}
		}
		record := make(Record, len(indexes))
		for i, index := range indexes {
			column := schema.Columns[index]
			value, err := decodeValue(column.Type, reply.Array[i])
			if err != nil {
				return BlockRead{}, &staleSchemaError{err: err}
			}
			record[column.Name] = value
		}
		result.Record = record
		return result, nil
	})
	return record, annotate(command, err)
}

// SetBlock writes the given columns of block (x, y) in table ("" is the
// default table) and returns the chunk's new version. Values travel as
// parameters, encoded by the column types of the client's cached schema
// ([EncodeValue] lists the Go types); nil is NULL. A new block takes, for
// each column not given, its default, else NULL for a NULL column, else zero
// or empty.
//
// When the server refuses a value because its size does not fit the column,
// the cached schema is out of date: the client fetches the schema once and
// sends the write once more. The refused write changed nothing. A value longer
// than the column now holds (another client narrowed it) makes the server
// answer PROTOCOL and close the connection. The write fails and the next typed
// request for that table fetches a fresh schema.
func (c *Client) SetBlock(ctx context.Context, table string, x, y int64, values Record, opts ...WriteOption) (uint64, error) {
	clause, err := blockWriteClause("SET BLOCK", opts)
	if err != nil {
		return 0, err
	}
	reply, err := setBlock(ctx, c, table, x, y, values, clause)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "SET BLOCK")
}

// setBlock sends SET BLOCK with the clause after the assignments, and returns
// its reply.
func setBlock(ctx context.Context, s session, table string, x, y int64, values Record, clause blockClause, z ...int64) (Reply, error) {
	const command = "SET BLOCK"
	name, err := s.tableName(command, table)
	if err != nil {
		return Reply{}, err
	}
	if len(values) == 0 {
		return Reply{}, requestErrorf(command, "SET BLOCK needs at least one column")
	}
	names := slices.Sorted(maps.Keys(values))
	if err := checkNames(command, "column", names...); err != nil {
		return Reply{}, err
	}
	reply, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
		var statement strings.Builder
		statement.WriteString("SET BLOCK " + coordinatePoint(x, y, z...) + " IN " + name + " ")
		params, err := encodeArgs(command, schema, clause.args)
		if err != nil {
			return Reply{}, err
		}
		for i, columnName := range names {
			column, ok := schema.Column(columnName)
			if !ok {
				return Reply{}, &staleSchemaError{err: requestErrorf(command, "table %s has no column %s; Describe lists its columns", name, columnName), local: true}
			}
			if i > 0 {
				statement.WriteString(", ")
			}
			if expr, ok := values[columnName].(Expr); ok {
				if strings.TrimSpace(string(expr)) == "" {
					return Reply{}, requestErrorf(command, "the computed value of column %s is empty", columnName)
				}
				statement.WriteString(columnName + " = " + string(expr))
				continue
			}
			value, err := normalize(columnName, column.Type, values[columnName])
			if err != nil {
				return Reply{}, err
			}
			if value == nil && !column.Null {
				return Reply{}, requestErrorf(command, "column %s cannot be NULL", columnName)
			}
			var param []byte
			if value != nil {
				param = encodeNormalized(value)
			}
			params = append(params, param)
			statement.WriteString(columnName + " = $" + strconv.Itoa(len(params)))
		}
		statement.WriteString(clause.text)
		reply, err := callWrite(ctx, s, statement.String(), params, clause)
		if err != nil {
			if isStaleInvalidArgument(err) {
				return Reply{}, &staleSchemaError{err: err}
			}
			return Reply{}, err
		}
		if clause.returnedSchema != nil {
			*clause.returnedSchema = schema
		}
		return reply, nil
	})
	return reply, annotate(command, err)
}

// DeleteBlock deletes block (x, y) of table ("" is the default table) and
// returns the chunk's version after it.
func (c *Client) DeleteBlock(ctx context.Context, table string, x, y int64, opts ...WriteOption) (uint64, error) {
	clause, err := blockWriteClause("DELETE BLOCK", opts)
	if err != nil {
		return 0, err
	}
	reply, err := deleteBlock(ctx, c, table, x, y, clause)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "DELETE BLOCK")
}

func deleteBlock(ctx context.Context, s session, table string, x, y int64, clause blockClause, z ...int64) (Reply, error) {
	const command = "DELETE BLOCK"
	name, err := s.tableName(command, table)
	if err != nil {
		return Reply{}, err
	}
	statement := "DELETE BLOCK " + coordinatePoint(x, y, z...) + " FROM " + name + clause.text
	if len(clause.args) == 0 && clause.returnedSchema == nil {
		return callWrite(ctx, s, statement, nil, clause)
	}
	reply, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
		params, err := encodeArgs(command, schema, clause.args)
		if err != nil {
			return Reply{}, err
		}
		reply, err := callWrite(ctx, s, statement, params, clause)
		if isStaleInvalidArgument(err) {
			return Reply{}, &staleSchemaError{err: err}
		}
		if err == nil && clause.returnedSchema != nil {
			*clause.returnedSchema = schema
		}
		return reply, err
	})
	return reply, annotate(command, err)
}

// GetChunk reads chunk (cx, cy) of table ("" is the default table), decoded
// with the client's cached schema ([DecodeChunk]): the named columns, or every
// column. A never-written chunk returns nil, nil. A written chunk with no
// present blocks keeps its empty form and version until its disk artifacts and cached state are removed.
func (c *Client) GetChunk(ctx context.Context, table string, cx, cy int64, columns ...string) (*Chunk, error) {
	return getChunk(ctx, c, table, cx, cy, columns)
}

func getChunk(ctx context.Context, s session, table string, cx, cy int64, columns []string, z ...int64) (*Chunk, error) {
	const command = "GET CHUNK"
	name, err := s.tableName(command, table)
	if err != nil {
		return nil, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return nil, err
	}
	chunk, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (*Chunk, error) {
		indexes, err := formColumns(schema, columns)
		if err != nil {
			return nil, &staleSchemaError{err: err, local: true}
		}
		names := columnNames(schema, indexes)
		reply, err := s.call(ctx, "GET CHUNK "+coordinatePoint(cx, cy, z...)+" FROM "+name+columnsClause(names), nil)
		if err != nil {
			if isStaleInvalidArgument(err) {
				return nil, &staleSchemaError{err: err}
			}
			return nil, err
		}
		if reply.Kind == ReplyNull {
			return nil, nil
		}
		form, err := expectBulk(reply, command)
		if err != nil {
			return nil, err
		}
		return decodeOrStale(schema, form, names)
	})
	return chunk, annotate(command, err)
}

func decodeOrStale(schema *Schema, form []byte, names []string) (*Chunk, error) {
	chunk, err := DecodeChunk(schema, form, names...)
	if isMalformed(err) {
		return nil, &staleSchemaError{err: err}
	}
	return chunk, err
}

// GetChunkRaw reads chunk (cx, cy) of table ("" is the default table) as its
// chunk form, the named columns or every column, without decoding it.
// A never-written chunk returns nil, nil; a versioned empty form remains bytes.
// [Client.SetChunkRaw] writes a form of every column back, to this or another
// chunk, when the client knows all column types.
func (c *Client) GetChunkRaw(ctx context.Context, table string, cx, cy int64, columns ...string) ([]byte, error) {
	return getChunkRaw(ctx, c, table, cx, cy, columns)
}

func getChunkRaw(ctx context.Context, s session, table string, cx, cy int64, columns []string, z ...int64) ([]byte, error) {
	const command = "GET CHUNK"
	name, err := s.tableName(command, table)
	if err != nil {
		return nil, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return nil, err
	}
	reply, err := s.call(ctx, "GET CHUNK "+coordinatePoint(cx, cy, z...)+" FROM "+name+columnsClause(columns), nil)
	if err != nil {
		return nil, err
	}
	if reply.Kind == ReplyNull {
		return nil, nil
	}
	return expectBulk(reply, command)
}

// SetChunk replaces every column of chunk (cx, cy) in table ("" is the default
// table) with chunk, encoded by the client's cached schema ([EncodeChunk]), and
// returns the chunk's new version. chunk.Version is not read; pass
// [IfVersion] to make the write conditional.
//
// When the table's schema version differs from the cached one, the server
// refuses the form and changes nothing; the client fetches the schema, encodes
// chunk again and sends it once more. A chunk whose columns no longer match the
// table's then fails to encode.
func (c *Client) SetChunk(ctx context.Context, table string, cx, cy int64, chunk *Chunk, opts ...WriteOption) (uint64, error) {
	clause, err := writeClause("SET CHUNK", opts, true)
	if err != nil {
		return 0, err
	}
	reply, err := setChunk(ctx, c, table, cx, cy, chunk, clause)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "SET CHUNK")
}

func setChunk(ctx context.Context, s session, table string, cx, cy int64, chunk *Chunk, clause blockClause, z ...int64) (Reply, error) {
	const command = "SET CHUNK"
	name, err := s.tableName(command, table)
	if err != nil {
		return Reply{}, err
	}
	reply, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
		// Admission depends on the stored size, which only the server knows.
		writeSchema := *schema
		writeSchema.Options.VarMaxChunkBytes = maxSectionedVariableBytes
		form, err := EncodeChunk(&writeSchema, chunk)
		if err != nil {
			return Reply{}, err
		}
		reply, err := setChunkForm(ctx, s, name, cx, cy, form, clause, z...)
		if errors.Is(err, ErrSchemaMismatch) {
			return Reply{}, &staleSchemaError{err: err}
		}
		return reply, err
	})
	return reply, annotate(command, err)
}

// SetChunkRaw replaces every column of chunk (cx, cy) in table ("" is the
// default table) with a chunk form of every column, as [Client.GetChunkRaw]
// reads it, and returns the chunk's new version. The chunk version in the form
// is not read; a form of another schema version than the table's fails with a
// [*SchemaMismatchError].
// The client needs every column's type to check the form's maximum size before
// sending. Unknown types and oversized forms fail locally; raw reads can still
// retain forms containing unknown types.
func (c *Client) SetChunkRaw(ctx context.Context, table string, cx, cy int64, form []byte, opts ...WriteOption) (uint64, error) {
	clause, err := writeClause("SET CHUNK", opts, true)
	if err != nil {
		return 0, err
	}
	reply, err := setChunkRaw(ctx, c, table, cx, cy, form, clause)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "SET CHUNK")
}

func setChunkRaw(ctx context.Context, s session, table string, cx, cy int64, form []byte, clause blockClause, z ...int64) (Reply, error) {
	const command = "SET CHUNK"
	name, err := s.tableName(command, table)
	if err != nil {
		return Reply{}, err
	}
	if form == nil {
		return Reply{}, requestErrorf(command, "the chunk form is nil")
	}
	return withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
		limit, err := chunkFormLimit(schema)
		if err != nil {
			return Reply{}, err
		}
		if uint64(len(form)) > limit {
			return Reply{}, requestErrorf(command, "chunk form for table %s takes at most %d bytes, got %d", name, limit, len(form))
		}
		if _, err := parseSectionedForm(form, limit, true); err != nil {
			return Reply{}, err
		}
		return setChunkForm(ctx, s, name, cx, cy, form, clause, z...)
	})
}

func setChunkForm(ctx context.Context, s session, table string, cx, cy int64, form []byte, clause blockClause, z ...int64) (Reply, error) {
	return callWrite(ctx, s, "SET CHUNK "+coordinatePoint(cx, cy, z...)+" IN "+table+" $1"+clause.text, [][]byte{form}, clause)
}

// GetArea reads the chunks from (cx0, cy0) to (cx1, cy1) of table ("" is the
// default table), decoded like [Client.GetChunk]. It returns only chunks with a
// present block, in ascending CX then CY. One read covers at most
// [ServerInfo.MaxAreaChunks] chunks.
func (c *Client) GetArea(ctx context.Context, table string, cx0, cy0, cx1, cy1 int64, columns ...string) ([]AreaChunk, error) {
	return getArea(ctx, c, table, areaRange(cx0, cy0, cx1, cy1), columns)
}

// GetAreaAround reads the chunks within radius chunks of (cx, cy), like
// [Client.GetArea].
func (c *Client) GetAreaAround(ctx context.Context, table string, cx, cy, radius int64, columns ...string) ([]AreaChunk, error) {
	area, err := areaAround(cx, cy, radius)
	if err != nil {
		return nil, err
	}
	return getArea(ctx, c, table, area, columns)
}

func areaRange(cx0, cy0, cx1, cy1 int64) string {
	return coord(cx0) + " " + coord(cy0) + " TO " + coord(cx1) + " " + coord(cy1)
}

func areaAround(cx, cy, radius int64) (string, error) {
	if radius < 0 {
		return "", requestErrorf("GET AREA", "the radius must not be negative")
	}
	return "AROUND " + coord(cx) + " " + coord(cy) + " RADIUS " + coord(radius), nil
}

func getArea(ctx context.Context, s session, table, area string, columns []string) ([]AreaChunk, error) {
	result, err := getAreaWithSchema(ctx, s, table, area, false, columns)
	return result.Chunks, err
}

func getAreaWithSchema(ctx context.Context, s session, table, area string, withMetadata bool, columns []string) (AreaRead, error) {
	const command = "GET AREA"
	name, err := s.tableName(command, table)
	if err != nil {
		return AreaRead{}, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return AreaRead{}, err
	}
	chunks, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (AreaRead, error) {
		indexes, err := formColumns(schema, columns)
		if err != nil {
			return AreaRead{}, &staleSchemaError{err: err, local: true}
		}
		names := columnNames(schema, indexes)
		clause := ""
		if withMetadata {
			clause = " WITH SCHEMA"
		}
		var responseControl *areaResponseControl
		reply, err := s.call(ctx, "GET AREA "+area+" FROM "+name+columnsClause(names)+clause, nil, areaReplyOptions{knownShape: true, withSchema: withMetadata, response: &responseControl})
		if err != nil {
			if isStaleInvalidArgument(err) {
				return AreaRead{}, &staleSchemaError{err: err}
			}
			return AreaRead{}, err
		}
		return decodeAreaResponse(responseControl, func() (AreaRead, error) {
			result := AreaRead{}
			if withMetadata {
				if reply.Kind != ReplyArray || len(reply.Array) < 2 {
					return AreaRead{}, protocolErrorf(command, "invalid schema envelope")
				}
				version, ok := reply.Array[0].Uint64()
				if !ok {
					return AreaRead{}, protocolErrorf(command, "invalid schema version")
				}
				result.SchemaVersion = version
				if version != schema.Version {
					return AreaRead{}, &staleSchemaError{err: protocolErrorf(command, "schema version changed during read")}
				}
				reply = reply.Array[1]
			}
			if reply.Kind != ReplyArray {
				return AreaRead{}, protocolErrorf(command, "expected an array, got a reply of kind %d", reply.Kind)
			}
			if err := checkAreaDecodedCells(schema, indexes, len(reply.Array)); err != nil {
				return AreaRead{}, err
			}
			chunks := make([]AreaChunk, 0, len(reply.Array))
			for _, item := range reply.Array {
				if err := responseControl.checkpoint(); err != nil {
					return AreaRead{}, err
				}
				if item.Kind != ReplyArray || len(item.Array) < 3 {
					return AreaRead{}, protocolErrorf(command, "expected [cx, cy, chunk] entries")
				}
				cx, okX := item.Array[0].Int64()
				cy, okY := item.Array[1].Int64()
				form, err := expectBulk(item.Array[2], command)
				if !okX || !okY || err != nil {
					return AreaRead{}, protocolErrorf(command, "expected [cx, cy, chunk] entries")
				}
				chunk, err := decodeAreaChunk(schema, form, names, 0, "")
				if err != nil {
					return AreaRead{}, err
				}
				chunks = append(chunks, AreaChunk{CX: cx, CY: cy, Chunk: chunk})
			}
			result.Chunks = chunks
			return result, nil
		})
	})
	return chunks, annotate(command, err)
}

// ScanChunks lists populated chunks, including metadata-only chunks, of a
// two-dimensional table ("" is the default table). It orders them by CX then
// CY. Pass after to resume a scan.
// A cold schema cache requires DESCRIBE before the scan. Limit 0 takes the
// server's default and maximum, [ServerInfo.MaxScanLimit].
func (c *Client) ScanChunks(ctx context.Context, table string, after *ChunkCoord, limit int) (ScanPage, error) {
	page, err := scanCoordinates2D(ctx, c, table, ScanOptions{After: after, Limit: limit})
	return ScanPage{More: page.More, Chunks: page.Chunks}, err
}

// AllChunks walks the populated chunks of one two-dimensional table lifetime,
// limit chunks at a time (0 takes the server's default). It stops at the first
// error, which it yields.
//
//	for coord, err := range client.AllChunks(ctx, "", 0) {
//		if err != nil {
//			return err
//		}
//		...
//	}
func (c *Client) AllChunks(ctx context.Context, table string, limit int) iter.Seq2[ChunkCoord, error] {
	return func(yield func(ChunkCoord, error) bool) {
		opts := ScanOptions{Limit: limit}
		var cursor ChunkCoord
		for {
			page, err := scanCoordinates2D(ctx, c, table, opts)
			if err != nil {
				yield(ChunkCoord{}, err)
				return
			}
			opts.Epoch = page.Epoch
			for _, chunk := range page.Chunks {
				if !yield(chunk, nil) {
					return
				}
			}
			if !page.More {
				return
			}
			cursor = page.Chunks[len(page.Chunks)-1]
			opts.After = &cursor
		}
	}
}

// Ping checks that the connection is alive.
func (c *Client) Ping(ctx context.Context) error {
	reply, err := c.call(ctx, "PING", nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, "PING", "PONG")
}

// FlushWAL returns once every write acknowledged before it is durable, on
// every table.
func (c *Client) FlushWAL(ctx context.Context) error {
	reply, err := c.call(ctx, "FLUSH WAL", nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, "FLUSH WAL", "OK")
}

// Metrics returns the server's metrics in the Prometheus text format.
func (c *Client) Metrics(ctx context.Context) (string, error) {
	reply, err := c.call(ctx, "SHOW METRICS", nil)
	if err != nil {
		return "", err
	}
	text, err := expectBulk(reply, "SHOW METRICS")
	return string(text), err
}

// ChunkCoord3D addresses a chunk in a three-dimensional table.
type ChunkCoord3D struct{ CX, CY, CZ int64 }

// AreaChunk3D contains one populated chunk of a three-dimensional area.
type AreaChunk3D struct {
	CX, CY, CZ int64
	Chunk      *Chunk
}

// AreaRead3D contains area chunks and the schema version used for their forms.
type AreaRead3D struct {
	Chunks        []AreaChunk3D
	SchemaVersion uint64
}

// GetBlock3D reads one block with explicit three-axis coordinates.
func (c *Client) GetBlock3D(ctx context.Context, table string, x, y, z int64, columns ...string) (Record, error) {
	return getBlock(ctx, c, table, x, y, columns, z)
}

// GetBlock3DWithOptions reads one three-dimensional block and selected metadata.
func (c *Client) GetBlock3DWithOptions(ctx context.Context, table string, x, y, z int64, opts ReadOptions, columns ...string) (BlockRead, error) {
	return getBlockWithOptions(ctx, c, table, x, y, opts, columns, z)
}

// GetBlock3DWithMetadata reads one block with its chunk and schema versions.
func (c *Client) GetBlock3DWithMetadata(ctx context.Context, table string, x, y, z int64, columns ...string) (BlockRead, error) {
	return c.GetBlock3DWithOptions(ctx, table, x, y, z, ReadOptions{WithVersion: true, WithSchema: true}, columns...)
}

// SetBlock3D updates one block and returns its producing chunk version.
func (c *Client) SetBlock3D(ctx context.Context, table string, x, y, z int64, values Record, opts ...WriteOption) (uint64, error) {
	clause, err := blockWriteClause("SET BLOCK", opts)
	if err != nil {
		return 0, err
	}
	reply, err := setBlock(ctx, c, table, x, y, values, clause, z)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "SET BLOCK")
}

// DeleteBlock3D removes one block and returns its producing chunk version.
func (c *Client) DeleteBlock3D(ctx context.Context, table string, x, y, z int64, opts ...WriteOption) (uint64, error) {
	clause, err := blockWriteClause("DELETE BLOCK", opts)
	if err != nil {
		return 0, err
	}
	reply, err := deleteBlock(ctx, c, table, x, y, clause, z)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "DELETE BLOCK")
}

// GetChunk3D reads a chunk and its complete chunk-column row.
func (c *Client) GetChunk3D(ctx context.Context, table string, x, y, z int64, columns ...string) (*Chunk, error) {
	return getChunk(ctx, c, table, x, y, columns, z)
}

// GetChunkRaw3D reads an opaque chunk form at explicit three-axis coordinates.
func (c *Client) GetChunkRaw3D(ctx context.Context, table string, x, y, z int64, columns ...string) ([]byte, error) {
	return getChunkRaw(ctx, c, table, x, y, columns, z)
}

// SetChunk3D replaces a chunk's block values and complete metadata row.
func (c *Client) SetChunk3D(ctx context.Context, table string, x, y, z int64, chunk *Chunk, opts ...WriteOption) (uint64, error) {
	clause, err := writeClause("SET CHUNK", opts, true)
	if err != nil {
		return 0, err
	}
	reply, err := setChunk(ctx, c, table, x, y, chunk, clause, z)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "SET CHUNK")
}

// SetChunkRaw3D replaces a chunk with a complete opaque form.
func (c *Client) SetChunkRaw3D(ctx context.Context, table string, x, y, z int64, form []byte, opts ...WriteOption) (uint64, error) {
	clause, err := writeClause("SET CHUNK", opts, true)
	if err != nil {
		return 0, err
	}
	reply, err := setChunkRaw(ctx, c, table, x, y, form, clause, z)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "SET CHUNK")
}

// GetArea3D reads an inclusive box of three-dimensional chunk coordinates.
func (c *Client) GetArea3D(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, columns ...string) ([]AreaChunk3D, error) {
	result, err := getArea3D(ctx, c, table, areaRange3D(x0, y0, z0, x1, y1, z1), false, columns)
	return result.Chunks, err
}

// GetArea3DWithSchema reads a box with the schema version used by its forms.
func (c *Client) GetArea3DWithSchema(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, columns ...string) (AreaRead3D, error) {
	return getArea3D(ctx, c, table, areaRange3D(x0, y0, z0, x1, y1, z1), true, columns)
}

// GetAreaAround3D reads the ball of chunk coordinates within radius of a center.
func (c *Client) GetAreaAround3D(ctx context.Context, table string, x, y, z, radius int64, columns ...string) ([]AreaChunk3D, error) {
	area, err := areaAround3D(x, y, z, radius)
	if err != nil {
		return nil, err
	}
	result, err := getArea3D(ctx, c, table, area, false, columns)
	return result.Chunks, err
}

func areaRange3D(x0, y0, z0, x1, y1, z1 int64) string {
	return coordinatePoint(x0, y0, z0) + " TO " + coordinatePoint(x1, y1, z1)
}

func areaAround3D(x, y, z, radius int64) (string, error) {
	if radius < 0 {
		return "", requestErrorf("GET AREA", "the radius must not be negative")
	}
	return "AROUND " + coordinatePoint(x, y, z) + " RADIUS " + coord(radius), nil
}

func getArea3D(ctx context.Context, s session, table, area string, withSchemaVersion bool, columns []string) (AreaRead3D, error) {
	const command = "GET AREA"
	name, err := s.tableName(command, table)
	if err != nil {
		return AreaRead3D{}, err
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return AreaRead3D{}, err
	}
	result, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (AreaRead3D, error) {
		if schema.Dims != 3 {
			return AreaRead3D{}, requestErrorf(command, "table %s is not three-dimensional", name)
		}
		indexes, err := formColumns(schema, columns)
		if err != nil {
			return AreaRead3D{}, &staleSchemaError{err: err, local: true}
		}
		names := columnNames(schema, indexes)
		clause := ""
		if withSchemaVersion {
			clause = " WITH SCHEMA"
		}
		var responseControl *areaResponseControl
		reply, err := s.call(ctx, "GET AREA "+area+" FROM "+name+columnsClause(names)+clause, nil, areaReplyOptions{knownShape: true, withSchema: withSchemaVersion, response: &responseControl})
		if err != nil {
			if isStaleInvalidArgument(err) {
				return AreaRead3D{}, &staleSchemaError{err: err}
			}
			return AreaRead3D{}, err
		}
		return decodeAreaResponse(responseControl, func() (AreaRead3D, error) {
			var result AreaRead3D
			if withSchemaVersion {
				if reply.Kind != ReplyArray || len(reply.Array) < 2 {
					return AreaRead3D{}, protocolErrorf(command, "invalid schema envelope")
				}
				version, ok := reply.Array[0].Uint64()
				if !ok {
					return AreaRead3D{}, protocolErrorf(command, "invalid schema version")
				}
				if version != schema.Version {
					return AreaRead3D{}, &staleSchemaError{err: protocolErrorf(command, "schema version changed during read")}
				}
				result.SchemaVersion = version
				reply = reply.Array[1]
			}
			if reply.Kind != ReplyArray {
				return AreaRead3D{}, protocolErrorf(command, "expected an array of chunks")
			}
			if err := checkAreaDecodedCells(schema, indexes, len(reply.Array)); err != nil {
				return AreaRead3D{}, err
			}
			result.Chunks = make([]AreaChunk3D, 0, len(reply.Array))
			for _, item := range reply.Array {
				if err := responseControl.checkpoint(); err != nil {
					return AreaRead3D{}, err
				}
				if item.Kind != ReplyArray || len(item.Array) < 4 {
					return AreaRead3D{}, protocolErrorf(command, "expected [cx, cy, cz, chunk] entries")
				}
				x, okX := item.Array[0].Int64()
				y, okY := item.Array[1].Int64()
				z, okZ := item.Array[2].Int64()
				form, err := expectBulk(item.Array[3], command)
				if !okX || !okY || !okZ || err != nil {
					return AreaRead3D{}, protocolErrorf(command, "expected [cx, cy, cz, chunk] entries")
				}
				chunk, err := decodeAreaChunk(schema, form, names, 0, "")
				if err != nil {
					return AreaRead3D{}, err
				}
				result.Chunks = append(result.Chunks, AreaChunk3D{CX: x, CY: y, CZ: z, Chunk: chunk})
			}
			return result, nil
		})
	})
	return result, annotate(command, err)
}

// Arg is a $n parameter of a condition or a computed value. The client
// encodes Value with the type of Column, the column the parameter meets on the
// server: a block column, or a chunk column written as "chunk.name". nil is
// NULL.
type Arg struct {
	Column string
	Value  any
}

// Condition is a CQL condition, such as "height > $1 AND kind = $2", with its
// parameters: Args[0] is $1. See the server's CQL reference for the grammar.
type Condition struct {
	Text string
	Args []Arg
}

// Where returns a [Condition] with the given parameters.
func Where(text string, args ...Arg) *Condition {
	return &Condition{Text: text, Args: args}
}

// Expr is a computed value in a [Client.SetBlock] record, such as
// Expr("coins + $1"): the server evaluates it against the block as it is when
// the write applies. Its $n parameters are the ones given with [WithArgs].
type Expr string

// If makes a block write apply only when condition holds for the block as it
// is when the write applies. A false or NULL condition writes nothing and
// fails with server code [CodeConditionFailed], whose metadata Current is
// the chunk's version. Its $n parameters are the ones given with [WithArgs].
// It excludes [IfVersion].
func If(condition string) WriteOption {
	return func(o *writeOptions) { o.condition = &condition }
}

// WithArgs gives the $n parameters of a block write's [If] condition and
// [Expr] values: args[0] is $1. The written plain values are numbered after
// them. Each $n appears once in the statement, so a value used twice is
// passed as two arguments.
func WithArgs(args ...Arg) WriteOption {
	return func(o *writeOptions) { o.args = append(o.args, args...) }
}

// blockClause holds the suffix and parameters of a block or chunk write.
type blockClause struct {
	text           string
	args           []Arg
	publish        *Message
	tag            []byte
	returnedSchema **Schema // receives the schema of the successful attempt
}

func blockWriteClause(command string, opts []WriteOption) (blockClause, error) {
	options := resolveWriteOptions(opts)
	if err := validateWriteMetadata(command, options); err != nil {
		return blockClause{}, err
	}
	if options.ifAbsent {
		return blockClause{}, requestErrorf(command, "IF ABSENT needs a chunk write without IF VERSION")
	}
	if options.condition != nil {
		if options.ifVersion != nil {
			return blockClause{}, requestErrorf(command, "IF VERSION and an IF condition exclude each other")
		}
		if strings.TrimSpace(*options.condition) == "" {
			return blockClause{}, requestErrorf(command, "the IF condition is empty")
		}
		return blockClause{text: " IF " + *options.condition, args: options.args, publish: options.publish, tag: options.tag}, nil
	}
	clause, err := writeConditionClause(command, options, false)
	return blockClause{text: clause, args: options.args, publish: options.publish, tag: options.tag}, err
}

// encodeArgs encodes parameters with the types of the columns they meet.
func encodeArgs(command string, schema *Schema, args []Arg) ([][]byte, error) {
	params := make([][]byte, 0, len(args))
	for i, arg := range args {
		var column Column
		var ok bool
		if name, chunk := strings.CutPrefix(arg.Column, "chunk."); chunk {
			column, ok = schema.ChunkColumn(name)
		} else {
			column, ok = schema.Column(arg.Column)
		}
		if !ok {
			return nil, &staleSchemaError{err: requestErrorf(command, "parameter $%d names column %q, which table %s does not have", i+1, arg.Column, schema.Table), local: true}
		}
		value, err := normalize(arg.Column, column.Type, arg.Value)
		if err != nil {
			return nil, err
		}
		var param []byte
		if value != nil {
			param = encodeNormalized(value)
		}
		params = append(params, param)
	}
	return params, nil
}

func conditionText(command string, where *Condition) (string, error) {
	if where == nil {
		return "", nil
	}
	if strings.TrimSpace(where.Text) == "" {
		return "", requestErrorf(command, "the WHERE condition is empty")
	}
	return " WHERE " + where.Text, nil
}

func conditionArgs(where *Condition) []Arg {
	if where == nil {
		return nil
	}
	return where.Args
}

// txBlockClause is blockWriteClause for a transaction, which takes no IF
// VERSION or IF ABSENT.
func txBlockClause(command string, opts []WriteOption) (blockClause, error) {
	options := resolveWriteOptions(opts)
	if options.ifVersion != nil || options.ifAbsent {
		return blockClause{}, requestErrorf(command, "a transaction takes no IfVersion or IfAbsent: COMMIT checks every chunk it read or wrote")
	}
	return blockWriteClause(command, opts)
}

// Returning asks a block write for the block (RETURNING): Old returns the
// block before the write, else the block after it; DELETE always returns the
// old block. Columns are the returned columns in order; empty returns every
// column in schema order.
type Returning struct {
	Old     bool
	Columns []string
}

// ReturnedRow is one block a RETURNING write returns. Z is zero in a
// two-dimensional table.
type ReturnedRow struct {
	X, Y, Z int64
	Values  Record
}

// WriteResult is the reply of a write with RETURNING. Applied is false when
// [IfVersion] or [If] refused the write, which then changed nothing and
// returned no rows. Version is the chunk's version after the write, or its
// current version when refused. It is nil for a never-written chunk or a
// chunk with staged changes inside a transaction.
// If the reply acknowledges the write but its rows cannot be decoded, the
// method returns the acknowledged Applied and Version together with an error.
type WriteResult struct {
	Applied bool
	Version *uint64
	Rows    []ReturnedRow
}

func (r Returning) clause(command string, isDelete bool) (string, error) {
	text := " RETURNING "
	if r.Old {
		text += "OLD "
	} else if isDelete {
		return "", requestErrorf(command, "DELETE BLOCK returns the old block; set Returning.Old")
	}
	if len(r.Columns) == 0 {
		return text + "*", nil
	}
	if err := checkNames(command, "column", r.Columns...); err != nil {
		return "", err
	}
	if !r.Old && (r.Columns[0] == "old" || r.Columns[0] == "new") {
		text += "NEW "
	}
	return text + strings.Join(r.Columns, ", "), nil
}

// SetBlockReturning is [Client.SetBlock] with RETURNING: a refused condition
// or version returns Applied false instead of an error.
func (c *Client) SetBlockReturning(ctx context.Context, table string, x, y int64, values Record, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return c.writeReturning(ctx, "SET BLOCK", table, x, y, nil, values, returning, opts)
}

// SetBlock3DReturning is [Client.SetBlockReturning] at three-axis coordinates.
func (c *Client) SetBlock3DReturning(ctx context.Context, table string, x, y, z int64, values Record, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return c.writeReturning(ctx, "SET BLOCK", table, x, y, []int64{z}, values, returning, opts)
}

// DeleteBlockReturning is [Client.DeleteBlock] returning the deleted block;
// returning.Old must be set.
func (c *Client) DeleteBlockReturning(ctx context.Context, table string, x, y int64, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return c.writeReturning(ctx, "DELETE BLOCK", table, x, y, nil, nil, returning, opts)
}

// DeleteBlock3DReturning is [Client.DeleteBlockReturning] at three-axis coordinates.
func (c *Client) DeleteBlock3DReturning(ctx context.Context, table string, x, y, z int64, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return c.writeReturning(ctx, "DELETE BLOCK", table, x, y, []int64{z}, nil, returning, opts)
}

func (c *Client) writeReturning(ctx context.Context, command, table string, x, y int64, z []int64, values Record, returning Returning, opts []WriteOption) (WriteResult, error) {
	clause, err := blockWriteClause(command, opts)
	if err != nil {
		return WriteResult{}, err
	}
	return writeReturning(ctx, c, command, table, x, y, z, values, returning, clause)
}

// SetBlockReturning stages a block write and returns its requested row.
func (tx *Tx) SetBlockReturning(ctx context.Context, table string, x, y int64, values Record, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return tx.writeReturning(ctx, "SET BLOCK", table, x, y, nil, values, returning, opts)
}

// SetBlock3DReturning is [Tx.SetBlockReturning] at three-axis coordinates.
func (tx *Tx) SetBlock3DReturning(ctx context.Context, table string, x, y, z int64, values Record, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return tx.writeReturning(ctx, "SET BLOCK", table, x, y, []int64{z}, values, returning, opts)
}

// DeleteBlockReturning stages a deletion and returns its old row.
// Set returning.Old to request that row.
func (tx *Tx) DeleteBlockReturning(ctx context.Context, table string, x, y int64, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return tx.writeReturning(ctx, "DELETE BLOCK", table, x, y, nil, nil, returning, opts)
}

// DeleteBlock3DReturning is [Tx.DeleteBlockReturning] at three-axis coordinates.
func (tx *Tx) DeleteBlock3DReturning(ctx context.Context, table string, x, y, z int64, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return tx.writeReturning(ctx, "DELETE BLOCK", table, x, y, []int64{z}, nil, returning, opts)
}

func (tx *Tx) writeReturning(ctx context.Context, command, table string, x, y int64, z []int64, values Record, returning Returning, opts []WriteOption) (WriteResult, error) {
	clause, err := txBlockClause(command, opts)
	if err != nil {
		return WriteResult{}, err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return writeReturning(ctx, tx, command, table, x, y, z, values, returning, clause)
}

func writeReturning(ctx context.Context, s session, command, table string, x, y int64, z []int64, values Record, returning Returning, clause blockClause) (WriteResult, error) {
	text, err := returning.clause(command, command == "DELETE BLOCK")
	if err != nil {
		return WriteResult{}, err
	}
	clause.text += text
	var schema *Schema
	clause.returnedSchema = &schema
	var reply Reply
	if command == "SET BLOCK" {
		reply, err = setBlock(ctx, s, table, x, y, values, clause, z...)
	} else {
		reply, err = deleteBlock(ctx, s, table, x, y, clause, z...)
	}
	if err != nil {
		return WriteResult{}, err
	}
	return parseWriteResult(command, schema, returning.Columns, reply)
}

func parseWriteResult(command string, schema *Schema, names []string, reply Reply) (WriteResult, error) {
	var result WriteResult
	bad := func(what string) (WriteResult, error) {
		return result, protocolErrorf(command, "RETURNING reply: %s", what)
	}
	applied, okApplied := reply.Lookup("applied")
	version, okVersion := reply.Lookup("version")
	if reply.Kind != ReplyMap || !okApplied || applied.Kind != ReplyBoolean {
		return bad("expected applied")
	}
	result.Applied = applied.Bool
	if !okVersion {
		return bad("missing version")
	}
	if version.Kind != ReplyNull {
		n, ok := version.Uint64()
		if !ok {
			return bad("invalid version")
		}
		result.Version = &n
	}
	rows, okRows := reply.Lookup("rows")
	if !okRows || rows.Kind != ReplyArray {
		return bad("expected rows")
	}
	if !result.Applied && len(rows.Array) != 0 {
		return bad("a refused write returned rows")
	}
	columns := schema.Columns
	if len(names) != 0 {
		columns = make([]Column, 0, len(names))
		for _, name := range names {
			column, ok := schema.Column(name)
			if !ok {
				return bad("unknown column " + name)
			}
			columns = append(columns, column)
		}
	}
	dims := schema.Dims
	if dims == 0 {
		dims = 2
	}
	decoded := make([]ReturnedRow, 0, len(rows.Array))
	for _, item := range rows.Array {
		if item.Kind != ReplyArray || len(item.Array) != dims+len(columns) {
			return bad("a row does not match the columns")
		}
		var axes [3]int64
		for i := range dims {
			n, ok := item.Array[i].Int64()
			if !ok {
				return bad("invalid coordinate")
			}
			axes[i] = n
		}
		row := ReturnedRow{X: axes[0], Y: axes[1], Z: axes[2], Values: make(Record, len(columns))}
		for i, column := range columns {
			value, err := decodeValue(column.Type, item.Array[dims+i])
			if err != nil {
				return result, annotate(command, err)
			}
			row.Values[column.Name] = value
		}
		decoded = append(decoded, row)
	}
	result.Rows = decoded
	return result, nil
}

// SetBlockReturning runs [Client.SetBlockReturning] on a leased client.
func (p *Pool) SetBlockReturning(ctx context.Context, table string, x, y int64, values Record, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (WriteResult, error) {
		return c.SetBlockReturning(ctx, table, x, y, values, returning, opts...)
	})
}

// SetBlock3DReturning runs [Client.SetBlock3DReturning] on a leased client.
func (p *Pool) SetBlock3DReturning(ctx context.Context, table string, x, y, z int64, values Record, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (WriteResult, error) {
		return c.SetBlock3DReturning(ctx, table, x, y, z, values, returning, opts...)
	})
}

// DeleteBlockReturning runs [Client.DeleteBlockReturning] on a leased client.
func (p *Pool) DeleteBlockReturning(ctx context.Context, table string, x, y int64, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (WriteResult, error) {
		return c.DeleteBlockReturning(ctx, table, x, y, returning, opts...)
	})
}

// DeleteBlock3DReturning runs [Client.DeleteBlock3DReturning] on a leased client.
func (p *Pool) DeleteBlock3DReturning(ctx context.Context, table string, x, y, z int64, returning Returning, opts ...WriteOption) (WriteResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (WriteResult, error) {
		return c.DeleteBlock3DReturning(ctx, table, x, y, z, returning, opts...)
	})
}
