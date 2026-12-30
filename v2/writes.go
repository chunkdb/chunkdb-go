package chunkdb

import (
	"context"
	"errors"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Transaction runs [Client.Transaction] on a leased client, which serves no
// other operation until the transaction ends.
func (p *Pool) Transaction(ctx context.Context, fn func(tx *Tx) error, opts ...TxOption) (uint64, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (uint64, error) {
		return c.Transaction(ctx, fn, opts...)
	})
}

// SetBlock runs [Client.SetBlock] on a leased client.
func (p *Pool) SetBlock(ctx context.Context, table string, x, y int64, values Record, opts ...WriteOption) (uint64, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (uint64, error) {
		return c.SetBlock(ctx, table, x, y, values, opts...)
	})
}

// DeleteBlock runs [Client.DeleteBlock] on a leased client.
func (p *Pool) DeleteBlock(ctx context.Context, table string, x, y int64, opts ...WriteOption) (uint64, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (uint64, error) {
		return c.DeleteBlock(ctx, table, x, y, opts...)
	})
}

// SetBlock3D updates a three-dimensional block on a leased client.
func (p *Pool) SetBlock3D(ctx context.Context, table string, x, y, z int64, values Record, opts ...WriteOption) (uint64, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (uint64, error) {
		return c.SetBlock3D(ctx, table, x, y, z, values, opts...)
	})
}

// DeleteBlock3D removes one three-dimensional block on a leased client.
func (p *Pool) DeleteBlock3D(ctx context.Context, table string, x, y, z int64, opts ...WriteOption) (uint64, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (uint64, error) {
		return c.DeleteBlock3D(ctx, table, x, y, z, opts...)
	})
}

// WriteOption configures a write.
type WriteOption func(*writeOptions)

type writeOptions struct {
	ifVersion        *uint64
	versionParameter *uint64
	ifAbsent         bool
	condition        *string
	args             []Arg
	publish          *Message
	tag              []byte
	id               []byte
	idRetries        int
	allowSplit       bool
}

// clause carries the parts that every write form sends after its condition.
func (o writeOptions) clause(command, text string) blockClause {
	return blockClause{command: command, text: text, publish: o.publish, tag: o.tag, id: o.id, idRetries: o.idRetries}
}

// IfVersion makes a write conditional: it applies only while the chunk is
// still at version, and fails with a [*VersionMismatchError] otherwise. The
// version belongs to the whole chunk, so a block write also fails when
// another block of the chunk changed.
// Use a direct, single-address client for this numeric condition.
func IfVersion(version uint64) WriteOption {
	return func(o *writeOptions) { o.ifVersion = &version }
}

// IfVersionParameter is [IfVersion] with the version sent as a binary u64
// parameter. It is available on standalone block writes using a direct client.
func IfVersionParameter(version uint64) WriteOption {
	return func(o *writeOptions) { o.versionParameter = &version }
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

func writeClause(command string, opts []WriteOption, chunk bool) (blockClause, error) {
	options := resolveWriteOptions(opts)
	if err := validateWriteMetadata(command, options); err != nil {
		return blockClause{}, err
	}
	text, err := writeConditionClause(command, options, chunk)
	return options.clause(command, text), err
}

func writeConditionClause(command string, options writeOptions, chunk bool) (string, error) {
	if chunk && options.versionParameter != nil {
		return "", requestErrorf(command, "a parameterized IF VERSION needs a block write")
	}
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
	return onOwner(ctx, s, "SET BLOCK", table, true, targetAt(true, x, y, z...), func(ctx context.Context, s session) (Reply, error) {
		return setOwnedBlock(ctx, s, table, x, y, values, clause, z)
	})
}

func setOwnedBlock(ctx context.Context, s session, table string, x, y int64, values Record, clause blockClause, z []int64) (Reply, error) {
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
	reply, err := withWriteSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
		var statement strings.Builder
		statement.WriteString("SET BLOCK " + coordinatePoint(x, y, z...) + " IN " + name + " ")
		params, err := encodeArgs(command, schema, clause.args)
		if err != nil {
			return Reply{}, err
		}
		params, err = appendAssignments(&statement, command, name, schema, names, values, params)
		if err != nil {
			return Reply{}, err
		}
		line, params := clause.appendBlockCondition(statement.String(), params)
		reply, err := callWrite(ctx, s, line, params, clause)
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

// appendAssignments writes "column = value" for each name and adds the plain
// values to params.
func appendAssignments(statement *strings.Builder, command, table string, schema *Schema, names []string, values Record, params [][]byte) ([][]byte, error) {
	for i, columnName := range names {
		column, ok := schema.Column(columnName)
		if !ok {
			return nil, &staleSchemaError{err: requestErrorf(command, "table %s has no column %s; Describe lists its columns", table, columnName), local: true}
		}
		if i > 0 {
			statement.WriteString(", ")
		}
		if expr, ok := values[columnName].(Expr); ok {
			if strings.TrimSpace(string(expr)) == "" {
				return nil, requestErrorf(command, "the computed value of column %s is empty", columnName)
			}
			statement.WriteString(columnName + " = " + string(expr))
			continue
		}
		value, err := normalize(columnName, column.Type, values[columnName])
		if err != nil {
			return nil, err
		}
		if value == nil && !column.Null {
			return nil, requestErrorf(command, "column %s cannot be NULL", columnName)
		}
		var param []byte
		if value != nil {
			param = encodeNormalized(value)
		}
		params = append(params, param)
		statement.WriteString(columnName + " = $" + strconv.Itoa(len(params)))
	}
	return params, nil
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
	return onOwner(ctx, s, "DELETE BLOCK", table, true, targetAt(true, x, y, z...), func(ctx context.Context, s session) (Reply, error) {
		return deleteOwnedBlock(ctx, s, table, x, y, clause, z)
	})
}

func deleteOwnedBlock(ctx context.Context, s session, table string, x, y int64, clause blockClause, z []int64) (Reply, error) {
	const command = "DELETE BLOCK"
	name, err := s.tableName(command, table)
	if err != nil {
		return Reply{}, err
	}
	statement := "DELETE BLOCK " + coordinatePoint(x, y, z...) + " FROM " + name
	if len(clause.args) == 0 && clause.returnedSchema == nil {
		line, params := clause.appendBlockCondition(statement, nil)
		return callWrite(ctx, s, line, params, clause)
	}
	reply, err := withWriteSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
		params, err := encodeArgs(command, schema, clause.args)
		if err != nil {
			return Reply{}, err
		}
		line, params := clause.appendBlockCondition(statement, params)
		reply, err := callWrite(ctx, s, line, params, clause)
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
	command          string
	text             string
	args             []Arg
	publish          *Message
	tag              []byte
	id               []byte
	idRetries        int
	versionParameter *uint64
	returnedSchema   **Schema // receives the schema of the successful attempt
}

func (c blockClause) appendBlockCondition(statement string, params [][]byte) (string, [][]byte) {
	if c.versionParameter != nil {
		params = append(params, encodeNormalized(*c.versionParameter))
		statement += " IF VERSION $" + strconv.Itoa(len(params))
	}
	return statement + c.text, params
}

func blockWriteClause(command string, opts []WriteOption) (blockClause, error) {
	options := resolveWriteOptions(opts)
	if err := validateWriteMetadata(command, options); err != nil {
		return blockClause{}, err
	}
	if options.ifAbsent {
		return blockClause{}, requestErrorf(command, "IF ABSENT needs a chunk write without IF VERSION")
	}
	if options.versionParameter != nil && (options.ifVersion != nil || options.condition != nil) {
		return blockClause{}, requestErrorf(command, "a write takes one IF condition")
	}
	if options.condition != nil {
		if options.ifVersion != nil {
			return blockClause{}, requestErrorf(command, "IF VERSION and an IF condition exclude each other")
		}
		if strings.TrimSpace(*options.condition) == "" {
			return blockClause{}, requestErrorf(command, "the IF condition is empty")
		}
		clause := options.clause(command, " IF "+*options.condition)
		clause.args = options.args
		return clause, nil
	}
	text, err := writeConditionClause(command, options, false)
	clause := options.clause(command, text)
	clause.args, clause.versionParameter = options.args, options.versionParameter
	return clause, err
}

// txBlockClause is blockWriteClause for a transaction, which takes no IF
// VERSION or IF ABSENT.
func txBlockClause(command string, opts []WriteOption) (blockClause, error) {
	options := resolveWriteOptions(opts)
	if options.ifVersion != nil || options.versionParameter != nil || options.ifAbsent {
		return blockClause{}, requestErrorf(command, "a transaction takes no IfVersion or IfAbsent: COMMIT checks every chunk it read or wrote")
	}
	if err := refuseTxID(command, options); err != nil {
		return blockClause{}, err
	}
	return blockWriteClause(command, opts)
}

func refuseTxID(command string, options writeOptions) error {
	if options.id != nil || options.idRetries > 0 {
		return requestErrorf(command, "a write inside a transaction takes no ID; pass TxID to Transaction")
	}
	return nil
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
//
// Repeated is true for the answer to a repeat of a request with an ID that
// had already applied. The server does not keep the rows, so Rows is nil.
type WriteResult struct {
	Applied  bool
	Version  *uint64
	Rows     []ReturnedRow
	Repeated bool
}

func (r Returning) clause(command string, isDelete bool) (string, error) {
	text := " RETURNING "
	if r.Old {
		text += "OLD "
	} else if isDelete {
		return "", requestErrorf(command, "%s returns the old block; set Returning.Old", command)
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
	if okRows && rows.Kind == ReplyNull && result.Applied && result.Version != nil {
		result.Repeated = true
		return result, nil
	}
	if !okRows || rows.Kind != ReplyArray {
		return bad("expected rows")
	}
	if !result.Applied && len(rows.Array) != 0 {
		return bad("a refused write returned rows")
	}
	decoded, err := decodeReturnedRows(command, schema, names, rows)
	if err != nil {
		return result, err
	}
	result.Rows = decoded
	return result, nil
}

func decodeReturnedRows(command string, schema *Schema, names []string, rows Reply) ([]ReturnedRow, error) {
	bad := func(what string) ([]ReturnedRow, error) {
		return nil, protocolErrorf(command, "RETURNING reply: %s", what)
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
				return nil, annotate(command, err)
			}
			row.Values[column.Name] = value
		}
		decoded = append(decoded, row)
	}
	return decoded, nil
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

// DefaultTxRetries is how many times [Client.Transaction] runs a transaction
// again after a conflict, unless [TxRetries] says otherwise.
const DefaultTxRetries = 5

// The pause before running a transaction again grows from txBackoffMin and
// stays below txBackoffMax; each pause is drawn at random from its upper half.
const (
	txBackoffMin = time.Millisecond
	txBackoffMax = 10 * time.Millisecond
)

// TxOption configures [Client.Transaction].
type TxOption func(*txOptions)

type txOptions struct {
	retries   int
	readOnly  bool
	tag       []byte
	id        []byte
	idRetries int
	// route follows the ranges over the attempts of the transaction.
	route *route
}

// TxReadOnly runs the transaction as BEGIN READ ONLY. It reads a common
// snapshot without a chunk read set, so --txn-max-read-chunks does not apply.
// The server refuses writes and still checks the tables used. COMMIT returns
// zero on success.
func TxReadOnly() TxOption {
	return func(o *txOptions) { o.readOnly = true }
}

// TxRetries sets how many times [Client.Transaction] runs the transaction
// again after a conflict. Zero runs it once.
func TxRetries(n int) TxOption {
	return func(o *txOptions) { o.retries = max(0, n) }
}

// Transaction runs fn atomically and returns [CommitResult.Version]: the
// shared version of written chunks, the highest version when several tables
// changed, or zero when nothing changes. Use [Client.TransactionWithResult]
// for the version of each table.
// Reads can span tables at one snapshot cut and include the transaction's own writes.
// All writes apply together when fn returns nil and commit succeeds.
//
// A conflict applies no writes and retries fn up to [DefaultTxRetries] times after the first attempt.
// [TxRetries] changes this limit; exhausted attempts return [ConflictError].
// Keep external effects outside fn because it can run again, and return statement errors.
// Other callback errors roll back without retrying; transport failures can leave the outcome unknown.
// [TxID] with [TxIDRetries] settles an unknown outcome.
//
// Transaction holds the connection until it ends; other requests on that Client wait.
// Use only [Tx] methods inside fn; calling the originating Client can wait until its context expires.
// Use [Pool] to keep other work running.
//
// A transaction uses one range of the sharded tables, or only tables that are
// not sharded. Its first statement on a chunk decides which one, and another
// range gives a [*CrossRangeError]. If the range moves before COMMIT, nothing is
// written and fn runs again at the new place, like after another conflict.
func (c *Client) Transaction(ctx context.Context, fn func(tx *Tx) error, opts ...TxOption) (uint64, error) {
	result, err := c.TransactionWithResult(ctx, fn, opts...)
	return result.Version, err
}

// txBackoff pauses before attempt+1 runs.
func txBackoff(ctx context.Context, attempt int) error {
	ceiling := min(txBackoffMin<<min(attempt, 8), txBackoffMax)
	pause := ceiling/2 + rand.N(ceiling/2+1)
	timer := time.NewTimer(pause)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return timeoutErrorf("BEGIN", ctx.Err(), "%s", ctx.Err())
	}
}

// begin opens a transaction and returns its connection.
func (c *Client) begin(ctx context.Context, options txOptions) (*conn, error) {
	const command = "BEGIN"
	established, err := c.connectionFor(ctx, options.readOnly)
	if err != nil {
		return nil, err
	}
	if options.id != nil {
		if err := requireFeature(established.info, command, featureRequestIDs); err != nil {
			return nil, err
		}
	}
	begin := command
	if options.readOnly {
		begin = "BEGIN READ ONLY"
	}
	var params [][]byte
	begin, params = appendTag(begin, params, options.tag)
	begin, params = appendID(begin, params, options.id)
	reply, err := c.execRead(ctx, established, command, begin, params)
	if err == nil {
		err = expectSimple(reply, command, "OK")
	} else if notStarted(err) {
		return nil, err
	}
	if err != nil {
		// The server may or may not have a transaction open now; dropping the
		// connection makes sure no later request of the client runs in one.
		_ = established.shutdown(connectionErrorf(command, err, "BEGIN failed: %s", err))
		return nil, err
	}
	return established, nil
}

// runTransaction runs fn once, from BEGIN to COMMIT or ROLLBACK. A returned
// [*ConflictError] means the transaction ended with CONFLICT and may run again.
// In a cluster BEGIN waits for the first statement, which decides the group.
// The transaction is returned after its end, to look up its result.
func (c *Client) runTransaction(ctx context.Context, fn func(tx *Tx) error, options txOptions) (CommitResult, *Tx, error) {
	none := CommitResult{}
	tx := &Tx{home: c, client: c, options: options, tables: make(map[string]bool)}
	greeted, member := false, false
	if c.cluster != nil {
		greeted, member = c.cluster.known()
	}
	if !member {
		if err := tx.enter(ctx, c); err != nil {
			return none, tx, err
		}
		if c.cluster != nil && !greeted {
			_, member = c.cluster.known()
		}
	}
	if member {
		tx.scope = &txScope{r: options.route}
	}
	defer tx.free()
	err := tx.run(fn)
	var conflict *ConflictError
	switch {
	case tx.conflict != nil && (err == nil || errors.As(err, &conflict)):
		// A statement's CONFLICT ended the transaction, which stays on the
		// connection until ROLLBACK.
		tx.rollback(ctx)
		return none, tx, tx.conflict
	case err != nil:
		tx.rollback(ctx)
		return none, tx, err
	}
	if tx.conn == nil {
		if err := tx.enter(ctx, c); err != nil {
			return none, tx, err
		}
	}
	tx.committing = true
	result, err := tx.commit(ctx)
	return result, tx, err
}

// Tx is a transaction passed to [Client.Transaction] or [Pool.Transaction].
// Its methods take the same table and data arguments as Client methods.
// An empty table argument selects the client's default table.
// The first executable statement captures a common cut for tables the session
// can read. Their reads see that snapshot plus any staged writes.
// Writes can change several tables when the server's data directory has the
// commit_groups feature. Otherwise the server refuses them, a server without
// that feature at the first write to a second table and others at COMMIT.
// [Chunk.Version] identifies the chunk state in that snapshot.
// Writes return no version until commit; [Client.Transaction] returns their shared version.
// Commit validates block observations and whole-chunk dependencies.
// [IfVersion] is unavailable.
//
// A Tx supports concurrent use; its statements run one at a time.
// Stop using it when fn returns.
type Tx struct {
	// home is the client that runs the transaction, and client the one for the
	// group that it runs in.
	home, client *Client
	options      txOptions
	// conn is the connection BEGIN was sent on. Every statement goes to it
	// and never to a reconnected one, where it would run outside the
	// transaction; after the connection fails, they fail with its error.
	// In a cluster it is nil until the first statement.
	conn *conn
	// release ends the hold on the connection.
	release func()
	// scope is the range of the transaction, or nil if the server is in no
	// cluster.
	scope *txScope
	// committing is set before COMMIT is sent.
	committing bool

	// mu is held for the whole of each method, so a statement and the
	// transaction state it changes are never interleaved with another.
	mu sync.Mutex
	// done is set once fn returned.
	done bool
	// tables are the tables the statements named, whose cached schemas a
	// CONFLICT table_changed drops.
	tables map[string]bool
	// conflict is the CONFLICT that ended the transaction. No statement but
	// ROLLBACK is sent after it: the server answers each with the same
	// CONFLICT until ROLLBACK or COMMIT closes the transaction.
	conflict error
	// schemas is set in a transaction with an ID. COMMIT compares every
	// statement of a repeat, including DESCRIBE, so the statements must not
	// depend on what the client has cached: each table is described once.
	schemas map[string]*Schema
}

// run closes the Tx to further statements. A panic or Goexit in fn unwinds
// past the usual rollback, so drop the connection in that case.
func (tx *Tx) run(fn func(tx *Tx) error) (err error) {
	returned := false
	defer func() {
		tx.mu.Lock()
		tx.done = true
		tx.mu.Unlock()
		if !returned && tx.conn != nil {
			_ = tx.conn.shutdown(connectionErrorf("", nil, "the transaction function did not return"))
		}
	}()
	err = fn(tx)
	returned = true
	return err
}

// ended records a CONFLICT, which ends the transaction.
func (tx *Tx) ended(err error) {
	var conflict *ConflictError
	if !errors.As(err, &conflict) {
		return
	}
	tx.conflict = err
	if conflict.Reason == ConflictTableChanged {
		for table := range tx.tables {
			tx.client.forgetSchema(table)
			if tx.scope != nil {
				tx.home.cluster.forget(table)
			}
		}
	}
}

func (tx *Tx) tableName(command, table string) (string, error) {
	name, err := tx.client.tableName(command, table)
	if err == nil {
		tx.tables[name] = true
	}
	return name, err
}

// schemaOf returns the cached schema of table, or fetches it with DESCRIBE on
// the transaction's connection.
func (tx *Tx) schemaOf(ctx context.Context, table string) (*Schema, bool, error) {
	if err := tx.ready(ctx); err != nil {
		return nil, true, err
	}
	if tx.schemas != nil {
		if schema := tx.schemas[table]; schema != nil {
			return schema, false, nil
		}
	} else if schema := tx.client.cachedSchema(table, tx.conn); schema != nil {
		return schema, false, nil
	}
	schema, err := tx.fetchSchema(ctx, table)
	if err == nil && tx.schemas != nil {
		tx.schemas[table] = schema
	}
	return schema, true, err
}

func (tx *Tx) refetchSchema(ctx context.Context, table string, _ error) (*Schema, error) {
	if schema := tx.schemas[table]; schema != nil {
		return schema, nil
	}
	return tx.fetchSchema(ctx, table)
}

func (tx *Tx) fetchSchema(ctx context.Context, table string) (*Schema, error) {
	generation := tx.client.beginSchemaFetch(table)
	reply, err := tx.call(ctx, "DESCRIBE "+table, nil)
	return tx.client.keepSchema(table, generation, reply, err, tx.conn)
}

func (tx *Tx) forgetSchema(tables ...string) { tx.client.forgetSchema(tables...) }

// COMMIT can be refused before execution, leaving the transaction open.
// Preserve the original refusal and confirm cleanup before releasing the
// connection. A lost reply must never cause another COMMIT.
func (tx *Tx) commit(ctx context.Context) (CommitResult, error) {
	reply, err := tx.client.execOn(ctx, tx.conn, "COMMIT", "COMMIT", nil)
	if err != nil {
		tx.ended(err)
		if !errors.Is(err, ErrServer) {
			_ = tx.conn.shutdown(connectionErrorf("COMMIT", err, "COMMIT failed: %s", err))
		} else if tx.conflict == nil {
			tx.rollback(ctx)
		}
		return CommitResult{}, err
	}
	return parseCommit("COMMIT", reply)
}

// rollback closes a transaction that is still on the connection, open or
// ended by a statement's CONFLICT. When ROLLBACK does not answer +OK, it drops
// the connection, which rolls the transaction back, so no later request of
// the client runs inside it.
func (tx *Tx) rollback(ctx context.Context) {
	if tx.conn == nil || tx.conn.terminalError() != nil {
		return
	}
	reply, err := tx.client.execOn(ctx, tx.conn, "ROLLBACK", "ROLLBACK", nil)
	if err == nil {
		err = expectSimple(reply, "ROLLBACK", "OK")
	}
	if err != nil {
		_ = tx.conn.shutdown(connectionErrorf("ROLLBACK", err, "ROLLBACK failed: %s", err))
	}
}

// expectNoVersion checks the reply of a write inside a transaction: null, as
// the write applies at COMMIT.
func expectNoVersion(reply Reply, err error, command string) error {
	if err != nil {
		return err
	}
	if reply.Kind != ReplyNull {
		return protocolErrorf(command, "expected _ for a write inside a transaction, got a reply of kind %d", reply.Kind)
	}
	return nil
}

// GetBlock reads block (x, y) like [Client.GetBlock], as of the transaction's
// snapshot and its own writes.
func (tx *Tx) GetBlock(ctx context.Context, table string, x, y int64, columns ...string) (Record, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getBlock(ctx, tx, table, x, y, columns)
}

// SetBlock writes block (x, y) like [Client.SetBlock]; the write applies at
// COMMIT. It takes [If] and [WithArgs]; a condition reads the transaction's
// view. [IfVersion] and [IfAbsent] are refused. COMMIT checks the block's
// snapshot presence and values.
func (tx *Tx) SetBlock(ctx context.Context, table string, x, y int64, values Record, opts ...WriteOption) error {
	clause, err := txBlockClause("SET BLOCK", opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := setBlock(ctx, tx, table, x, y, values, clause)
	return expectNoVersion(reply, err, "SET BLOCK")
}

// DeleteBlock deletes block (x, y) like [Client.DeleteBlock]; the delete
// applies at COMMIT. It takes [If] and [WithArgs] as [Tx.SetBlock] does.
func (tx *Tx) DeleteBlock(ctx context.Context, table string, x, y int64, opts ...WriteOption) error {
	clause, err := txBlockClause("DELETE BLOCK", opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := deleteBlock(ctx, tx, table, x, y, clause)
	return expectNoVersion(reply, err, "DELETE BLOCK")
}

// GetChunk reads chunk (cx, cy) like [Client.GetChunk], as of the
// transaction's snapshot and its own writes.
func (tx *Tx) GetChunk(ctx context.Context, table string, cx, cy int64, columns ...string) (*Chunk, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getChunk(ctx, tx, table, cx, cy, columns)
}

// GetChunkRaw reads chunk (cx, cy) like [Client.GetChunkRaw], as of the
// transaction's snapshot and its own writes.
func (tx *Tx) GetChunkRaw(ctx context.Context, table string, cx, cy int64, columns ...string) ([]byte, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getChunkRaw(ctx, tx, table, cx, cy, columns)
}

// SetChunk replaces chunk (cx, cy) like [Client.SetChunk]; the write applies
// at COMMIT.
func (tx *Tx) SetChunk(ctx context.Context, table string, cx, cy int64, chunk *Chunk) error {
	return tx.SetChunkWithOptions(ctx, table, cx, cy, chunk)
}

// SetChunkWithOptions stages the write with optional [WithPublish] and [WithTag].
func (tx *Tx) SetChunkWithOptions(ctx context.Context, table string, cx, cy int64, chunk *Chunk, opts ...WriteOption) error {
	clause, err := txChunkClause(opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := setChunk(ctx, tx, table, cx, cy, chunk, clause)
	return expectNoVersion(reply, err, "SET CHUNK")
}

// SetChunkRaw replaces chunk (cx, cy) with a chunk form like
// [Client.SetChunkRaw]; the write applies at COMMIT.
func (tx *Tx) SetChunkRaw(ctx context.Context, table string, cx, cy int64, form []byte) error {
	return tx.SetChunkRawWithOptions(ctx, table, cx, cy, form)
}

// SetChunkRawWithOptions stages the write with optional [WithPublish] and [WithTag].
func (tx *Tx) SetChunkRawWithOptions(ctx context.Context, table string, cx, cy int64, form []byte, opts ...WriteOption) error {
	clause, err := txChunkClause(opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := setChunkRaw(ctx, tx, table, cx, cy, form, clause)
	return expectNoVersion(reply, err, "SET CHUNK")
}

// GetArea reads an area like [Client.GetArea], as of the transaction's
// snapshot and its own writes.
func (tx *Tx) GetArea(ctx context.Context, table string, cx0, cy0, cx1, cy1 int64, columns ...string) ([]AreaChunk, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getArea(ctx, tx, table, areaPage2D(cx0, cy0, cx1, cy1, nil, AreaPageOptions{}), columns)
}

// GetAreaAround reads an area like [Client.GetAreaAround], as of the
// transaction's snapshot and its own writes.
func (tx *Tx) GetAreaAround(ctx context.Context, table string, cx, cy, radius int64, columns ...string) ([]AreaChunk, error) {
	area, err := areaAround(cx, cy, radius)
	if err != nil {
		return nil, err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getArea(ctx, tx, table, area, columns)
}

// GetBlock3D reads a three-dimensional block from the transaction snapshot.
func (tx *Tx) GetBlock3D(ctx context.Context, table string, x, y, z int64, columns ...string) (Record, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getBlock(ctx, tx, table, x, y, columns, z)
}

// GetBlock3DWithOptions reads a snapshot block with selected version metadata.
func (tx *Tx) GetBlock3DWithOptions(ctx context.Context, table string, x, y, z int64, opts ReadOptions, columns ...string) (BlockRead, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getBlockWithOptions(ctx, tx, table, x, y, opts, columns, z)
}

// GetBlock3DWithMetadata reads a snapshot block and both version fields.
func (tx *Tx) GetBlock3DWithMetadata(ctx context.Context, table string, x, y, z int64, columns ...string) (BlockRead, error) {
	return tx.GetBlock3DWithOptions(ctx, table, x, y, z, ReadOptions{WithVersion: true, WithSchema: true}, columns...)
}

// SetBlock3D stages a three-dimensional block update for COMMIT.
func (tx *Tx) SetBlock3D(ctx context.Context, table string, x, y, z int64, values Record, opts ...WriteOption) error {
	clause, err := txBlockClause("SET BLOCK", opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := setBlock(ctx, tx, table, x, y, values, clause, z)
	return expectNoVersion(reply, err, "SET BLOCK")
}

// DeleteBlock3D stages removal of one three-dimensional block.
func (tx *Tx) DeleteBlock3D(ctx context.Context, table string, x, y, z int64, opts ...WriteOption) error {
	clause, err := txBlockClause("DELETE BLOCK", opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := deleteBlock(ctx, tx, table, x, y, clause, z)
	return expectNoVersion(reply, err, "DELETE BLOCK")
}

// GetChunk3D reads one three-dimensional chunk from the snapshot.
func (tx *Tx) GetChunk3D(ctx context.Context, table string, x, y, z int64, columns ...string) (*Chunk, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getChunk(ctx, tx, table, x, y, columns, z)
}

// GetChunkRaw3D reads one snapshot chunk as an opaque form.
func (tx *Tx) GetChunkRaw3D(ctx context.Context, table string, x, y, z int64, columns ...string) ([]byte, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getChunkRaw(ctx, tx, table, x, y, columns, z)
}

// SetChunk3D stages a complete chunk replacement for COMMIT.
func (tx *Tx) SetChunk3D(ctx context.Context, table string, x, y, z int64, chunk *Chunk) error {
	return tx.SetChunk3DWithOptions(ctx, table, x, y, z, chunk)
}

// SetChunk3DWithOptions stages the write with optional [WithPublish] and [WithTag].
func (tx *Tx) SetChunk3DWithOptions(ctx context.Context, table string, x, y, z int64, chunk *Chunk, opts ...WriteOption) error {
	clause, err := txChunkClause(opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := setChunk(ctx, tx, table, x, y, chunk, clause, z)
	return expectNoVersion(reply, err, "SET CHUNK")
}

// SetChunkRaw3D stages a complete opaque chunk form for COMMIT.
func (tx *Tx) SetChunkRaw3D(ctx context.Context, table string, x, y, z int64, form []byte) error {
	return tx.SetChunkRaw3DWithOptions(ctx, table, x, y, z, form)
}

// SetChunkRaw3DWithOptions stages the write with optional [WithPublish] and [WithTag].
func (tx *Tx) SetChunkRaw3DWithOptions(ctx context.Context, table string, x, y, z int64, form []byte, opts ...WriteOption) error {
	clause, err := txChunkClause(opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := setChunkRaw(ctx, tx, table, x, y, form, clause, z)
	return expectNoVersion(reply, err, "SET CHUNK")
}

// GetArea3D reads an inclusive chunk box from the transaction snapshot.
func (tx *Tx) GetArea3D(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, columns ...string) ([]AreaChunk3D, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	result, err := getArea3D(ctx, tx, table, areaPage3D(x0, y0, z0, x1, y1, z1, nil, AreaPageOptions3D{}), false, columns)
	return result.Chunks, err
}

// GetArea3DWithSchema reads a snapshot box and its schema version.
func (tx *Tx) GetArea3DWithSchema(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, columns ...string) (AreaRead3D, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getArea3D(ctx, tx, table, areaPage3D(x0, y0, z0, x1, y1, z1, nil, AreaPageOptions3D{}), true, columns)
}

// GetAreaAround3D reads a ball of chunk coordinates from the snapshot.
func (tx *Tx) GetAreaAround3D(ctx context.Context, table string, x, y, z, radius int64, columns ...string) ([]AreaChunk3D, error) {
	area, err := areaAround3D(x, y, z, radius)
	if err != nil {
		return nil, err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	result, err := getArea3D(ctx, tx, table, area, false, columns)
	return result.Chunks, err
}

const maxWriteTagBytes = 256

// WithTag sends TAG on a block or chunk write. It overrides the session's
// default_tag. A nil or empty slice sends an explicit empty tag.
// Within a transaction it must match the tag selected at BEGIN.
func WithTag(tag []byte) WriteOption {
	tag = append([]byte{}, tag...)
	return func(o *writeOptions) { o.tag = tag }
}

// TxTag sends TAG on BEGIN and selects the tag for every write in the
// transaction. A nil or empty slice overrides default_tag with an empty tag.
// TxTag cannot be combined with [TxReadOnly].
func TxTag(tag []byte) TxOption {
	tag = append([]byte{}, tag...)
	return func(o *txOptions) { o.tag = tag }
}

func validateTag(command string, tag []byte) error {
	if len(tag) > maxWriteTagBytes {
		return requestErrorf(command, "TAG takes at most %d bytes", maxWriteTagBytes)
	}
	return nil
}

func validateWriteMetadata(command string, options writeOptions) error {
	if options.allowSplit {
		return requestErrorf(command, "AllowSplit belongs to SetChunks")
	}
	if err := validatePublish(command, options.publish); err != nil {
		return err
	}
	if err := validateTag(command, options.tag); err != nil {
		return err
	}
	return validateID(command, options.id, options.idRetries)
}

func appendTag(statement string, params [][]byte, tag []byte) (string, [][]byte) {
	if tag == nil {
		return statement, params
	}
	return statement + " TAG $" + strconv.Itoa(len(params)+1), append(params, tag)
}
