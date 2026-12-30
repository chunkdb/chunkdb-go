package chunkdb

import (
	"context"
	"strconv"
	"strings"

	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// ReplyKind is the RESP3 type of a [Reply].
type ReplyKind = wire.ReplyKind

// Reply is one decoded server reply. Only the fields belonging to Kind are set.
type Reply = wire.Reply

// MapEntry is one key/value pair of a [ReplyMap].
type MapEntry = wire.MapEntry

const (
	// ReplySimple holds a simple string.
	ReplySimple = wire.ReplySimple
	// ReplyError holds a server error. [Client.Do] returns it as an
	// error, never as a Reply.
	ReplyError = wire.ReplyError
	// ReplyInteger holds an integer; read it with [Reply.Int64] or [Reply.Uint64].
	ReplyInteger = wire.ReplyInteger
	// ReplyDouble holds a floating-point value, including infinities and NaN.
	ReplyDouble = wire.ReplyDouble
	// ReplyBoolean holds a boolean.
	ReplyBoolean = wire.ReplyBoolean
	// ReplyNull means NULL or an absent block.
	ReplyNull = wire.ReplyNull
	// ReplyBulk holds a byte string.
	ReplyBulk = wire.ReplyBulk
	// ReplyArray holds a list of replies.
	ReplyArray = wire.ReplyArray
	// ReplyMap holds key/value pairs.
	ReplyMap = wire.ReplyMap
	// ReplyPush carries an unsolicited WATCH event.
	ReplyPush = wire.ReplyPush
	// ReplyBigNumber holds an exact integer of arbitrary size.
	ReplyBigNumber = wire.ReplyBigNumber
)

// MaxBulkBytes bounds a single bulk string the client accepts.
const MaxBulkBytes = wire.MaxBulkBytes

func replyKeyIs(reply Reply, key string) bool {
	return (reply.Kind == ReplyBulk && string(reply.Bulk) == key) ||
		(reply.Kind == ReplySimple && reply.Text == key)
}

// Do runs [Client.Do] on a leased client.
func (p *Pool) Do(ctx context.Context, statement string, params ...[]byte) (Reply, error) {
	ctx, statement, err := takeAfter(ctx, statement)
	if err != nil {
		return Reply{}, err
	}
	if err := checkOneShot(statement, p.group != nil); err != nil {
		return Reply{}, err
	}
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (Reply, error) {
		return c.schemaStatement(ctx, statement, params, tableStatementTargets(statement)...)
	})
}

// Ping runs [Client.Ping] on a leased client.
func (p *Pool) Ping(ctx context.Context) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) { return struct{}{}, c.Ping(ctx) })
	return err
}

// Do sends one CQL statement with encoded parameters and returns its decoded reply.
// Use [EncodeValue] for parameters; nil means NULL.
// Statements containing CR or LF are rejected before sending.
// Server rejections return [Error] or a specialized permission, version, schema, or conflict error.
//
// Use [Client.Transaction] for transactions, [Client.Watch] and its variants
// for subscriptions, and [Client.OpenReplicationPeer] for peer commands.
// Do rejects these connection-bound commands, including on a leased client.
// In a managed group it also rejects HELLO, AUTH and every REPLICATION statement.
// An AFTER clause before the statement replaces the position that ctx or the
// client requires. Its WITHIN should be below [Options.CommandTimeout].
//
// BACKUP TO paths refer to the server's filesystem. Use [Client.BackupStream]
// for BACKUP STREAM.
// Table statements invalidate the affected cached schemas, including renames,
// swaps, restores and table changes inside MIGRATE.
func (c *Client) Do(ctx context.Context, statement string, params ...[]byte) (Reply, error) {
	ctx, statement, err := takeAfter(ctx, statement)
	if err != nil {
		return Reply{}, err
	}
	if err := checkOneShot(statement, c.opts.group != nil); err != nil {
		return Reply{}, err
	}
	return c.schemaStatement(ctx, statement, params, tableStatementTargets(statement)...)
}

func checkOneShot(statement string, managed bool) error {
	verb := strings.ToUpper(routing.TakeToken(&statement))
	switch verb {
	case "BEGIN", "COMMIT", "ROLLBACK":
		return requestErrorf(verb, "use Transaction for transaction control")
	case "WATCH", "ACK", "UNWATCH":
		return requestErrorf(verb, "use Watch, WatchCatalog or WatchReplication for subscriptions")
	case "REPLICATION":
		switch object := strings.ToUpper(routing.TakeToken(&statement)); object {
		case "HELLO", "FETCH":
			return requestErrorf(verb+" "+object, "use OpenReplicationPeer for a dedicated peer connection")
		}
		if managed {
			return requestErrorf(verb, "peer statements cannot use a managed group connection")
		}
	case "HELLO", "AUTH":
		if managed {
			return requestErrorf(verb, "a managed group connection owns its login")
		}
	}
	return nil
}

// call runs one statement: it reserves a pipeline slot, sends the statement
// with its parameters, and returns the reply.
func (c *Client) call(ctx context.Context, statement string, params [][]byte, options ...areaReplyOptions) (Reply, error) {
	return c.callStatement(ctx, statement, params, nil, options...)
}

func (c *Client) callStatement(ctx context.Context, statement string, params [][]byte, tables []string, options ...areaReplyOptions) (Reply, error) {
	command := routing.Command(statement)
	if len(c.opts.addresses) != 0 {
		if err := checkRoutedStatement(command, statement); err != nil {
			return Reply{}, err
		}
	}
	mutating, reserved := ctx.Value(schemaSlotKey{c}).(bool)
	if !reserved {
		release, err := c.acquireSlot(ctx, command)
		if err != nil {
			return Reply{}, err
		}
		defer release()
	}
	if len(tables) != 0 || command == "APPLY CATALOG" {
		if !mutating {
			release, err := c.schemaGate().enter(ctx, true)
			if err != nil {
				return Reply{}, annotate(command, err)
			}
			defer release()
		}
		// Catalog replay can change several names even on an error.
		defer c.invalidateSchemas(tables)
	}
	return c.exec(ctx, command, statement, params, options...)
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
	if c.opts.group == nil && len(c.opts.addresses) != 0 && table != c.opts.table {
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

// session runs the block, chunk and area statements and supplies the schemas
// they encode and decode values with: a [Client], or a [Tx], which sends on
// its transaction's connection, including DESCRIBE.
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

// Ping checks that the connection is alive.
func (c *Client) Ping(ctx context.Context) error {
	reply, err := c.call(ctx, "PING", nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, "PING", "PONG")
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

// call sends one statement of the transaction on its connection. It refuses
// statements after fn returned, and after a CONFLICT, which the server would
// answer with the same CONFLICT.
func (tx *Tx) call(ctx context.Context, statement string, params [][]byte, options ...areaReplyOptions) (Reply, error) {
	command := routing.Command(statement)
	if tx.done {
		return Reply{}, requestErrorf(command, "the transaction has ended")
	}
	if tx.conflict != nil {
		return Reply{}, tx.conflict
	}
	if err := tx.ready(ctx); err != nil {
		return Reply{}, err
	}
	if err := checkLimits(tx.conn.info, command, statement, params); err != nil {
		return Reply{}, err
	}
	reply, err := tx.client.execOn(ctx, tx.conn, command, statement, params, options...)
	tx.ended(err)
	return reply, err
}
