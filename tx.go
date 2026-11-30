package chunkdb

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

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
	retries  int
	readOnly bool
	tag      []byte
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

// Transaction runs fn atomically and returns the shared version of written chunks, or zero when nothing changes.
// Reads can span tables at one snapshot cut and include the transaction's own writes to one table.
// All writes apply together when fn returns nil and commit succeeds.
//
// A conflict applies no writes and retries fn up to [DefaultTxRetries] times after the first attempt.
// [TxRetries] changes this limit; exhausted attempts return [ConflictError].
// Keep external effects outside fn because it can run again, and return statement errors.
// Other callback errors roll back without retrying; transport failures can leave the outcome unknown.
//
// Transaction holds the connection until it ends; other requests on that Client wait.
// Use only [Tx] methods inside fn; calling the originating Client can wait until its context expires.
// Use [Pool] to keep other work running.
func (c *Client) Transaction(ctx context.Context, fn func(tx *Tx) error, opts ...TxOption) (uint64, error) {
	options := txOptions{retries: DefaultTxRetries}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	if options.readOnly && options.tag != nil {
		return 0, requestErrorf("BEGIN", "READ ONLY cannot be combined with TAG")
	}
	if err := validateTag("BEGIN", options.tag); err != nil {
		return 0, err
	}

	release, err := c.holdConnection(ctx, "BEGIN")
	if err != nil {
		return 0, err
	}
	defer release()

	for attempt := 0; ; attempt++ {
		version, err := c.runTransaction(ctx, fn, options)
		var conflict *ConflictError
		if !errors.As(err, &conflict) || attempt >= options.retries {
			return version, err
		}
		if err := txBackoff(ctx, attempt); err != nil {
			return 0, err
		}
	}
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

// runTransaction runs fn once, from BEGIN to COMMIT or ROLLBACK. A returned
// [*ConflictError] means the transaction ended with CONFLICT and may run again.
func (c *Client) runTransaction(ctx context.Context, fn func(tx *Tx) error, options txOptions) (uint64, error) {
	established, err := c.connection(ctx)
	if err != nil {
		return 0, err
	}
	begin := "BEGIN"
	if options.readOnly {
		begin = "BEGIN READ ONLY"
	}
	var params [][]byte
	if options.tag != nil {
		begin, params = appendTag(begin, nil, options.tag)
		if err := checkLimits(established.info, "BEGIN", begin, params); err != nil {
			return 0, err
		}
	}
	reply, err := c.execOn(ctx, established, "BEGIN", begin, params)
	if err == nil {
		err = expectSimple(reply, "BEGIN", "OK")
	}
	if err != nil {
		// The server may or may not have a transaction open now; dropping the
		// connection makes sure no later request of the client runs in one.
		_ = established.shutdown(connectionErrorf("BEGIN", err, "BEGIN failed: %s", err))
		return 0, err
	}

	// Until COMMIT a lost reply leaves nothing applied: the server rolls the
	// transaction back when the connection closes.
	established.inTransaction.Store(true)
	defer established.inTransaction.Store(false)
	tx := &Tx{client: c, conn: established, tables: make(map[string]bool)}
	err = tx.run(fn)
	var conflict *ConflictError
	switch {
	case tx.conflict != nil && (err == nil || errors.As(err, &conflict)):
		// A statement's CONFLICT ended the transaction, which stays on the
		// connection until ROLLBACK.
		tx.rollback(ctx)
		return 0, tx.conflict
	case err != nil:
		tx.rollback(ctx)
		return 0, err
	}
	return tx.commit(ctx)
}

// Tx is a transaction passed to [Client.Transaction] or [Pool.Transaction].
// Its methods take the same table and data arguments as Client methods.
// An empty table argument selects the client's default table.
// The first executable statement captures a common cut for tables the session
// can read. Their reads see that snapshot plus any staged writes.
// The first staged write selects the only writable table in this transaction.
// A write to a second table is refused and the earlier writes stay staged.
// [Chunk.Version] identifies the chunk state in that snapshot.
// Writes return no version until commit; [Client.Transaction] returns their shared version.
// Commit validates block observations and whole-chunk dependencies.
// [IfVersion] is unavailable.
//
// A Tx supports concurrent use; its statements run one at a time.
// Stop using it when fn returns.
type Tx struct {
	client *Client
	// conn is the connection BEGIN was sent on. Every statement goes to it
	// and never to a reconnected one, where it would run outside the
	// transaction; after the connection fails, they fail with its error.
	conn *conn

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
	// closed is set once COMMIT was sent: the server has closed the
	// transaction, and ROLLBACK is not needed.
	closed bool
}

// run calls fn and then closes the Tx to further statements. A panic in fn
// drops the connection, which rolls the transaction back, before it goes on.
func (tx *Tx) run(fn func(tx *Tx) error) (err error) {
	defer func() {
		tx.mu.Lock()
		tx.done = true
		tx.mu.Unlock()
		if r := recover(); r != nil {
			_ = tx.conn.shutdown(connectionErrorf("", nil, "the transaction function panicked"))
			panic(r)
		}
	}()
	return fn(tx)
}

// call sends one statement of the transaction on its connection. It refuses
// statements after fn returned, and after a CONFLICT, which the server would
// answer with the same CONFLICT.
func (tx *Tx) call(ctx context.Context, statement string, params [][]byte, options ...areaReplyOptions) (Reply, error) {
	command := commandOf(statement)
	if tx.done {
		return Reply{}, requestErrorf(command, "the transaction has ended")
	}
	if tx.conflict != nil {
		return Reply{}, tx.conflict
	}
	if err := checkLimits(tx.conn.info, command, statement, params); err != nil {
		return Reply{}, err
	}
	reply, err := tx.client.execOn(ctx, tx.conn, command, statement, params, options...)
	tx.ended(err)
	return reply, err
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
	if schema := tx.client.cachedSchema(table, tx.conn); schema != nil {
		return schema, false, nil
	}
	schema, err := tx.fetchSchema(ctx, table)
	return schema, true, err
}

func (tx *Tx) refetchSchema(ctx context.Context, table string, _ error) (*Schema, error) {
	return tx.fetchSchema(ctx, table)
}

func (tx *Tx) fetchSchema(ctx context.Context, table string) (*Schema, error) {
	generation := tx.client.beginSchemaFetch(table)
	reply, err := tx.call(ctx, "DESCRIBE "+table, nil)
	return tx.client.keepSchema(table, generation, reply, err)
}

func (tx *Tx) forgetSchema(tables ...string) { tx.client.forgetSchema(tables...) }

// commit sends COMMIT, whose reply closes the transaction in any case. When
// COMMIT was not sent or got no reply, it drops the connection, which rolls
// back a transaction the server may still have open, so no later request of
// the client runs inside it.
func (tx *Tx) commit(ctx context.Context) (uint64, error) {
	tx.closed = true
	reply, err := tx.client.execOn(ctx, tx.conn, "COMMIT", "COMMIT", nil)
	if err != nil {
		tx.ended(err)
		if !errors.Is(err, ErrServer) {
			_ = tx.conn.shutdown(connectionErrorf("COMMIT", err, "COMMIT failed: %s", err))
		}
		return 0, err
	}
	if reply.Kind == ReplyNull {
		return 0, nil
	}
	return versionOf(reply, "COMMIT")
}

// rollback closes a transaction that is still on the connection, open or
// ended by a statement's CONFLICT. When ROLLBACK does not answer +OK, it drops
// the connection, which rolls the transaction back, so no later request of
// the client runs inside it.
func (tx *Tx) rollback(ctx context.Context) {
	if tx.closed || tx.conn.terminalError() != nil {
		return
	}
	tx.closed = true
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
	return getArea(ctx, tx, table, areaRange(cx0, cy0, cx1, cy1), columns)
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
	result, err := getArea3D(ctx, tx, table, areaRange3D(x0, y0, z0, x1, y1, z1), false, columns)
	return result.Chunks, err
}

// GetArea3DWithSchema reads a snapshot box and its schema version.
func (tx *Tx) GetArea3DWithSchema(ctx context.Context, table string, x0, y0, z0, x1, y1, z1 int64, columns ...string) (AreaRead3D, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getArea3D(ctx, tx, table, areaRange3D(x0, y0, z0, x1, y1, z1), true, columns)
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
