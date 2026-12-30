package chunkdb

import (
	"context"
	"crypto/rand"
	"errors"
	randv2 "math/rand/v2"
	"strconv"
	"time"
)

const (
	maxRequestIDBytes = 64
	featureRequestIDs = "request_ids"
)

// The pause before repeating a request with an unknown outcome doubles from
// idBackoffMin and stays below idBackoffMax.
const (
	idBackoffMin = 50 * time.Millisecond
	idBackoffMax = 2 * time.Second
)

// NewRequestID returns a random ID for [WithID] or [TxID].
func NewRequestID() []byte {
	id := make([]byte, 16)
	_, _ = rand.Read(id) // It never fails: see crypto/rand.
	return id
}

// WithID sends ID on a block write or a single-chunk write. The server
// applies the request once and answers every repeat of it with the version of
// the first commit. A repeat needs the same user, values, options and tag.
// The same ID with another request fails with [ReasonIDReused].
//
// Use a new ID of 1 to 64 bytes for each request, such as [NewRequestID].
// Results stay known for a limited time: see [ServerLimits.RequestIDWindowMS].
// The server must report the request_ids capability. Inside a transaction use
// [TxID] instead.
func WithID(id []byte) WriteOption {
	id = append([]byte{}, id...)
	return func(o *writeOptions) { o.id = id }
}

// WithIDRetries lets the client repeat a write that has an ID up to n times
// while its outcome is unknown: after a lost reply or OUTCOME_UNKNOWN. The
// default is zero, and other errors never cause a repeat.
//
// The repeats end with the context, or when the server can forget the result.
// If the outcome is still unknown then, the error has [RetryUnknownOutcome].
// It needs a direct address or a managed group, because a promoted follower
// does not know the IDs of its former primary.
func WithIDRetries(n int) WriteOption {
	return func(o *writeOptions) { o.idRetries = max(0, n) }
}

// TxID sends ID on BEGIN. The server applies the transaction once, and COMMIT
// answers a repeat of the same statements with the first result. The rules
// for the ID are those of [WithID]. It cannot be combined with [TxReadOnly].
// The transaction describes each table it uses, whatever the client has
// cached, so the same function calls always send the same statements.
func TxID(id []byte) TxOption {
	id = append([]byte{}, id...)
	return func(o *txOptions) { o.id = id }
}

// TxIDRetries lets [Client.Transaction] settle a transaction that has an ID
// and whose COMMIT has an unknown outcome, in up to n attempts. An attempt
// looks the ID up with SHOW COMMIT and returns the result if the transaction
// applied. Otherwise it runs the function again under the same ID, so the
// function reads current data. The default is zero.
//
// The limits of [WithIDRetries] apply.
func TxIDRetries(n int) TxOption {
	return func(o *txOptions) { o.idRetries = max(0, n) }
}

func validateID(command string, id []byte, retries int) error {
	if id == nil {
		if retries > 0 {
			return requestErrorf(command, "repeating a request needs an ID")
		}
		return nil
	}
	if len(id) == 0 || len(id) > maxRequestIDBytes {
		return requestErrorf(command, "ID takes 1 to %d bytes", maxRequestIDBytes)
	}
	return nil
}

func appendID(statement string, params [][]byte, id []byte) (string, [][]byte) {
	if id == nil {
		return statement, params
	}
	return statement + " ID $" + strconv.Itoa(len(params)+1), append(params, id)
}

func requireFeature(info *ServerInfo, command, feature string) error {
	if !info.Supports(feature) {
		return requestErrorf(command, "the server does not support %s", feature)
	}
	return nil
}

// CommitResult is the reply of COMMIT.
type CommitResult struct {
	// Version is the revision shared by the changed chunks of the table. It is
	// the highest revision when several tables changed, and zero when nothing
	// changed. Revisions of different tables are not comparable.
	Version uint64
	// Txn identifies a commit that wrote several tables or had an ID. It is
	// zero for other commits.
	Txn uint64
	// Versions holds the revision of each written table when Txn is set. A nil
	// value is a table whose writes changed nothing.
	Versions map[string]*uint64
}

// CommitStatus is the result of a request with an ID. Durability is "synced"
// when the commit and its ID survive a crash.
type CommitStatus struct {
	CommitResult
	Durability string
}

func parseCommit(command string, reply Reply) (CommitResult, error) {
	switch reply.Kind {
	case ReplyNull:
		return CommitResult{}, nil
	case ReplyInteger:
		version, err := versionOf(reply, command)
		return CommitResult{Version: version}, err
	}
	bad := func(field string) (CommitResult, error) {
		return CommitResult{}, protocolErrorf(command, "the commit result has an invalid %s", field)
	}
	fields, err := replyFields(command, reply)
	if err != nil {
		return CommitResult{}, err
	}
	var result CommitResult
	if result.Txn, err = fieldUint64(command, fields, "txn"); err != nil || result.Txn == 0 {
		return bad("txn")
	}
	versions := fields["versions"]
	if versions.Kind != ReplyMap {
		return bad("versions")
	}
	result.Versions = make(map[string]*uint64, len(versions.Map))
	for _, entry := range versions.Map {
		revision, err := nullableUint64(entry.Value)
		if entry.Key.Kind != ReplyBulk || err != nil {
			return bad("versions")
		}
		result.Versions[string(entry.Key.Bulk)] = revision
		if revision != nil {
			result.Version = max(result.Version, *revision)
		}
	}
	return result, nil
}

// ShowCommit looks up the result of a write or transaction that the same user
// sent with id. It returns nil when the server knows no commit with that ID.
// A running commit with the ID finishes first.
//
// The results of sharded tables are in the groups of their ranges. ShowCommit
// asks every group of the range maps that the client has read. Call
// [Client.RangeMap] first in a client that has not used the table yet.
func (c *Client) ShowCommit(ctx context.Context, id []byte) (*CommitStatus, error) {
	status, err := c.ownCommit(ctx, id)
	if status != nil || c.cluster == nil || err != nil && !outcomeOfGroup(err) {
		return status, err
	}
	for _, group := range c.cluster.otherGroups() {
		peer, groupErr := c.peer(ctx, group)
		if groupErr == nil {
			status, groupErr = peer.ownCommit(ctx, id)
		}
		if groupErr == nil && status != nil {
			return status, nil
		}
		if err == nil {
			err = groupErr
		}
	}
	return nil, err
}

// outcomeOfGroup reports an error after which another group can still know the
// commit.
func outcomeOfGroup(err error) bool {
	return isTransportFailure(err) || IsCode(err, CodeOutcomeUnknown) || leaderRefusal(err)
}

func (c *Client) ownCommit(ctx context.Context, id []byte) (*CommitStatus, error) {
	return c.showCommit(ctx, id, func(ctx context.Context, command, statement string, params [][]byte) (Reply, error) {
		info, err := c.areaInfo(ctx)
		if err != nil {
			return Reply{}, err
		}
		if err := requireFeature(info, command, featureRequestIDs); err != nil {
			return Reply{}, err
		}
		return c.call(ctx, statement, params)
	})
}

// ShowCommit runs [Client.ShowCommit] on a leased client.
func (p *Pool) ShowCommit(ctx context.Context, id []byte) (*CommitStatus, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (*CommitStatus, error) {
		return c.ShowCommit(ctx, id)
	})
}

type statementSender func(ctx context.Context, command, statement string, params [][]byte) (Reply, error)

func (c *Client) showCommit(ctx context.Context, id []byte, send statementSender) (*CommitStatus, error) {
	const command = "SHOW COMMIT"
	if id == nil {
		id = []byte{}
	}
	if err := validateID(command, id, 0); err != nil {
		return nil, err
	}
	reply, err := send(ctx, command, command+" $1", [][]byte{id})
	if err != nil || reply.Kind == ReplyNull {
		return nil, err
	}
	if reply.Kind != ReplyMap {
		return nil, protocolErrorf(command, "expected a commit result")
	}
	status := &CommitStatus{}
	if status.CommitResult, err = parseCommit(command, reply); err != nil {
		return nil, err
	}
	durability, _ := reply.Lookup("durability")
	if durability.Kind != ReplyBulk {
		return nil, protocolErrorf(command, "the commit result has an invalid durability")
	}
	status.Durability = string(durability.Bulk)
	return status, nil
}

// sendWrite sends a complete write statement. A write with an ID and
// [WithIDRetries] repeats the same bytes while its outcome is unknown.
func sendWrite(ctx context.Context, s session, statement string, params [][]byte, clause blockClause) (Reply, error) {
	c, ok := s.(*Client)
	if clause.id == nil || !ok {
		return s.call(ctx, statement, params)
	}
	command := clause.command
	if err := c.checkIDRetries(command, clause.idRetries); err != nil {
		return Reply{}, err
	}
	info, err := c.areaInfo(ctx)
	if err != nil {
		return Reply{}, err
	}
	if err := requireFeature(info, command, featureRequestIDs); err != nil {
		return Reply{}, err
	}
	started := time.Now()
	reply, err := c.call(ctx, statement, params)
	if err == nil || clause.idRetries == 0 || !outcomeUnknown(err) {
		return reply, err
	}
	repeats := newIDRepeats(err, clause.idRetries, started, info)
	// The connection chosen for the first attempt can be gone.
	ctx = context.WithValue(ctx, connectionContextKey{}, (*conn)(nil))
	owner, _ := ctx.Value(ownerKey{}).(ownerFunc)
	for repeats.wait(ctx, err) {
		if owner != nil {
			if present := owner(ctx, nil); present != nil {
				c = present
			}
		}
		reply, err = c.call(ctx, statement, params)
		// To follow a range costs no repeat, because the server looked for the ID
		// first and refused the write only then.
		for owner != nil && rangeRefusal(err) != "" {
			successor := owner(ctx, err)
			if successor == nil {
				break
			}
			c = successor
			reply, err = c.call(ctx, statement, params)
		}
		if err == nil {
			return reply, nil
		}
		switch classifyRepeat(err) {
		case repeatSettled:
			return Reply{}, err
		case repeatStop:
			return Reply{}, repeats.unknown(err)
		}
	}
	return Reply{}, repeats.unknown(err)
}

func (c *Client) checkIDRetries(command string, retries int) error {
	if retries > 0 && c.opts.single {
		return requestErrorf(command, "repeating a request with an ID needs a new connection, which SingleConnection does not open")
	}
	if retries > 0 && len(c.opts.addresses) != 0 && c.opts.group == nil {
		return requestErrorf(command, "repeating a request with an ID needs a single address or a managed group; another server of an address list does not know the ID")
	}
	return nil
}

func outcomeUnknown(err error) bool {
	var typed *Error
	return errors.As(err, &typed) && typed.RetryClass == RetryUnknownOutcome
}

// idRepeats bounds the repeats of one request whose outcome is unknown.
type idRepeats struct {
	first    error
	attempts int
	used     int
	deadline time.Time
}

func newIDRepeats(first error, attempts int, started time.Time, info *ServerInfo) *idRepeats {
	r := &idRepeats{first: first, attempts: attempts}
	// The result is kept from the commit on, which is never before started.
	// A tenth of the window covers the way to the server.
	if window := info.Limits.RequestIDWindowMS; window > 0 && window < uint64((1<<62)/time.Millisecond) {
		r.deadline = started.Add(time.Duration(window) * time.Millisecond / 10 * 9)
	}
	return r
}

// wait pauses before the next repeat. It returns false when none is left.
func (r *idRepeats) wait(ctx context.Context, last error) bool {
	if r.used >= r.attempts {
		return false
	}
	ceiling := min(idBackoffMin<<min(r.used, 8), idBackoffMax)
	pause := ceiling/2 + randv2.N(ceiling/2+1)
	var typed *Error
	if errors.As(last, &typed) && typed.Metadata.RetryAfterMS != nil {
		pause = max(pause, time.Duration(min(*typed.Metadata.RetryAfterMS, 1<<32))*time.Millisecond)
	}
	r.used++
	if !r.deadline.IsZero() && !time.Now().Add(pause).Before(r.deadline) {
		return false
	}
	timer := time.NewTimer(pause)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

// unknown reports that the repeats did not settle the first attempt. It keeps
// [RetryUnknownOutcome], because a refused repeat proves nothing about it.
func (r *idRepeats) unknown(last error) error {
	var first *Error
	if last == r.first || !errors.As(r.first, &first) {
		return r.first
	}
	marked := *first
	marked.Message += "; repeating it did not settle the outcome: " + last.Error()
	marked.Err = errors.Join(r.first, last)
	return &marked
}

type repeatOutcome int

const (
	// repeatStop ends the repeats with the outcome still unknown.
	repeatStop repeatOutcome = iota
	repeatAgain
	// repeatSettled is a refusal the server gives only after it found no
	// commit with this ID, or an ID that belongs to another request.
	repeatSettled
)

func classifyRepeat(err error) repeatOutcome {
	var typed *Error
	if !errors.As(err, &typed) || errors.Is(err, ErrClosed) {
		return repeatStop
	}
	reason := typed.Metadata.Reason
	switch typed.ServerCode {
	case "":
		if isTransportFailure(err) {
			return repeatAgain
		}
	case CodeOutcomeUnknown, CodeBusy, CodeRateLimited, CodeDiskFull, CodeTimeout:
		return repeatAgain
	case CodeVersionMismatch, CodeConditionFailed, CodeSchemaMismatch, CodeCheckFailed:
		return repeatSettled
	case CodeConflict:
		if reason == ConflictDuration {
			// The first request ran longer than the repeat could wait.
			return repeatAgain
		}
	case CodeInternal:
		if reason == ReasonTransactionRecovery {
			return repeatSettled
		}
	case CodeInvalidArgument:
		switch reason {
		case ReasonIDReused, ReasonIDResultTooLarge:
			return repeatSettled
		case ReasonIDTranscript, "not_leader", "stale_term", "no_quorum":
			return repeatAgain
		}
	}
	return repeatStop
}

// TransactionWithResult is [Client.Transaction] returning the whole COMMIT
// reply, which names each table written by a transaction over several tables.
func (c *Client) TransactionWithResult(ctx context.Context, fn func(tx *Tx) error, opts ...TxOption) (CommitResult, error) {
	const command = "BEGIN"
	options := txOptions{retries: DefaultTxRetries}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	if options.readOnly && options.tag != nil {
		return CommitResult{}, requestErrorf(command, "READ ONLY cannot be combined with TAG")
	}
	if options.readOnly && options.id != nil {
		return CommitResult{}, requestErrorf(command, "READ ONLY cannot be combined with ID")
	}
	if err := validateTag(command, options.tag); err != nil {
		return CommitResult{}, err
	}
	if err := validateID(command, options.id, options.idRetries); err != nil {
		return CommitResult{}, err
	}
	if err := c.checkIDRetries(command, options.idRetries); err != nil {
		return CommitResult{}, err
	}

	release, err := c.holdConnection(ctx, command)
	if err != nil {
		return CommitResult{}, err
	}
	defer release()

	var repeats *idRepeats
	for conflicts := 0; ; {
		started := time.Now()
		result, tx, err := c.runTransaction(ctx, fn, options)
		if err == nil {
			return result, nil
		}
		committing := tx.committing
		if tx.scope != nil {
			options.route = tx.scope.r
		}
		var conflict *ConflictError
		again := errors.As(err, &conflict) && conflicts < options.retries
		if again {
			conflicts++
			tx.rangeConflict(ctx, err)
		}
		if repeats == nil {
			if again {
				if err := txBackoff(ctx, conflicts-1); err != nil {
					return CommitResult{}, err
				}
				continue
			}
			if !committing || options.idRetries == 0 || !outcomeUnknown(err) {
				return CommitResult{}, err
			}
			repeats = newIDRepeats(err, options.idRetries, started, tx.client.ServerInfo())
		} else if !again {
			// COMMIT refused as id_reused shows that the lost COMMIT applied
			// after its lookup. Every other refusal of COMMIT is final.
			if committing && classifyRepeat(err) == repeatSettled && !IsReason(err, ReasonIDReused) {
				return CommitResult{}, err
			}
			if classifyRepeat(err) == repeatStop {
				return CommitResult{}, repeats.unknown(err)
			}
		}
		status, err := tx.owner(ctx).lookupCommit(ctx, repeats, options.id, err)
		if err != nil {
			return CommitResult{}, err
		}
		if status != nil {
			return status.CommitResult, nil
		}
	}
}

// lookupCommit asks for the result of the lost COMMIT until the server
// answers. The caller holds every pipeline slot.
func (c *Client) lookupCommit(ctx context.Context, repeats *idRepeats, id []byte, last error) (*CommitStatus, error) {
	for repeats.wait(ctx, last) {
		status, err := c.showCommit(ctx, id, func(ctx context.Context, command, statement string, params [][]byte) (Reply, error) {
			cn, err := c.connectionFor(ctx, false)
			if err != nil {
				return Reply{}, err
			}
			return c.execOn(ctx, cn, command, statement, params)
		})
		if err == nil {
			return status, nil
		}
		last = err
		if classifyRepeat(err) != repeatAgain {
			break
		}
	}
	return nil, repeats.unknown(last)
}

// TransactionWithResult runs [Client.TransactionWithResult] on a leased client.
func (p *Pool) TransactionWithResult(ctx context.Context, fn func(tx *Tx) error, opts ...TxOption) (CommitResult, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (CommitResult, error) {
		return c.TransactionWithResult(ctx, fn, opts...)
	})
}
