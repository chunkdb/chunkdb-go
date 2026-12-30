package chunkdb

import (
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"

	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// Phase identifies the stage of an operation that produced an [Error].
type Phase string

const (
	PhaseConnect  Phase = "connect"
	PhaseAuth     Phase = "auth"
	PhaseRequest  Phase = "request"
	PhaseResponse Phase = "response"
	PhaseTimeout  Phase = "timeout"
	PhaseProtocol Phase = "protocol"
	PhaseTLS      Phase = "tls"
)

// Kind classifies an [Error]. Match it with [errors.Is] against the package
// sentinels rather than comparing the field directly.
type Kind int

const (
	// KindConnection covers dial, socket, and connection-lifecycle failures.
	KindConnection Kind = iota + 1
	// KindTimeout covers command and connect deadlines as well as caller
	// context cancellation.
	KindTimeout
	// KindProtocol covers malformed or unexpected server replies and
	// client-side validation of statements and values.
	KindProtocol
	// KindServer covers server error replies.
	KindServer
	// KindAuth covers AUTH_FAILED (wrong user or password) and AUTH_REQUIRED
	// (no user) replies. It is a specialization of KindServer and matches
	// both [ErrServer] and [ErrAuth].
	KindAuth
	// KindTLS covers TLS configuration and handshake failures.
	KindTLS
)

// Sentinel errors for use with [errors.Is].
var (
	ErrConnection = errors.New("chunkdb: connection error")
	ErrTimeout    = errors.New("chunkdb: timeout")
	ErrProtocol   = errors.New("chunkdb: protocol error")
	ErrServer     = errors.New("chunkdb: server error")
	ErrAuth       = errors.New("chunkdb: authentication failed")
	ErrTLS        = errors.New("chunkdb: tls error")
	// ErrClosed is reported when a closed [Client] or [Pool] is used.
	ErrClosed = errors.New("chunkdb: client is closed")
	// ErrNotSent is reported by a client with [Options.SingleConnection] once its
	// connection has ended. The request was not sent, so it changed nothing.
	ErrNotSent = errors.New("chunkdb: the request was not sent")
	// ErrVersionMismatch matches a write refused by IF VERSION. The error is a
	// [*VersionMismatchError], which carries the chunk's current version.
	ErrVersionMismatch = errors.New("chunkdb: version mismatch")
	// ErrSchemaMismatch matches a chunk form refused because it was encoded
	// for another schema version than the table's. The error is a
	// [*SchemaMismatchError].
	ErrSchemaMismatch = errors.New("chunkdb: schema mismatch")
	// ErrPermissionDenied matches a statement refused because the user lacks
	// the right it needs. The error is a [*PermissionDeniedError].
	ErrPermissionDenied = errors.New("chunkdb: permission denied")
	// ErrConflict matches CONFLICT: a failed transaction ([*ConflictError]).
	ErrConflict = errors.New("chunkdb: transaction conflict")
	// ErrRangeEnded matches a read of a range that the caller named, or whose
	// cursor it passed, after the range was split or moved. Read the ranges of the
	// table again with [Client.RangeMap].
	ErrRangeEnded = errors.New("chunkdb: the range has ended")
)

// Server error codes, as reported in [Error.ServerCode].
const (
	// CodeProtocol: invalid protocol negotiation or request framing.
	CodeProtocol = "PROTOCOL"
	// CodeAuthRequired: the server has users and the client logged in
	// without one.
	CodeAuthRequired = "AUTH_REQUIRED"
	// CodeAuthFailed: the user or the password is wrong.
	CodeAuthFailed = "AUTH_FAILED"
	// CodePermissionDenied: the user lacks the right the statement needs.
	// See [PermissionDeniedError].
	CodePermissionDenied = "PERMISSION_DENIED"
	// CodeSyntax: the statement does not parse.
	CodeSyntax = "SYNTAX"
	// CodeInvalidArgument: a value, column, option or size the statement
	// cannot take.
	CodeInvalidArgument = "INVALID_ARGUMENT"
	// CodeOutOfRange: a size or value is beyond a server limit. It covers a
	// reply over the response limit (GET AREA, GET BLOCK, SCAN CHUNKS ... WITH
	// DATA, SHOW CONNECTIONS; the last has reason=response_limit), a chunk too
	// large for any page (reason=area_entry_too_large), a slot change or schema event larger than
	// the table's feed_buffer_bytes, an integer outside the 128-bit range or a
	// value its column does not hold, and a migration ledger over its limits.
	CodeOutOfRange = "OUT_OF_RANGE"
	// CodeVersionMismatch: IF VERSION did not match; nothing changed. See
	// [VersionMismatchError].
	CodeVersionMismatch = "VERSION_MISMATCH"
	// CodeSchemaMismatch: SET CHUNK of a form encoded for another schema
	// version than the table's; nothing changed. See [SchemaMismatchError].
	CodeSchemaMismatch = "SCHEMA_MISMATCH"
	// CodeConflict: a transaction conflict (see [ConflictError]).
	CodeConflict = "CONFLICT"
	// CodeNoTable: the table does not exist.
	CodeNoTable = "NO_TABLE"
	// CodeTableExists: CREATE TABLE of a name that is taken.
	CodeTableExists = "TABLE_EXISTS"
	// CodeBadRequest is the legacy framing error code.
	//
	// Deprecated: protocol 3 servers report framing errors as [CodeProtocol].
	CodeBadRequest = "BAD_REQUEST"
	// CodeBusy: the server has no room for the connection.
	CodeBusy = "BUSY"
	// CodeSlotLost: a durable slot lost its history or was dropped.
	CodeSlotLost = "SLOT_LOST"
	// CodeInternal reports a server failure. [CodeOutcomeUnknown] identifies
	// a write whose outcome the server could not determine.
	CodeInternal = "INTERNAL"
)

// RetryClass describes the action appropriate for a server rejection.
// It depends only on the error code, never its message.
type RetryClass string

const (
	RetryFatal          RetryClass = "fatal"
	RetryReread         RetryClass = "reread"
	RetryRerun          RetryClass = "rerun"
	RetryBackoff        RetryClass = "backoff"
	RetryUnknownOutcome RetryClass = "unknown_outcome"
)

// RetryClassForCode classifies known and future server error codes.
func RetryClassForCode(code string) RetryClass {
	switch code {
	case CodeVersionMismatch, CodeConditionFailed, CodeSchemaMismatch:
		return RetryReread
	case CodeConflict:
		return RetryRerun
	case CodeBusy, CodeDiskFull, CodeRateLimited:
		return RetryBackoff
	case CodeOutcomeUnknown:
		return RetryUnknownOutcome
	default:
		return RetryFatal
	}
}

// ErrorMetadata exposes known keys without discarding unknown diagnostic keys.
// Numeric pointers are nil when missing or outside the uint64 domain.
type ErrorMetadata struct {
	Reason, Table, Column, Epoch, Stage                                    string
	Current, Expected, Actual, Revision, ConnectionID, RetryAfterMS, Floor *uint64
	// LoginReason and SlotReason refine auth_failure_limit and slot_watch_failed.
	LoginReason, SlotReason string
	// DISK_FULL reports Limit and either Available for the server or Used for the table.
	Available, Used, Limit *uint64
	// Check, Feature and Option name a rejected constraint, capability or HELLO option.
	Check, Feature, Option string
	// Bound names the RETURNING limit. Required gives the encoded bytes needed
	// for an oversized area entry when the server could determine them.
	Bound    string
	Required *uint64
	// Chunk and Columns preserve the server's comma-separated coordinates
	// and index lookup columns. Applied is set only with explicit outcome metadata.
	Chunk, Columns string
	Applied        *bool
	// LeaderID and LeaderEndpoint name the leader known to a member that refused
	// a write with reason not_leader. Both are empty while it knows none.
	LeaderID, LeaderEndpoint string
}

const (
	CodeConditionFailed = "CONDITION_FAILED"
	// CodeDiskFull reports a free-space floor, table byte limit, or filesystem ENOSPC.
	CodeDiskFull       = "DISK_FULL"
	CodeRateLimited    = "RATE_LIMITED"
	CodeOutcomeUnknown = "OUTCOME_UNKNOWN"
	// CodeMigrationMismatch: a recorded migration name has different statement text.
	CodeMigrationMismatch = "MIGRATION_MISMATCH"
	// CodeSlotBusy: a requested slot partition is held or a handoff is pending.
	CodeSlotBusy       = "SLOT_BUSY"
	CodeCheckFailed    = "CHECK_FAILED"
	CodeCancelled      = "CANCELLED"
	CodeTimeout        = "TIMEOUT"
	CodeKilled         = "KILLED"
	CodeUnknownCommand = "UNKNOWN_COMMAND"
	// CodeResyncRequired: retained history no longer covers the requested revision.
	CodeResyncRequired = "RESYNC_REQUIRED"
)

// Reasons in [ErrorMetadata.Reason] that name how to proceed. Match them with
// [IsReason]. A server can send other reasons.
const (
	// ReasonIDReused: the ID names an earlier commit of another request.
	ReasonIDReused = "id_reused"
	// ReasonIDTranscript: COMMIT cannot compare a transaction with an ID
	// because one of its statements was refused before it ran. Nothing was
	// written; send the whole transaction again with the same ID.
	ReasonIDTranscript = "id_transcript"
	// ReasonIDResultTooLarge: the result does not fit the server's
	// [ServerLimits.RequestIDMaxBytes]. Nothing was written.
	ReasonIDResultTooLarge = "id_result_too_large"
	// ReasonTransactionRecovery: an earlier commit has an unknown outcome until
	// the writer restarts. This request changed nothing.
	ReasonTransactionRecovery = "transaction_recovery"
	// ReasonGroupRequired: APPLY received one part of a transaction over
	// several tables. Send every part with [Client.ApplyGroup].
	ReasonGroupRequired = "group_required"
	// ReasonGroupIncomplete: APPLY GROUP lacks the push of a table that the
	// receiver holds.
	ReasonGroupIncomplete = "group_incomplete"
	// ReasonGroupPosition: one follower of the transaction already passed its
	// revision and another did not.
	ReasonGroupPosition = "group_position"
	// ReasonSplitTransactions: RESTORE TABLE would restore one table's part of
	// a transaction over several tables. See [RestoreOptions.AllowSplit].
	ReasonSplitTransactions = "split_transactions"
	// ReasonIncompatibleColumns: COPY found a column of the source that the
	// target lacks or has with another type. Nothing was written.
	ReasonIncompatibleColumns = "incompatible_columns"
	// ReasonSlotDropped: the slot was dropped. It is the Reason of SLOT_LOST
	// when a watch opens and [ErrorMetadata.SlotReason] when it ends one.
	ReasonSlotDropped = "slot_dropped"
	// ReasonPositionTimeout: the member did not reach the required position in
	// time. The statement did not run. Read from another member, or wait longer.
	ReasonPositionTimeout = "position_timeout"
	// ReasonReadWaitBudget: too many statements wait for a position on this
	// member.
	ReasonReadWaitBudget = "read_wait_budget"
	// ReasonPositionGroup: the position belongs to another replication group
	// than the server, for example after a restore. The server can also be in
	// no group at all.
	ReasonPositionGroup = "position_group"
	// ReasonPositionVersion: the position comes from a newer server and this
	// one does not know its form.
	ReasonPositionVersion = "position_version"
	// ReasonPositionUnknown: the group never committed the position.
	ReasonPositionUnknown = "position_unknown"
	// ReasonNoGroupUsers: the server that refused the login still looks for its
	// group or joins it, and does not know its users. It has not checked the
	// password. Use another member. A managed client does so by itself.
	ReasonNoGroupUsers = "no_group_users"
	// ReasonNotLeader: another member leads. [ErrorMetadata.LeaderID] and
	// [ErrorMetadata.LeaderEndpoint] name it if the server knows it. Nothing
	// was applied. A managed client finds the leader by itself.
	ReasonNotLeader = "not_leader"
	// ReasonStaleTerm: the leadership changed since the login of this session.
	ReasonStaleTerm = "stale_term"
	// ReasonNoQuorum: the leader has no quorum for the statement now.
	ReasonNoQuorum = "no_quorum"
	// ReasonMembershipPending: a change of the members, or a transfer of the
	// leadership, is not complete yet.
	ReasonMembershipPending = "membership_pending"
	// ReasonConfigurationChanged: the members are not those of
	// [AtConfiguration]. Read [Client.LeaderReplicationGroup] and decide again.
	ReasonConfigurationChanged = "configuration_changed"
	// ReasonUnknownMember: the group has no member with this ID.
	ReasonUnknownMember = "unknown_member"
	// ReasonInvalidMembership: the member to add or to lead with has the wrong
	// vote for it, or the change would remove the last voter.
	ReasonInvalidMembership = "invalid_membership"
	// ReasonWouldLoseQuorum: too few voters are connected and close behind for
	// the change. Bring a voter back first.
	ReasonWouldLoseQuorum = "would_lose_quorum"
	// ReasonLeaderRemoval: the change would take out the leader. Use
	// [Client.TransferReplicationLeadership] first.
	ReasonLeaderRemoval = "leader_removal"
	// ReasonMemberAlive: the member to replace is still in contact with the
	// leader. Stop that server and repeat the call.
	ReasonMemberAlive = "member_alive"
	// ReasonNoReplacement: no server waits under this member ID. Start it.
	ReasonNoReplacement = "no_replacement"
	// ReasonAmbiguousReplacement: several servers wait under this member ID, or
	// another learner already replaces the voter.
	ReasonAmbiguousReplacement = "ambiguous_replacement"
	// ReasonEndpointInUse: another member has the endpoint of the server.
	ReasonEndpointInUse = "endpoint_in_use"
	// ReasonGroupFull: the group has 64 members. SLOT_BUSY uses the same reason
	// for a slot without a free partition.
	ReasonGroupFull = "group_full"
	// ReasonLearnerBehind: the learner has not caught up yet.
	ReasonLearnerBehind = "learner_behind"
	// ReasonMemberFeature: the program of a member lacks a feature of the group.
	ReasonMemberFeature = "member_feature"
	// ReasonTransferFailed: no other member took over, and the old leader
	// leads, possibly in a later term.
	ReasonTransferFailed = "transfer_failed"
	// ReasonRangeMoved: the range was divided or went to another group. A client
	// with [Options.Group] follows it.
	ReasonRangeMoved = "range_moved"
	// ReasonRangeNotHere: this group does not have the range, or not yet.
	ReasonRangeNotHere = "range_not_here"
	// ReasonCrossRange: the chunks lie in several ranges. See [CrossRangeError].
	ReasonCrossRange = "cross_range"
	// ReasonRangeRequired: a statement on a sharded table without coordinates has
	// to name a range.
	ReasonRangeRequired = "range_required"
	// ReasonRangeFrozen: a write met a range that is being handed over. Nothing
	// was written. Send it again.
	ReasonRangeFrozen = "range_frozen"
	// ReasonRangeBusy: a statement on a whole sharded table met a split or a move
	// of one of its ranges. Repeat it after the end of that change.
	ReasonRangeBusy = "range_busy"
	// ReasonNotMapGroup: another group of the cluster has the range maps.
	ReasonNotMapGroup = "not_map_group"
	// ReasonDefinitionRequired: the cluster has several groups, and the statement
	// does not name the definition that it changes.
	ReasonDefinitionRequired = "definition_required"
	// ReasonOtherDefinition: the table has another definition in this group than
	// the statement names.
	ReasonOtherDefinition = "other_definition"
)

// Stages in [ErrorMetadata.Stage] of OUTCOME_UNKNOWN from a replication group.
const (
	// StageReplicationQuorum: a write or a change of a definition, a user or a
	// slot. The group commits it later or replaces it.
	StageReplicationQuorum = "replication_quorum"
	// StageReplicationMembership: a change of the members. Look at
	// [Client.LeaderReplicationGroup] before another one.
	StageReplicationMembership = "replication_membership"
	// StageReplicationTransfer: another member was asked to lead and no leader
	// is known yet. No write is lost.
	StageReplicationTransfer = "replication_transfer"
)

// IsReason reports whether err is, or wraps, a server error with the given
// Reason or SlotReason, for example [ReasonIDReused].
func IsReason(err error, reason string) bool {
	var typed *Error
	return reason != "" && errors.As(err, &typed) && typed.ServerCode != "" &&
		(typed.Metadata.Reason == reason || typed.Metadata.SlotReason == reason)
}

// Error is the error type returned by every operation in this package.
// Use [errors.As] to read its fields and [errors.Is] to test it against the
// package sentinels.
type Error struct {
	Kind  Kind
	Phase Phase
	// Command names the statement, for example "SET BLOCK" or "HELLO".
	Command string
	Message string
	// ServerCode and ServerMessage carry the server's error code and explanation.
	// They are empty unless Kind is [KindServer] or [KindAuth].
	ServerCode    string
	ServerMessage string
	// ServerKeys retains all structured keys, including unknown ones.
	ServerKeys map[string]string
	// RetryClass classifies ServerCode. A connection, TLS or timeout error of
	// a request lost after it was sent has [RetryUnknownOutcome]: the request
	// may have applied.
	RetryClass RetryClass
	Metadata   ErrorMetadata
	Err        error
}

func (e *Error) Error() string {
	if e.Command == "" {
		return "chunkdb: " + e.Message
	}
	return "chunkdb: " + e.Command + ": " + e.Message
}

func (e *Error) Unwrap() error { return e.Err }

func (e *Error) Is(target error) bool {
	switch target {
	case ErrConnection:
		return e.Kind == KindConnection
	case ErrTimeout:
		return e.Kind == KindTimeout
	case ErrProtocol:
		return e.Kind == KindProtocol
	case ErrServer:
		return e.Kind == KindServer || e.Kind == KindAuth
	case ErrAuth:
		return e.Kind == KindAuth
	case ErrTLS:
		return e.Kind == KindTLS
	case ErrVersionMismatch:
		return e.ServerCode == CodeVersionMismatch
	case ErrSchemaMismatch:
		return e.ServerCode == CodeSchemaMismatch
	case ErrPermissionDenied:
		return e.ServerCode == CodePermissionDenied
	case ErrConflict:
		return e.ServerCode == CodeConflict
	case ErrRangeEnded:
		return e.ServerCode == CodeInvalidArgument && e.Metadata.Reason == ReasonRangeMoved
	}
	return false
}

// VersionMismatchError is returned by a write with [IfVersion] when the chunk
// is no longer at that version, or with [IfAbsent] when the chunk is populated.
// Nothing was changed. It wraps the server's
// [*Error] (code [CodeVersionMismatch]) and matches [ErrVersionMismatch] and
// [ErrServer].
type VersionMismatchError struct {
	// Current is the chunk's version now.
	Current uint64
	Err     *Error
}

func (e *VersionMismatchError) Error() string {
	return fmt.Sprintf("chunkdb: %s: version mismatch, the chunk is at version %d", e.Err.Command, e.Current)
}

func (e *VersionMismatchError) Unwrap() error { return e.Err }

// SchemaMismatchError is returned when SET CHUNK refuses a chunk form encoded
// for another schema version than the table's. Nothing was changed.
// [Client.SetChunk] fetches the schema and encodes the chunk again once before
// it returns this error. It wraps the server's [*Error] (code
// [CodeSchemaMismatch]) and matches [ErrSchemaMismatch] and [ErrServer].
type SchemaMismatchError struct {
	// Current is the table's schema version now.
	Current uint64
	Err     *Error
}

func (e *SchemaMismatchError) Error() string {
	return fmt.Sprintf("chunkdb: %s: schema mismatch, the table is at schema version %d%s", e.Err.Command, e.Current, serverErrorAdvice(e.Err))
}

func (e *SchemaMismatchError) Unwrap() error { return e.Err }

// PermissionDeniedError is returned when the user lacks the right a
// statement needs. Nothing was changed. It wraps the server's [*Error] (code
// [CodePermissionDenied]) and matches [ErrPermissionDenied] and [ErrServer].
//
// A table the user has no right on at all is reported as one that does not
// exist ([CodeNoTable]), not as this error.
type PermissionDeniedError struct {
	// Right is the right the statement needs as the server names it: "READ",
	// "WRITE", "ADMIN", "MANAGES USERS", or an expression such as
	// "MONITOR or ADMIN". It is empty when the server did not identify a right.
	Right string
	// Rights lists the rights of which any one would do, such as MONITOR and
	// ADMIN for "MONITOR or ADMIN". A grouped expression is kept together.
	Rights []string
	// Table is the table the right is needed on, "*" for every table, and
	// empty when there is no specific scope.
	Table string
	Err   *Error
}

func (e *PermissionDeniedError) Error() string {
	if e.Right == "" {
		return e.Err.Error()
	}
	if e.Table == "" {
		return fmt.Sprintf("chunkdb: %s: permission denied, %s needed%s", e.Err.Command, e.Right, serverErrorAdvice(e.Err))
	}
	return fmt.Sprintf("chunkdb: %s: permission denied, %s on %s needed%s", e.Err.Command, e.Right, e.Table, serverErrorAdvice(e.Err))
}

func (e *PermissionDeniedError) Unwrap() error { return e.Err }

func serverErrorAdvice(err *Error) string {
	_, advice, found := strings.Cut(err.ServerMessage, "; ")
	if found {
		return "; " + advice
	}
	return ""
}

// The reasons of a [ConflictError].
const (
	// ConflictChunkChanged: a block's presence or values differ from the
	// snapshot, or a whole-chunk dependency now has a newer revision.
	ConflictChunkChanged = "chunk_changed"
	// ConflictDuration: the transaction was open longer than the server
	// allows.
	ConflictDuration = "duration"
	// ConflictHistoryLimit: the table kept too many earlier chunk states for
	// open transactions.
	ConflictHistoryLimit = "history_limit"
	// ConflictSnapshotBusy: a table could not join the common snapshot cut.
	ConflictSnapshotBusy = "snapshot_busy"
	// ConflictTableChanged: a table was absent at capture or changed identity
	// or schema during the transaction.
	ConflictTableChanged = "table_changed"
	// ConflictRangeMoved: the range of the transaction went to another group.
	ConflictRangeMoved = "range_moved"
	// ConflictRangeFrozen: the range of the transaction is being handed over.
	ConflictRangeFrozen = "range_frozen"
)

// ConflictError is returned when the server ends a transaction with
// CONFLICT, at COMMIT or at any statement inside it. The transaction has
// ended and nothing of it was written; running it again may succeed.
// [Client.Transaction] runs it again before it returns this error.
// [Client.CopyArea] and [Client.MoveArea] can also return it with
// [ConflictTableChanged] or [ConflictDuration]. It wraps
// the server's [*Error] (code [CodeConflict]) and matches [ErrConflict] and
// [ErrServer].
type ConflictError struct {
	// Reason is why the transaction ended: [ConflictChunkChanged],
	// [ConflictDuration], [ConflictHistoryLimit], [ConflictSnapshotBusy],
	// [ConflictTableChanged], [ConflictRangeMoved] or [ConflictRangeFrozen]. It
	// is empty if the reply omits the reason key.
	Reason string
	// Err is the reply. For a range that ended before COMMIT it is the refusal
	// of a statement, which has another code.
	Err *Error
}

func (e *ConflictError) Is(target error) bool { return target == ErrConflict }

func (e *ConflictError) Error() string {
	return fmt.Sprintf("chunkdb: %s: transaction conflict, %s", e.Err.Command, e.Err.ServerMessage)
}

func (e *ConflictError) Unwrap() error { return e.Err }

func newError(kind Kind, phase Phase, command, message string, cause error) *Error {
	return &Error{Kind: kind, Phase: phase, Command: command, Message: message, Err: cause}
}

func frameError(err error) error {
	if framed, ok := err.(*wire.FramingError); ok {
		phase := PhaseProtocol
		if framed.Request {
			phase = PhaseRequest
		}
		return newError(KindProtocol, phase, framed.Command, framed.Message, nil)
	}
	return err
}

func connectionErrorf(command string, cause error, format string, args ...any) *Error {
	return newError(KindConnection, PhaseConnect, command, fmt.Sprintf(format, args...), cause)
}

func protocolErrorf(command, format string, args ...any) *Error {
	return newError(KindProtocol, PhaseProtocol, command, fmt.Sprintf(format, args...), nil)
}

// requestErrorf reports client-side validation failures, before anything is
// written to the socket.
func requestErrorf(command, format string, args ...any) *Error {
	return newError(KindProtocol, PhaseRequest, command, fmt.Sprintf(format, args...), nil)
}

func timeoutErrorf(command string, cause error, format string, args ...any) *Error {
	return newError(KindTimeout, PhaseTimeout, command, fmt.Sprintf(format, args...), cause)
}

func serverError(phase Phase, command, code, message string) *Error {
	kind := KindServer
	if code == CodeAuthFailed || code == CodeAuthRequired {
		kind = KindAuth
	}
	text := "server error " + code
	if message != "" {
		text += ": " + message
	}
	return &Error{
		Kind:          kind,
		Phase:         phase,
		Command:       command,
		Message:       text,
		ServerCode:    code,
		ServerMessage: message,
		RetryClass:    RetryClassForCode(code),
	}
}

// replyError converts an error reply into the error a call returns: a
// [*VersionMismatchError] for VERSION_MISMATCH, a [*SchemaMismatchError] for
// SCHEMA_MISMATCH, a [*PermissionDeniedError] for PERMISSION_DENIED, a
// [*ConflictError] for transaction CONFLICT, an [*Error] otherwise (including
// errors returned by MIGRATE).
func replyError(phase Phase, command string, reply Reply) error {
	keys := reply.Keys
	if keys == nil {
		keys, reply.Message = wire.ParseErrorKeys(reply.Message)
	}
	base := serverError(phase, command, reply.Code, reply.Message)
	base.ServerKeys = maps.Clone(keys)
	base.Metadata = errorMetadata(keys)
	if reply.Code == CodePermissionDenied {
		right := keys["right"]
		table, hasTable := keys["table"]
		rights := permissionAlternatives(right)
		if !hasTable || rights == nil || (table != "" && table != "*" && !isName(table)) {
			return &PermissionDeniedError{Err: base}
		}
		return &PermissionDeniedError{Right: right, Table: table, Rights: rights, Err: base}
	}
	if reply.Code == CodeConflict && command != "MIGRATE" {
		return &ConflictError{Reason: keys["reason"], Err: base}
	}
	if reply.Code != CodeVersionMismatch && reply.Code != CodeSchemaMismatch {
		return base
	}
	text, found := keys["current"]
	current, err := strconv.ParseUint(text, 10, 64)
	if !found || err != nil {
		return protocolErrorf(command, "malformed %s current metadata", reply.Code)
	}
	if reply.Code == CodeSchemaMismatch {
		return &SchemaMismatchError{Current: current, Err: base}
	}
	return &VersionMismatchError{Current: current, Err: base}
}

func permissionAlternatives(right string) []string {
	var alternatives []string
	start, depth := 0, 0
	needGrant := true
	upper := func(ch byte) bool { return ch >= 'A' && ch <= 'Z' }
	for i := 0; i < len(right); {
		if needGrant {
			if right[i] == '(' {
				depth++
				i++
				continue
			}
			if !upper(right[i]) {
				return nil
			}
			i++
			for i < len(right) && (upper(right[i]) || (right[i] == ' ' && i+1 < len(right) && upper(right[i+1]))) {
				i++
			}
			if strings.HasPrefix(right[i:], " on ") {
				i += len(" on ")
				scope := i
				for i < len(right) && right[i] != ' ' && right[i] != ')' {
					i++
				}
				if name := right[scope:i]; name != "*" && !isName(name) {
					return nil
				}
			}
			needGrant = false
			continue
		}
		switch {
		case right[i] == ')' && depth > 0:
			depth--
			i++
		case strings.HasPrefix(right[i:], " or "):
			if depth == 0 {
				alternatives = append(alternatives, right[start:i])
				start = i + len(" or ")
			}
			i += len(" or ")
			needGrant = true
		case strings.HasPrefix(right[i:], " and "):
			i += len(" and ")
			needGrant = true
		default:
			return nil
		}
	}
	if needGrant || depth != 0 {
		return nil
	}
	return append(alternatives, right[start:])
}

// terminalErrorReply uses the server's connection-closing reasons. Older
// servers use the code alone or repeat it as a generic reason. A repeated
// HELLO can return generic PROTOCOL after login and leave the session usable.
func terminalErrorReply(command, code, reason string, keyed bool) bool {
	switch reason {
	case "hello_required", "auth_without_hello", "hello_parameter_limit", "hello_timeout",
		"request_line_limit", "aggregate_input_limit", "parameter_frame_limit",
		"parameter_framing", "parameter_timeout", "watch_protocol":
		return code == CodeProtocol
	case "handshake_limit", "request_line_budget", "input_budget", "closing_reply_budget":
		return code == CodeBusy
	case "statement_parameter_limit":
		return code == CodeInvalidArgument || code == CodeProtocol
	case "backup_stream_pipeline":
		return code == CodeInvalidArgument
	case "auth_failure_limit":
		return command == "HELLO" || command == "AUTH"
	case "auth_ban":
		return code == CodeRateLimited
	case "user_dropped":
		return code == CodeAuthRequired
	case "connection_killed":
		return code == CodeCancelled
	case "watch_access_lost":
		return code == CodeNoTable || code == CodePermissionDenied
	case "watch_table_dropped":
		return code == CodeNoTable
	case "watch_feed_failed":
		return code == CodeInternal
	case "slot_watch_failed":
		return code == CodeInternal || code == CodeNoTable || code == CodeOutOfRange || code == CodeOutcomeUnknown || code == CodeSlotLost
	case "ack_timeout":
		return code == CodeTimeout
	case "slot_takeover":
		return code == CodeKilled
	}
	switch code {
	case CodeProtocol:
		return (!keyed || reason == "protocol") && command != "HELLO" && command != "AUTH"
	case CodeKilled:
		return !keyed || reason == "killed"
	case CodeBadRequest:
		return !keyed || reason == "bad_request"
	}
	return false
}

func terminalReply(command string, reply Reply) bool {
	if reply.Kind == ReplyError {
		reason, keyed := reply.Keys["reason"]
		return terminalErrorReply(command, reply.Code, reason, keyed)
	}
	if reply.Kind == ReplyMap && (command == "KILL" || command == selfKillCommand) {
		killed, _ := reply.Lookup("killed")
		if killed.Kind != ReplyBoolean || !killed.Bool {
			return false
		}
		reason, supplied := reply.Lookup("reason")
		if !supplied {
			return command == selfKillCommand
		}
		return reason.Kind == ReplyBulk && string(reason.Bulk) == "self_kill"
	}
	return false
}

// errNotExecuted is the cause of the error of requests pipelined behind a
// reply after which the server closed the connection: it did not execute them.
var errNotExecuted = errors.New("the server did not execute the request")

// mayApply reports whether a request of command can apply when its reply is
// lost: not the login, BEGIN or ROLLBACK, nor a statement of a transaction
// before COMMIT, which the server rolls back when the connection closes.
func mayApply(command string, inTransaction bool) bool {
	switch command {
	case "HELLO", "AUTH", "BEGIN", "ROLLBACK", "WATCH AREA", "CHECK TABLE", "SHOW APPLIED CATALOG", "SHOW COMMIT", backupStreamCommand:
		return false
	case "COMMIT":
		return true
	}
	return !inTransaction
}

// unknownOutcome reports a connection, TLS or timeout error of a request
// that was written as an unknown outcome: the request may have applied, so
// its RetryClass is [RetryUnknownOutcome]. Requests the server did not
// execute keep their error.
func unknownOutcome(err error, command string) error {
	typed, ok := err.(*Error)
	if !ok || typed.RetryClass != "" || errors.Is(err, errNotExecuted) {
		return err
	}
	switch typed.Kind {
	case KindConnection, KindTimeout, KindTLS:
	default:
		return err
	}
	marked := *typed
	marked.Command = command
	marked.RetryClass = RetryUnknownOutcome
	marked.Message += "; the outcome is unknown: the request was sent and may have applied"
	return &marked
}

// notSentError refuses a request after the only connection of a client ended.
// The cause is only text, because it can be the unknown outcome of an earlier
// request.
func notSentError(command string, cause error) error {
	if errors.Is(cause, ErrClosed) {
		return cause
	}
	return connectionErrorf(command, ErrNotSent, "the only connection of this client has ended, so the request was not sent; open another client (%s)", cause)
}

func closedError(command string) *Error {
	return newError(KindConnection, PhaseConnect, command, "client is closed", ErrClosed)
}

// IsCode reports whether err is, or wraps, a server error with the given code,
// for example [CodeNoTable]. It matches every code, typed or not.
func IsCode(err error, code string) bool {
	var typed *Error
	return errors.As(err, &typed) && typed.ServerCode == code
}

func errorMetadata(keys map[string]string) ErrorMetadata {
	m := ErrorMetadata{
		Reason: keys["reason"], Table: keys["table"], Column: keys["column"], Epoch: keys["epoch"], Stage: keys["stage"],
		LoginReason: keys["login_reason"], SlotReason: keys["slot_reason"],
		Check: keys["check"], Feature: keys["feature"], Option: keys["option"],
		Bound: keys["bound"], Chunk: keys["chunk"], Columns: keys["columns"],
		LeaderID: keys["leader_id"], LeaderEndpoint: keys["leader_endpoint"],
	}
	for key, dest := range map[string]**uint64{"current": &m.Current, "expected": &m.Expected, "actual": &m.Actual, "revision": &m.Revision, "connection_id": &m.ConnectionID, "retry_after_ms": &m.RetryAfterMS, "floor": &m.Floor, "available": &m.Available, "used": &m.Used, "limit": &m.Limit, "required": &m.Required} {
		if value, err := strconv.ParseUint(keys[key], 10, 64); err == nil {
			*dest = &value
		}
	}
	if text := keys["applied"]; text == "false" || text == "true" {
		applied := text == "true"
		m.Applied = &applied
	}
	return m
}
