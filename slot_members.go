package chunkdb

import (
	"context"
	"slices"
	"strings"
	"time"
)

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
type RebalanceEvent struct{ Position Position }

func (e *RebalanceEvent) GetPosition() Position { return e.Position }

// Rejoin opens a replacement member watch on the same socket after Next
// returns a [RebalanceEvent]. The replacement uses the same member name,
// timeout and filters and owns the connection after a successful rejoin.
// Close the returned watch when finished. The old watch's ACK stays closed.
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
	cn := w.conn
	// Use the returned socket for the next request. The server reads from it
	// after releasing the old claim, even if the caller has already written.
	schema, err := w.describeOn(ctx, cn)
	if err != nil {
		_ = cn.shutdown(err)
		return nil, err
	}
	next := newWatchOn(w.client, w.table, w.slot, "slot_members")
	next.member = true
	next.memberStatement = w.memberStatement
	next.columnNames = slices.Clone(w.columnNames)
	projected, err := next.seedWatchSchema(schema)
	if err != nil {
		next.ackCancel()
		return nil, err
	}
	start, subscription, err := next.attach(ctx, cn, next.memberStatement, "slot_members")
	if err == nil && next.columnNames != nil {
		err = next.verifyProjection(ctx, cn, projected)
	}
	if err != nil {
		next.ackCancel()
		_ = cn.shutdown(err)
		return nil, err
	}
	next.useSubscription(cn, subscription)
	next.start, next.delivered = start, start
	if next.columnNames != nil && next.columnEpoch == "" {
		next.columnEpoch = start.Epoch
	}
	w.memberRejoined = true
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
