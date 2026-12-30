package chunkdb

import (
	"context"
	"errors"
	"time"
)

// Only the leader of a managed group delivers a slot. When the leadership
// moves, the old leader ends the watch with not_leader or its connection is
// lost. The slot itself is on every member, so the watch goes on at the next
// leader from the last ACK that a quorum has.

// ResumedEvent reports that a slot watch in a managed group goes on over a new
// connection, on MemberID. The leader changed or the connection was lost.
// Position is the saved position of the slot. Every change after it comes
// again, also one that Next has returned already, except the changes that you
// have acknowledged with [Watch.Ack]. No change is left out.
type ResumedEvent struct {
	Position Position
	MemberID string
}

func (e *ResumedEvent) GetPosition() Position { return e.Position }

const (
	// slotMoveLimit is how long one call looks for a leader that delivers the
	// slot. An election takes one to two seconds.
	slotMoveLimit = 30 * time.Second
	// maxIdleMoves ends a watch whose connections keep failing before they
	// deliver anything new.
	maxIdleMoves = 8
	// steadyWatch is how long a connection lasts that did not fail at once.
	steadyWatch = time.Minute
)

var errMemberChanged = errors.New("the server is another member or in another term now")

// moves reports a slot watch in a managed group, which follows the leader.
func (w *Watch) moves() bool { return w.slot != "" && w.client.opts.group != nil }

// leaderLost reports an error that says nothing about the slot: another leader,
// or a new connection to the same one, can deliver it.
func leaderLost(err error) bool {
	if err == nil || errors.Is(err, ErrClosed) {
		return false
	}
	if isTransportFailure(err) || errors.Is(err, errMemberChanged) || leaderRefusal(err) {
		return true
	}
	var server *Error
	if !errors.As(err, &server) {
		return false
	}
	reason := server.Metadata.Reason
	switch server.ServerCode {
	case CodeInternal:
		return reason == "watch_feed_failed" || reason == "slot_watch_failed"
	case CodeOutcomeUnknown:
		// The first owner of a slot is an entry of the log. Asking again for
		// the same watch changes nothing else.
		return server.Metadata.Stage == StageReplicationQuorum
	case CodeSlotBusy:
		// The server can still hold the claim of the lost connection.
		return reason == "slot_attached" || reason == "takeover_pending" || reason == "member_busy" || reason == ReasonGroupFull
	}
	return server.RetryClass == RetryBackoff
}

// attachedTo sets the bounds of the ACKs on a new connection.
func (w *Watch) attachedTo(start Position) {
	w.ackMu.Lock()
	defer w.ackMu.Unlock()
	w.delivered, w.sentAck = start, start.Revision
	w.attachedAt = time.Now()
}

// takeAck reports whether revision can be acknowledged. It is held if this
// connection has not sent the changes up to it again.
func (w *Watch) takeAck(revision uint64) (valid, held bool) {
	w.ackMu.Lock()
	defer w.ackMu.Unlock()
	valid = revision <= w.delivered.Revision
	if !w.moves() || w.member {
		return valid, false
	}
	if r := w.resume; !valid && r != nil && r.position.Epoch == w.delivered.Epoch && revision <= r.position.Revision {
		valid, held = true, true
	}
	if valid {
		w.acked = max(w.acked, revision)
	}
	return valid, held
}

// heldAck returns the last ACK that the present connection has not sent.
func (w *Watch) heldAck() (uint64, bool) {
	w.ackMu.Lock()
	defer w.ackMu.Unlock()
	return w.acked, w.moved && !w.member && w.acked > w.sentAck
}

// repeatAck sends an earlier ACK again as far as this connection permits it.
// It reports whether event is a repeat of a change that was acknowledged.
func (w *Watch) repeatAck(ctx context.Context, event Event) bool {
	if !w.moved {
		return false
	}
	w.ackMu.Lock()
	revision := min(w.acked, w.delivered.Revision)
	due := revision > w.sentAck
	repeated := event.GetPosition().Revision <= w.acked
	w.ackMu.Unlock()
	if due {
		// A caller that acknowledges now sends a later revision anyway.
		select {
		case w.controlGate <- struct{}{}:
			// If this fails, the connection is lost and Next moves on.
			_ = w.sendAck(context.WithoutCancel(ctx), revision)
			<-w.controlGate
		default:
		}
	}
	switch event.(type) {
	case *ChangeEvent, *ChunksEvent:
		return repeated
	}
	return false
}

// move continues after the connection has ended with terminal. Next holds
// nextGate.
func (w *Watch) move(ctx context.Context, terminal error) (Event, error) {
	if !leaderLost(terminal) || (w.resume != nil && w.resume.stopped) {
		return nil, terminal
	}
	if time.Since(w.attachedAt) > steadyWatch {
		w.idleMoves = 0
	}
	if w.idleMoves >= maxIdleMoves {
		w.idleMoves = 0
		return nil, terminal
	}
	w.idleMoves++
	if w.member {
		// The next leader assigns the partitions anew.
		w.rebalanced.Store(true)
		w.rebalanceSeen.Store(true)
		return &RebalanceEvent{Position: w.start}, nil
	}
	if err := w.resumeWatch(ctx); err != nil {
		return nil, err
	}
	return &ResumedEvent{Position: w.delivered, MemberID: w.conn.info.ReplicationGroup.MemberID}, nil
}

// untilMoved repeats attach until it succeeds, an error concerns the slot
// itself or the time is over. The caller can try again after that.
func (w *Watch) untilMoved(ctx context.Context, attach func() error) error {
	limit := slotMoveLimit
	if w.member {
		// The same leader keeps the place of a lost member for one ACK timeout.
		limit += w.ackTimeout
	}
	deadline := time.Now().Add(limit)
	pause := func(attempt int, after error) error {
		delay := min(idBackoffMin<<min(attempt, 8), idBackoffMax)
		var server *Error
		if errors.As(after, &server) && server.Metadata.RetryAfterMS != nil {
			delay = max(delay, time.Duration(min(*server.Metadata.RetryAfterMS, 1<<32))*time.Millisecond)
		}
		if after != nil && time.Now().Add(delay).After(deadline) {
			return after
		}
		if waitDiscovery(ctx, delay) != nil {
			return timeoutErrorf("WATCH", ctx.Err(), "%s", ctx.Err())
		}
		return nil
	}
	if w.idleMoves > 1 {
		if err := pause(w.idleMoves-2, nil); err != nil {
			return err
		}
	}
	for attempt := 0; ; attempt++ {
		err := attach()
		if err == nil || !leaderLost(err) {
			return err
		}
		if ctx.Err() != nil {
			return timeoutErrorf("WATCH", ctx.Err(), "%s", ctx.Err())
		}
		if err := pause(attempt, err); err != nil {
			return err
		}
	}
}
