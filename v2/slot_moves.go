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

func errAckBeyond() error {
	return requestErrorf("ACK", "revision must not exceed the last returned change, chunks, progress or start position")
}

// beginSearch lets Ack keep revisions while Next looks for a leader. The
// returned function ends that.
func (w *Watch) beginSearch() (end func()) {
	w.ackMu.Lock()
	defer w.ackMu.Unlock()
	close(w.searching)
	return func() {
		w.ackMu.Lock()
		defer w.ackMu.Unlock()
		w.searching = make(chan struct{})
	}
}

// lockAck takes controlGate for an ACK. During a search it keeps the revision
// instead, and the next leader gets it once it has sent the changes again.
func (w *Watch) lockAck(ctx context.Context, revision uint64) (kept bool, err error) {
	for {
		w.ackMu.Lock()
		searching := w.searching
		w.ackMu.Unlock()
		select {
		case w.controlGate <- struct{}{}:
			return false, nil
		case <-ctx.Done():
			return false, timeoutErrorf("ACK", ctx.Err(), "%s", ctx.Err())
		case <-w.closing:
			return false, closedError("ACK")
		case <-searching:
		}
		select {
		case <-w.closing:
			return false, closedError("ACK")
		default:
		}
		if valid, _ := w.takeAck(revision); !valid {
			return false, errAckBeyond()
		}
		w.ackMu.Lock()
		kept = searching == w.searching
		w.ackMu.Unlock()
		if kept {
			return true, nil
		}
		// The search has ended meanwhile, and Next can have returned the
		// changes up to revision. Send it like any other ACK.
	}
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
// itself or the time is over. An attempt that hangs ends with the time too. The
// caller can try again after that.
func (w *Watch) untilMoved(ctx context.Context, attach func(context.Context) error) error {
	limit := slotMoveLimit
	if w.member {
		// The same leader keeps the place of a lost member for one ACK timeout.
		limit += w.ackTimeout
	}
	deadline := time.Now().Add(limit)
	limited, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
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
	var last error
	for attempt := 0; ; attempt++ {
		err := attach(limited)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return timeoutErrorf("WATCH", ctx.Err(), "%s", ctx.Err())
		}
		if limited.Err() != nil {
			if last != nil {
				return last // It says more than an attempt that was cut short.
			}
			return timeoutErrorf("WATCH", limited.Err(), "no leader delivered the slot within %s", limit)
		}
		if !leaderLost(err) {
			return err
		}
		last = err
		if err := pause(attempt, err); err != nil {
			return err
		}
	}
}
