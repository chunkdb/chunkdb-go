package chunkdb

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// A host that drops packets lets an attempt hang for longer than the search
// can take. The time of the search ends the attempt.
func TestSlotSearchEndsAnAttemptThatHangs(t *testing.T) {
	refused := &Error{ServerCode: CodeInvalidArgument, Command: "WATCH", Metadata: ErrorMetadata{Reason: ReasonNotLeader}}
	for _, test := range []struct {
		name       string
		ackTimeout time.Duration
		refusals   int
		check      func(error) bool
	}{
		{"at once", 0, 0, func(err error) bool { return errors.Is(err, ErrTimeout) && !errors.Is(err, context.Canceled) }},
		{"after a refusal", 0, 2, func(err error) bool { return IsReason(err, ReasonNotLeader) }},
		{"for a member", 7 * time.Second, 1, func(err error) bool { return IsReason(err, ReasonNotLeader) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := &Watch{slot: "consumer", member: test.ackTimeout != 0, ackTimeout: test.ackTimeout}
				began, attempts := time.Now(), 0
				err := w.untilMoved(t.Context(), func(ctx context.Context) error {
					if attempts++; attempts <= test.refusals {
						return refused
					}
					select {
					case <-ctx.Done():
						return connectionErrorf("CONNECT", ctx.Err(), "%s", ctx.Err())
					case <-time.After(time.Hour):
						return nil
					}
				})
				if took := time.Since(began); took != slotMoveLimit+test.ackTimeout || attempts != test.refusals+1 || !test.check(err) {
					t.Fatal(took, attempts, err)
				}
			})
		})
	}
}
