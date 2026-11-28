package chunkdb

import (
	"context"
	"math"
	"strconv"
)

// ApplyResult reports whether APPLY advanced a follower.
type ApplyResult string

const (
	ApplyApplied ApplyResult = "applied"
	ApplySkipped ApplyResult = "skipped"
)

// Apply sends a single RESP3 replication or progress push to the follower
// selected by its epoch. A replication commit is durable when APPLY answers.
// Retrying a revision already reached by the follower returns ApplySkipped.
func (c *Client) Apply(ctx context.Context, push []byte) (ApplyResult, error) {
	const command = "APPLY"
	if len(push) == 0 {
		return "", requestErrorf(command, "a push is required")
	}
	reply, err := c.call(ctx, "APPLY $1", [][]byte{push})
	if err != nil {
		return "", err
	}
	result := ApplyResult(reply.Text)
	if reply.Kind != ReplySimple || (result != ApplyApplied && result != ApplySkipped) {
		return "", protocolErrorf(command, "expected applied or skipped")
	}
	return result, nil
}

// ApplyProgress advances a follower's in-memory position. A restart may
// return the follower to its last durable commit.
func (c *Client) ApplyProgress(ctx context.Context, position Position) (ApplyResult, error) {
	if !validEpoch(position.Epoch) {
		return "", requestErrorf("APPLY", "epoch must be 32 hex digits")
	}
	numberType := ":"
	if position.Revision > math.MaxInt64 {
		numberType = "("
	}
	push := ">3\r\n$8\r\nprogress\r\n$32\r\n" + position.Epoch + "\r\n" + numberType + strconv.FormatUint(position.Revision, 10) + "\r\n"
	return c.Apply(ctx, []byte(push))
}

// Apply runs [Client.Apply] on a leased client.
func (p *Pool) Apply(ctx context.Context, push []byte) (ApplyResult, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (ApplyResult, error) {
		return c.Apply(ctx, push)
	})
}

// ApplyProgress runs [Client.ApplyProgress] on a leased client.
func (p *Pool) ApplyProgress(ctx context.Context, position Position) (ApplyResult, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (ApplyResult, error) {
		return c.ApplyProgress(ctx, position)
	})
}
