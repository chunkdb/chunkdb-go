package chunkdb

import (
	"context"
	"strconv"
)

const maxFeedMessageBytes = 16384

// Message is an application payload delivered with a committed change.
type Message struct {
	Channel string
	Payload []byte
}

// WithPublish adds a message to a SET BLOCK, DELETE BLOCK or SET CHUNK commit.
// The payload must be non-nil and may be empty. The table must have the
// messages feature. A transaction can publish at most one message.
func WithPublish(channel string, payload []byte) WriteOption {
	return func(o *writeOptions) {
		o.publish = &Message{Channel: channel, Payload: payload}
	}
}

func validMessageChannel(channel string) bool {
	if len(channel) == 0 || len(channel) > 63 {
		return false
	}
	for i := range len(channel) {
		c := channel[i]
		if c != '_' && (c < 'a' || c > 'z') && (i == 0 || (c != '.' && (c < '0' || c > '9'))) {
			return false
		}
	}
	return true
}

func validatePublish(command string, message *Message) error {
	if message == nil {
		return nil
	}
	if !validMessageChannel(message.Channel) {
		return requestErrorf(command, "invalid PUBLISH channel")
	}
	if message.Payload == nil || len(message.Payload) > maxFeedMessageBytes {
		return requestErrorf(command, "PUBLISH needs a non-NULL payload of at most %d bytes", maxFeedMessageBytes)
	}
	return nil
}

func callPublished(ctx context.Context, s session, statement string, params [][]byte, message *Message) (Reply, error) {
	if message != nil {
		statement += " PUBLISH '" + message.Channel + "' $" + strconv.Itoa(len(params)+1)
		params = append(params, message.Payload)
	}
	return s.call(ctx, statement, params)
}

func parseMessages(r Reply) ([]Message, error) {
	if r.Kind != ReplyArray {
		return nil, protocolErrorf("WATCH", "invalid messages array")
	}
	messages := make([]Message, 0, len(r.Array))
	for _, item := range r.Array {
		if item.Kind != ReplyArray || len(item.Array) != 2 || item.Array[0].Kind != ReplyBulk ||
			!validMessageChannel(string(item.Array[0].Bulk)) || item.Array[1].Kind != ReplyBulk || len(item.Array[1].Bulk) > maxFeedMessageBytes {
			return nil, protocolErrorf("WATCH", "invalid published message")
		}
		messages = append(messages, Message{Channel: string(item.Array[0].Bulk), Payload: append([]byte{}, item.Array[1].Bulk...)})
	}
	return messages, nil
}

func txChunkClause(opts []WriteOption) (blockClause, error) {
	resolved := resolveWriteOptions(opts)
	if resolved.ifAbsent || resolved.ifVersion != nil || resolved.condition != nil || len(resolved.args) != 0 {
		return blockClause{}, requestErrorf("SET CHUNK", "only PUBLISH is supported on transaction chunk writes")
	}
	return blockClause{publish: resolved.publish}, validatePublish("SET CHUNK", resolved.publish)
}
