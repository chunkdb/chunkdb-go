package chunkdb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	discoveryBackoff = 50 * time.Millisecond
	followerReason   = "follower"
)

// discoverPrimary makes at most two ordered passes. It keeps a candidate open
// until the rest of its pass has been checked for a second writable table.
func (c *Client) discoverPrimary(ctx context.Context, backupStream bool) (*conn, error) {
	for pass := 0; ; pass++ {
		var primary *conn
		var failures []error
		primaryRetired := false
		for _, address := range c.opts.addresses {
			if ctx.Err() != nil {
				break
			}
			candidate, err := c.dialAddress(ctx, backupStream, address)
			if err == nil {
				err = c.probePrimary(ctx, candidate)
				if err == nil {
					err = candidate.terminalError()
				}
				if err != nil {
					_ = candidate.shutdown(err)
				}
			}
			if err != nil {
				failures = append(failures, fmt.Errorf("%s: %w", address, err))
				continue
			}
			if primary != nil {
				if err := primary.terminalError(); err != nil {
					failures = append(failures, fmt.Errorf("%s: %w", primary.address, err))
					primaryRetired = true
					primary = candidate
					continue
				}
				err := connectionErrorf("CONNECT", nil, "table %s is writable at both %s and %s",
					c.opts.table, primary.address, candidate.address)
				_ = primary.shutdown(err)
				_ = candidate.shutdown(err)
				return nil, err
			}
			primary = candidate
		}
		if err := ctx.Err(); err != nil {
			if primary != nil {
				_ = primary.shutdown(err)
			}
			return nil, timeoutErrorf("CONNECT", err, "%s", err)
		}
		if primary != nil {
			if err := primary.terminalError(); err != nil {
				failures = append(failures, fmt.Errorf("%s: %w", primary.address, err))
			} else if !primaryRetired {
				return primary, nil
			} else {
				err := connectionErrorf("CONNECT", nil, "the primary for table %s changed during discovery", c.opts.table)
				_ = primary.shutdown(err)
				failures = append(failures, err)
			}
		}
		if pass == 1 {
			cause := errors.Join(failures...)
			return nil, connectionErrorf("CONNECT", cause, "no writable primary for table %s: %s", c.opts.table, cause)
		}
		timer := time.NewTimer(discoveryBackoff)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, timeoutErrorf("CONNECT", ctx.Err(), "%s", ctx.Err())
		}
	}
}

func (c *Client) probePrimary(ctx context.Context, candidate *conn) error {
	table := c.opts.table
	info := candidate.info
	switch {
	case !info.Supports("failover") || info.ReplicationRole == "":
		return protocolErrorf("HELLO", "the server did not report failover and its local replication role")
	case info.ReadOnly:
		return connectionErrorf("CONNECT", nil, "server is read-only")
	case info.ReplicationRole == "follower":
		return connectionErrorf("CONNECT", nil, "server has only follower tables")
	}

	statement := "DESCRIBE " + table
	if err := checkLimits(info, "DESCRIBE", statement, nil); err != nil {
		return err
	}
	reply, err := c.execOn(ctx, candidate, "DESCRIBE", statement, nil)
	if errors.Is(err, ErrPermissionDenied) || IsCode(err, CodeNoTable) {
		// A user with server monitoring rights can see the serving state
		// through status even when DESCRIBE hides the table.
		return c.probeStatus(ctx, candidate, err)
	}
	if err != nil {
		return err
	}
	schema, err := parseSchema(reply)
	if err != nil {
		return err
	}
	if schema.Table != table || schema.Epoch == "" {
		return protocolErrorf("DESCRIBE", "missing identity for table %s", table)
	}
	if schema.Fenced != nil || schema.Revision == nil || schema.Follower {
		return connectionErrorf("CONNECT", nil, "table %s is not serving as a primary", table)
	}
	return nil
}

func (c *Client) probeStatus(ctx context.Context, candidate *conn, describeErr error) error {
	const command = "SHOW STATUS"
	if err := checkLimits(candidate.info, command, command, nil); err != nil {
		return err
	}
	reply, err := c.execOn(ctx, candidate, command, command, nil)
	if err != nil {
		if errors.Is(err, ErrPermissionDenied) {
			return connectionErrorf("CONNECT", errors.Join(err, describeErr),
				"primary discovery for table %s requires READ on the table or MONITOR or ADMIN on *", c.opts.table)
		}
		return errors.Join(describeErr, err)
	}
	status, err := parseStatus(reply)
	if err != nil {
		return err
	}
	if readOnly, _ := reply.Lookup("read_only"); readOnly.Kind != ReplyBoolean {
		return protocolErrorf(command, "missing read_only")
	}
	for _, table := range status.Tables {
		if table.Name == c.opts.table && table.State == "ok" && table.Role == "primary" && table.Epoch != "" && !status.ReadOnly {
			return nil
		}
	}
	return connectionErrorf("CONNECT", nil, "table %s is not serving as a primary", c.opts.table)
}

func followerRefusal(reply Reply) bool {
	return reply.Code == CodeInvalidArgument && reply.Keys["reason"] == followerReason
}

// Numeric versions and connection IDs are scoped to a table epoch and a
// server process, respectively. The wire statements cannot bind those
// numbers to the source that issued them.
func checkRoutedStatement(command, statement string) error {
	statement = strings.TrimLeft(statement, " \t")
	verb, rest := takeCQLWord(statement)
	switch {
	case strings.EqualFold(verb, "PROMOTE"):
		return requestErrorf(command, "promotion requires a direct, single-address client")
	case strings.EqualFold(verb, "KILL"), strings.EqualFold(verb, "CANCEL"):
		return requestErrorf(command, "numeric connection controls require a direct, single-address client")
	case strings.EqualFold(verb, "SET"), strings.EqualFold(verb, "DELETE"):
		if hasVersionGuard(rest) {
			return requestErrorf(command, "IF VERSION requires a direct, single-address client")
		}
	}
	return nil
}

func hasVersionGuard(statement string) bool {
	for len(statement) != 0 {
		if statement[0] == '\'' || statement[0] == '"' {
			takeSchemaToken(&statement)
			continue
		}
		word, rest := takeCQLWord(statement)
		if word == "" {
			statement = statement[1:]
			continue
		}
		statement = rest
		if strings.EqualFold(word, "IF") {
			next, value := takeCQLWord(strings.TrimLeft(rest, " \t"))
			if !strings.EqualFold(next, "VERSION") {
				continue
			}
			value = strings.TrimLeft(value, " \t")
			if value != "" && (value[0] == '$' || value[0] == '-' || value[0] >= '0' && value[0] <= '9') {
				return true
			}
		}
	}
	return false
}

// takeCQLWord consumes one unquoted CQL identifier at the start of text.
func takeCQLWord(text string) (word, rest string) {
	end := 0
	for end < len(text) {
		b := text[end]
		if !(b == '_' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || end > 0 && b >= '0' && b <= '9') {
			break
		}
		end++
	}
	return text[:end], text[end:]
}

type connectionContextKey struct{}

func schemaConnection(ctx context.Context, c *Client) *conn {
	if len(c.opts.addresses) != 0 {
		cn, _ := ctx.Value(connectionContextKey{}).(*conn)
		if cn != nil && cn.client == c {
			return cn
		}
	}
	return nil
}

func pinSession(ctx context.Context, s session) (context.Context, error) {
	if c, ok := s.(*Client); ok {
		return c.pinSchemaConnection(ctx)
	}
	return ctx, nil // Transactions already pin their connection.
}

// pinSchemaConnection keeps a typed operation's DESCRIBE, encoding and
// request on the same connection. A reconnect may change the table epoch
// without changing its schema version.
func (c *Client) pinSchemaConnection(ctx context.Context) (context.Context, error) {
	if len(c.opts.addresses) == 0 {
		return ctx, nil
	}
	if schemaConnection(ctx, c) != nil {
		return ctx, nil
	}
	cn, err := c.connection(ctx)
	if err != nil {
		return nil, err
	}
	return context.WithValue(ctx, connectionContextKey{}, cn), nil
}
