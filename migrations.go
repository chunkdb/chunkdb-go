package chunkdb

import (
	"context"
	"fmt"
	"strings"
)

// Migration is one named schema or rights change. Name is [a-z_][a-z0-9_]*, at most
// 63 bytes. Statement is CQL without parameters. Use [Client.MigrateUnit]
// to assemble multiple steps under one name.
type Migration struct {
	Name, Statement string
}

// MigrationResult reports a completed step. Status is "applied" or "skipped".
type MigrationResult struct {
	Name, Status string
}

// MigrationError identifies the first failed step of Migrate. Index is zero
// based. Err preserves the underlying server, validation, or transport error
// for errors.Is and errors.As. Earlier results are returned alongside it.
type MigrationError struct {
	Index int
	Name  string
	Err   error
}

func (e *MigrationError) Error() string {
	return fmt.Sprintf("chunkdb: migration %d %q: %v", e.Index+1, e.Name, e.Err)
}

func (e *MigrationError) Unwrap() error { return e.Err }

// Migrate runs steps in order and stops at the first error.
// Repeat the same list at startup; completed names with unchanged text are skipped.
// Changed text returns MIGRATION_MISMATCH; leading and trailing spaces and tabs are trimmed.
// Interior spacing and case remain significant.
//
// Each step is independently durable; earlier successes remain after later failures.
// Retry identical names and text after transport failure because the outcome can be unknown.
// Recovery-required errors need a server restart first.
//
// Inner statements require their normal rights.
// Migrations require one read-write server process and cannot run inside a transaction.
func (c *Client) Migrate(ctx context.Context, steps []Migration) ([]MigrationResult, error) {
	results := make([]MigrationResult, 0, len(steps))
	for i, step := range steps {
		status, err := c.migrateStep(ctx, step)
		if err != nil {
			return results, &MigrationError{Index: i, Name: step.Name, Err: err}
		}
		results = append(results, MigrationResult{Name: step.Name, Status: status})
	}
	return results, nil
}

// MigrateUnit applies up to 64 CQL statements as one named and durable
// migration. Each step must target the same table or grant target and follow
// the server's migration rules. Retry with the same steps in the same order.
func (c *Client) MigrateUnit(ctx context.Context, name string, statements ...string) (MigrationResult, error) {
	if len(statements) == 0 || len(statements) > 64 {
		return MigrationResult{}, requestErrorf("MIGRATE", "a unit needs 1 to 64 statements")
	}
	steps := make([]string, len(statements))
	for i, statement := range statements {
		steps[i] = strings.Trim(statement, " 	")
		if steps[i] == "" || strings.ContainsAny(steps[i], "\r\n\x00") {
			return MigrationResult{}, requestErrorf("MIGRATE", "statement %d must be a nonempty single line without NUL", i+1)
		}
		if table, ok := tableStatementTarget(steps[i]); ok {
			defer c.forgetSchema(table)
		}
	}
	status, err := c.migrateStep(ctx, Migration{Name: name, Statement: strings.Join(steps, "; ")})
	if err != nil {
		return MigrationResult{}, err
	}
	return MigrationResult{Name: name, Status: status}, nil
}

// MigrateUnit runs [Client.MigrateUnit] on a leased client.
func (p *Pool) MigrateUnit(ctx context.Context, name string, statements ...string) (MigrationResult, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (MigrationResult, error) {
		return c.MigrateUnit(ctx, name, statements...)
	})
}

func (c *Client) migrateStep(ctx context.Context, step Migration) (string, error) {
	const command = "MIGRATE"
	if len(step.Name) > 63 {
		return "", requestErrorf(command, "migration name exceeds 63 bytes")
	}
	if err := checkNames(command, "migration", step.Name); err != nil {
		return "", err
	}
	statement := strings.Trim(step.Statement, " \t")
	if statement == "" || strings.ContainsAny(statement, "\r\n\x00") {
		return "", requestErrorf(command, "migration statement must be a nonempty single line without NUL")
	}
	reply, err := c.Do(ctx, "MIGRATE '"+step.Name+"' "+statement)
	if err != nil {
		return "", err
	}
	if reply.Kind != ReplySimple || (reply.Text != "applied" && reply.Text != "skipped") {
		return "", protocolErrorf(command, "expected applied or skipped simple string")
	}
	return reply.Text, nil
}

// Migrate runs Client.Migrate on one leased client for the whole list.
func (p *Pool) Migrate(ctx context.Context, steps []Migration) ([]MigrationResult, error) {
	if len(steps) == 0 {
		return []MigrationResult{}, nil
	}
	results, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) ([]MigrationResult, error) {
		return c.Migrate(ctx, steps)
	})
	if err != nil && results == nil {
		return results, &MigrationError{Index: 0, Name: steps[0].Name, Err: err}
	}
	return results, err
}
