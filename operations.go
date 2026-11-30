package chunkdb

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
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

// FeatureStatus reports known enabled feature names and exact manifest masks.
// Fields retains the raw map, including unknown fields for diagnostics.
type FeatureStatus struct {
	Enabled                          []string
	Compat, ReadOnlyCompat, Incompat uint64
	Fields                           map[string]Reply
}

// TableFeatureStatus reports one table's enabled storage features.
type TableFeatureStatus struct {
	Name string
	// State is "ok", "fenced", or "frozen". A frozen table is fenced and
	// its durable slots cannot advance until recovery. Reason describes the
	// fence for fenced and frozen tables. Older servers may omit both fields.
	State  string
	Reason *string
	// Role and Epoch identify the table. Older servers may omit them.
	Role  string
	Epoch string
	FeatureStatus
}

// FencedTable is a fenced table whose features cannot be read, because its
// store is not open or its feed cleanup failed.
type FencedTable struct {
	Name, Reason string
}

// ServerStatus is a protected storage feature and activation snapshot.
// An unhealthy server returns its recovery error instead of a guessed snapshot.
type ServerStatus struct {
	// Version is the server version HELLO reports, UptimeMS the time since
	// the server started, and ReadOnly whether it runs with --read-only.
	// They are zero for servers that do not report them.
	Version           string
	UptimeMS          uint64
	ReadOnly          bool
	Directory         FeatureStatus
	Tables            []TableFeatureStatus
	Fenced            []FencedTable
	ActivationPending bool
	// Archive is present while continuous WAL archiving is enabled.
	Archive *ArchiveStatus
	Fields  map[string]Reply
}

// ArchiveStatus reports the last continuous WAL archiving pass.
type ArchiveStatus struct {
	Mode        string // "dir" or "command"
	LastSealMS  uint64 // capture time in Unix milliseconds, or zero before the first seal
	Error       *string
	StagedBytes uint64
	Tables      []ArchiveTableStatus
}

// ArchiveTableStatus reports a table's revision in the last published seal.
type ArchiveTableStatus struct {
	Name     string
	Revision uint64
}

func parseFeatureStatus(r Reply) (FeatureStatus, error) {
	var status FeatureStatus
	fields, err := replyFields("SHOW STATUS", r)
	if err != nil {
		return status, err
	}
	status.Fields = fields
	enabled, ok := r.Lookup("enabled")
	if !ok || enabled.Kind != ReplyArray {
		return status, protocolErrorf("SHOW STATUS", "invalid enabled features")
	}
	status.Enabled = make([]string, 0, len(enabled.Array))
	for _, value := range enabled.Array {
		if value.Kind != ReplyBulk || !utf8.Valid(value.Bulk) {
			return status, protocolErrorf("SHOW STATUS", "invalid feature name")
		}
		status.Enabled = append(status.Enabled, string(value.Bulk))
	}
	for key, target := range map[string]*uint64{"compat": &status.Compat, "ro_compat": &status.ReadOnlyCompat, "incompat": &status.Incompat} {
		value, exists := r.Lookup(key)
		n, ok := value.Uint64()
		if !exists || !ok {
			return status, protocolErrorf("SHOW STATUS", "invalid %s mask", key)
		}
		*target = n
	}
	return status, nil
}

func parseStatus(r Reply) (ServerStatus, error) {
	var status ServerStatus
	fields, err := replyFields("SHOW STATUS", r)
	if err != nil {
		return status, err
	}
	status.Fields = fields
	directory, exists := r.Lookup("directory")
	if !exists {
		return status, protocolErrorf("SHOW STATUS", "missing directory")
	}
	status.Directory, err = parseFeatureStatus(directory)
	if err != nil {
		return status, err
	}
	pending, exists := r.Lookup("activation_pending")
	if !exists || pending.Kind != ReplyBoolean {
		return status, protocolErrorf("SHOW STATUS", "invalid activation_pending")
	}
	status.ActivationPending = pending.Bool
	tables, exists := r.Lookup("tables")
	if !exists || tables.Kind != ReplyArray {
		return status, protocolErrorf("SHOW STATUS", "invalid tables")
	}
	status.Tables = make([]TableFeatureStatus, 0, len(tables.Array))
	for _, entry := range tables.Array {
		name, exists := entry.Lookup("name")
		if !exists || name.Kind != ReplyBulk || !isName(string(name.Bulk)) {
			return status, protocolErrorf("SHOW STATUS", "invalid table name")
		}
		features, err := parseFeatureStatus(entry)
		if err != nil {
			return status, err
		}
		table := TableFeatureStatus{Name: string(name.Bulk), FeatureStatus: features}
		if state, exists := entry.Lookup("state"); exists {
			if state.Kind != ReplyBulk || (string(state.Bulk) != "ok" && string(state.Bulk) != "fenced" && string(state.Bulk) != "frozen") {
				return status, protocolErrorf("SHOW STATUS", "invalid table state")
			}
			table.State = string(state.Bulk)
			reason, _ := entry.Lookup("reason")
			if reason.Kind == ReplyBulk {
				text := string(reason.Bulk)
				table.Reason = &text
			} else if reason.Kind != ReplyNull {
				return status, protocolErrorf("SHOW STATUS", "invalid table reason")
			}
			if (table.State != "ok") != (table.Reason != nil) {
				return status, protocolErrorf("SHOW STATUS", "table state and reason disagree")
			}
		}
		if role, exists := entry.Lookup("role"); exists {
			if role.Kind != ReplyBulk || (string(role.Bulk) != "primary" && string(role.Bulk) != "follower") {
				return status, protocolErrorf("SHOW STATUS", "invalid table role")
			}
			table.Role = string(role.Bulk)
		}
		if epoch, exists := entry.Lookup("epoch"); exists {
			if epoch.Kind != ReplyBulk || !wire.ValidEpoch(string(epoch.Bulk)) {
				return status, protocolErrorf("SHOW STATUS", "invalid table epoch")
			}
			table.Epoch = string(epoch.Bulk)
		}
		status.Tables = append(status.Tables, table)
	}
	if version, exists := r.Lookup("version"); exists {
		if version.Kind != ReplyBulk || !utf8.Valid(version.Bulk) {
			return status, protocolErrorf("SHOW STATUS", "invalid version")
		}
		status.Version = string(version.Bulk)
	}
	if uptime, exists := r.Lookup("uptime_ms"); exists {
		var ok bool
		if status.UptimeMS, ok = uptime.Uint64(); !ok {
			return status, protocolErrorf("SHOW STATUS", "invalid uptime_ms")
		}
	}
	if readOnly, exists := r.Lookup("read_only"); exists {
		if readOnly.Kind != ReplyBoolean {
			return status, protocolErrorf("SHOW STATUS", "invalid read_only")
		}
		status.ReadOnly = readOnly.Bool
	}
	if fenced, exists := r.Lookup("fenced"); exists {
		if fenced.Kind != ReplyArray {
			return status, protocolErrorf("SHOW STATUS", "invalid fenced tables")
		}
		for _, entry := range fenced.Array {
			name, _ := entry.Lookup("name")
			reason, _ := entry.Lookup("reason")
			if name.Kind != ReplyBulk || !isName(string(name.Bulk)) || reason.Kind != ReplyBulk || !utf8.Valid(reason.Bulk) {
				return status, protocolErrorf("SHOW STATUS", "invalid fenced table")
			}
			status.Fenced = append(status.Fenced, FencedTable{Name: string(name.Bulk), Reason: string(reason.Bulk)})
		}
	}
	if archive, exists := r.Lookup("archive"); exists {
		status.Archive, err = parseArchiveStatus(archive)
		if err != nil {
			return status, err
		}
	}
	return status, nil
}

func parseArchiveStatus(r Reply) (*ArchiveStatus, error) {
	const command = "SHOW STATUS"
	mode, _ := r.Lookup("mode")
	seal, _ := r.Lookup("last_seal_ms")
	passError, _ := r.Lookup("error")
	staged, _ := r.Lookup("staged_bytes")
	tables, _ := r.Lookup("tables")
	lastSealMS, sealOK := seal.Uint64()
	stagedBytes, stagedOK := staged.Uint64()
	if r.Kind != ReplyMap || mode.Kind != ReplyBulk || !sealOK || !stagedOK || tables.Kind != ReplyArray {
		return nil, protocolErrorf(command, "invalid archive status")
	}
	status := &ArchiveStatus{Mode: string(mode.Bulk), LastSealMS: lastSealMS, StagedBytes: stagedBytes}
	var err error
	if status.Error, err = nullableText(passError); err != nil {
		return nil, protocolErrorf(command, "invalid archive error")
	}
	status.Tables = make([]ArchiveTableStatus, 0, len(tables.Array))
	for _, table := range tables.Array {
		name, _ := table.Lookup("name")
		rev, _ := table.Lookup("revision")
		revision, ok := rev.Uint64()
		if table.Kind != ReplyMap || name.Kind != ReplyBulk || !isName(string(name.Bulk)) || !ok {
			return nil, protocolErrorf(command, "invalid archive table")
		}
		status.Tables = append(status.Tables, ArchiveTableStatus{Name: string(name.Bulk), Revision: revision})
	}
	return status, nil
}

// Status asks SHOW STATUS for enabled directory and table storage features.
// It requires MONITOR or ADMIN on *; see [ServerInfo] for HELLO capabilities.
func (c *Client) Status(ctx context.Context) (ServerStatus, error) {
	reply, err := c.call(ctx, "SHOW STATUS", nil)
	if err != nil {
		return ServerStatus{}, err
	}
	return parseStatus(reply)
}

// Status runs Client.Status on a leased client.
func (p *Pool) Status(ctx context.Context) (ServerStatus, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (ServerStatus, error) { return c.Status(ctx) })
}

// TableStats is the reply of SHOW TABLE STATS.
type TableStats struct {
	Epoch string
	// Revision is the completed commit revision; nil on a read-only server.
	Revision              *uint64
	Dims                  int
	Tombstones            uint64
	RetainedDeletionFloor uint64
	// Chunks counts populated chunks and LoadedChunks those in the chunk
	// cache; Files and DiskBytes count the files under the table's directory;
	// Slots counts durable slots and Watches open watches. They are zero for
	// servers that do not report them.
	Chunks, LoadedChunks, Files, DiskBytes, Slots, Watches uint64
	// PresentBlocks counts present block positions, including those with
	// zero or NULL values. It is zero for servers that omit the field.
	PresentBlocks uint64
	// CacheBytes estimates loaded chunk memory. HistoryBytes measures chunk
	// states retained for OpenTransactions. FeedBytes measures buffered changes.
	CacheBytes, HistoryBytes, OpenTransactions, FeedBytes uint64
	// DiskBytes includes these file categories and other table files.
	ImageBytes, WALBytes, ArchiveBytes, IndexBytes uint64
	// WALArchiveState reports continuous WAL archive availability. It is
	// empty when omitted by the server. WALArchiveBytes is nil when no count
	// is available; ArchiveBytes instead measures the local feed archive.
	WALArchiveState string
	WALArchiveBytes *uint64
	// Fields retains the raw map, including unknown fields.
	Fields map[string]Reply
}

func replyFields(command string, r Reply) (map[string]Reply, error) {
	if r.Kind != ReplyMap {
		return nil, protocolErrorf(command, "expected a map")
	}
	fields := make(map[string]Reply, len(r.Map))
	for _, pair := range r.Map {
		if pair.Key.Kind != ReplyBulk {
			return nil, protocolErrorf(command, "invalid map key")
		}
		fields[string(pair.Key.Bulk)] = cloneReply(pair.Value)
	}
	return fields, nil
}

func fieldUint64(command string, fields map[string]Reply, key string) (uint64, error) {
	n, ok := fields[key].Uint64()
	if !ok {
		return 0, protocolErrorf(command, "invalid %s", key)
	}
	return n, nil
}

func fieldText(command string, fields map[string]Reply, key string) (string, error) {
	value := fields[key]
	if value.Kind != ReplyBulk {
		return "", protocolErrorf(command, "invalid %s", key)
	}
	return string(value.Bulk), nil
}

func parseTableStats(reply Reply) (TableStats, error) {
	const command = "SHOW TABLE STATS"
	fields, err := replyFields(command, reply)
	if err != nil {
		return TableStats{}, err
	}
	stats := TableStats{Fields: fields}
	if stats.Epoch, err = fieldText(command, fields, "epoch"); err != nil {
		return TableStats{}, err
	}
	if revision := fields["revision"]; revision.Kind != ReplyNull {
		n, ok := revision.Uint64()
		if !ok {
			return TableStats{}, protocolErrorf(command, "invalid revision")
		}
		stats.Revision = &n
	}
	dims, err := fieldUint64(command, fields, "dims")
	if err != nil || (dims != 2 && dims != 3) {
		return TableStats{}, protocolErrorf(command, "invalid dims")
	}
	stats.Dims = int(dims)
	if stats.Tombstones, err = fieldUint64(command, fields, "tombstones"); err != nil {
		return TableStats{}, err
	}
	if stats.RetainedDeletionFloor, err = fieldUint64(command, fields, "retained_deletion_floor"); err != nil {
		return TableStats{}, err
	}
	for key, target := range map[string]*uint64{"chunks": &stats.Chunks, "loaded_chunks": &stats.LoadedChunks, "files": &stats.Files, "disk_bytes": &stats.DiskBytes, "slots": &stats.Slots, "watches": &stats.Watches,
		"present_blocks": &stats.PresentBlocks, "cache_bytes": &stats.CacheBytes, "history_bytes": &stats.HistoryBytes, "open_transactions": &stats.OpenTransactions,
		"feed_bytes": &stats.FeedBytes, "image_bytes": &stats.ImageBytes, "wal_bytes": &stats.WALBytes,
		"archive_bytes": &stats.ArchiveBytes, "index_bytes": &stats.IndexBytes,
	} {
		if _, exists := fields[key]; !exists {
			continue
		}
		if *target, err = fieldUint64(command, fields, key); err != nil {
			return TableStats{}, err
		}
	}
	if _, exists := fields["wal_archive_state"]; exists {
		if stats.WALArchiveState, err = fieldText(command, fields, "wal_archive_state"); err != nil {
			return TableStats{}, err
		}
	}
	if archive, exists := fields["wal_archive_bytes"]; exists && archive.Kind != ReplyNull {
		n, err := fieldUint64(command, fields, "wal_archive_bytes")
		if err != nil {
			return TableStats{}, err
		}
		stats.WALArchiveBytes = &n
	}
	switch stats.WALArchiveState {
	case "available":
		if stats.WALArchiveBytes == nil {
			return TableStats{}, protocolErrorf(command, "available WAL archive has no byte count")
		}
	case "disabled", "unavailable":
		if stats.WALArchiveBytes != nil {
			return TableStats{}, protocolErrorf(command, "%s WAL archive has a byte count", stats.WALArchiveState)
		}
	}
	return stats, nil
}

// TableStats returns the table's commit position and its storage, transaction
// and feed counters.
func (c *Client) TableStats(ctx context.Context, table string) (TableStats, error) {
	name, err := c.tableName("SHOW TABLE STATS", table)
	if err != nil {
		return TableStats{}, err
	}
	reply, err := c.call(ctx, "SHOW TABLE STATS "+name, nil)
	if err != nil {
		return TableStats{}, err
	}
	return parseTableStats(reply)
}

// CompactTombstones forgets retained tombstones of table below revision
// before (COMPACT TOMBSTONES ... BEFORE) and returns the retained-deletion
// floor. It requires ADMIN on the table. Watches that resume below the floor
// receive RESYNC_REQUIRED.
func (c *Client) CompactTombstones(ctx context.Context, table string, before uint64) (uint64, error) {
	const command = "COMPACT TOMBSTONES"
	name, err := c.tableName(command, table)
	if err != nil {
		return 0, err
	}
	reply, err := c.call(ctx, command+" "+name+" BEFORE "+strconv.FormatUint(before, 10), nil)
	if err != nil {
		return 0, err
	}
	floor, ok := reply.Uint64()
	if !ok {
		return 0, protocolErrorf(command, "expected an integer floor")
	}
	return floor, nil
}

// SwapTables exchanges the names of two tables in one atomic step. It
// requires ADMIN on both tables.
func (c *Client) SwapTables(ctx context.Context, first, second string) error {
	const command = "SWAP TABLES"
	if err := checkNames(command, "table", first, second); err != nil {
		return err
	}
	return c.tableStatement(ctx, first, command+" "+first+", "+second, second)
}

// RecoverTable returns a fenced table to service (RECOVER TABLE).
func (c *Client) RecoverTable(ctx context.Context, table string) error {
	name, err := c.tableName("RECOVER TABLE", table)
	if err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "RECOVER TABLE "+name)
}

// MigrationRecord is one applied migration of SHOW MIGRATIONS.
type MigrationRecord struct {
	Name string
	// AppliedMS is the application time in Unix milliseconds.
	AppliedMS uint64
	// User is the applying user; empty when you lack MANAGES USERS.
	User      string
	Statement string
	// Outcome is "applied" when reported by the server.
	Outcome string
	// Steps holds the ordered statement text, including for a one-step unit.
	// It is nil if the server omits it or cannot parse an older record.
	Steps []string
}

func parseMigrations(reply Reply) ([]MigrationRecord, error) {
	const command = "SHOW MIGRATIONS"
	if reply.Kind != ReplyArray {
		return nil, protocolErrorf(command, "expected an array")
	}
	records := make([]MigrationRecord, 0, len(reply.Array))
	for _, item := range reply.Array {
		fields, err := replyFields(command, item)
		if err != nil {
			return nil, err
		}
		var record MigrationRecord
		if record.Name, err = fieldText(command, fields, "name"); err != nil {
			return nil, err
		}
		if record.AppliedMS, err = fieldUint64(command, fields, "applied_ms"); err != nil {
			return nil, err
		}
		if user := fields["user"]; user.Kind != ReplyNull {
			if record.User, err = fieldText(command, fields, "user"); err != nil {
				return nil, err
			}
		}
		if record.Statement, err = fieldText(command, fields, "statement"); err != nil {
			return nil, err
		}
		if _, exists := fields["outcome"]; exists {
			if record.Outcome, err = fieldText(command, fields, "outcome"); err != nil {
				return nil, err
			}
		}
		if steps, exists := fields["steps"]; exists && steps.Kind != ReplyNull {
			if steps.Kind != ReplyArray {
				return nil, protocolErrorf(command, "invalid steps")
			}
			record.Steps = make([]string, 0, len(steps.Array))
			for _, step := range steps.Array {
				if step.Kind != ReplyBulk {
					return nil, protocolErrorf(command, "invalid step")
				}
				record.Steps = append(record.Steps, string(step.Bulk))
			}
		}
		records = append(records, record)
	}
	return records, nil
}

// Migrations lists applied migrations within your rights, in applied order.
func (c *Client) Migrations(ctx context.Context) ([]MigrationRecord, error) {
	reply, err := c.call(ctx, "SHOW MIGRATIONS", nil)
	if err != nil {
		return nil, err
	}
	return parseMigrations(reply)
}

// BackupCut is the backed-up position of one table.
type BackupCut struct {
	Table    string
	Position Position
}

// BackupResult reports the table cuts and file counts of a backup.
type BackupResult struct {
	Tables, Files, Bytes uint64
	Cuts                 []BackupCut
	// Skipped lists chunks omitted by BACKUP TO ... SKIP DAMAGED.
	Skipped []SkippedChunk
}

func parseBackup(reply Reply) (BackupResult, error) {
	const command = "BACKUP"
	fields, err := replyFields(command, reply)
	if err != nil {
		return BackupResult{}, err
	}
	var result BackupResult
	for key, target := range map[string]*uint64{"tables": &result.Tables, "files": &result.Files, "bytes": &result.Bytes} {
		if *target, err = fieldUint64(command, fields, key); err != nil {
			return BackupResult{}, err
		}
	}
	cuts := fields["cuts"]
	if cuts.Kind != ReplyArray {
		return BackupResult{}, protocolErrorf(command, "invalid cuts")
	}
	for _, item := range cuts.Array {
		cut, err := replyFields(command, item)
		if err != nil {
			return BackupResult{}, err
		}
		var entry BackupCut
		if entry.Table, err = fieldText(command, cut, "table"); err != nil {
			return BackupResult{}, err
		}
		if entry.Position.Epoch, err = fieldText(command, cut, "epoch"); err != nil {
			return BackupResult{}, err
		}
		if entry.Position.Revision, err = fieldUint64(command, cut, "revision"); err != nil {
			return BackupResult{}, err
		}
		result.Cuts = append(result.Cuts, entry)
	}
	if skipped, exists := fields["skipped"]; exists {
		if skipped.Kind != ReplyArray {
			return BackupResult{}, protocolErrorf(command, "invalid skipped chunks")
		}
		result.Skipped = make([]SkippedChunk, 0, len(skipped.Array))
		for _, item := range skipped.Array {
			table, _ := item.Lookup("table")
			if table.Kind != ReplyBulk || !isName(string(table.Bulk)) {
				return BackupResult{}, protocolErrorf(command, "invalid skipped chunk table")
			}
			damage, err := parseChunkDamage(command, item)
			if err != nil {
				return BackupResult{}, err
			}
			result.Skipped = append(result.Skipped, SkippedChunk{Table: string(table.Bulk), ChunkDamage: damage})
		}
	}
	return result, nil
}

func quoteName(command, what, value string) (string, error) {
	if value == "" || strings.ContainsAny(value, "\r\n\x00") {
		return "", requestErrorf(command, "%s must be a nonempty single line without NUL", what)
	}
	return "'" + strings.ReplaceAll(value, "'", "''") + "'", nil
}

// Backup writes a backup of every table to destination under the server's
// --backup-dir (BACKUP TO). It requires BACKUP or MANAGES USERS.
func (c *Client) Backup(ctx context.Context, destination string) (BackupResult, error) {
	return c.BackupWithOptions(ctx, destination, BackupOptions{})
}

// BackupOptions controls a server-side backup.
type BackupOptions struct {
	// SkipDamaged allows the backup to omit damaged chunks. The reply lists them.
	SkipDamaged bool
}

// BackupWithOptions runs BACKUP TO with optional SKIP DAMAGED.
func (c *Client) BackupWithOptions(ctx context.Context, destination string, opts BackupOptions) (BackupResult, error) {
	quoted, err := quoteName("BACKUP", "destination", destination)
	if err != nil {
		return BackupResult{}, err
	}
	statement := "BACKUP TO " + quoted
	if opts.SkipDamaged {
		statement += " SKIP DAMAGED"
	}
	reply, err := c.call(ctx, statement, nil)
	if err != nil {
		return BackupResult{}, err
	}
	result, err := parseBackup(reply)
	if err == nil && opts.SkipDamaged && result.Skipped == nil {
		return BackupResult{}, protocolErrorf("BACKUP", "missing skipped chunks")
	}
	return result, err
}

// RestoreOptions selects the name of a restored table.
type RestoreOptions struct {
	// As names the restored table; empty keeps the backed-up name.
	As string
}

// RestoreResult is the reply of RESTORE TABLE.
type RestoreResult struct {
	Table string
	Epoch string
	// Parent is the backed-up epoch and the revision the restored table forks from.
	Parent       Position
	Files, Bytes uint64
}

func parseRestore(reply Reply) (RestoreResult, error) {
	const command = "RESTORE TABLE"
	fields, err := replyFields(command, reply)
	if err != nil {
		return RestoreResult{}, err
	}
	var result RestoreResult
	for key, target := range map[string]*string{"table": &result.Table, "epoch": &result.Epoch, "parent_epoch": &result.Parent.Epoch} {
		if *target, err = fieldText(command, fields, key); err != nil {
			return RestoreResult{}, err
		}
	}
	for key, target := range map[string]*uint64{"fork_revision": &result.Parent.Revision, "files": &result.Files, "bytes": &result.Bytes} {
		if *target, err = fieldUint64(command, fields, key); err != nil {
			return RestoreResult{}, err
		}
	}
	return result, nil
}

// RestoreTable restores table from backup as a new table (RESTORE TABLE). It
// never replaces a table; use [Client.SwapTables] to serve it under the live
// name. It requires MANAGES USERS, ADMIN on *, or BACKUP together with
// ADMIN on the restored name.
func (c *Client) RestoreTable(ctx context.Context, backup, table string, opts RestoreOptions) (RestoreResult, error) {
	const command = "RESTORE TABLE"
	if err := checkNames(command, "table", table); err != nil {
		return RestoreResult{}, err
	}
	quoted, err := quoteName(command, "backup", backup)
	if err != nil {
		return RestoreResult{}, err
	}
	statement := command + " " + table + " FROM " + quoted
	target := table
	if opts.As != "" {
		if err := checkNames(command, "table", opts.As); err != nil {
			return RestoreResult{}, err
		}
		statement += " AS " + opts.As
		target = opts.As
	}
	reply, err := c.schemaStatement(ctx, statement, nil, target)
	if err != nil {
		return RestoreResult{}, err
	}
	return parseRestore(reply)
}

// ReloadTLS reads the server's certificate and key files again for new
// connections (RELOAD TLS). It requires ADMIN on *.
func (c *Client) ReloadTLS(ctx context.Context) error {
	reply, err := c.call(ctx, "RELOAD TLS", nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, "RELOAD TLS", "OK")
}

// TableStats runs [Client.TableStats] on a leased client.
func (p *Pool) TableStats(ctx context.Context, table string) (TableStats, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (TableStats, error) { return c.TableStats(ctx, table) })
}

// CompactTombstones runs [Client.CompactTombstones] on a leased client.
func (p *Pool) CompactTombstones(ctx context.Context, table string, before uint64) (uint64, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (uint64, error) {
		return c.CompactTombstones(ctx, table, before)
	})
}

// SwapTables runs [Client.SwapTables] on a leased client.
func (p *Pool) SwapTables(ctx context.Context, first, second string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.SwapTables(ctx, first, second)
	})
	return err
}

// RecoverTable runs [Client.RecoverTable] on a leased client.
func (p *Pool) RecoverTable(ctx context.Context, table string) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.RecoverTable(ctx, table) })
}

// Migrations runs [Client.Migrations] on a leased client.
func (p *Pool) Migrations(ctx context.Context) ([]MigrationRecord, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) ([]MigrationRecord, error) { return c.Migrations(ctx) })
}

// Backup runs [Client.Backup] on a leased client.
func (p *Pool) Backup(ctx context.Context, destination string) (BackupResult, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (BackupResult, error) { return c.Backup(ctx, destination) })
}

// BackupWithOptions runs [Client.BackupWithOptions] on a leased client.
func (p *Pool) BackupWithOptions(ctx context.Context, destination string, opts BackupOptions) (BackupResult, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (BackupResult, error) {
		return c.BackupWithOptions(ctx, destination, opts)
	})
}

// RestoreTable runs [Client.RestoreTable] on a leased client.
func (p *Pool) RestoreTable(ctx context.Context, backup, table string, opts RestoreOptions) (RestoreResult, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (RestoreResult, error) {
		return c.RestoreTable(ctx, backup, table, opts)
	})
}

// ReloadTLS runs [Client.ReloadTLS] on a leased client.
func (p *Pool) ReloadTLS(ctx context.Context) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) { return struct{}{}, c.ReloadTLS(ctx) })
	return err
}

const (
	backupStreamCommand   = "BACKUP STREAM"
	maxBackupFrameBytes   = 65408
	maxBackupMetadataSize = 1 << 30
)

// BackupStream downloads the server's full backup to dst using a dedicated
// connection. The client stages the backup in a private temporary file and
// calls dst only after validating the file checksums, trailer and RESP
// terminator. An error during the final copy can leave dst partially written.
// The caller owns dst and any final publication, such as an atomic rename.
func (c *Client) BackupStream(ctx context.Context, dst io.Writer) (BackupResult, error) {
	if dst == nil {
		return BackupResult{}, requestErrorf(backupStreamCommand, "a destination writer is required")
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return BackupResult{}, closedError(backupStreamCommand)
	}

	stage, err := os.CreateTemp("", "chunkdb-backup-*")
	if err != nil {
		return BackupResult{}, newError(KindConnection, PhaseResponse, backupStreamCommand, "create private backup file", err)
	}
	defer os.Remove(stage.Name())
	defer stage.Close()

	dedicated := c.copyOptions()
	cn, err := dedicated.dial(ctx, true)
	if err != nil {
		return BackupResult{}, err
	}
	defer cn.shutdown(closedError(backupStreamCommand))
	if err := checkLimits(cn.info, backupStreamCommand, backupStreamCommand, nil); err != nil {
		return BackupResult{}, err
	}

	deadline := c.commandDeadline(ctx, backupStreamCommand)
	defer deadline.cancel()
	reply, err := cn.roundTrip(deadline, []byte(backupStreamCommand+"\r\n"))
	if err != nil {
		return BackupResult{}, err
	}
	if reply.Kind == ReplyError {
		return BackupResult{}, replyError(PhaseResponse, backupStreamCommand, reply)
	}
	if err := expectSimple(reply, backupStreamCommand, backupStreamCommand); err != nil {
		return BackupResult{}, err
	}

	// The reader goroutine handed off its bufio.Reader, including any
	// payload bytes it already buffered. No other request uses this socket.
	stopRead := context.AfterFunc(deadline.ctx, func() { _ = cn.netConn.SetReadDeadline(time.Now()) })
	defer stopRead()
	frames := &backupFrameReader{r: cn.reader}
	backup, err := validateBackupStream(io.TeeReader(frames, stage))
	if deadline.ctx.Err() != nil {
		return BackupResult{}, deadline.err()
	}
	if err != nil {
		var typed *Error
		if errors.As(err, &typed) {
			return BackupResult{}, err
		}
		return BackupResult{}, newError(KindConnection, PhaseResponse, backupStreamCommand, "read or stage backup stream: "+err.Error(), err)
	}
	stopRead()
	_ = cn.shutdown(closedError(backupStreamCommand))
	if _, err := stage.Seek(0, io.SeekStart); err != nil {
		return BackupResult{}, newError(KindConnection, PhaseResponse, backupStreamCommand, "rewind private backup file", err)
	}
	if _, err := io.Copy(dst, backupPublicationReader{ctx: ctx, r: stage}); err != nil {
		if ctx.Err() != nil {
			return BackupResult{}, timeoutErrorf(backupStreamCommand, ctx.Err(), "%s", ctx.Err())
		}
		return BackupResult{}, newError(KindConnection, PhaseResponse, backupStreamCommand, "write validated backup: "+err.Error(), err)
	}
	return backup, nil
}

// BackupStream uses a dedicated connection without consuming a pool lease.
func (p *Pool) BackupStream(ctx context.Context, dst io.Writer) (BackupResult, error) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return BackupResult{}, closedError(backupStreamCommand)
	}
	c, err := NewClient(p.clientOpts)
	if err != nil {
		return BackupResult{}, err
	}
	defer c.Close()
	return c.BackupStream(ctx, dst)
}

func (cn *conn) handOffBackupStream() {
	line, err := cn.reader.ReadSlice('\n')
	if err != nil {
		_ = cn.shutdown(cn.readError(err))
		return
	}
	if string(line) != "+BACKUP STREAM\r\n" {
		_ = cn.shutdown(protocolErrorf(backupStreamCommand, "expected +BACKUP STREAM"))
		return
	}
	cn.deliverReply(Reply{Kind: ReplySimple, Text: backupStreamCommand})
}

// backupFrameReader removes RESP framing and exposes EOF only after the
// complete empty terminator. A socket EOF earlier is a truncated stream.
type backupFrameReader struct {
	r         *bufio.Reader
	remaining int
	done      bool
	err       error
}

func (s *backupFrameReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if s.err != nil {
		return 0, s.err
	}
	if s.done {
		return 0, io.EOF
	}
	if s.remaining == 0 {
		line, err := s.r.ReadSlice('\n')
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
		length, valid := strings.CutSuffix(string(line), "\r\n")
		if !valid || len(length) < 2 || length[0] != '$' {
			return 0, protocolErrorf(backupStreamCommand, "invalid backup frame header")
		}
		n, err := strconv.Atoi(length[1:])
		if err != nil || n < 0 || n > maxBackupFrameBytes || strconv.Itoa(n) != length[1:] {
			return 0, protocolErrorf(backupStreamCommand, "invalid backup frame length")
		}
		s.remaining = n
		if n == 0 {
			if err := s.endFrame(); err != nil {
				return 0, err
			}
			s.done = true
			return 0, io.EOF
		}
	}
	n, err := io.ReadFull(s.r, p[:min(len(p), s.remaining)])
	s.remaining -= n
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	if err == nil && s.remaining == 0 {
		err = s.endFrame()
	}
	// io.ReadFull may discard an error when the last payload bytes filled
	// its buffer, so retain a missing or malformed frame terminator.
	s.err = err
	return n, err
}

func (s *backupFrameReader) endFrame() error {
	var end [2]byte
	if _, err := io.ReadFull(s.r, end[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	if end != [2]byte{'\r', '\n'} {
		return protocolErrorf(backupStreamCommand, "invalid backup frame terminator")
	}
	return nil
}

func validateBackupStream(r io.Reader) (BackupResult, error) {
	invalid := func(reason string) (BackupResult, error) {
		return BackupResult{}, protocolErrorf(backupStreamCommand, "%s", reason)
	}
	var header [24]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return BackupResult{}, err
	}
	if string(header[:4]) != "CKST" || binary.LittleEndian.Uint16(header[4:6]) != 1 || binary.LittleEndian.Uint16(header[6:8]) != 0 {
		return invalid("unsupported backup stream header")
	}
	digest := crc32.ChecksumIEEE(header[:])
	tableCount := binary.LittleEndian.Uint32(header[16:20])
	fileCount := binary.LittleEndian.Uint32(header[20:24])
	metadata := uint64(28) // Starting size of the equivalent backup marker.
	if uint64(tableCount)*29+uint64(fileCount)*17 > maxBackupMetadataSize-metadata {
		return invalid("backup inventory exceeds its size limit")
	}
	var descriptor [4 + 4096 + 24]byte
	readDescriptor := func(maxName, suffix uint32) ([]byte, error) {
		if _, err := io.ReadFull(r, descriptor[:4]); err != nil {
			return nil, err
		}
		n := binary.LittleEndian.Uint32(descriptor[:4])
		if n == 0 || n > maxName {
			return nil, protocolErrorf(backupStreamCommand, "invalid backup inventory name length")
		}
		size := 4 + n + suffix
		metadata += uint64(size)
		if metadata > maxBackupMetadataSize {
			return nil, protocolErrorf(backupStreamCommand, "backup inventory exceeds its size limit")
		}
		data := descriptor[:size]
		if _, err := io.ReadFull(r, data[4:]); err != nil {
			return nil, err
		}
		digest = crc32.Update(digest, crc32.IEEETable, data)
		return data[4:], nil
	}

	result := BackupResult{Tables: uint64(tableCount), Files: uint64(fileCount)}
	tables := make(map[string]struct{})
	epochs := make(map[[16]byte]struct{})
	for range tableCount {
		data, err := readDescriptor(64, 24)
		if err != nil {
			return BackupResult{}, err
		}
		nameEnd := len(data) - 24
		name := string(data[:nameEnd])
		epoch := [16]byte(data[nameEnd : nameEnd+16])
		if _, exists := tables[name]; exists || !validBackupTableName(name) {
			return invalid("invalid or duplicate backup table name")
		}
		if _, exists := epochs[epoch]; exists || epoch == [16]byte{} {
			return invalid("invalid or duplicate backup table epoch")
		}
		tables[name] = struct{}{}
		epochs[epoch] = struct{}{}
		result.Cuts = append(result.Cuts, BackupCut{Table: name, Position: Position{
			Epoch: hex.EncodeToString(epoch[:]), Revision: binary.LittleEndian.Uint64(data[len(data)-8:]),
		}})
	}

	paths := make(map[string]struct{})
	buffer := make([]byte, maxBackupFrameBytes)
	for range fileCount {
		data, err := readDescriptor(4096, 12)
		if err != nil {
			return BackupResult{}, err
		}
		nameEnd := len(data) - 12
		path := string(data[:nameEnd])
		if _, exists := paths[path]; exists || !backupInventoryPath(path, tables) {
			return invalid("invalid or duplicate backup inventory path")
		}
		paths[path] = struct{}{}
		size := binary.LittleEndian.Uint64(data[nameEnd:])
		expected := binary.LittleEndian.Uint32(data[len(data)-4:])
		if size > math.MaxUint64-result.Bytes {
			return invalid("backup file sizes overflow")
		}
		result.Bytes += size
		var checksum uint32
		for remaining := size; remaining > 0; {
			part := buffer[:min(uint64(len(buffer)), remaining)]
			if _, err := io.ReadFull(r, part); err != nil {
				return BackupResult{}, err
			}
			checksum = crc32.Update(checksum, crc32.IEEETable, part)
			remaining -= uint64(len(part))
		}
		if checksum != expected {
			return invalid("backup file checksum mismatch")
		}
	}
	if _, exists := paths["chunkdb.manifest"]; !exists {
		return invalid("backup inventory is missing the directory manifest")
	}
	for name := range tables {
		if _, exists := paths["tables/"+name+"/table.manifest"]; !exists {
			return invalid("backup inventory is missing a table manifest")
		}
	}
	var trailer [8]byte
	if _, err := io.ReadFull(r, trailer[:]); err != nil {
		return BackupResult{}, err
	}
	if string(trailer[:4]) != "CKBE" || binary.LittleEndian.Uint32(trailer[4:]) != digest {
		return invalid("backup inventory trailer checksum mismatch")
	}
	if _, err := io.ReadFull(r, trailer[:1]); err != io.EOF {
		if err != nil {
			return BackupResult{}, err
		}
		return invalid("trailing bytes after backup trailer")
	}
	return result, nil
}

func validBackupTableName(name string) bool {
	if len(name) == 0 || len(name) > 64 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && (i == 0 || c != '_' && c != '-') {
			return false
		}
	}
	switch name {
	case "con", "prn", "aux", "nul":
		return false
	}
	return len(name) != 4 || (name[:3] != "com" && name[:3] != "lpt") || name[3] < '0' || name[3] > '9'
}

// Accept the canonical artifact names used by the server's backup stream.
func backupInventoryPath(path string, tables map[string]struct{}) bool {
	switch path {
	case "chunkdb.manifest", "chunkdb.users", "chunkdb.migrations", "chunkdb.groups.owner":
		return true
	}
	parts := strings.Split(path, "/")
	if len(parts) < 3 || len(parts) > 4 || parts[0] != "tables" {
		return false
	}
	if _, exists := tables[parts[1]]; !exists {
		return false
	}
	if len(parts) == 3 {
		switch parts[2] {
		case "table.manifest", "chunkdb.version", "chunkdb.snapshot", ".chunkdb.initialized", "chunkdb.slots", "chunkdb.index":
			return true
		}
		return false
	}
	dims := backupCoordNameDims(parts[2], "L_")
	if dims == 0 {
		return false
	}
	if parts[3] == "chunkdb.index" {
		return true
	}
	stem, extension, ok := strings.Cut(parts[3], ".")
	return ok && (extension == "chk" || extension == "wal") && backupCoordNameDims(stem, "C_") == dims
}

func backupCoordNameDims(name, prefix string) int {
	text, ok := strings.CutPrefix(name, prefix)
	if !ok {
		return 0
	}
	axes := strings.Split(text, "_")
	if len(axes) != 2 && len(axes) != 3 {
		return 0
	}
	for _, axis := range axes {
		n, err := strconv.ParseInt(axis, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != axis {
			return 0
		}
	}
	return len(axes)
}

type backupPublicationReader struct {
	ctx context.Context
	r   io.Reader
}

func (r backupPublicationReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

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
	if !wire.ValidEpoch(position.Epoch) {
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
