package chunkdb

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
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

	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// FlushWAL runs [Client.FlushWAL] on a leased client.
func (p *Pool) FlushWAL(ctx context.Context) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) { return struct{}{}, c.FlushWAL(ctx) })
	return err
}

// Metrics runs [Client.Metrics] on a leased client.
func (p *Pool) Metrics(ctx context.Context) (string, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (string, error) { return c.Metrics(ctx) })
}

// FlushWAL returns once every write acknowledged before it is durable, on
// every table.
func (c *Client) FlushWAL(ctx context.Context) error {
	reply, err := c.call(ctx, "FLUSH WAL", nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, "FLUSH WAL", "OK")
}

// Metrics returns the server's metrics in the Prometheus text format.
func (c *Client) Metrics(ctx context.Context) (string, error) {
	reply, err := c.call(ctx, "SHOW METRICS", nil)
	if err != nil {
		return "", err
	}
	text, err := expectBulk(reply, "SHOW METRICS")
	return string(text), err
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
	// AppliedCatalog is the receiver's saved catalog position, when available.
	AppliedCatalog *Position
	Fields         map[string]Reply
}

// ArchiveStatus reports the last continuous WAL archiving pass.
type ArchiveStatus struct {
	Mode       string // "dir" or "command"
	LastSealMS uint64 // capture time in Unix milliseconds, or zero before the first seal
	// LastTxn is the last transaction ID at the last seal, or zero before the
	// first transaction. Every table in Tables has all commits through it.
	LastTxn     uint64
	Error       *string
	StagedBytes uint64
	Tables      []ArchiveTableStatus
}

// ArchiveTableStatus reports a table's revision in the last published seal.
type ArchiveTableStatus struct {
	Name     string
	Revision uint64
	// A positive TimeBoundMS certifies commit times strictly below it.
	// Zero means the seal certifies only the revision.
	TimeBoundMS uint64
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
	if applied, exists := r.Lookup("applied_catalog"); exists && applied.Kind != ReplyNull {
		position, err := parsePositionMapFor("SHOW STATUS", applied)
		if err != nil {
			return status, err
		}
		status.AppliedCatalog = &position
	}
	return status, nil
}

func parseArchiveStatus(r Reply) (*ArchiveStatus, error) {
	const command = "SHOW STATUS"
	mode, _ := r.Lookup("mode")
	seal, _ := r.Lookup("last_seal_ms")
	txn, _ := r.Lookup("last_txn")
	passError, _ := r.Lookup("error")
	staged, _ := r.Lookup("staged_bytes")
	tables, _ := r.Lookup("tables")
	lastSealMS, sealOK := seal.Uint64()
	lastTxn, txnOK := txn.Uint64()
	stagedBytes, stagedOK := staged.Uint64()
	if r.Kind != ReplyMap || mode.Kind != ReplyBulk || !sealOK || !txnOK || !stagedOK || tables.Kind != ReplyArray {
		return nil, protocolErrorf(command, "invalid archive status")
	}
	status := &ArchiveStatus{Mode: string(mode.Bulk), LastSealMS: lastSealMS, LastTxn: lastTxn, StagedBytes: stagedBytes}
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
		entry := ArchiveTableStatus{Name: string(name.Bulk), Revision: revision}
		if bound, exists := table.Lookup("time_bound_ms"); exists {
			var valid bool
			entry.TimeBoundMS, valid = bound.Uint64()
			if !valid {
				return nil, protocolErrorf(command, "invalid archive table time_bound_ms")
			}
		}
		status.Tables = append(status.Tables, entry)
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

// RecoverTable returns a fenced table to service (RECOVER TABLE).
func (c *Client) RecoverTable(ctx context.Context, table string) error {
	name, err := c.tableName("RECOVER TABLE", table)
	if err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "RECOVER TABLE "+name)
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
	// Replication is the log position of the backup on a member of a
	// replication group, and nil elsewhere.
	Replication *BackupReplication
}

// BackupReplication names the member that made a backup and the last log entry
// that the backup holds.
type BackupReplication struct {
	GroupID, MemberID string
	Position          ReplicationPosition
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
	if replication, exists := fields["replication"]; exists {
		member, err := replyFields(command, replication)
		if err != nil {
			return BackupResult{}, err
		}
		var origin BackupReplication
		if origin.GroupID, err = fieldText(command, member, "group_id"); err != nil {
			return BackupResult{}, err
		}
		if origin.MemberID, err = fieldText(command, member, "member_id"); err != nil {
			return BackupResult{}, err
		}
		if origin.Position.Term, err = fieldUint64(command, member, "term"); err != nil {
			return BackupResult{}, err
		}
		if origin.Position.Index, err = fieldUint64(command, member, "index"); err != nil {
			return BackupResult{}, err
		}
		result.Replication = &origin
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
	// AllowSplit restores the table even when the backup holds transactions
	// that changed it together with other tables. Without it the server
	// refuses such a restore with [ReasonSplitTransactions].
	AllowSplit bool
}

// RestoreResult is the reply of RESTORE TABLE.
type RestoreResult struct {
	Table string
	Epoch string
	// Parent is the backed-up epoch and the revision the restored table forks from.
	Parent       Position
	Files, Bytes uint64
	// SplitTransactions lists the transactions of which only this table's part
	// was restored. It is nil unless AllowSplit let any through.
	SplitTransactions []uint64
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
	if split, ok := fields["split_transactions"]; ok {
		if split.Kind != ReplyArray {
			return RestoreResult{}, protocolErrorf(command, "invalid split_transactions")
		}
		for _, item := range split.Array {
			txn, ok := item.Uint64()
			if !ok {
				return RestoreResult{}, protocolErrorf(command, "invalid split_transactions")
			}
			result.SplitTransactions = append(result.SplitTransactions, txn)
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
	if opts.AllowSplit {
		statement += " ALLOW SPLIT"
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

// RecoverTable runs [Client.RecoverTable] on a leased client.
func (p *Pool) RecoverTable(ctx context.Context, table string) error {
	return p.withTableClient(ctx, table, func(ctx context.Context, c *Client) error { return c.RecoverTable(ctx, table) })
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
	return c.BackupStreamWithOptions(ctx, dst, BackupStreamOptions{})
}

// BackupStreamOptions controls a backup that the client downloads.
type BackupStreamOptions struct {
	// StagingDir is an existing directory for the private temporary file, which
	// is as large as the backup. Empty selects the directory of [os.TempDir].
	// The client removes the file before it returns.
	StagingDir string
}

// BackupStreamWithOptions is [Client.BackupStream] with a choice of the
// staging directory.
func (c *Client) BackupStreamWithOptions(ctx context.Context, dst io.Writer, opts BackupStreamOptions) (BackupResult, error) {
	if dst == nil {
		return BackupResult{}, requestErrorf(backupStreamCommand, "a destination writer is required")
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return BackupResult{}, closedError(backupStreamCommand)
	}

	stage, err := os.CreateTemp(opts.StagingDir, "chunkdb-backup-*")
	if err != nil {
		return BackupResult{}, newError(KindConnection, PhaseResponse, backupStreamCommand, "create private backup file: "+err.Error(), err)
	}
	defer os.Remove(stage.Name())
	defer stage.Close()

	dedicated := c.copyOptions()
	cn, err := dedicated.dial(ctx, true, ReadLeader)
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
	backup, manifest, err := validateBackupStream(io.TeeReader(frames, stage))
	if group := cn.info.ReplicationGroup; err == nil && group != nil && group.GroupID != "" {
		backup.Replication, err = backupOrigin(manifest, group)
	}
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
	return p.BackupStreamWithOptions(ctx, dst, BackupStreamOptions{})
}

// BackupStreamWithOptions uses a dedicated connection without consuming a pool
// lease. See [Client.BackupStreamWithOptions].
func (p *Pool) BackupStreamWithOptions(ctx context.Context, dst io.Writer, opts BackupStreamOptions) (BackupResult, error) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return BackupResult{}, closedError(backupStreamCommand)
	}
	c, err := p.dedicatedClient()
	if err != nil {
		return BackupResult{}, err
	}
	defer c.Close()
	return c.BackupStreamWithOptions(ctx, dst, opts)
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
	cn.deliverReply(Reply{Kind: ReplySimple, Text: backupStreamCommand}, ReadPosition{})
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

const (
	backupManifest = "chunkdb.manifest"
	// maxBackupManifest is the bound of the server for this file.
	maxBackupManifest = 64 << 10
)

// backupOrigin reads the replication origin that a member of group writes into
// the directory manifest of a backup: the last log entry that the backup holds.
func backupOrigin(manifest []byte, group *ReplicationGroup) (*BackupReplication, error) {
	const fixed, originOption, originBytes = 40, 4, 100
	bad := func(reason string) (*BackupReplication, error) {
		return nil, protocolErrorf(backupStreamCommand, "invalid directory manifest in the backup: %s", reason)
	}
	end := len(manifest) - 4
	if end < fixed || string(manifest[:4]) != "CKDM" ||
		crc32.ChecksumIEEE(manifest[:end]) != binary.LittleEndian.Uint32(manifest[end:]) ||
		uint64(binary.LittleEndian.Uint32(manifest[fixed-4:])) != uint64(end-fixed) {
		return bad("damaged record")
	}
	for options := manifest[fixed:end]; len(options) != 0; {
		if len(options) < 4 {
			return bad("damaged options")
		}
		kind, size := binary.LittleEndian.Uint16(options), int(binary.LittleEndian.Uint16(options[2:]))
		if len(options) < 4+size {
			return bad("damaged options")
		}
		value := options[4 : 4+size]
		options = options[4+size:]
		if kind != originOption {
			continue
		}
		if len(value) < originBytes || binary.LittleEndian.Uint16(value) != 1 {
			return bad("unsupported replication origin")
		}
		origin := &BackupReplication{GroupID: hex.EncodeToString(value[4:20]), MemberID: group.MemberID,
			Position: ReplicationPosition{Term: binary.LittleEndian.Uint64(value[52:]), Index: binary.LittleEndian.Uint64(value[60:])}}
		if origin.GroupID != group.GroupID {
			return bad("it names another replication group than the server")
		}
		return origin, nil
	}
	return bad("a member of a replication group sent no replication origin")
}

// validateBackupStream also returns the directory manifest of the backup.
func validateBackupStream(r io.Reader) (BackupResult, []byte, error) {
	var manifest []byte
	result, err := readBackupStream(r, &manifest)
	return result, manifest, err
}

func readBackupStream(r io.Reader, manifest *[]byte) (BackupResult, error) {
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
			if path == backupManifest && size <= maxBackupManifest {
				*manifest = append(*manifest, part...)
			}
			remaining -= uint64(len(part))
		}
		if checksum != expected {
			return invalid("backup file checksum mismatch")
		}
	}
	if _, exists := paths[backupManifest]; !exists {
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
	case backupManifest, "chunkdb.users", "chunkdb.migrations", "chunkdb.groups.owner",
		"chunkdb.requests", "chunkdb.transactions", "chunkdb.transactions.owner":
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

// ReplicationPush is an event of [Client.WatchReplication] that can be sent to
// a follower: a [*ReplicationEvent], [*ReplicationSchemaEvent],
// [*ReplicationCollectEvent], [*ReplicationCompactEvent] or [*ProgressEvent].
type ReplicationPush interface {
	Event
	// ApplyBytes encodes the push for [Client.Apply]. It is nil when the
	// server's push lacks what a follower needs.
	ApplyBytes() []byte
}

// Apply sends a single RESP3 replication, schema, collect, compact or progress
// push to the follower selected by its epoch; see [ReplicationPush]. Send the
// pushes of a table in stream order. A replication commit is durable when
// APPLY answers. Retrying a revision already reached by the follower returns
// ApplySkipped.
//
// Schema, collect and compact pushes need the replication_apply_maintenance
// capability. Send a commit whose Txn is set with [Client.ApplyGroup].
func (c *Client) Apply(ctx context.Context, push []byte) (ApplyResult, error) {
	const command = "APPLY"
	if len(push) == 0 {
		return "", requestErrorf(command, "a push is required")
	}
	switch kind, _ := pushHead(push); kind {
	case "schema", "collect", "compact":
		if err := c.requireFeature(ctx, command, "replication_apply_maintenance"); err != nil {
			return "", err
		}
	}
	return c.apply(ctx, "APPLY $1", [][]byte{push})
}

// ApplyGroup sends all the replication pushes of one source commit as one
// atomic step: every follower takes its revision, or none does. Get the bytes
// from [ReplicationEvent.ApplyBytes]. For a transaction over several tables
// collect the push of each table in [ReplicationEvent.TxnTables], in any
// order. Leave out only a table that this server does not mirror.
//
// The server must report replication_apply_group, and replication_apply_tables
// for pushes of several tables.
func (c *Client) ApplyGroup(ctx context.Context, pushes ...[]byte) (ApplyResult, error) {
	const command = "APPLY"
	if len(pushes) == 0 {
		return "", requestErrorf(command, "at least one push is required")
	}
	feature := "replication_apply_group"
	statement := "APPLY GROUP"
	_, first := pushHead(pushes[0])
	for i, push := range pushes {
		kind, epoch := pushHead(push)
		if kind != "replication" {
			return "", requestErrorf(command, "push %d is not a replication commit; send it with Apply", i+1)
		}
		if epoch != first {
			feature = "replication_apply_tables"
		}
		statement += " $" + strconv.Itoa(i+1)
	}
	if err := c.requireFeature(ctx, command, feature); err != nil {
		return "", err
	}
	return c.apply(ctx, statement, pushes)
}

// ApplyGroup runs [Client.ApplyGroup] on a leased client.
func (p *Pool) ApplyGroup(ctx context.Context, pushes ...[]byte) (ApplyResult, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (ApplyResult, error) {
		return c.ApplyGroup(ctx, pushes...)
	})
}

func (c *Client) requireFeature(ctx context.Context, command, feature string) error {
	info, err := c.areaInfo(ctx)
	if err != nil {
		return err
	}
	return requireFeature(info, command, feature)
}

// pushHead reads the kind of an encoded push and, except for a schema push,
// its epoch. It returns empty strings for other bytes.
func pushHead(push []byte) (kind, epoch string) {
	_, rest, _ := bytes.Cut(push, []byte("\r\n"))
	next := func() string {
		header, body, ok := bytes.Cut(rest, []byte("\r\n"))
		if !ok || len(header) < 2 || header[0] != '$' {
			return ""
		}
		n, err := strconv.Atoi(string(header[1:]))
		if err != nil || n < 0 || n > len(body)-2 {
			return ""
		}
		rest = body[n+2:]
		return string(body[:n])
	}
	if kind = next(); kind != "" {
		epoch = next()
	}
	return kind, epoch
}

func (c *Client) apply(ctx context.Context, statement string, pushes [][]byte) (ApplyResult, error) {
	const command = "APPLY"
	reply, err := c.call(ctx, statement, pushes)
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
	return c.Apply(ctx, encodeProgressPush(position))
}

func encodeProgressPush(position Position) []byte {
	push := append([]byte(">3\r\n$8\r\nprogress\r\n$32\r\n"), position.Epoch...)
	push = append(push, '\r', '\n')
	return appendReplicationNumber(push, ':', position.Revision)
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

// ApplyCatalog sends a RESP3 catalog or progress push to a catalog receiver.
// Use [CatalogEvent.ApplyBytes] to forward a catalog push. The result is the
// saved position, which can already be ahead of the supplied revision.
func (c *Client) ApplyCatalog(ctx context.Context, push []byte) (Position, error) {
	const command = "APPLY CATALOG"
	if len(push) == 0 {
		return Position{}, requestErrorf(command, "a catalog or progress push is required")
	}
	reply, err := c.call(ctx, command+" $1", [][]byte{push})
	if err != nil {
		return Position{}, err
	}
	return parsePositionMapFor(command, reply)
}

// ApplyCatalogProgress sends a progress position from WATCH CATALOG.
func (c *Client) ApplyCatalogProgress(ctx context.Context, position Position) (Position, error) {
	if !wire.ValidEpoch(position.Epoch) {
		return Position{}, requestErrorf("APPLY CATALOG", "epoch must be 32 hex digits")
	}
	return c.ApplyCatalog(ctx, encodeProgressPush(position))
}

// AppliedCatalog reads the receiver's saved position. A nil result means the
// server has no saved position to report.
func (c *Client) AppliedCatalog(ctx context.Context) (*Position, error) {
	const command = "SHOW APPLIED CATALOG"
	reply, err := c.call(ctx, command, nil)
	if err != nil || reply.Kind == ReplyNull {
		return nil, err
	}
	position, err := parsePositionMapFor(command, reply)
	if err != nil {
		return nil, err
	}
	return &position, nil
}

// ApplyCatalog runs [Client.ApplyCatalog] on a leased client.
func (p *Pool) ApplyCatalog(ctx context.Context, push []byte) (Position, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (Position, error) {
		return c.ApplyCatalog(ctx, push)
	})
}

// ApplyCatalogProgress runs [Client.ApplyCatalogProgress] on a leased client.
func (p *Pool) ApplyCatalogProgress(ctx context.Context, position Position) (Position, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (Position, error) {
		return c.ApplyCatalogProgress(ctx, position)
	})
}

// AppliedCatalog runs [Client.AppliedCatalog] on a leased client.
func (p *Pool) AppliedCatalog(ctx context.Context) (*Position, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (*Position, error) {
		return c.AppliedCatalog(ctx)
	})
}

// Right is a user's right on a table. Rights are ordered: [RightAdmin]
// includes [RightWrite], which includes [RightRead].
type Right string

const (
	// RightRead reads blocks, chunks and areas, scans and DESCRIBE.
	RightRead Right = "READ"
	// RightWrite also writes blocks and chunks.
	RightWrite Right = "WRITE"
	// RightAdmin also alters and drops the table; on [AllTables] it creates
	// tables and reads metrics.
	RightAdmin Right = "ADMIN"
	// RightMonitor reads server status: SHOW METRICS, SHOW STATUS, every
	// user's connections, and table stats and slots of every table. It is a
	// server right, granted on [AllTables] only, as are the next two.
	RightMonitor Right = "MONITOR"
	// RightBackup takes backups.
	RightBackup Right = "BACKUP"
	// RightReplication follows the change feed of every table for replication.
	RightReplication Right = "REPLICATION"
)

// AllTables in [Client.Grant] and [Client.Revoke] stands for every table,
// those created later included.
const AllTables = "*"

// User is one user as [Client.Users] lists it.
type User struct {
	Name         string
	ManagesUsers bool
	// RequiresChannelBinding reports that the user logs in only with a login
	// bound to its TLS connection; false from a server that does not show it.
	RequiresChannelBinding bool
	// Grants maps a table name, a prefix such as "tenant1_*", or [AllTables]
	// to the user's right on it.
	Grants map[string]Right
	// ServerRights are the user's server rights: [RightMonitor],
	// [RightBackup] and [RightReplication].
	ServerRights []Right
	// Verifiers is 2 between [Client.AddVerifier] and
	// [Client.DropOldVerifier], else 1; 0 from a server that does not show it.
	Verifiers int
}

// CreateUserOptions configure [Client.CreateUser] and [Client.CreateUserWithVerifier].
type CreateUserOptions struct {
	// ManagesUsers lets the user create, change and drop users and grant and
	// revoke rights.
	ManagesUsers bool
	// RequiresChannelBinding lets the user log in only with a login bound to
	// its TLS connection ([Options.ChannelBinding]).
	RequiresChannelBinding bool
}

// CreateUser creates a user with password. The client computes the user's
// SCRAM verifier ([ComputeVerifier], [Options.VerifierIterations]) and sends
// only that; the server never receives the password. It needs MANAGES USERS.
// An empty password returns an [ErrProtocol] error before a request is sent.
// With [IfNotExists] an existing user is left as it is, password included.
func (c *Client) CreateUser(ctx context.Context, name, password string, opts CreateUserOptions, guard ...Guard) error {
	const command = "CREATE USER"
	if err := checkNames(command, "user", name); err != nil {
		return err
	}
	clause, err := guardClause(command, IfNotExists, guard)
	if err != nil {
		return err
	}
	if password == "" {
		return requestErrorf(command, "empty password; a user logs in with a password")
	}
	verifier, err := ComputeVerifier(password, c.opts.verifierIterations)
	if err != nil {
		return annotate(command, err)
	}
	return c.createUser(ctx, name, verifier, opts, clause)
}

// CreateUserWithVerifier creates a user from an existing SCRAM verifier. It
// takes the same options and [IfNotExists] guard as [Client.CreateUser].
func (c *Client) CreateUserWithVerifier(ctx context.Context, name, verifier string, opts CreateUserOptions, guard ...Guard) error {
	const command = "CREATE USER"
	if err := checkNames(command, "user", name); err != nil {
		return err
	}
	clause, err := guardClause(command, IfNotExists, guard)
	if err != nil {
		return err
	}
	if _, _, err := ParseVerifier(verifier); err != nil {
		return annotate(command, err)
	}
	return c.createUser(ctx, name, verifier, opts, clause)
}

func (c *Client) createUser(ctx context.Context, name, verifier string, opts CreateUserOptions, clause string) error {
	statement := "CREATE USER" + clause + " " + name + " VERIFIER $1"
	if opts.ManagesUsers {
		statement += " MANAGES USERS"
	}
	if opts.RequiresChannelBinding {
		statement += " REQUIRE CHANNEL BINDING"
	}
	return c.userStatement(ctx, statement, []byte(verifier))
}

// SetPassword changes the password of a user, sending a new verifier as
// [Client.CreateUser] does. A user may change their own password; another
// user's needs MANAGES USERS. Connections already logged in stay logged in.
// An empty password returns an [ErrProtocol] error before a request is sent.
func (c *Client) SetPassword(ctx context.Context, name, password string) error {
	const command = "ALTER USER"
	if err := checkNames(command, "user", name); err != nil {
		return err
	}
	if password == "" {
		return requestErrorf(command, "empty password; a user logs in with a password")
	}
	verifier, err := ComputeVerifier(password, c.opts.verifierIterations)
	if err != nil {
		return annotate(command, err)
	}
	return c.userStatement(ctx, "ALTER USER "+name+" VERIFIER $1", []byte(verifier))
}

// SetVerifier replaces all of the user's verifiers with one SCRAM verifier.
// It has the same permission requirements as [Client.SetPassword].
func (c *Client) SetVerifier(ctx context.Context, name, verifier string) error {
	const command = "ALTER USER"
	if err := checkNames(command, "user", name); err != nil {
		return err
	}
	if _, _, err := ParseVerifier(verifier); err != nil {
		return annotate(command, err)
	}
	return c.userStatement(ctx, "ALTER USER "+name+" VERIFIER $1", []byte(verifier))
}

// SetManagesUsers gives or takes away a user's right to manage users. The
// last user who manages users cannot lose it.
func (c *Client) SetManagesUsers(ctx context.Context, name string, manages bool) error {
	if err := checkNames("ALTER USER", "user", name); err != nil {
		return err
	}
	statement := "ALTER USER " + name + " MANAGES USERS"
	if !manages {
		statement = "ALTER USER " + name + " NO MANAGES USERS"
	}
	return c.userStatement(ctx, statement, nil)
}

// SetRequiresChannelBinding sets whether a user logs in only with a login
// bound to its TLS connection ([Options.ChannelBinding]); an unbound login of
// such a user fails like a wrong password. It needs MANAGES USERS.
func (c *Client) SetRequiresChannelBinding(ctx context.Context, name string, require bool) error {
	if err := checkNames("ALTER USER", "user", name); err != nil {
		return err
	}
	statement := "ALTER USER " + name + " REQUIRE CHANNEL BINDING"
	if !require {
		statement = "ALTER USER " + name + " NO REQUIRE CHANNEL BINDING"
	}
	return c.userStatement(ctx, statement, nil)
}

// UserLimits are the limits of [Client.SetUserLimits]. A nil field keeps its
// limit; zero disables it.
type UserLimits struct {
	// MaxConnections bounds the user's logged-in connections. Lowering it
	// leaves open connections open and refuses new logins until fewer remain.
	MaxConnections *uint64
	// StatementsPerSec bounds the user's statements in a rolling second, at
	// most 65536; a statement over it fails with RATE_LIMITED.
	StatementsPerSec *uint64
}

// SetUserLimits sets the connection and statement limits of a user (ALTER
// USER ... LIMIT). It needs MANAGES USERS and at least one limit.
func (c *Client) SetUserLimits(ctx context.Context, name string, limits UserLimits) error {
	const command = "ALTER USER"
	if err := checkNames(command, "user", name); err != nil {
		return err
	}
	var settings []string
	if limits.MaxConnections != nil {
		settings = append(settings, "max_connections = "+strconv.FormatUint(*limits.MaxConnections, 10))
	}
	if limits.StatementsPerSec != nil {
		settings = append(settings, "statements_per_sec = "+strconv.FormatUint(*limits.StatementsPerSec, 10))
	}
	if len(settings) == 0 {
		return requestErrorf(command, "LIMIT needs max_connections or statements_per_sec")
	}
	return c.userStatement(ctx, "ALTER USER "+name+" LIMIT "+strings.Join(settings, ", "), nil)
}

// DropUser drops a user. The last user who manages users cannot be dropped.
// With [IfExists] an absent user is not an error.
func (c *Client) DropUser(ctx context.Context, name string, guard ...Guard) error {
	if err := checkNames("DROP USER", "user", name); err != nil {
		return err
	}
	clause, err := guardClause("DROP USER", IfExists, guard)
	if err != nil {
		return err
	}
	return c.userStatement(ctx, "DROP USER"+clause+" "+name, nil)
}

// Grant gives user right on table: a table name, a prefix such as
// "tenant1_*" for every table whose name starts with it, [AllTables], or ""
// for the client's default table. A grant on a table goes when the table is
// dropped; prefix and [AllTables] grants stay. [RightMonitor], [RightBackup]
// and [RightReplication] are granted on [AllTables] only.
func (c *Client) Grant(ctx context.Context, right Right, table, user string) error {
	return c.GrantRights(ctx, table, user, right)
}

// Revoke takes away right on table (as for [Client.Grant]) from user, and the
// rights above it: after revoking [RightWrite], a user who had [RightAdmin]
// keeps [RightRead].
func (c *Client) Revoke(ctx context.Context, right Right, table, user string) error {
	return c.RevokeRights(ctx, table, user, right)
}

// GrantRights grants one or more rights in a single GRANT statement. The
// strongest table right in rights applies. Server rights need [AllTables].
func (c *Client) GrantRights(ctx context.Context, table, user string, rights ...Right) error {
	return c.rightStatement(ctx, "GRANT", rights, table, "TO", user)
}

// RevokeRights revokes one or more rights in a single REVOKE statement. The
// weakest table right in rights and every stronger table right are revoked.
func (c *Client) RevokeRights(ctx context.Context, table, user string, rights ...Right) error {
	return c.rightStatement(ctx, "REVOKE", rights, table, "FROM", user)
}

// Users lists the users and their rights (SHOW USERS). It needs MANAGES
// USERS.
func (c *Client) Users(ctx context.Context) ([]User, error) {
	const command = "SHOW USERS"
	reply, err := c.call(ctx, command, nil)
	if err != nil {
		return nil, err
	}
	if reply.Kind != ReplyArray {
		return nil, protocolErrorf(command, "expected an array, got a reply of kind %d", reply.Kind)
	}
	users := make([]User, 0, len(reply.Array))
	for _, item := range reply.Array {
		user, err := parseUser(command, item)
		if err != nil {
			return nil, err
		}
		users = append(users, user)
	}
	return users, nil
}

// parseUser decodes one SHOW USERS map, which catalog user entries also carry.
func parseUser(command string, item Reply) (User, error) {
	if item.Kind != ReplyMap {
		return User{}, protocolErrorf(command, "expected a map per user, got a reply of kind %d", item.Kind)
	}
	name, _ := item.Lookup("name")
	manages, _ := item.Lookup("manages_users")
	grants, _ := item.Lookup("grants")
	if name.Kind != ReplyBulk || manages.Kind != ReplyBoolean || grants.Kind != ReplyMap {
		return User{}, protocolErrorf(command, "a user needs name, manages_users and grants")
	}
	user := User{Name: string(name.Bulk), ManagesUsers: manages.Bool, Grants: make(map[string]Right, len(grants.Map))}
	if requires, ok := item.Lookup("requires_channel_binding"); ok {
		if requires.Kind != ReplyBoolean {
			return User{}, protocolErrorf(command, "requires_channel_binding of user %s is not a boolean", user.Name)
		}
		user.RequiresChannelBinding = requires.Bool
	}
	for _, grant := range grants.Map {
		if grant.Key.Kind != ReplyBulk || grant.Value.Kind != ReplyBulk {
			return User{}, protocolErrorf(command, "the grants of user %s are not table names and rights", user.Name)
		}
		user.Grants[string(grant.Key.Bulk)] = Right(grant.Value.Bulk)
	}
	if rights, ok := item.Lookup("server_rights"); ok {
		if rights.Kind != ReplyArray {
			return User{}, protocolErrorf(command, "server_rights of user %s is not a list", user.Name)
		}
		for _, right := range rights.Array {
			if right.Kind != ReplyBulk {
				return User{}, protocolErrorf(command, "server_rights of user %s holds a non-text right", user.Name)
			}
			user.ServerRights = append(user.ServerRights, Right(right.Bulk))
		}
	}
	if verifiers, ok := item.Lookup("verifiers"); ok {
		n, valid := verifiers.Uint64()
		if !valid || n < 1 || n > 2 {
			return User{}, protocolErrorf(command, "verifiers of user %s is not 1 or 2", user.Name)
		}
		user.Verifiers = int(n)
	}
	return user, nil
}

func (c *Client) rightStatement(ctx context.Context, verb string, rights []Right, table, preposition, user string) error {
	if len(rights) == 0 {
		return requestErrorf(verb, "at least one right is required")
	}
	var list strings.Builder
	for i, right := range rights {
		switch right {
		case RightRead, RightWrite, RightAdmin:
		case RightMonitor, RightBackup, RightReplication:
			if table != AllTables {
				return requestErrorf(verb, "%s is a server right, granted on * only", right)
			}
		default:
			return requestErrorf(verb, "unknown right %q: rights are READ, WRITE, ADMIN, MONITOR, BACKUP and REPLICATION", right)
		}
		if i > 0 {
			list.WriteString(", ")
		}
		list.WriteString(string(right))
	}
	if prefix, ok := strings.CutSuffix(table, "*"); ok && prefix != "" {
		if err := checkNames(verb, "table prefix", prefix); err != nil {
			return err
		}
	} else if table != AllTables {
		var err error
		if table, err = c.tableName(verb, table); err != nil {
			return err
		}
	}
	if err := checkNames(verb, "user", user); err != nil {
		return err
	}
	return c.userStatement(ctx, verb+" "+list.String()+" ON "+table+" "+preposition+" "+user, nil)
}

// userStatement sends a user or right statement, which answers +OK.
func (c *Client) userStatement(ctx context.Context, statement string, param []byte) error {
	var params [][]byte
	if param != nil {
		params = [][]byte{param}
	}
	reply, err := c.call(ctx, statement, params)
	if err != nil {
		return err
	}
	return expectSimple(reply, routing.Command(statement), "OK")
}

// The bounds of a verifier's salt and iteration count the server accepts.
const (
	minVerifierSaltBytes  = 16
	maxVerifierSaltBytes  = 256
	maxVerifierIterations = 1000000
)

// ComputeVerifierWithSalt computes the SCRAM-SHA-256 verifier of password with
// a given salt and iteration count, as [ComputeVerifier] does with a random
// salt. [Client.AddVerifier] needs a verifier with the salt and iterations of
// the user's current one: a login as the user receives them as s= and i= in
// the SCRAM server-first message, and [ParseVerifier] reads them from a
// verifier.
func ComputeVerifierWithSalt(password string, salt []byte, iterations int) (string, error) {
	if password == "" {
		return "", requestErrorf("", "empty password; a user logs in with a password")
	}
	if len(salt) < minVerifierSaltBytes || len(salt) > maxVerifierSaltBytes {
		return "", requestErrorf("", "a verifier salt has %d to %d bytes, got %d", minVerifierSaltBytes, maxVerifierSaltBytes, len(salt))
	}
	if iterations < DefaultVerifierIterations || iterations > maxVerifierIterations {
		return "", requestErrorf("", "a verifier needs %d to %d iterations, got %d", DefaultVerifierIterations, maxVerifierIterations, iterations)
	}
	return formatVerifier(password, salt, iterations)
}

// ParseVerifier reads the salt and iteration count of a verifier
// SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>.
func ParseVerifier(verifier string) (salt []byte, iterations int, err error) {
	bad := func() ([]byte, int, error) {
		return nil, 0, requestErrorf("", "not a SCRAM-SHA-256 verifier")
	}
	rest, ok := strings.CutPrefix(verifier, "SCRAM-SHA-256$")
	if !ok {
		return bad()
	}
	parameters, keys, ok := strings.Cut(rest, "$")
	if !ok || !strings.Contains(keys, ":") {
		return bad()
	}
	iterationsText, saltText, ok := strings.Cut(parameters, ":")
	if !ok {
		return bad()
	}
	iterations, err = strconv.Atoi(iterationsText)
	if err != nil || iterations < DefaultVerifierIterations || iterations > maxVerifierIterations {
		return bad()
	}
	salt, err = base64.StdEncoding.DecodeString(saltText)
	if err != nil || len(salt) < minVerifierSaltBytes || len(salt) > maxVerifierSaltBytes {
		return bad()
	}
	return salt, iterations, nil
}

// AddVerifier gives user a second verifier (ALTER USER ... ADD VERIFIER), so
// both the old and the new password log in while clients move to the new
// one; then run [Client.DropOldVerifier]. The verifier must use the salt and
// iterations of the user's current one ([ComputeVerifierWithSalt]). A user
// may do this for themselves; another user needs MANAGES USERS.
func (c *Client) AddVerifier(ctx context.Context, user, verifier string) error {
	const command = "ALTER USER"
	if err := checkNames(command, "user", user); err != nil {
		return err
	}
	if _, _, err := ParseVerifier(verifier); err != nil {
		return annotate(command, err)
	}
	return c.userStatement(ctx, "ALTER USER "+user+" ADD VERIFIER $1", []byte(verifier))
}

// RotatePassword gives the user this client logs in as a second password
// (ALTER USER ... ADD VERIFIER). It computes the verifier with the salt and
// iterations its login received, so no verifier text is needed, and logs in
// with newPassword from then on. Both passwords log in until
// [Client.DropOldVerifier]: move every other client, pool and watch to the
// new password first. A client without a user is refused, and so is a user
// that already has two verifiers.
func (c *Client) RotatePassword(ctx context.Context, newPassword string) error {
	const command = "ALTER USER"
	user := c.opts.uri.User
	if user == "" {
		return requestErrorf(command, "RotatePassword needs a client that logs in as a user")
	}
	if newPassword == "" {
		return requestErrorf(command, "empty password; a user logs in with a password")
	}
	cn, err := c.connection(ctx)
	if err != nil {
		return err
	}
	if len(c.opts.addresses) != 0 {
		ctx = context.WithValue(ctx, connectionContextKey{}, cn)
	}
	verifier, err := ComputeVerifierWithSalt(newPassword, cn.loginSalt, cn.loginIterations)
	if err != nil {
		return annotate(command, err)
	}
	if err := c.userStatement(ctx, "ALTER USER "+user+" ADD VERIFIER $1", []byte(verifier)); err != nil {
		return err
	}
	c.loginMu.Lock()
	c.opts.uri.Password = newPassword
	c.loginMu.Unlock()
	return nil
}

// DropOldVerifier removes the older of user's two verifiers (ALTER USER ...
// DROP OLD VERIFIER), so only the password of the added one logs in. On a
// user with one verifier it changes nothing.
func (c *Client) DropOldVerifier(ctx context.Context, user string) error {
	if err := checkNames("ALTER USER", "user", user); err != nil {
		return err
	}
	return c.userStatement(ctx, "ALTER USER "+user+" DROP OLD VERIFIER", nil)
}

// AddVerifier runs [Client.AddVerifier] on a leased client.
func (p *Pool) AddVerifier(ctx context.Context, user, verifier string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.AddVerifier(ctx, user, verifier)
	})
	return err
}

// DropOldVerifier runs [Client.DropOldVerifier] on a leased client.
func (p *Pool) DropOldVerifier(ctx context.Context, user string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.DropOldVerifier(ctx, user)
	})
	return err
}

// ChunkDamage describes a chunk whose image or WAL failed a file check.
type ChunkDamage struct {
	// Chunk holds the chunk coordinates in axis order.
	Chunk              []int64
	File, Code, Detail string
}

// SkippedChunk identifies a damaged chunk omitted from a backup.
type SkippedChunk struct {
	Table string
	ChunkDamage
}

// CheckTableResult reports how many chunks with files were checked and what
// damage the server found.
type CheckTableResult struct {
	Chunks  uint64
	Damaged []ChunkDamage
}

// CheckTable verifies the live files of a table. Omit the selector to check
// the whole table, or select one chunk, area or ball in chunk coordinates.
// CHECK TABLE requires ADMIN on the table or MONITOR on the server.
func (c *Client) CheckTable(ctx context.Context, table string, selectors ...ChunkSelector) (CheckTableResult, error) {
	const command = "CHECK TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return CheckTableResult{}, err
	}
	statement := command + " " + name
	switch len(selectors) {
	case 0:
	case 1:
		selector := selectors[0]
		if selector.Blocks != nil || selector.Blocks3D != nil {
			return CheckTableResult{}, requestErrorf(command, "use a selector in chunk coordinates")
		}
		clause, err := selector.clause(command)
		if err != nil {
			return CheckTableResult{}, err
		}
		if err := selector.supported(ctx, c, command); err != nil {
			return CheckTableResult{}, err
		}
		statement += " " + clause
	default:
		return CheckTableResult{}, requestErrorf(command, "at most one selector is allowed")
	}
	reply, err := c.call(ctx, statement, nil)
	if err != nil {
		return CheckTableResult{}, err
	}
	chunks, _ := reply.Lookup("chunks")
	damaged, _ := reply.Lookup("damaged")
	count, ok := chunks.Uint64()
	if reply.Kind != ReplyMap || !ok || damaged.Kind != ReplyArray || uint64(len(damaged.Array)) > count {
		return CheckTableResult{}, protocolErrorf(command, "invalid check result")
	}
	result := CheckTableResult{Chunks: count, Damaged: make([]ChunkDamage, 0, len(damaged.Array))}
	for _, item := range damaged.Array {
		damage, err := parseChunkDamage(command, item)
		if err != nil {
			return CheckTableResult{}, err
		}
		result.Damaged = append(result.Damaged, damage)
	}
	return result, nil
}

// CheckTable runs [Client.CheckTable] on a leased client.
func (p *Pool) CheckTable(ctx context.Context, table string, selectors ...ChunkSelector) (CheckTableResult, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (CheckTableResult, error) {
		return c.CheckTable(ctx, table, selectors...)
	})
}

func parseChunkDamage(command string, item Reply) (ChunkDamage, error) {
	chunk, _ := item.Lookup("chunk")
	file, _ := item.Lookup("file")
	code, _ := item.Lookup("code")
	detail, _ := item.Lookup("detail")
	if item.Kind != ReplyMap || chunk.Kind != ReplyArray || (len(chunk.Array) != 2 && len(chunk.Array) != 3) ||
		file.Kind != ReplyBulk || code.Kind != ReplyBulk || detail.Kind != ReplyBulk {
		return ChunkDamage{}, protocolErrorf(command, "invalid chunk damage")
	}
	coords := make([]int64, len(chunk.Array))
	for i, value := range chunk.Array {
		coord, ok := value.Int64()
		if !ok {
			return ChunkDamage{}, protocolErrorf(command, "invalid damaged chunk coordinate")
		}
		coords[i] = coord
	}
	return ChunkDamage{Chunk: coords, File: string(file.Bulk), Code: string(code.Bulk), Detail: string(detail.Bulk)}, nil
}

// PromotionResult identifies the promoted table's new epoch and the last
// applied position in its previous epoch.
type PromotionResult struct {
	Table, Epoch string
	Parent       Position
}

// PromoteTable durably makes a follower writable under the same name.
// Fence the former primary and stop incoming replication first. This needs
// ADMIN on the table and a direct, single-address client for the follower.
// An empty table uses the default table.
func (c *Client) PromoteTable(ctx context.Context, table string) (PromotionResult, error) {
	const command = "PROMOTE TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return PromotionResult{}, err
	}
	reply, err := c.schemaStatement(ctx, command+" "+name, nil, name)
	if err != nil {
		return PromotionResult{}, err
	}
	gotTable, _ := reply.Lookup("table")
	epoch, _ := reply.Lookup("epoch")
	parent, _ := reply.Lookup("parent_epoch")
	fork, _ := reply.Lookup("fork_revision")
	revision, ok := fork.Uint64()
	if reply.Kind != ReplyMap || gotTable.Kind != ReplyBulk || string(gotTable.Bulk) != name ||
		epoch.Kind != ReplyBulk || parent.Kind != ReplyBulk || !ok ||
		!wire.ValidEpoch(string(epoch.Bulk)) || !wire.ValidEpoch(string(parent.Bulk)) {
		return PromotionResult{}, protocolErrorf(command, "invalid promotion result")
	}
	return PromotionResult{Table: name, Epoch: string(epoch.Bulk), Parent: Position{Epoch: string(parent.Bulk), Revision: revision}}, nil
}

// PromoteTable runs [Client.PromoteTable] on a leased direct client.
func (p *Pool) PromoteTable(ctx context.Context, table string) (PromotionResult, error) {
	if p.routed {
		return PromotionResult{}, requestErrorf("PROMOTE TABLE", "promotion requires a direct, single-address client")
	}
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (PromotionResult, error) {
		return c.PromoteTable(ctx, table)
	})
}

// WatchReplication opens a dedicated stream of single-table commits, schema
// changes and tombstone events. A non-nil after resumes from that position.
// It needs the REPLICATION server right and the replication_watch capability.
// Table-primary discovery also needs READ on the table, MONITOR on *,
// or ADMIN on *. Managed groups use the authenticated leader instead.
func (c *Client) WatchReplication(ctx context.Context, table string, after *Position) (*Watch, error) {
	const command = "WATCH"
	name, err := resolveTableName(command, table, c.opts.table)
	if err != nil {
		return nil, err
	}
	statement := "WATCH " + name + " REPLICATION"
	if after != nil && !wire.ValidEpoch(after.Epoch) {
		return nil, requestErrorf(command, "epoch must be 32 hex digits")
	}
	return c.openWatchWithoutDescribe(ctx, name, statement, "replication_watch", after)
}

// WatchReplication opens a dedicated connection without consuming a pool lease.
func (p *Pool) WatchReplication(ctx context.Context, table string, after *Position) (*Watch, error) {
	return p.openDedicatedWatch(ctx, func(c *Client, ctx context.Context) (*Watch, error) {
		return c.WatchReplication(ctx, table, after)
	})
}

// ReplicationEvent is one commit from [Client.WatchReplication].
type ReplicationEvent struct {
	Position      Position
	CommitTimeMs  uint64
	User          *string
	SchemaVersion uint64
	Chunks        []ReplicationChunk
	// Tag is nil for an untagged commit and non-nil for an explicit empty tag.
	Tag []byte
	// Txn identifies a transaction that wrote several tables, and is nil for
	// any other commit. TxnTables then lists every table it changed. Send the
	// commits of all of them together with [Client.ApplyGroup].
	Txn       *uint64
	TxnTables []TxnTable
}

func (e *ReplicationEvent) GetPosition() Position { return e.Position }

// ApplyBytes encodes this commit for [Client.Apply] or [Client.ApplyGroup]. The chunk forms and
// parameter bytes are carried through as received by Watch.Next.
func (e *ReplicationEvent) ApplyBytes() []byte {
	out := []byte(">10\r\n")
	out = appendReplicationBulk(out, []byte("replication"))
	out = appendReplicationBulk(out, []byte(e.Position.Epoch))
	out = appendReplicationNumber(out, ':', e.Position.Revision)
	out = appendReplicationNumber(out, ':', e.CommitTimeMs)
	if e.User == nil {
		out = appendReplicationBulk(out, nil)
	} else {
		out = appendReplicationBulk(out, []byte(*e.User))
	}
	out = appendReplicationNumber(out, ':', e.SchemaVersion)
	out = appendReplicationNumber(out, '*', uint64(len(e.Chunks)))
	for _, chunk := range e.Chunks {
		out = appendReplicationCoords(out, 3, chunk.CX, chunk.CY, chunk.CZ)
		out = appendReplicationNumber(out, ':', chunk.Version)
		out = appendReplicationBulk(out, []byte(chunk.Kind))
		if chunk.Kind == "form" {
			out = appendReplicationBulk(out, chunk.Form)
			continue
		}
		out = append(out, "*2\r\n"...)
		out = appendReplicationNumber(out, '*', uint64(len(chunk.Blocks)))
		for _, block := range chunk.Blocks {
			out = appendReplicationCoords(out, 1, block.X, block.Y, block.Z)
			out = appendReplicationRow(out, block.After)
		}
		out = appendReplicationRow(out, chunk.ChunkRow)
	}
	out = appendReplicationBulk(out, e.Tag)
	if e.Txn == nil {
		return append(out, "_\r\n_\r\n"...)
	}
	out = appendReplicationNumber(out, ':', *e.Txn)
	out = appendReplicationNumber(out, '*', uint64(len(e.TxnTables)))
	for _, table := range e.TxnTables {
		out = append(out, "*2\r\n"...)
		out = appendReplicationBulk(out, []byte(table.Table))
		out = appendReplicationBulk(out, []byte(table.Epoch))
	}
	return out
}

func appendReplicationNumber(out []byte, prefix byte, n uint64) []byte {
	if prefix == ':' && n > math.MaxInt64 {
		prefix = '('
	}
	out = strconv.AppendUint(append(out, prefix), n, 10)
	return append(out, '\r', '\n')
}

func appendReplicationBulk(out, value []byte) []byte {
	if value == nil {
		return append(out, "_\r\n"...)
	}
	out = appendReplicationNumber(out, '$', uint64(len(value)))
	out = append(out, value...)
	return append(out, '\r', '\n')
}

func appendReplicationCoords(out []byte, extra uint64, x, y int64, z *int64) []byte {
	arity := 2 + extra
	if z != nil {
		arity++
	}
	out = appendReplicationNumber(out, '*', arity)
	out = strconv.AppendInt(append(out, ':'), x, 10)
	out = strconv.AppendInt(append(out, '\r', '\n', ':'), y, 10)
	if z != nil {
		out = strconv.AppendInt(append(out, '\r', '\n', ':'), *z, 10)
	}
	return append(out, '\r', '\n')
}

func appendReplicationRow(out []byte, row [][]byte) []byte {
	if row == nil {
		return append(out, "_\r\n"...)
	}
	out = appendReplicationNumber(out, '*', uint64(len(row)))
	for _, value := range row {
		out = appendReplicationBulk(out, value)
	}
	return out
}

// ReplicationChunk contains either a whole chunk form (Kind "form") or
// changed rows (Kind "rows"). A nil Form means the write emptied the chunk.
// A nil ChunkRow means the chunk columns were unchanged. A nil value within
// a row is NULL. Non-null values are raw CQL parameter bytes in schema order.
type ReplicationChunk struct {
	CX, CY   int64
	CZ       *int64
	Version  uint64
	Kind     string
	Form     []byte
	Blocks   []ReplicationBlock
	ChunkRow [][]byte
}

// ReplicationBlock contains signed absolute coordinates and the full row
// after the write. A nil After means the block was deleted.
type ReplicationBlock struct {
	X, Y  int64
	Z     *int64
	After [][]byte
}

// ReplicationSchemaEvent supplies a schema and the changes that produced it.
type ReplicationSchemaEvent struct {
	SchemaEvent
	Checks []Check
	Steps  []ReplicationSchemaStep
	// BlockSchema and ChunkSchema are the complete binary schema histories a
	// follower continues its own with. They are nil when the server does not
	// send them.
	BlockSchema, ChunkSchema []byte
	applyFrame               []Reply
}

// ApplyBytes encodes the received schema push for [Client.Apply]. It is nil
// without the schema histories.
func (e *ReplicationSchemaEvent) ApplyBytes() []byte {
	if len(e.applyFrame) == 0 {
		return nil
	}
	return wire.AppendPush(nil, e.applyFrame)
}

// ReplicationSchemaStep describes a column or CHECK change. Default is in
// parameter encoding, and Conversion is present for retype operations.
// Check is set for add_check and drop_check.
type ReplicationSchemaStep struct {
	Kind       string
	ColumnID   uint32
	Default    []byte
	Conversion string
	Check      *Check
}

// ReplicationCollectEvent records the durable collection of empty chunks.
type ReplicationCollectEvent struct {
	Position Position
	Chunks   []CollectedChunk
}

func (e *ReplicationCollectEvent) GetPosition() Position { return e.Position }

// ApplyBytes encodes the push for [Client.Apply].
func (e *ReplicationCollectEvent) ApplyBytes() []byte {
	out := []byte(">4\r\n")
	out = appendReplicationBulk(out, []byte("collect"))
	out = appendReplicationBulk(out, []byte(e.Position.Epoch))
	out = appendReplicationNumber(out, ':', e.Position.Revision)
	out = appendReplicationNumber(out, '*', uint64(len(e.Chunks)))
	for _, chunk := range e.Chunks {
		out = appendReplicationCoords(out, 2, chunk.CX, chunk.CY, chunk.CZ)
		out = appendReplicationNumber(out, ':', chunk.Version)
		out = appendReplicationNumber(out, ':', chunk.CommitTimeMs)
	}
	return out
}

// CollectedChunk retains the version and commit time of the write that emptied it.
type CollectedChunk struct {
	CX, CY       int64
	CZ           *int64
	Version      uint64
	CommitTimeMs uint64
}

// ReplicationCompactEvent reports the exclusive tombstone version bound.
type ReplicationCompactEvent struct {
	Position Position
	Before   uint64
}

func (e *ReplicationCompactEvent) GetPosition() Position { return e.Position }

// ApplyBytes encodes the push for [Client.Apply].
func (e *ReplicationCompactEvent) ApplyBytes() []byte {
	out := []byte(">4\r\n")
	out = appendReplicationBulk(out, []byte("compact"))
	out = appendReplicationBulk(out, []byte(e.Position.Epoch))
	out = appendReplicationNumber(out, ':', e.Position.Revision)
	return appendReplicationNumber(out, ':', e.Before)
}

func decodeReplicationPush(r Reply) (Event, error) {
	bad := func() (Event, error) { return nil, protocolErrorf("WATCH", "malformed replication push") }
	a := r.Array
	if len(a) < 4 || a[1].Kind != ReplyBulk || !wire.ValidEpoch(string(a[1].Bulk)) {
		return bad()
	}
	revision, ok := a[2].Uint64()
	if !ok {
		return bad()
	}
	pos := Position{string(a[1].Bulk), revision}
	switch string(a[0].Bulk) {
	case "replication":
		commitTime, timeOK := a[3].Uint64()
		if len(a) < 10 || !timeOK || a[6].Kind != ReplyArray {
			return bad()
		}
		tag, err := nullableTag(a[7])
		if err != nil {
			return bad()
		}
		txn, err := nullableUint64(a[8])
		if err != nil {
			return bad()
		}
		var tables []TxnTable
		if txn != nil {
			var ok bool
			if tables, ok = parseTxnTables(a[9]); !ok {
				return bad()
			}
		} else if a[9].Kind != ReplyNull {
			return bad()
		}
		schema, schemaOK := a[5].Uint64()
		user, err := nullableText(a[4])
		if !schemaOK || err != nil {
			return bad()
		}
		e := &ReplicationEvent{Position: pos, CommitTimeMs: commitTime, User: user, SchemaVersion: schema, Tag: tag, Txn: txn, TxnTables: tables}
		e.Chunks = make([]ReplicationChunk, 0, len(a[6].Array))
		for _, item := range a[6].Array {
			chunk, ok := decodeReplicationChunk(item)
			if !ok || chunk.Version != revision {
				return bad()
			}
			e.Chunks = append(e.Chunks, chunk)
		}
		return e, nil
	case "collect":
		if a[3].Kind != ReplyArray {
			return bad()
		}
		e := &ReplicationCollectEvent{Position: pos, Chunks: make([]CollectedChunk, 0, len(a[3].Array))}
		for _, item := range a[3].Array {
			values := item.Array
			dims := len(values) - 2
			if item.Kind != ReplyArray || (dims != 2 && dims != 3) {
				return bad()
			}
			x, y, z, coordOK := replicationCoordinates(values[:dims])
			version, versionOK := values[dims].Uint64()
			ms, timeOK := values[dims+1].Uint64()
			if !coordOK || !versionOK || !timeOK {
				return bad()
			}
			e.Chunks = append(e.Chunks, CollectedChunk{CX: x, CY: y, CZ: z, Version: version, CommitTimeMs: ms})
		}
		return e, nil
	case "compact":
		before, ok := a[3].Uint64()
		if !ok {
			return bad()
		}
		return &ReplicationCompactEvent{Position: pos, Before: before}, nil
	}
	return bad()
}

func decodeReplicationChunk(r Reply) (ReplicationChunk, bool) {
	var chunk ReplicationChunk
	values := r.Array
	dims := len(values) - 3
	if r.Kind != ReplyArray || (dims != 2 && dims != 3) || values[dims+1].Kind != ReplyBulk {
		return chunk, false
	}
	var coordOK, versionOK bool
	chunk.CX, chunk.CY, chunk.CZ, coordOK = replicationCoordinates(values[:dims])
	chunk.Version, versionOK = values[dims].Uint64()
	if !coordOK || !versionOK {
		return chunk, false
	}
	chunk.Kind = string(values[dims+1].Bulk)
	data := values[dims+2]
	switch chunk.Kind {
	case "form":
		chunk.Form = data.Bulk
		return chunk, data.Kind == ReplyNull || data.Kind == ReplyBulk
	case "rows":
		if data.Kind != ReplyArray || len(data.Array) != 2 || data.Array[0].Kind != ReplyArray {
			return chunk, false
		}
		var rowOK bool
		chunk.ChunkRow, rowOK = replicationRow(data.Array[1])
		if !rowOK {
			return chunk, false
		}
		chunk.Blocks = make([]ReplicationBlock, 0, len(data.Array[0].Array))
		for _, item := range data.Array[0].Array {
			if item.Kind != ReplyArray || len(item.Array) != dims+1 {
				return chunk, false
			}
			x, y, z, coordOK := replicationCoordinates(item.Array[:dims])
			after, rowOK := replicationRow(item.Array[dims])
			if !coordOK || !rowOK {
				return chunk, false
			}
			chunk.Blocks = append(chunk.Blocks, ReplicationBlock{X: x, Y: y, Z: z, After: after})
		}
		return chunk, true
	}
	return chunk, false
}

func replicationCoordinates(coords []Reply) (x, y int64, z *int64, ok bool) {
	x, xOK := coords[0].Int64()
	y, yOK := coords[1].Int64()
	if len(coords) == 3 {
		axis, zOK := coords[2].Int64()
		return x, y, &axis, xOK && yOK && zOK
	}
	return x, y, nil, xOK && yOK
}

func replicationRow(r Reply) ([][]byte, bool) {
	if r.Kind == ReplyNull {
		return nil, true
	}
	if r.Kind != ReplyArray {
		return nil, false
	}
	row := make([][]byte, len(r.Array))
	for i, v := range r.Array {
		if v.Kind != ReplyNull && v.Kind != ReplyBulk {
			return nil, false
		}
		row[i] = v.Bulk
	}
	return row, true
}

func decodeReplicationSchema(schema SchemaEvent, payload Reply) (Event, error) {
	const command = "WATCH"
	checks, _ := payload.Lookup("checks")
	steps, _ := payload.Lookup("step")
	if checks.Kind != ReplyArray || steps.Kind != ReplyArray {
		return nil, protocolErrorf(command, "invalid replication schema")
	}
	e := &ReplicationSchemaEvent{SchemaEvent: schema, Checks: make([]Check, 0, len(checks.Array)), Steps: make([]ReplicationSchemaStep, 0, len(steps.Array))}
	for _, item := range checks.Array {
		check, ok := replicationCheck(item)
		if !ok {
			return nil, protocolErrorf(command, "invalid replication check")
		}
		e.Checks = append(e.Checks, check)
	}
	for _, item := range steps.Array {
		step, ok := replicationSchemaStep(item)
		if !ok {
			return nil, protocolErrorf(command, "invalid replication schema step")
		}
		e.Steps = append(e.Steps, step)
	}
	blockSchema, _ := payload.Lookup("block_schema")
	chunkSchema, _ := payload.Lookup("chunk_schema")
	if blockSchema.Kind == ReplyBulk && chunkSchema.Kind == ReplyBulk {
		e.BlockSchema, e.ChunkSchema = bytes.Clone(blockSchema.Bulk), bytes.Clone(chunkSchema.Bulk)
		e.applyFrame = []Reply{{Kind: ReplyBulk, Bulk: []byte("schema")}, payload}
	}
	return e, nil
}

func replicationCheck(r Reply) (Check, bool) {
	name, _ := r.Lookup("name")
	expr, _ := r.Lookup("expression")
	if r.Kind != ReplyMap || name.Kind != ReplyBulk || expr.Kind != ReplyBulk {
		return Check{}, false
	}
	return Check{Name: string(name.Bulk), Expression: string(expr.Bulk)}, true
}

func replicationSchemaStep(r Reply) (ReplicationSchemaStep, bool) {
	var step ReplicationSchemaStep
	kind, _ := r.Lookup("kind")
	if r.Kind != ReplyMap || kind.Kind != ReplyBulk {
		return step, false
	}
	step.Kind = string(kind.Bulk)
	switch step.Kind {
	case "add_check", "drop_check":
		data, _ := r.Lookup("check")
		check, ok := replicationCheck(data)
		step.Check = &check
		return step, ok
	}
	id, _ := r.Lookup("column_id")
	def, _ := r.Lookup("default")
	n, ok := id.Uint64()
	if !ok || n > 1<<32-1 || (def.Kind != ReplyNull && def.Kind != ReplyBulk) {
		return step, false
	}
	step.ColumnID, step.Default = uint32(n), def.Bulk
	switch strings.TrimPrefix(step.Kind, "chunk_") {
	case "add", "drop", "rename", "attributes":
		return step, true
	case "retype":
		conversion, _ := r.Lookup("conversion")
		step.Conversion = string(conversion.Bulk)
		return step, conversion.Kind == ReplyBulk
	}
	return step, false
}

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
		if err := waitDiscovery(ctx, discoveryBackoff); err != nil {
			return nil, err
		}
	}
}

func (c *Client) probePrimary(ctx context.Context, candidate *conn) error {
	table := c.opts.table
	info := candidate.info
	switch {
	case info.ReplicationGroup != nil:
		return connectionErrorf("CONNECT", nil, "use Options.Group to discover a managed replication group")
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

func checkRoutedStatement(command, statement string) error {
	if reason := routing.DirectOnlyReason(statement); reason != "" {
		return newError(KindProtocol, PhaseRequest, command, reason, nil)
	}
	return nil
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
	if c, ok := connectedSession(s).(*Client); ok {
		return c.pinSchemaConnection(ctx)
	}
	return ctx, nil // Transactions already pin their connection.
}

// pinSchemaConnection keeps a typed operation's DESCRIBE, encoding and
// request on the same connection. A reconnect may change the table epoch
// without changing its schema version.
func (c *Client) pinSchemaConnection(ctx context.Context) (context.Context, error) {
	return c.pinConnection(ctx, true)
}

func (c *Client) pinConnection(ctx context.Context, read bool) (context.Context, error) {
	if len(c.opts.addresses) == 0 {
		return ctx, nil
	}
	if schemaConnection(ctx, c) != nil {
		return ctx, nil
	}
	cn, err := c.connectionFor(ctx, read)
	if err != nil {
		return nil, err
	}
	return context.WithValue(ctx, connectionContextKey{}, cn), nil
}
