package chunkdb

import (
	"context"
	"reflect"
	"strconv"
	"strings"
)

// Tables lists the table names (SHOW TABLES).
func (c *Client) Tables(ctx context.Context) ([]string, error) {
	const command = "SHOW TABLES"
	reply, err := c.call(ctx, command, nil)
	if err != nil {
		return nil, err
	}
	if reply.Kind != ReplyArray {
		return nil, protocolErrorf(command, "expected an array, got a reply of kind %d", reply.Kind)
	}
	names := make([]string, 0, len(reply.Array))
	for _, item := range reply.Array {
		name, err := expectBulk(item, command)
		if err != nil {
			return nil, err
		}
		names = append(names, string(name))
	}
	return names, nil
}

// CreateTable creates table ("" is the default table). Its chunk and
// large-chunk sizes are fixed once it exists; its columns and options change
// with the ALTER methods. With [IfNotExists] an existing table of that name
// is left as it is, whatever its definition.
func (c *Client) CreateTable(ctx context.Context, table string, spec TableSpec, guard ...Guard) error {
	const command = "CREATE TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	clause, err := guardClause(command, IfNotExists, guard)
	if err != nil {
		return err
	}
	if len(spec.Columns) == 0 {
		return requestErrorf(command, "a table needs at least one column")
	}
	if spec.ChunkWidth <= 0 || spec.ChunkHeight <= 0 || spec.ChunkDepth < 0 {
		return requestErrorf(command, "the chunk size must be positive, got %dx%d", spec.ChunkWidth, spec.ChunkHeight)
	}
	if spec.LargeWidth < 0 || spec.LargeHeight < 0 || (spec.LargeWidth == 0) != (spec.LargeHeight == 0) {
		return requestErrorf(command, "the large-chunk size must be both zero or both positive, got %dx%d",
			spec.LargeWidth, spec.LargeHeight)
	}
	if spec.LargeDepth < 0 || (spec.ChunkDepth == 0 && spec.LargeDepth != 0) ||
		(spec.ChunkDepth > 0 && (spec.LargeWidth == 0) != (spec.LargeDepth == 0)) {
		return requestErrorf(command, "large-chunk dimensions must match the chunk dimensions")
	}
	definitions := make([]string, 0, len(spec.Columns))
	for _, column := range spec.Columns {
		definition, err := columnDefinition(column)
		if err != nil {
			return annotate(command, err)
		}
		definitions = append(definitions, definition)
	}
	statement := "CREATE TABLE" + clause + " " + name + " (" + strings.Join(definitions, ", ") + ") CHUNK " +
		strconv.Itoa(spec.ChunkWidth) + " x " + strconv.Itoa(spec.ChunkHeight)
	if spec.ChunkDepth > 0 {
		statement += " x " + strconv.Itoa(spec.ChunkDepth)
	}
	if spec.LargeWidth > 0 {
		statement += " LARGE " + strconv.Itoa(spec.LargeWidth) + " x " + strconv.Itoa(spec.LargeHeight)
		if spec.ChunkDepth > 0 {
			statement += " x " + strconv.Itoa(spec.LargeDepth)
		}
	}
	if len(spec.ChunkColumns) != 0 {
		metadata := make([]string, 0, len(spec.ChunkColumns))
		for _, column := range spec.ChunkColumns {
			if column.DefaultCommitTime {
				return requestErrorf(command, "chunk columns cannot use DEFAULT COMMIT_TIME")
			}
			definition, err := columnDefinition(column)
			if err != nil {
				return annotate(command, err)
			}
			metadata = append(metadata, definition)
		}
		statement += " CHUNK COLUMNS (" + strings.Join(metadata, ", ") + ")"
	}
	options := optionAssignments(spec.Options)
	if spec.Options.ExpireColumn != "" {
		if err := checkNames(command, "expiry column", spec.Options.ExpireColumn); err != nil {
			return err
		}
	}
	if spec.FollowerEpoch != "" {
		if !validEpoch(spec.FollowerEpoch) {
			return requestErrorf(command, "follower epoch must be 32 hex digits")
		}
		options = append(options, "follower = "+literal(spec.FollowerEpoch))
	}
	if len(options) > 0 {
		statement += " WITH " + strings.Join(options, ", ")
	}
	return c.tableStatement(ctx, name, statement)
}

// columnDefinition formats a column of CREATE TABLE or ADD COLUMN.
func columnDefinition(column ColumnDef) (string, error) {
	if err := checkNames("", "column", column.Name); err != nil {
		return "", err
	}
	if err := column.Type.validate(); err != nil {
		return "", err
	}
	definition := column.Name + " " + column.Type.String()
	if column.Null {
		definition += " NULL"
	}
	if column.Required {
		definition += " REQUIRED"
	}
	if column.DefaultCommitTime {
		if column.Default != nil || column.Null || column.Type.Kind != ColumnUnsigned || column.Type.Size != 64 {
			return "", requestErrorf("", "DEFAULT COMMIT_TIME requires a non-null u64 column without a literal default")
		}
		definition += " DEFAULT COMMIT_TIME"
	} else if column.Default != nil {
		value, err := normalize(column.Name, column.Type, column.Default)
		if err != nil {
			return "", err
		}
		definition += " DEFAULT " + literal(value)
	}
	return definition, nil
}

func optionAssignments(options TableOptions) []string {
	var out []string
	text := func(name, value string) {
		if value != "" {
			out = append(out, name+" = "+literal(value))
		}
	}
	number := func(name string, value uint64) {
		if value != 0 {
			out = append(out, name+" = "+strconv.FormatUint(value, 10))
		}
	}
	text("durability_mode", options.DurabilityMode)
	number("checkpoint_updates", options.CheckpointUpdates)
	number("checkpoint_wal_bytes", options.CheckpointWalBytes)
	number("wal_group_commit_updates", options.WalGroupCommitUpdates)
	text("checkpoint_compression", options.CheckpointCompression)
	number("var_max_chunk_bytes", options.VarMaxChunkBytes)
	number("feed_buffer_bytes", options.FeedBufferBytes)
	number("slot_max_bytes", options.SlotMaxBytes)
	number("max_disk_bytes", options.MaxDiskBytes)
	text("expire_column", options.ExpireColumn)
	return out
}

// AddColumn adds a column to table ("" is the default table). A REQUIRED
// column needs a default when the table has present blocks. Chunks written
// before take its default, or NULL. With [IfNotExists] an existing column of
// that name is left as it is.
func (c *Client) AddColumn(ctx context.Context, table string, column ColumnDef, guard ...Guard) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	clause, err := guardClause(command, IfNotExists, guard)
	if err != nil {
		return err
	}
	definition, err := columnDefinition(column)
	if err != nil {
		return annotate(command, err)
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" ADD COLUMN"+clause+" "+definition)
}

// DropColumn drops a column of table ("" is the default table). The last
// fixed-width column cannot be dropped. With [IfExists] an absent column is
// not an error.
func (c *Client) DropColumn(ctx context.Context, table, column string, guard ...Guard) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	clause, err := guardClause(command, IfExists, guard)
	if err != nil {
		return err
	}
	if err := checkNames(command, "column", column); err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" DROP COLUMN"+clause+" "+column)
}

// RenameColumn renames a column of table ("" is the default table).
func (c *Client) RenameColumn(ctx context.Context, table, column, newName string) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	if err := checkNames(command, "column", column, newName); err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" RENAME COLUMN "+column+" TO "+newName)
}

// AlterColumnType changes the type of a column of table ("" is the default
// table) within its family (integers, floats, text, bytes, bits). A type that
// holds every value changes at once; for a narrower one, conversion says what
// happens to stored values that do not fit ([ConvertNone] fails on the first).
func (c *Client) AlterColumnType(ctx context.Context, table, column string, t ColumnType, conversion Conversion) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	if err := checkNames(command, "column", column); err != nil {
		return err
	}
	if err := t.validate(); err != nil {
		return annotate(command, err)
	}
	statement := "ALTER TABLE " + name + " ALTER COLUMN " + column + " TYPE " + t.String()
	switch conversion {
	case ConvertNone:
	case ConvertClamp:
		statement += " USING CLAMP"
	case ConvertDefault:
		statement += " USING DEFAULT"
	case ConvertTruncate:
		statement += " USING TRUNCATE"
	default:
		return requestErrorf(command, "unknown conversion %d", conversion)
	}
	return c.tableStatement(ctx, name, statement)
}

// SetTableOption sets one option of table ("" is the default table), by its
// name as [TableOptions] documents it (for example "durability_mode" or
// "var_max_chunk_bytes"). value is a string or a non-negative integer.
func (c *Client) SetTableOption(ctx context.Context, table, option string, value any) error {
	const command = "ALTER TABLE"
	name, err := c.tableName(command, table)
	if err != nil {
		return err
	}
	if err := checkNames(command, "option", option); err != nil {
		return err
	}
	var text string
	if reflect.ValueOf(value).Kind() == reflect.String {
		text = literal(reflect.ValueOf(value).String())
	} else if negative, magnitude, ok := integerOf(value); ok && !negative {
		text = strconv.FormatUint(magnitude, 10)
	} else {
		return requestErrorf(command, "option %s takes a string or a non-negative integer, got %T", option, value)
	}
	return c.tableStatement(ctx, name, "ALTER TABLE "+name+" SET "+option+" = "+text)
}

// DropTable drops table ("" is the default table) and its data. With
// [IfExists] an absent table is not an error.
func (c *Client) DropTable(ctx context.Context, table string, guard ...Guard) error {
	name, err := c.tableName("DROP TABLE", table)
	if err != nil {
		return err
	}
	clause, err := guardClause("DROP TABLE", IfExists, guard)
	if err != nil {
		return err
	}
	return c.tableStatement(ctx, name, "DROP TABLE"+clause+" "+name)
}

// tableStatement sends a statement that changes table and drops the cached
// schema of it, whatever the outcome.
func (c *Client) tableStatement(ctx context.Context, table, statement string, otherTables ...string) error {
	reply, err := c.schemaStatement(ctx, statement, nil, append([]string{table}, otherTables...)...)
	if err != nil {
		return err
	}
	return expectSimple(reply, commandOf(statement), "OK")
}
