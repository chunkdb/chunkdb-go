package chunkdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

// varEntryHeaderBytes is the column id, block index and length before each
// text or bytes value of a chunk form.
const varEntryHeaderBytes = 12

// chunkFormLimit bounds a checked chunk mutation before sending its frame.
func chunkFormLimit(schema *Schema) (uint64, error) {
	return sectionedChunkFormLimit(schema)
}

// Chunk is a decoded chunk form: its version, the schema version it was
// encoded for, which blocks are present, and the values of its columns.
//
// Block i of the chunk, at local coordinates (lx, ly), is i = ly*Width + lx
// ([Schema.Locate] finds them for a block coordinate).
type Chunk struct {
	// Version identifies the chunk state when read; compare it for equality.
	// A write ignores this field; pass [IfVersion] for a conditional write.
	Version uint64
	// SchemaVersion is the table's schema version the form was encoded for.
	// [EncodeChunk] writes the version of the schema it encodes with instead.
	SchemaVersion uint64
	Width         int
	Height        int
	Depth         int
	// CommitTimeMS is the producing commit's Unix time in milliseconds.
	CommitTimeMS uint64
	// Projected names a block-column projection; metadata is always complete.
	Projected bool
	// Private marks transaction-local state without a producing commit.
	Private bool
	// Metadata holds the values of the table's chunk columns.
	Metadata Record
	// Scale and Reduction describe a downsampled form from a SCALE area read:
	// each block is a sample of Scale blocks on each axis, so Width, Height
	// and Depth are the samples on each axis. Scale is zero for a full form;
	// SET CHUNK refuses a downsampled chunk.
	Scale     int
	Reduction Reduction
	// UnknownSections retains opaque transport sections from a read.
	// EncodeChunk refuses them instead of silently republishing unknown data.
	UnknownSections map[uint16][]byte
	// Present has one entry per block.
	Present []bool
	// Columns maps a column name to one value per block, in the Go types
	// [EncodeValue] lists. An absent block has nil in every column, and so
	// has a NULL value.
	Columns map[string][]any
}

// NewChunk returns a chunk of schema's size with no present block and every
// column.
func NewChunk(schema *Schema) *Chunk {
	count := schema.BlockCount()
	chunk := &Chunk{
		Width:   schema.ChunkWidth,
		Height:  schema.ChunkHeight,
		Present: make([]bool, count),
		Columns: make(map[string][]any, len(schema.Columns)),
	}
	if schema.Dims == 3 {
		chunk.Depth = schema.ChunkDepth
	} else {
		chunk.Depth = 1
	}
	for _, column := range schema.Columns {
		chunk.Columns[column.Name] = make([]any, count)
	}
	return chunk
}

// Index3D returns x + Width*(y + Height*z), with x varying fastest.
func (c *Chunk) Index3D(lx, ly, lz int) int { return lx + c.Width*(ly+c.Height*lz) }

// Index returns the block index of local coordinates (lx, ly).
func (c *Chunk) Index(lx, ly int) int { return ly*c.Width + lx }

// Block returns the values of block (lx, ly), or nil when it is absent.
func (c *Chunk) Block(lx, ly int) Record {
	return c.blockAt(c.Index(lx, ly))
}

// Block3D returns one local block, or nil when absent.
func (c *Chunk) Block3D(lx, ly, lz int) Record { return c.blockAt(c.Index3D(lx, ly, lz)) }

func (c *Chunk) blockAt(i int) Record {
	if !c.Present[i] {
		return nil
	}
	record := make(Record, len(c.Columns))
	for name, values := range c.Columns {
		record[name] = values[i]
	}
	return record
}

// SetBlock makes block (lx, ly) present and sets the given columns. A column
// that is not given keeps its value; see [EncodeChunk] for nil values.
func (c *Chunk) SetBlock(lx, ly int, values Record) {
	c.setBlockAt(c.Index(lx, ly), values)
}

// SetBlock3D creates or updates one local block.
func (c *Chunk) SetBlock3D(lx, ly, lz int, values Record) {
	c.setBlockAt(c.Index3D(lx, ly, lz), values)
}

func (c *Chunk) setBlockAt(i int, values Record) {
	c.Present[i] = true
	for name, value := range values {
		column, ok := c.Columns[name]
		if !ok {
			column = make([]any, len(c.Present))
			c.Columns[name] = column
		}
		column[i] = value
	}
}

// DeleteBlock makes block (lx, ly) absent and clears its values.
func (c *Chunk) DeleteBlock(lx, ly int) {
	c.deleteBlockAt(c.Index(lx, ly))
}

// DeleteBlock3D clears one local block and all of its column values.
func (c *Chunk) DeleteBlock3D(lx, ly, lz int) { c.deleteBlockAt(c.Index3D(lx, ly, lz)) }

func (c *Chunk) deleteBlockAt(i int) {
	c.Present[i] = false
	for _, values := range c.Columns {
		values[i] = nil
	}
}

// formColumns resolves the columns a chunk form covers: names in their
// order, or every column of schema.
func formColumns(schema *Schema, names []string) ([]int, error) {
	if len(names) == 0 {
		indexes := make([]int, len(schema.Columns))
		for i := range indexes {
			indexes[i] = i
		}
		return indexes, nil
	}
	indexes := make([]int, 0, len(names))
	for _, name := range names {
		i := schema.columnIndex(name)
		if i < 0 {
			return nil, requestErrorf("", "table %s has no column %s; Describe lists its columns", schema.Table, name)
		}
		indexes = append(indexes, i)
	}
	return indexes, nil
}

// DecodeChunk decodes a checked chunk form with complete chunk metadata.
// columns names its block-column projection; none means every block column.
// The form must match the supplied schema version and active dimensions.
func DecodeChunk(schema *Schema, form []byte, columns ...string) (*Chunk, error) {
	return decodeSectionedChunk(schema, form, columns...)
}

func emptyValue(t ColumnType) any {
	if t.Kind == ColumnText {
		return ""
	}
	return []byte{}
}

// readFixed decodes value i of a fixed-width column from its section.
func readFixed(t ColumnType, section []byte, off, width int) any {
	if t.Kind == ColumnBits {
		b := NewBits(t.Size)
		for done := 0; done < t.Size; done += 8 {
			b.Bytes[done/8] = byte(wire.ReadBits(section, off+done, min(8, t.Size-done)))
		}
		return b
	}
	raw := wire.ReadBits(section, off, width)
	switch t.Kind {
	case ColumnUnsigned:
		return raw
	case ColumnSigned:
		if width < 64 && raw>>(width-1)&1 == 1 {
			raw |= ^uint64(0) << width
		}
		return int64(raw)
	case ColumnBool:
		return raw == 1
	case ColumnF32:
		return math.Float32frombits(uint32(raw))
	default:
		return math.Float64frombits(raw)
	}
}

// writeFixed encodes a normalized value of a fixed-width column into its
// section at bit offset off.
func writeFixed(t ColumnType, section []byte, off, width int, value any) {
	switch v := value.(type) {
	case Bits:
		for done := 0; done < t.Size; done += 8 {
			wire.WriteBits(section, off+done, min(8, t.Size-done), uint64(v.Bytes[done/8]))
		}
	case uint64:
		wire.WriteBits(section, off, width, v)
	case int64:
		wire.WriteBits(section, off, width, uint64(v))
	case bool:
		if v {
			wire.WriteBits(section, off, 1, 1)
		}
	case float32:
		wire.WriteBits(section, off, 32, uint64(math.Float32bits(v)))
	case float64:
		wire.WriteBits(section, off, 64, math.Float64bits(v))
	}
}

// EncodeChunk encodes chunk as the full chunk form of a table with schema,
// every column included, as SET CHUNK takes it. The form carries schema's
// version, which SET CHUNK checks against the table's. The chunk must have schema's
// size and a value slice for every column; absent blocks are written empty.
//
// A nil value of a present block is NULL in a NULL column; in any other column
// it takes the column's default, else zero or empty, and is an error in a
// REQUIRED column without a default.
func EncodeChunk(schema *Schema, chunk *Chunk) ([]byte, error) {
	return encodeSectionedChunk(schema, chunk)
}

func zeroValue(t ColumnType) any {
	switch t.Kind {
	case ColumnUnsigned:
		return uint64(0)
	case ColumnSigned:
		return int64(0)
	case ColumnBool:
		return false
	case ColumnF32:
		return float32(0)
	case ColumnF64:
		return float64(0)
	case ColumnBits:
		return NewBits(t.Size)
	}
	return emptyValue(t)
}

// SetChunkColumns replaces selected block columns and preserves chunk metadata.
// Presence comes from chunk, including removal of absent blocks.
func (c *Client) SetChunkColumns(ctx context.Context, table string, x, y int64, columns []string, chunk *Chunk, opts ...WriteOption) (uint64, error) {
	clause, err := writeClause("SET CHUNK", opts, true)
	if err != nil {
		return 0, err
	}
	reply, err := setChunkColumns(ctx, c, table, x, y, columns, chunk, clause)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "SET CHUNK")
}

// SetChunkColumns3D replaces selected block columns at three-axis coordinates.
func (c *Client) SetChunkColumns3D(ctx context.Context, table string, x, y, z int64, columns []string, chunk *Chunk, opts ...WriteOption) (uint64, error) {
	clause, err := writeClause("SET CHUNK", opts, true)
	if err != nil {
		return 0, err
	}
	reply, err := setChunkColumns(ctx, c, table, x, y, columns, chunk, clause, z)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "SET CHUNK")
}

func setChunkColumns(ctx context.Context, s session, table string, x, y int64, columns []string, chunk *Chunk, clause blockClause, z ...int64) (Reply, error) {
	const command = "SET CHUNK"
	name, err := s.tableName(command, table)
	if err != nil {
		return Reply{}, err
	}
	if len(columns) == 0 {
		return Reply{}, requestErrorf(command, "a block-column mutation needs columns")
	}
	if err := checkNames(command, "column", columns...); err != nil {
		return Reply{}, err
	}
	reply, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
		if _, err := formColumns(schema, columns); err != nil {
			return Reply{}, &staleSchemaError{err: err, local: true}
		}
		writeSchema := *schema
		writeSchema.Options.VarMaxChunkBytes = maxSectionedVariableBytes
		form, err := encodeSectionedBlockMutation(&writeSchema, chunk, columns...)
		if err != nil {
			return Reply{}, err
		}
		reply, err := callPublished(ctx, s, "SET CHUNK "+coordinatePoint(x, y, z...)+" IN "+name+columnsClause(columns)+" $1"+clause.text, [][]byte{form}, clause.publish)
		if errors.Is(err, ErrSchemaMismatch) || isStaleInvalidArgument(err) {
			return Reply{}, &staleSchemaError{err: err}
		}
		return reply, err
	})
	return reply, annotate(command, err)
}

// SetChunkMetadata updates named chunk columns without changing block values.
func (c *Client) SetChunkMetadata(ctx context.Context, table string, x, y int64, values Record, opts ...WriteOption) (uint64, error) {
	clause, err := writeClause("SET CHUNK", opts, true)
	if err != nil {
		return 0, err
	}
	reply, err := setChunkMetadata(ctx, c, table, x, y, values, clause)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "SET CHUNK")
}

// SetChunkMetadata3D updates chunk columns at explicit three-axis coordinates.
func (c *Client) SetChunkMetadata3D(ctx context.Context, table string, x, y, z int64, values Record, opts ...WriteOption) (uint64, error) {
	clause, err := writeClause("SET CHUNK", opts, true)
	if err != nil {
		return 0, err
	}
	reply, err := setChunkMetadata(ctx, c, table, x, y, values, clause, z)
	if err != nil {
		return 0, err
	}
	return versionOf(reply, "SET CHUNK")
}

func setChunkMetadata(ctx context.Context, s session, table string, x, y int64, values Record, clause blockClause, z ...int64) (Reply, error) {
	const command = "SET CHUNK"
	name, err := s.tableName(command, table)
	if err != nil {
		return Reply{}, err
	}
	if len(values) == 0 {
		return Reply{}, requestErrorf(command, "META needs at least one chunk column")
	}
	names := slices.Sorted(maps.Keys(values))
	if err := checkNames(command, "chunk column", names...); err != nil {
		return Reply{}, err
	}
	reply, err := withSchema(ctx, s, name, func(ctx context.Context, schema *Schema) (Reply, error) {
		var statement strings.Builder
		statement.WriteString("SET CHUNK " + coordinatePoint(x, y, z...) + " IN " + name + " META ")
		parameters := make([][]byte, 0, len(names))
		for i, name := range names {
			column, found := schema.ChunkColumn(name)
			if !found {
				return Reply{}, &staleSchemaError{err: requestErrorf(command, "no chunk column %s", name), local: true}
			}
			if values[name] == nil && !column.Null {
				return Reply{}, requestErrorf(command, "chunk column %s cannot be NULL", name)
			}
			value, err := EncodeValue(column.Type, values[name])
			if err != nil {
				return Reply{}, annotate(command, err)
			}
			parameters = append(parameters, value)
			if i != 0 {
				statement.WriteString(", ")
			}
			statement.WriteString(name + " = $" + strconv.Itoa(i+1))
		}
		statement.WriteString(clause.text)
		reply, err := callPublished(ctx, s, statement.String(), parameters, clause.publish)
		if isStaleInvalidArgument(err) || errors.Is(err, ErrSchemaMismatch) {
			return Reply{}, &staleSchemaError{err: err}
		}
		return reply, err
	})
	return reply, annotate(command, err)
}

// SetChunkColumns stages selected block columns while preserving metadata.
func (tx *Tx) SetChunkColumns(ctx context.Context, table string, x, y int64, columns []string, chunk *Chunk) error {
	return tx.SetChunkColumnsWithOptions(ctx, table, x, y, columns, chunk)
}

// SetChunkColumnsWithOptions stages the write with an optional [WithPublish] message.
func (tx *Tx) SetChunkColumnsWithOptions(ctx context.Context, table string, x, y int64, columns []string, chunk *Chunk, opts ...WriteOption) error {
	clause, err := txChunkClause(opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := setChunkColumns(ctx, tx, table, x, y, columns, chunk, clause)
	return expectNoVersion(reply, err, "SET CHUNK")
}

// SetChunkColumns3D stages selected three-dimensional block columns.
func (tx *Tx) SetChunkColumns3D(ctx context.Context, table string, x, y, z int64, columns []string, chunk *Chunk) error {
	return tx.SetChunkColumns3DWithOptions(ctx, table, x, y, z, columns, chunk)
}

// SetChunkColumns3DWithOptions stages the write with an optional [WithPublish] message.
func (tx *Tx) SetChunkColumns3DWithOptions(ctx context.Context, table string, x, y, z int64, columns []string, chunk *Chunk, opts ...WriteOption) error {
	clause, err := txChunkClause(opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := setChunkColumns(ctx, tx, table, x, y, columns, chunk, clause, z)
	return expectNoVersion(reply, err, "SET CHUNK")
}

// SetChunkMetadata stages chunk-column updates for COMMIT.
func (tx *Tx) SetChunkMetadata(ctx context.Context, table string, x, y int64, values Record) error {
	return tx.SetChunkMetadataWithOptions(ctx, table, x, y, values)
}

// SetChunkMetadataWithOptions stages the write with an optional [WithPublish] message.
func (tx *Tx) SetChunkMetadataWithOptions(ctx context.Context, table string, x, y int64, values Record, opts ...WriteOption) error {
	clause, err := txChunkClause(opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := setChunkMetadata(ctx, tx, table, x, y, values, clause)
	return expectNoVersion(reply, err, "SET CHUNK")
}

// SetChunkMetadata3D stages three-dimensional chunk-column updates.
func (tx *Tx) SetChunkMetadata3D(ctx context.Context, table string, x, y, z int64, values Record) error {
	return tx.SetChunkMetadata3DWithOptions(ctx, table, x, y, z, values)
}

// SetChunkMetadata3DWithOptions stages the write with an optional [WithPublish] message.
func (tx *Tx) SetChunkMetadata3DWithOptions(ctx context.Context, table string, x, y, z int64, values Record, opts ...WriteOption) error {
	clause, err := txChunkClause(opts)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	reply, err := setChunkMetadata(ctx, tx, table, x, y, values, clause, z)
	return expectNoVersion(reply, err, "SET CHUNK")
}

// SetChunkColumns updates selected block columns on a leased client.
func (p *Pool) SetChunkColumns(ctx context.Context, table string, x, y int64, columns []string, chunk *Chunk, opts ...WriteOption) (uint64, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (uint64, error) {
		return c.SetChunkColumns(ctx, table, x, y, columns, chunk, opts...)
	})
}

// SetChunkColumns3D updates selected three-dimensional block columns on a leased client.
func (p *Pool) SetChunkColumns3D(ctx context.Context, table string, x, y, z int64, columns []string, chunk *Chunk, opts ...WriteOption) (uint64, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (uint64, error) {
		return c.SetChunkColumns3D(ctx, table, x, y, z, columns, chunk, opts...)
	})
}

// SetChunkMetadata updates chunk columns on a leased client.
func (p *Pool) SetChunkMetadata(ctx context.Context, table string, x, y int64, values Record, opts ...WriteOption) (uint64, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (uint64, error) {
		return c.SetChunkMetadata(ctx, table, x, y, values, opts...)
	})
}

// SetChunkMetadata3D updates three-dimensional chunk columns on a leased client.
func (p *Pool) SetChunkMetadata3D(ctx context.Context, table string, x, y, z int64, values Record, opts ...WriteOption) (uint64, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (uint64, error) {
		return c.SetChunkMetadata3D(ctx, table, x, y, z, values, opts...)
	})
}

const (
	sectionedHeaderBytes         = 36
	sectionDirectoryBytes        = 12
	chunkFormProjected    uint16 = 1
	chunkFormPrivate      uint16 = 2
	sectionPresence       uint16 = 1
	sectionFixed          uint16 = 2
	sectionValidity       uint16 = 3
	sectionVariable       uint16 = 4
	sectionChunkColumns   uint16 = 5
	sectionBlockSpans     uint16 = 6
)

type chunkFormHeader struct {
	flags                       uint16
	version, schema, commitTime uint64
}

type chunkFormSection struct {
	kind uint16
	body []byte
}

type sectionedForm struct {
	header   chunkFormHeader
	sections []chunkFormSection
}

func (f sectionedForm) section(kind uint16) []byte {
	for _, section := range f.sections {
		if section.kind == kind {
			return section.body
		}
	}
	return nil
}

func validFormHeader(header chunkFormHeader) bool {
	return header.schema != 0 && header.flags & ^uint16(chunkFormProjected|chunkFormPrivate) == 0 &&
		(header.flags&chunkFormPrivate == 0 || (header.version == 0 && header.commitTime == 0))
}

// Validate the complete directory before exposing any section slices.
// Read paths retain unknown sections; mutation paths cannot republish them.
func parseSectionedForm(data []byte, limit uint64, mutation bool) (sectionedForm, error) {
	bad := func(what string) (sectionedForm, error) {
		return sectionedForm{}, protocolErrorf("", "chunk form: %s", what)
	}
	if uint64(len(data)) > min(limit, uint64(math.MaxUint32)) || len(data) < sectionedHeaderBytes {
		return bad("truncated header or byte limit exceeded")
	}
	if !bytes.Equal(data[:4], []byte("CKCF")) || binary.LittleEndian.Uint16(data[4:]) != 1 {
		return bad("unsupported header")
	}
	header := chunkFormHeader{binary.LittleEndian.Uint16(data[6:]), binary.LittleEndian.Uint64(data[8:]),
		binary.LittleEndian.Uint64(data[16:]), binary.LittleEndian.Uint64(data[24:])}
	if !validFormHeader(header) || binary.LittleEndian.Uint16(data[34:]) != 0 {
		return bad("invalid flags, schema or private identity")
	}
	count := int(binary.LittleEndian.Uint16(data[32:]))
	next := sectionedHeaderBytes + count*sectionDirectoryBytes
	if count > 64 || next > len(data) {
		return bad("invalid section count or truncated directory")
	}
	var previous uint16
	var presence, spans bool
	for i := range count {
		entry := data[sectionedHeaderBytes+i*sectionDirectoryBytes:]
		kind := binary.LittleEndian.Uint16(entry)
		offset, length := uint64(binary.LittleEndian.Uint32(entry[4:])), uint64(binary.LittleEndian.Uint32(entry[8:]))
		if (i != 0 && kind <= previous) || binary.LittleEndian.Uint16(entry[2:]) != 0 {
			return bad("unordered kinds or section flags")
		}
		if offset != uint64(next) || length > uint64(len(data)-next) {
			return bad("invalid section bounds")
		}
		if mutation && (kind < sectionPresence || kind > sectionBlockSpans) {
			return bad("unknown_form_section")
		}
		presence = presence || kind == sectionPresence
		spans = spans || kind == sectionBlockSpans
		previous = kind
		next += int(length)
	}
	if next != len(data) || !presence || !spans {
		return bad("missing required sections or trailing bytes")
	}
	form := sectionedForm{header: header, sections: make([]chunkFormSection, 0, count)}
	for i := range count {
		entry := data[sectionedHeaderBytes+i*sectionDirectoryBytes:]
		offset, length := int(binary.LittleEndian.Uint32(entry[4:])), int(binary.LittleEndian.Uint32(entry[8:]))
		form.sections = append(form.sections, chunkFormSection{binary.LittleEndian.Uint16(entry), data[offset : offset+length]})
	}
	return form, nil
}

func serializeSectionedForm(form sectionedForm, limit uint64) ([]byte, error) {
	bad := func(what string) ([]byte, error) { return nil, requestErrorf("SET CHUNK", "chunk form: %s", what) }
	if !validFormHeader(form.header) || len(form.sections) > 64 {
		return bad("invalid header or section count")
	}
	total := uint64(sectionedHeaderBytes + len(form.sections)*sectionDirectoryBytes)
	limit = min(limit, uint64(math.MaxUint32), uint64(math.MaxInt))
	if total > limit {
		return bad("byte limit exceeded")
	}
	var previous uint16
	var presence, spans bool
	for i, section := range form.sections {
		if (i != 0 && section.kind <= previous) || section.kind < sectionPresence || section.kind > sectionBlockSpans {
			return bad("invalid or unknown section kind")
		}
		if uint64(len(section.body)) > limit-total {
			return bad("byte limit exceeded")
		}
		total += uint64(len(section.body))
		presence = presence || section.kind == sectionPresence
		spans = spans || section.kind == sectionBlockSpans
		previous = section.kind
	}
	if !presence || !spans {
		return bad("missing required sections")
	}
	data := make([]byte, sectionedHeaderBytes, int(total))
	copy(data, "CKCF")
	binary.LittleEndian.PutUint16(data[4:], 1)
	binary.LittleEndian.PutUint16(data[6:], form.header.flags)
	binary.LittleEndian.PutUint64(data[8:], form.header.version)
	binary.LittleEndian.PutUint64(data[16:], form.header.schema)
	binary.LittleEndian.PutUint64(data[24:], form.header.commitTime)
	binary.LittleEndian.PutUint16(data[32:], uint16(len(form.sections)))
	offset := sectionedHeaderBytes + len(form.sections)*sectionDirectoryBytes
	for _, section := range form.sections {
		data = binary.LittleEndian.AppendUint16(data, section.kind)
		data = binary.LittleEndian.AppendUint16(data, 0)
		data = binary.LittleEndian.AppendUint32(data, uint32(offset))
		data = binary.LittleEndian.AppendUint32(data, uint32(len(section.body)))
		offset += len(section.body)
	}
	for _, section := range form.sections {
		data = append(data, section.body...)
	}
	return data, nil
}

type formBlockSpan struct {
	id               uint32
	width            int
	values, validity []byte
}

func parseFormBlockSpans(form sectionedForm, blocks int) ([]formBlockSpan, error) {
	bad := func(what string) ([]formBlockSpan, error) { return nil, protocolErrorf("", "chunk form: %s", what) }
	if blocks <= 0 || blocks > 1048576 || !wire.ValidArrayPadding(form.section(sectionPresence), uint64(blocks)) {
		return bad("invalid presence")
	}
	directory := form.section(sectionBlockSpans)
	if len(directory) < 4 {
		return bad("truncated block descriptors")
	}
	count := uint64(binary.LittleEndian.Uint32(directory))
	if count > 1024 || uint64(len(directory)) != 4+24*count {
		return bad("invalid descriptor count or length")
	}
	values, validity := form.section(sectionFixed), form.section(sectionValidity)
	type span struct{ offset, length int }
	var valueSpans, validitySpans []span
	columns := make([]formBlockSpan, 0, int(count))
	ids := make(map[uint32]bool, int(count))
	for i := range int(count) {
		entry := directory[4+24*i:]
		id, width := binary.LittleEndian.Uint32(entry), binary.LittleEndian.Uint32(entry[4:])
		if id == 0 || ids[id] || width == 0 || width > 65535 {
			return bad("invalid descriptor ID or width")
		}
		ids[id] = true
		vo, vl := uint64(binary.LittleEndian.Uint32(entry[8:])), uint64(binary.LittleEndian.Uint32(entry[12:]))
		no, nl := uint64(binary.LittleEndian.Uint32(entry[16:])), uint64(binary.LittleEndian.Uint32(entry[20:]))
		if vo > uint64(len(values)) || vl > uint64(len(values))-vo || no > uint64(len(validity)) || nl > uint64(len(validity))-no {
			return bad("descriptor array bounds")
		}
		v, n := values[int(vo):int(vo+vl)], validity[int(no):int(no+nl)]
		if !wire.ValidArrayPadding(v, uint64(width)*uint64(blocks)) || (nl != 0 && !wire.ValidArrayPadding(n, uint64(blocks))) || (nl == 0 && no != 0) {
			return bad("descriptor array length or padding")
		}
		valueSpans = append(valueSpans, span{int(vo), int(vl)})
		if nl != 0 {
			validitySpans = append(validitySpans, span{int(no), int(nl)})
		}
		columns = append(columns, formBlockSpan{id, int(width), v, n})
	}
	covered := func(spans []span, length int) bool {
		slices.SortFunc(spans, func(a, b span) int { return a.offset - b.offset })
		next := 0
		for _, span := range spans {
			if span.offset != next {
				return false
			}
			next += span.length
		}
		return next == length
	}
	if !covered(valueSpans, len(values)) || !covered(validitySpans, len(validity)) {
		return bad("overlap or unused array bytes")
	}
	return columns, nil
}

type formChunkColumn struct {
	id    uint32
	null  bool
	value []byte
}

func parseFormChunkColumns(form sectionedForm) ([]formChunkColumn, error) {
	bad := func(what string) ([]formChunkColumn, error) { return nil, protocolErrorf("", "chunk form: %s", what) }
	body := form.section(sectionChunkColumns)
	if body == nil {
		for _, section := range form.sections {
			if section.kind == sectionChunkColumns {
				return bad("truncated chunk columns")
			}
		}
		return nil, nil
	}
	if len(body) < 4 {
		return bad("truncated chunk columns")
	}
	count := uint64(binary.LittleEndian.Uint32(body))
	next := uint64(4) + 16*count
	if count > 1024 || next > uint64(len(body)) {
		return bad("invalid chunk column count")
	}
	columns := make([]formChunkColumn, 0, int(count))
	var previous uint32
	for i := range int(count) {
		entry := body[4+16*i:]
		id, flags := binary.LittleEndian.Uint32(entry), binary.LittleEndian.Uint16(entry[4:])
		offset, length := uint64(binary.LittleEndian.Uint32(entry[8:])), uint64(binary.LittleEndian.Uint32(entry[12:]))
		if id <= previous || flags > 1 || binary.LittleEndian.Uint16(entry[6:]) != 0 || offset != next || length > uint64(len(body))-next || (flags == 1 && length != 0) {
			return bad("invalid chunk column descriptor")
		}
		columns = append(columns, formChunkColumn{id, flags == 1, body[int(offset):int(offset+length)]})
		previous, next = id, next+length
	}
	if next != uint64(len(body)) {
		return bad("trailing chunk column bytes")
	}
	return columns, nil
}

// sectionedChunkFormLimit bounds a complete mutation before sending its frame.
func sectionedChunkFormLimit(schema *Schema) (uint64, error) {
	count, _, err := sectionedGeometry(schema)
	if err != nil {
		return 0, err
	}
	const command = "SET CHUNK"
	presence := uint64((count + 7) / 8)
	var fixed, metadata uint64
	var descriptors uint64
	for _, column := range schema.Columns {
		if column.Type.Kind == ColumnUnknown {
			return 0, requestErrorf(command, "cannot write unknown block column type %s", column.Type.RawType)
		}
		if err := column.Type.validate(); err != nil {
			return 0, err
		}
		if width, ok := column.Type.fixedWidth(); ok {
			fixed += (uint64(count)*uint64(width) + 7) / 8
			if column.Null {
				fixed += presence
			}
			descriptors++
		}
	}
	if fixed > 64*1024*1024 {
		return 0, requestErrorf(command, "fixed payload exceeds its hard byte limit")
	}
	for _, column := range schema.ChunkColumns {
		if column.Type.Kind == ColumnUnknown {
			return 0, requestErrorf(command, "cannot write unknown chunk column type %s", column.Type.RawType)
		}
		if err := column.Type.validate(); err != nil {
			return 0, err
		}
		if width, ok := column.Type.fixedWidth(); ok {
			metadata += uint64((width + 7) / 8)
		}
	}
	if len(schema.ChunkColumns) != 0 {
		metadata += 4 + 16*uint64(len(schema.ChunkColumns))
	}
	if schema.Options.VarMaxChunkBytes > maxSectionedVariableBytes {
		return 0, requestErrorf(command, "invalid variable byte limit")
	}
	// The server admits a non-growing replacement of stored data even when
	// a lowered current quota is smaller than that stored chunk.
	return sectionedHeaderBytes + 6*sectionDirectoryBytes + presence + fixed + 4 + 24*descriptors + metadata + maxSectionedVariableBytes, nil
}

const maxSectionedVariableBytes = 64 * 1024 * 1024

const maxDecodedChunkCells = 4 * 1024 * 1024

type areaDecodeLimitError struct{ err *Error }

func (e *areaDecodeLimitError) Error() string { return e.err.Error() }

func (e *areaDecodeLimitError) Unwrap() error { return e.err }

func checkAreaDecodedCells(schema *Schema, indexes []int, chunks int) error {
	blocks, _, err := sectionedGeometry(schema)
	if err != nil {
		return err
	}
	cells := uint64(blocks)*uint64(len(indexes)) + uint64(len(schema.ChunkColumns))
	if chunks < 0 || (cells != 0 && uint64(chunks) > maxDecodedChunkCells/cells) {
		return &areaDecodeLimitError{protocolErrorf("GET AREA", "decoded area exceeds 4194304 column values; select fewer columns, request smaller pages, or read raw forms")}
	}
	return nil
}

func sectionedGeometry(schema *Schema) (int, int, error) {
	if schema == nil || (schema.Dims != 0 && schema.Dims != 2 && schema.Dims != 3) {
		return 0, 0, protocolErrorf("", "invalid chunk dimensions")
	}
	count := schema.BlockCount()
	if count == 0 || len(schema.Columns) > 1024 || len(schema.ChunkColumns) > 1024 {
		return 0, 0, protocolErrorf("", "invalid chunk geometry or column count")
	}
	depth := 1
	if schema.Dims == 3 {
		depth = schema.ChunkDepth
	}
	return count, depth, nil
}

func packedFormValue(span formBlockSpan, block int) []byte {
	raw := make([]byte, (span.width+7)/8)
	for bit := 0; bit < span.width; bit += 8 {
		raw[bit/8] = byte(wire.ReadBits(span.values, block*span.width+bit, min(8, span.width-bit)))
	}
	return raw
}

func decodeMetadataValue(column Column, raw []byte, null bool) (any, error) {
	bad := func() (any, error) {
		return nil, protocolErrorf("", "invalid chunk metadata value for %s", column.Name)
	}
	if null {
		if !column.Null {
			return bad()
		}
		return nil, nil
	}
	if column.Type.Kind == ColumnUnknown {
		return bytes.Clone(raw), nil
	}
	if err := column.Type.validate(); err != nil {
		return bad()
	}
	if width, fixed := column.Type.fixedWidth(); fixed {
		if !wire.ValidArrayPadding(raw, uint64(width)) {
			return bad()
		}
		return readFixed(column.Type, raw, 0, width), nil
	}
	if len(raw) > column.Type.Size || (column.Type.Kind == ColumnText && !utf8.Valid(raw)) {
		return bad()
	}
	if column.Type.Kind == ColumnText {
		return string(raw), nil
	}
	return append([]byte{}, raw...), nil
}

// Decode the checked section contract for every active dimension.
func decodeSectionedChunk(schema *Schema, data []byte, columns ...string) (*Chunk, error) {
	return decodeChunkForm(schema, data, false, columns)
}

// decodeChunkForm decodes a form; only a downsampled read (scaled) takes
// section 7, whose samples replace the blocks.
func decodeChunkForm(schema *Schema, data []byte, scaled bool, columns []string) (*Chunk, error) {
	count, depth, err := sectionedGeometry(schema)
	if err != nil {
		return nil, err
	}
	form, err := parseSectionedForm(data, math.MaxUint32, false)
	if err != nil {
		return nil, err
	}
	bad := func(what string) (*Chunk, error) {
		return nil, protocolErrorf("", "chunk form of table %s: %s", schema.Table, what)
	}
	scale, reduction, err := formScale(form, schema, depth)
	if err != nil {
		return nil, err
	}
	if (scale != 0) != scaled {
		return bad("scale section differs from the request")
	}
	width, height := schema.ChunkWidth, schema.ChunkHeight
	if scale != 0 {
		width, height = width/scale, height/scale
		if schema.Dims == 3 {
			depth /= scale
		}
		count = width * height * depth
	}
	if form.header.schema != schema.Version {
		return bad("schema version mismatch")
	}
	if form.header.flags&chunkFormProjected != 0 && len(columns) == 0 {
		return bad("projection flag mismatch")
	}
	spans, err := parseFormBlockSpans(form, count)
	if err != nil {
		return nil, err
	}
	if len(form.section(sectionFixed))+len(form.section(sectionValidity)) > 64*1024*1024 {
		return bad("fixed payload exceeds its byte limit")
	}
	indexes, err := formColumns(schema, columns)
	if err != nil {
		return nil, err
	}
	if len(indexes) != 0 && count > maxDecodedChunkCells/len(indexes) {
		return bad("decoded chunk exceeds 4194304 column values; select fewer columns or read the raw form")
	}
	if form.header.flags&chunkFormProjected == 0 && len(columns) != 0 {
		if len(indexes) != len(schema.Columns) {
			return bad("full form read as a partial projection")
		}
		for i, index := range indexes {
			if index != i {
				return bad("full form read in another column order")
			}
		}
	}
	byID := make(map[uint32]formBlockSpan, len(spans))
	for _, span := range spans {
		byID[span.id] = span
	}
	seen := make(map[uint32]bool, len(indexes))
	names := make(map[string]bool, len(indexes))
	variables := make(map[uint32]Column)
	consumed := 0
	for _, index := range indexes {
		column := schema.Columns[index]
		if column.ID == 0 || seen[column.ID] || names[column.Name] {
			return bad("column IDs and names must be unique")
		}
		seen[column.ID] = true
		names[column.Name] = true
		span, described := byID[column.ID]
		width, fixed := column.Type.fixedWidth()
		if column.Type.Kind == ColumnUnknown {
			fixed = described
		} else if err := column.Type.validate(); err != nil {
			return bad("invalid schema column type")
		}
		if fixed {
			if !described || (column.Type.Kind != ColumnUnknown && span.width != width) || (len(span.validity) != 0) != column.Null {
				return bad("fixed descriptor differs from schema")
			}
			if consumed >= len(spans) || spans[consumed].id != column.ID {
				return bad("fixed descriptor order differs from projection")
			}
			consumed++
		} else {
			if described {
				return bad("variable column has a fixed descriptor")
			}
			variables[column.ID] = column
		}
	}
	if consumed != len(spans) {
		return bad("unexpected fixed descriptors")
	}
	metadata, err := parseFormChunkColumns(form)
	if err != nil {
		return nil, err
	}
	if len(metadata) != len(schema.ChunkColumns) {
		return bad("chunk metadata differs from schema")
	}
	vars := form.section(sectionVariable)
	if len(vars) > maxSectionedVariableBytes {
		return bad("variable data exceeds its hard byte limit")
	}
	chunk := &Chunk{Version: form.header.version, SchemaVersion: form.header.schema, CommitTimeMS: form.header.commitTime,
		Projected: form.header.flags&chunkFormProjected != 0, Private: form.header.flags&chunkFormPrivate != 0,
		Width: width, Height: height, Depth: depth, Scale: scale, Reduction: reduction,
		Present: make([]bool, count), Columns: make(map[string][]any, len(indexes))}
	presence := form.section(sectionPresence)
	for i := range count {
		chunk.Present[i] = wire.BitAt(presence, i)
	}
	for _, index := range indexes {
		column := schema.Columns[index]
		values := make([]any, count)
		chunk.Columns[column.Name] = values
		span, fixed := byID[column.ID]
		for i := range count {
			if !chunk.Present[i] {
				continue
			}
			if !fixed {
				if !column.Null {
					values[i] = emptyValue(column.Type)
				}
				continue
			}
			if column.Null && !wire.BitAt(span.validity, i) {
				continue
			}
			if column.Type.Kind == ColumnUnknown {
				values[i] = packedFormValue(span, i)
			} else {
				values[i] = readFixed(column.Type, span.values, i*span.width, span.width)
			}
		}
	}
	varBytes := uint64(len(vars))
	var lastID, lastBlock uint32
	first := true
	for offset := 0; offset < len(vars); {
		if len(vars)-offset < 12 {
			return bad("truncated variable entry")
		}
		id, block, length := binary.LittleEndian.Uint32(vars[offset:]), binary.LittleEndian.Uint32(vars[offset+4:]), uint64(binary.LittleEndian.Uint32(vars[offset+8:]))
		offset += 12
		if length > uint64(len(vars)-offset) {
			return bad("truncated variable value")
		}
		column, ok := variables[id]
		if !ok || int64(block) >= int64(count) || !chunk.Present[int(block)] || (!first && (id < lastID || (id == lastID && block <= lastBlock))) {
			return bad("unordered, unknown or absent variable entry")
		}
		value := vars[offset : offset+int(length)]
		offset += int(length)
		if (length == 0 && !column.Null) || (column.Type.Kind != ColumnUnknown && length > uint64(column.Type.Size)) || (column.Type.Kind == ColumnText && !utf8.Valid(value)) {
			return bad("invalid variable value")
		}
		if column.Type.Kind == ColumnText {
			chunk.Columns[column.Name][int(block)] = string(value)
		} else {
			chunk.Columns[column.Name][int(block)] = append([]byte{}, value...)
		}
		lastID, lastBlock, first = id, block, false
	}
	if len(metadata) != 0 {
		chunk.Metadata = make(Record, len(metadata))
	}
	metaSchema := make(map[uint32]Column, len(schema.ChunkColumns))
	metaNames := make(map[string]bool, len(schema.ChunkColumns))
	for _, column := range schema.ChunkColumns {
		if column.ID == 0 {
			return bad("invalid chunk metadata ID")
		}
		if _, duplicate := metaSchema[column.ID]; duplicate || metaNames[column.Name] {
			return bad("duplicate chunk metadata ID or name")
		}
		metaSchema[column.ID] = column
		metaNames[column.Name] = true
	}
	for _, entry := range metadata {
		column, ok := metaSchema[entry.id]
		if !ok {
			return bad("unknown chunk metadata ID")
		}
		value, err := decodeMetadataValue(column, entry.value, entry.null)
		if err != nil {
			return nil, err
		}
		chunk.Metadata[column.Name] = value
		if _, fixed := column.Type.fixedWidth(); !fixed && column.Type.Kind != ColumnUnknown && !entry.null && (column.Null || len(entry.value) != 0) {
			varBytes += 12 + uint64(len(entry.value))
		}
	}
	// A lowered table quota does not invalidate already stored values.
	if varBytes > maxSectionedVariableBytes {
		return bad("combined variable data exceeds its hard byte limit")
	}
	for _, section := range form.sections {
		// Section 7 is known: Scale and Reduction hold it.
		if (section.kind < sectionPresence || section.kind > sectionBlockSpans) && section.kind != sectionScale {
			if chunk.UnknownSections == nil {
				chunk.UnknownSections = make(map[uint16][]byte)
			}
			chunk.UnknownSections[section.kind] = bytes.Clone(section.body)
		}
	}
	return chunk, nil
}

func normalizedFormValue(column Column, raw any) (any, error) {
	if raw == nil && !column.Null {
		if column.Required && column.Default == nil && !column.DefaultCommitTime {
			return nil, requestErrorf("SET CHUNK", "column %s is REQUIRED", column.Name)
		}
		raw = column.Default
		if raw == nil {
			raw = zeroValue(column.Type)
		}
	}
	return normalize(column.Name, column.Type, raw)
}

func encodeMetadataRow(schema *Schema, metadata Record, variableBudget uint64) ([]byte, uint64, error) {
	if len(schema.ChunkColumns) == 0 {
		if len(metadata) != 0 {
			return nil, 0, requestErrorf("SET CHUNK", "table has no chunk columns")
		}
		return nil, 0, nil
	}
	byName := make(map[string]Column, len(schema.ChunkColumns))
	columns := slices.Clone(schema.ChunkColumns)
	slices.SortFunc(columns, func(a, b Column) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	for i, column := range columns {
		if column.ID == 0 || (i != 0 && columns[i-1].ID == column.ID) {
			return nil, 0, requestErrorf("SET CHUNK", "invalid chunk metadata ID")
		}
		if _, duplicate := byName[column.Name]; duplicate {
			return nil, 0, requestErrorf("SET CHUNK", "duplicate chunk metadata name")
		}
		if column.Type.Kind == ColumnUnknown {
			return nil, 0, requestErrorf("SET CHUNK", "cannot write unknown metadata type %s", column.Type.RawType)
		}
		if err := column.Type.validate(); err != nil {
			return nil, 0, err
		}
		byName[column.Name] = column
	}
	for name := range metadata {
		if _, ok := byName[name]; !ok {
			return nil, 0, requestErrorf("SET CHUNK", "unknown chunk column %s", name)
		}
	}
	body := make([]byte, 4+16*len(columns))
	binary.LittleEndian.PutUint32(body, uint32(len(columns)))
	var variableBytes uint64
	for i, column := range columns {
		rawValue, supplied := metadata[column.Name]
		if !supplied {
			rawValue = column.Default
			if rawValue == nil {
				if column.Required {
					return nil, 0, requestErrorf("SET CHUNK", "chunk column %s is REQUIRED", column.Name)
				}
				if !column.Null {
					rawValue = zeroValue(column.Type)
				}
			}
		}
		if rawValue == nil && !column.Null {
			return nil, 0, requestErrorf("SET CHUNK", "chunk column %s cannot be NULL", column.Name)
		}
		value, err := normalize(column.Name, column.Type, rawValue)
		if err != nil {
			return nil, 0, err
		}
		var raw []byte
		if value != nil {
			if width, fixed := column.Type.fixedWidth(); fixed {
				raw = make([]byte, (width+7)/8)
				writeFixed(column.Type, raw, 0, width, value)
			} else {
				raw = encodeNormalized(value)
				if column.Null || len(raw) != 0 {
					variableBytes += 12 + uint64(len(raw))
					if variableBytes > variableBudget {
						return nil, 0, requestErrorf("SET CHUNK", "combined variable data exceeds table byte limit")
					}
				}
			}
		}
		if uint64(len(raw)) > math.MaxUint32-uint64(len(body)) {
			return nil, 0, requestErrorf("SET CHUNK", "chunk metadata exceeds wire limit")
		}
		entry := body[4+16*i:]
		binary.LittleEndian.PutUint32(entry, column.ID)
		if value == nil {
			binary.LittleEndian.PutUint16(entry[4:], 1)
		}
		binary.LittleEndian.PutUint32(entry[8:], uint32(len(body)))
		binary.LittleEndian.PutUint32(entry[12:], uint32(len(raw)))
		body = append(body, raw...)
	}
	return body, variableBytes, nil
}

func encodeSectionedChunk(schema *Schema, chunk *Chunk, columns ...string) ([]byte, error) {
	return encodeSectionedChunkForm(schema, chunk, true, columns)
}

// A SET ... COLUMNS form preserves the stored metadata row, even when every
// block column is selected or the metadata schema contains required fields.
func encodeSectionedBlockMutation(schema *Schema, chunk *Chunk, columns ...string) ([]byte, error) {
	if len(columns) == 0 {
		return nil, requestErrorf("SET CHUNK", "a block-only mutation needs columns")
	}
	return encodeSectionedChunkForm(schema, chunk, false, columns)
}

func encodeSectionedChunkForm(schema *Schema, chunk *Chunk, includeMetadata bool, columns []string) ([]byte, error) {
	count, depth, err := sectionedGeometry(schema)
	if err != nil {
		return nil, err
	}
	bad := func(what string) ([]byte, error) { return nil, requestErrorf("SET CHUNK", "chunk form: %s", what) }
	variableLimit := uint64(maxSectionedVariableBytes)
	if schema.Options.VarMaxChunkBytes != 0 && schema.Options.VarMaxChunkBytes < variableLimit {
		variableLimit = schema.Options.VarMaxChunkBytes
	}
	if chunk == nil {
		return bad("nil chunk")
	}
	if chunk.Scale != 0 {
		return bad("a downsampled chunk cannot be written")
	}
	chunkDepth := chunk.Depth
	if chunkDepth == 0 && schema.Dims != 3 {
		chunkDepth = 1
	}
	if chunk.Width != schema.ChunkWidth || chunk.Height != schema.ChunkHeight || chunkDepth != depth || len(chunk.Present) != count {
		return bad("geometry differs from schema")
	}
	if len(chunk.UnknownSections) != 0 {
		return bad("unknown_form_section")
	}
	indexes, err := formColumns(schema, columns)
	if err != nil {
		return nil, err
	}
	for name := range chunk.Columns {
		if schema.columnIndex(name) < 0 {
			return bad("unknown block column")
		}
	}
	seenIDs := make(map[uint32]bool, len(indexes))
	seenNames := make(map[string]bool, len(indexes))
	var fixedBytes uint64
	fixedCount := 0
	for _, index := range indexes {
		column := schema.Columns[index]
		if column.ID == 0 || seenIDs[column.ID] || seenNames[column.Name] {
			return bad("duplicate block column")
		}
		seenIDs[column.ID], seenNames[column.Name] = true, true
		if column.Type.Kind == ColumnUnknown {
			return bad("cannot write unknown column type")
		}
		if err := column.Type.validate(); err != nil {
			return nil, err
		}
		if values, ok := chunk.Columns[column.Name]; !ok || len(values) != count {
			return bad("missing block column values")
		}
		if width, fixed := column.Type.fixedWidth(); fixed {
			fixedBytes += (uint64(count)*uint64(width) + 7) / 8
			if column.Null {
				fixedBytes += uint64((count + 7) / 8)
			}
			fixedCount++
		}
	}
	if fixedBytes > 64*1024*1024 {
		return bad("fixed payload exceeds its byte limit")
	}
	presence := make([]byte, (count+7)/8)
	for i, present := range chunk.Present {
		if present {
			presence[i/8] |= 1 << (i % 8)
		}
	}
	spans := make([]byte, 4+24*fixedCount)
	binary.LittleEndian.PutUint32(spans, uint32(fixedCount))
	var fixedValues, validity []byte
	type varEntry struct {
		id    uint32
		block int
		value []byte
	}
	var variables []varEntry
	var variableBytes uint64
	spanIndex := 0
	for _, index := range indexes {
		column := schema.Columns[index]
		width, fixed := column.Type.fixedWidth()
		var values, nulls []byte
		if fixed {
			values = make([]byte, (count*width+7)/8)
			if column.Null {
				nulls = make([]byte, len(presence))
			}
		}
		for block, raw := range chunk.Columns[column.Name] {
			if !chunk.Present[block] {
				continue
			}
			value, err := normalizedFormValue(column, raw)
			if err != nil {
				return nil, err
			}
			if value == nil {
				continue
			}
			if fixed {
				writeFixed(column.Type, values, block*width, width, value)
				if column.Null {
					nulls[block/8] |= 1 << (block % 8)
				}
			} else {
				encoded := encodeNormalized(value)
				if len(encoded) == 0 && !column.Null {
					continue
				}
				variableBytes += 12 + uint64(len(encoded))
				if variableBytes > variableLimit {
					return bad("variable data exceeds table byte limit")
				}
				variables = append(variables, varEntry{column.ID, block, encoded})
			}
		}
		if fixed {
			entry := spans[4+24*spanIndex:]
			for j, value := range []uint32{column.ID, uint32(width), uint32(len(fixedValues)), uint32(len(values)), 0, uint32(len(nulls))} {
				binary.LittleEndian.PutUint32(entry[4*j:], value)
			}
			if column.Null {
				binary.LittleEndian.PutUint32(entry[16:], uint32(len(validity)))
			}
			fixedValues = append(fixedValues, values...)
			validity = append(validity, nulls...)
			spanIndex++
		}
	}
	slices.SortFunc(variables, func(a, b varEntry) int {
		if a.id < b.id {
			return -1
		}
		if a.id > b.id {
			return 1
		}
		return a.block - b.block
	})
	var vars []byte
	for _, entry := range variables {
		vars = binary.LittleEndian.AppendUint32(vars, entry.id)
		vars = binary.LittleEndian.AppendUint32(vars, uint32(entry.block))
		vars = binary.LittleEndian.AppendUint32(vars, uint32(len(entry.value)))
		vars = append(vars, entry.value...)
	}
	var metadata []byte
	if includeMetadata {
		var metadataBytes uint64
		metadata, metadataBytes, err = encodeMetadataRow(schema, chunk.Metadata, variableLimit-variableBytes)
		if err != nil {
			return nil, err
		}
		variableBytes += metadataBytes
	}
	if variableBytes > variableLimit {
		return bad("combined variable data exceeds table byte limit")
	}
	header := chunkFormHeader{version: chunk.Version, schema: schema.Version, commitTime: chunk.CommitTimeMS}
	if len(columns) != 0 {
		header.flags |= chunkFormProjected
	}
	if chunk.Private {
		header.flags |= chunkFormPrivate
	}
	sections := []chunkFormSection{{sectionPresence, presence}}
	if len(fixedValues) != 0 {
		sections = append(sections, chunkFormSection{sectionFixed, fixedValues})
	}
	if len(validity) != 0 {
		sections = append(sections, chunkFormSection{sectionValidity, validity})
	}
	if len(vars) != 0 {
		sections = append(sections, chunkFormSection{sectionVariable, vars})
	}
	if metadata != nil {
		sections = append(sections, chunkFormSection{sectionChunkColumns, metadata})
	}
	sections = append(sections, chunkFormSection{sectionBlockSpans, spans})
	return serializeSectionedForm(sectionedForm{header, sections}, math.MaxUint32)
}
