// Package chunkform validates and serializes the chunk-form section envelope.
package chunkform

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/chunkdb/chunkdb-go/v2/internal/wire"
)

const (
	HeaderBytes                = 36
	DirectoryEntryBytes        = 12
	Projected           uint16 = 1
	Private             uint16 = 2
	Presence            uint16 = 1
	Fixed               uint16 = 2
	Validity            uint16 = 3
	Variable            uint16 = 4
	ChunkColumns        uint16 = 5
	BlockSpans          uint16 = 6
	Scale               uint16 = 7
)

type Header struct {
	Flags                       uint16
	Version, Schema, CommitTime uint64
}

type Section struct {
	Kind uint16
	Body []byte
}

type Form struct {
	Header   Header
	Sections []Section
}

func (f Form) Section(kind uint16) []byte {
	for _, section := range f.Sections {
		if section.Kind == kind {
			return section.Body
		}
	}
	return nil
}

func validFormHeader(header Header) bool {
	return header.Schema != 0 && header.Flags & ^uint16(Projected|Private) == 0 &&
		(header.Flags&Private == 0 || (header.Version == 0 && header.CommitTime == 0))
}

// Validate the complete directory before exposing any section slices.
// Read paths retain unknown sections; mutation paths cannot republish them.
func Parse(data []byte, limit uint64, mutation bool) (Form, error) {
	bad := func(what string) (Form, error) {
		return Form{}, fmt.Errorf("chunk form: %s", what)
	}
	if uint64(len(data)) > min(limit, uint64(math.MaxUint32)) || len(data) < HeaderBytes {
		return bad("truncated header or byte limit exceeded")
	}
	if !bytes.Equal(data[:4], []byte("CKCF")) || binary.LittleEndian.Uint16(data[4:]) != 1 {
		return bad("unsupported header")
	}
	header := Header{binary.LittleEndian.Uint16(data[6:]), binary.LittleEndian.Uint64(data[8:]),
		binary.LittleEndian.Uint64(data[16:]), binary.LittleEndian.Uint64(data[24:])}
	if !validFormHeader(header) || binary.LittleEndian.Uint16(data[34:]) != 0 {
		return bad("invalid flags, schema or private identity")
	}
	count := int(binary.LittleEndian.Uint16(data[32:]))
	next := HeaderBytes + count*DirectoryEntryBytes
	if count > 64 || next > len(data) {
		return bad("invalid section count or truncated directory")
	}
	var previous uint16
	var presence, spans bool
	for i := range count {
		entry := data[HeaderBytes+i*DirectoryEntryBytes:]
		kind := binary.LittleEndian.Uint16(entry)
		offset, length := uint64(binary.LittleEndian.Uint32(entry[4:])), uint64(binary.LittleEndian.Uint32(entry[8:]))
		if (i != 0 && kind <= previous) || binary.LittleEndian.Uint16(entry[2:]) != 0 {
			return bad("unordered kinds or section flags")
		}
		if offset != uint64(next) || length > uint64(len(data)-next) {
			return bad("invalid section bounds")
		}
		if mutation && (kind < Presence || kind > BlockSpans) {
			return bad("unknown_form_section")
		}
		presence = presence || kind == Presence
		spans = spans || kind == BlockSpans
		previous = kind
		next += int(length)
	}
	if next != len(data) || !presence || !spans {
		return bad("missing required sections or trailing bytes")
	}
	form := Form{Header: header, Sections: make([]Section, 0, count)}
	for i := range count {
		entry := data[HeaderBytes+i*DirectoryEntryBytes:]
		offset, length := int(binary.LittleEndian.Uint32(entry[4:])), int(binary.LittleEndian.Uint32(entry[8:]))
		form.Sections = append(form.Sections, Section{binary.LittleEndian.Uint16(entry), data[offset : offset+length]})
	}
	return form, nil
}

func Serialize(form Form, limit uint64) ([]byte, error) {
	bad := func(what string) ([]byte, error) { return nil, fmt.Errorf("chunk form: %s", what) }
	if !validFormHeader(form.Header) || len(form.Sections) > 64 {
		return bad("invalid header or section count")
	}
	total := uint64(HeaderBytes + len(form.Sections)*DirectoryEntryBytes)
	limit = min(limit, uint64(math.MaxUint32), uint64(math.MaxInt))
	if total > limit {
		return bad("byte limit exceeded")
	}
	var previous uint16
	var presence, spans bool
	for i, section := range form.Sections {
		if (i != 0 && section.Kind <= previous) || section.Kind < Presence || section.Kind > BlockSpans {
			return bad("invalid or unknown section kind")
		}
		if uint64(len(section.Body)) > limit-total {
			return bad("byte limit exceeded")
		}
		total += uint64(len(section.Body))
		presence = presence || section.Kind == Presence
		spans = spans || section.Kind == BlockSpans
		previous = section.Kind
	}
	if !presence || !spans {
		return bad("missing required sections")
	}
	data := make([]byte, HeaderBytes, int(total))
	copy(data, "CKCF")
	binary.LittleEndian.PutUint16(data[4:], 1)
	binary.LittleEndian.PutUint16(data[6:], form.Header.Flags)
	binary.LittleEndian.PutUint64(data[8:], form.Header.Version)
	binary.LittleEndian.PutUint64(data[16:], form.Header.Schema)
	binary.LittleEndian.PutUint64(data[24:], form.Header.CommitTime)
	binary.LittleEndian.PutUint16(data[32:], uint16(len(form.Sections)))
	offset := HeaderBytes + len(form.Sections)*DirectoryEntryBytes
	for _, section := range form.Sections {
		data = binary.LittleEndian.AppendUint16(data, section.Kind)
		data = binary.LittleEndian.AppendUint16(data, 0)
		data = binary.LittleEndian.AppendUint32(data, uint32(offset))
		data = binary.LittleEndian.AppendUint32(data, uint32(len(section.Body)))
		offset += len(section.Body)
	}
	for _, section := range form.Sections {
		data = append(data, section.Body...)
	}
	return data, nil
}

type BlockSpan struct {
	ID               uint32
	Width            int
	Values, Validity []byte
}

func ParseBlockSpans(form Form, blocks int) ([]BlockSpan, error) {
	bad := func(what string) ([]BlockSpan, error) { return nil, fmt.Errorf("chunk form: %s", what) }
	if blocks <= 0 || blocks > 1048576 || !wire.ValidArrayPadding(form.Section(Presence), uint64(blocks)) {
		return bad("invalid presence")
	}
	directory := form.Section(BlockSpans)
	if len(directory) < 4 {
		return bad("truncated block descriptors")
	}
	count := uint64(binary.LittleEndian.Uint32(directory))
	if count > 1024 || uint64(len(directory)) != 4+24*count {
		return bad("invalid descriptor count or length")
	}
	values, validity := form.Section(Fixed), form.Section(Validity)
	type span struct{ offset, length int }
	var valueSpans, validitySpans []span
	columns := make([]BlockSpan, 0, int(count))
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
		columns = append(columns, BlockSpan{id, int(width), v, n})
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

type ChunkColumn struct {
	ID    uint32
	Null  bool
	Value []byte
}

func ParseChunkColumns(form Form) ([]ChunkColumn, error) {
	bad := func(what string) ([]ChunkColumn, error) { return nil, fmt.Errorf("chunk form: %s", what) }
	body := form.Section(ChunkColumns)
	if body == nil {
		for _, section := range form.Sections {
			if section.Kind == ChunkColumns {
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
	columns := make([]ChunkColumn, 0, int(count))
	var previous uint32
	for i := range int(count) {
		entry := body[4+16*i:]
		id, flags := binary.LittleEndian.Uint32(entry), binary.LittleEndian.Uint16(entry[4:])
		offset, length := uint64(binary.LittleEndian.Uint32(entry[8:])), uint64(binary.LittleEndian.Uint32(entry[12:]))
		if id <= previous || flags > 1 || binary.LittleEndian.Uint16(entry[6:]) != 0 || offset != next || length > uint64(len(body))-next || (flags == 1 && length != 0) {
			return bad("invalid chunk column descriptor")
		}
		columns = append(columns, ChunkColumn{id, flags == 1, body[int(offset):int(offset+length)]})
		previous, next = id, next+length
	}
	if next != uint64(len(body)) {
		return bad("trailing chunk column bytes")
	}
	return columns, nil
}

// ParseScale decodes the scale section's fixed-width fields.
func ParseScale(body []byte) (uint32, uint16, error) {
	if len(body) != 8 || binary.LittleEndian.Uint16(body[6:]) != 0 {
		return 0, 0, fmt.Errorf("invalid scale section")
	}
	return binary.LittleEndian.Uint32(body), binary.LittleEndian.Uint16(body[4:]), nil
}
