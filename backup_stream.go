package chunkdb

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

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
	if waiter := cn.popPending(); waiter != nil {
		waiter.ch <- result{reply: Reply{Kind: ReplySimple, Text: backupStreamCommand}}
	}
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
