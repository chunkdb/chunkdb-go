package chunkdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"net"
	"testing"
	"time"
)

func backupStreamFixture() ([]byte, int) {
	// One table and two files, encoded as the CKST v1 wire container.
	le := binary.LittleEndian
	container := append([]byte("CKST\x01\x00\x00\x00"), make([]byte, 8)...)
	container = le.AppendUint32(container, 1)
	container = le.AppendUint32(container, 2)
	table := le.AppendUint32(nil, 5)
	table = append(table, "world"...)
	table = append(table, []byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2}...)
	table = le.AppendUint64(table, 27)
	container = append(container, table...)
	digest := crc32.ChecksumIEEE(container)
	firstData := 0
	for _, file := range []struct{ name, contents string }{
		{"chunkdb.manifest", "root\x00\r\n"},
		{"tables/world/table.manifest", "table"},
	} {
		descriptor := le.AppendUint32(nil, uint32(len(file.name)))
		descriptor = append(descriptor, file.name...)
		descriptor = le.AppendUint64(descriptor, uint64(len(file.contents)))
		descriptor = le.AppendUint32(descriptor, crc32.ChecksumIEEE([]byte(file.contents)))
		container = append(container, descriptor...)
		if firstData == 0 {
			firstData = len(container)
		}
		container = append(container, file.contents...)
		digest = crc32.Update(digest, crc32.IEEETable, descriptor)
	}
	container = append(container, "CKBE"...)
	return le.AppendUint32(container, digest), firstData
}

func TestBackupStreamValidatesBeforeWriting(t *testing.T) {
	container, fileStart := backupStreamFixture()
	badFile, badTrailer := bytes.Clone(container), bytes.Clone(container)
	badFile[fileStart] ^= 1
	badTrailer[len(badTrailer)-1] ^= 1
	frames := func(data []byte) string {
		// Split headers, descriptors and file data across RESP bulks.
		return respBulk(string(data[:7])) + respBulk(string(data[7:25])) + respBulk(string(data[25:]))
	}
	for _, test := range []struct {
		name    string
		wire    string
		success bool
	}{
		{"valid", "+BACKUP STREAM\r\n" + frames(container) + respBulk(""), true},
		{"file checksum", "+BACKUP STREAM\r\n" + frames(badFile) + respBulk(""), false},
		{"trailer checksum", "+BACKUP STREAM\r\n" + frames(badTrailer) + respBulk(""), false},
		{"truncated trailer", "+BACKUP STREAM\r\n" + frames(container[:len(container)-1]) + respBulk(""), false},
		{"trailing payload", "+BACKUP STREAM\r\n" + frames(container) + respBulk("extra") + respBulk(""), false},
		{"missing terminator", "+BACKUP STREAM\r\n" + frames(container), false},
		{"bad terminator", "+BACKUP STREAM\r\n" + frames(container) + "$0\r\nxx", false},
		{"bad trailer frame end", "+BACKUP STREAM\r\n" + frames(container[:len(container)-8]) + "$8\r\n" + string(container[len(container)-8:]) + "xx" + respBulk(""), false},
		{"oversized frame", "+BACKUP STREAM\r\n$65409\r\n", false},
		{"start line", "+BACKUP STREAM\n" + frames(container) + respBulk(""), false},
		{"server refusal", "-ERR PERMISSION_DENIED reason=permission denied\r\n", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
				switch line {
				case backupStreamCommand:
					writeRaw(conn, test.wire)
					_ = conn.Close()
				case "PING":
					writeSimple(conn, "PONG")
				}
			}))
			c := newTestClient(t, server, nil)
			var dst bytes.Buffer
			backup, err := c.BackupStream(t.Context(), &dst)
			if test.success {
				if err != nil || !bytes.Equal(dst.Bytes(), container) || backup.Tables != 1 || backup.Files != 2 || backup.Bytes != 12 ||
					len(backup.Cuts) != 1 || backup.Cuts[0] != (BackupCut{"world", Position{"01000000000000000000000000000002", 27}}) {
					t.Fatal(backup, dst.Len(), err)
				}
			} else if err == nil || dst.Len() != 0 {
				t.Fatal("invalid stream published", dst.Len(), err)
			}
			if test.name == "server refusal" && !IsCode(err, CodePermissionDenied) {
				t.Fatal(err)
			}
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRawBackupStreamRequiresTypedAPI(t *testing.T) {
	server := newFakeServer(t, withHello(genericHandler))
	client := newTestClient(t, server, nil)
	for _, statement := range []string{"BACKUP STREAM", " backup\tstream;", "BACKUP STREAM TABLES world"} {
		if _, err := client.Do(t.Context(), statement); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%q: %v", statement, err)
		}
	}
	if err := client.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := server.commands(); len(got) != 2 || got[1] != "PING" || server.acceptedConns() != 1 {
		t.Fatalf("raw backup reached the server or retired the connection: %v", got)
	}
}

func TestBackupStreamCancellationBeforeTerminator(t *testing.T) {
	container, _ := backupStreamFixture()
	sent := make(chan struct{})
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		if line == backupStreamCommand {
			writeRaw(conn, "+BACKUP STREAM\r\n"+respBulk(string(container)))
			close(sent)
		}
	}))
	c := newTestClient(t, server, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	var dst bytes.Buffer
	go func() {
		_, err := c.BackupStream(ctx, &dst)
		finished <- err
	}()
	select {
	case <-sent:
	case <-time.After(2 * time.Second):
		t.Fatal("backup never started")
	}
	cancel()
	if err := <-finished; !errors.Is(err, ErrTimeout) || dst.Len() != 0 {
		t.Fatal(err, dst.Len())
	}
}
