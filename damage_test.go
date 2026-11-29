package chunkdb

import (
	"errors"
	"net"
	"reflect"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestCheckTableAndSkipDamagedWire(t *testing.T) {
	const file, code, detail = "C_1_0.chk", "chunk_image_invalid", "chunk file header checksum mismatch"
	damage := []string{"chunk", testfixture.RespArray(testfixture.RespInt(1), testfixture.RespInt(0)),
		"file", testfixture.RespBulk(file), "code", testfixture.RespBulk(code), "detail", testfixture.RespBulk(detail)}
	check := testfixture.RespMap("chunks", testfixture.RespInt(2), "damaged", testfixture.RespArray(testfixture.RespMap(damage...)))
	backupFields := []string{"tables", testfixture.RespInt(1), "files", testfixture.RespInt(3), "bytes", testfixture.RespInt(42),
		"cuts", testfixture.RespArray(testfixture.RespMap(
			"table", testfixture.RespBulk("world"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(9)))}
	backup := testfixture.RespMap(append(backupFields, "skipped", testfixture.RespArray(
		testfixture.RespMap(append([]string{"table", testfixture.RespBulk("world")}, damage...)...)))...)
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		switch line {
		case "CHECK TABLE world AREA 0 0 TO 1 0":
			writeRaw(conn, check)
		case "CHECK TABLE space CHUNK -1 2 3":
			writeRaw(conn, testfixture.RespMap("chunks", testfixture.RespInt(0), "damaged", testfixture.RespArray()))
		case "BACKUP TO 'partial''copy' SKIP DAMAGED":
			writeRaw(conn, backup)
		case "BACKUP TO 'plain'", "BACKUP TO 'missing' SKIP DAMAGED":
			writeRaw(conn, testfixture.RespMap(backupFields...))
		default:
			writeServerError(conn, "ERR SYNTAX unexpected statement")
		}
	}))
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	found, err := c.CheckTable(ctx, "world", ChunkSelector{Area: &Area{CX1: 1}})
	want := ChunkDamage{Chunk: []int64{1, 0}, File: file, Code: code, Detail: detail}
	if err != nil || found.Chunks != 2 || !reflect.DeepEqual(found.Damaged, []ChunkDamage{want}) {
		t.Fatal(found, err)
	}
	found, err = c.CheckTable(ctx, "space", ChunkSelector{Chunk3D: &ChunkCoord3D{CX: -1, CY: 2, CZ: 3}})
	if err != nil || found.Chunks != 0 || len(found.Damaged) != 0 {
		t.Fatal(found, err)
	}
	if _, err := c.CheckTable(ctx, "world", ChunkSelector{Blocks: &BlockRange{}}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	out, err := c.BackupWithOptions(ctx, "partial'copy", BackupOptions{SkipDamaged: true})
	if err != nil || out.Files != 3 || len(out.Cuts) != 1 || out.Cuts[0].Position.Revision != 9 ||
		!reflect.DeepEqual(out.Skipped, []SkippedChunk{{Table: "world", ChunkDamage: want}}) {
		t.Fatal(out, err)
	}
	if out, err := c.Backup(ctx, "plain"); err != nil || out.Skipped != nil {
		t.Fatal(out, err)
	}
	if _, err := c.BackupWithOptions(ctx, "missing", BackupOptions{SkipDamaged: true}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}
