//go:build darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
)

func TestExclusiveJournal(t *testing.T) {
	if path := os.Getenv("CHUNKDB_TEST_LOCKED_JOURNAL"); path != "" {
		file, _, err := openJournal(path)
		if file != nil {
			file.Close()
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			t.Fatalf("second collector: %v", err)
		}
		return
	}
	path := filepath.Join(t.TempDir(), "journal")
	file, _, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	// The owner is at EOF. A competing process must fail before scanning
	// or repairing even an apparent partial line.
	line, err := json.Marshal(header{Kind: "change", Epoch: "epoch", Revision: 10})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(line); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	contend := func() {
		t.Helper()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestExclusiveJournal$")
		cmd.Env = append(os.Environ(), "CHUNKDB_TEST_LOCKED_JOURNAL="+path)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("second process: %v, %s", err, out)
		}
	}
	contend()
	if _, err := file.WriteString("\n"); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	contend()
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, append(line, '\n')) {
		t.Fatal(string(got), err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, saved, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if saved.change == nil || saved.change.Revision != 10 {
		t.Fatal(saved)
	}
}

func TestJournalMetadataSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	file, _, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	schema := schemaLine(&chunkdb.SchemaEvent{
		Position: chunkdb.Position{Epoch: "epoch"}, Version: 3, Dims: 3,
		Columns:      []chunkdb.Column{{Name: "v", Type: chunkdb.TypeUint(8)}},
		ChunkColumns: []chunkdb.Column{{Name: "owner", Type: chunkdb.TypeText(8), Null: true}},
	})
	if err := appendLine(file, schema); err != nil {
		t.Fatal(err)
	}
	tags := [][]byte{nil, {}, {0, 255, 1}}
	z := int64(-2)
	for i, tag := range tags {
		event := &chunkdb.ChangeEvent{
			Position: chunkdb.Position{Epoch: "epoch", Revision: uint64(i + 1)}, SchemaVersion: 3, Tag: tag,
			Messages:     []chunkdb.Message{{Channel: "orders", Payload: []byte{255, 0, 1}}, {Channel: "empty", Payload: []byte{}}},
			ChunkChanges: []chunkdb.ChunkChange{{CX: 3, CY: 4, CZ: &z, After: chunkdb.Record{"owner": "alice"}}},
		}
		if err := appendLine(file, changeLine(event)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := file.WriteString("{"); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, saved, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if saved.change == nil || saved.change.Revision != 3 || saved.schema != 3 {
		t.Fatal(saved)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(data, []byte("\n"))
	var desc schemaEntry
	if len(lines) != 5 || len(lines[4]) != 0 || json.Unmarshal(lines[0], &desc) != nil || desc.Dims != 3 ||
		len(desc.ChunkColumns) != 1 || desc.ChunkColumns[0].Name != "owner" || !desc.ChunkColumns[0].Null {
		t.Fatal(string(data))
	}
	for i, tag := range tags {
		var entry changeEntry
		if err := json.Unmarshal(lines[i+1], &entry); err != nil || !reflect.DeepEqual(entry.Tag, tag) ||
			!reflect.DeepEqual(entry.Messages, []message{{"orders", []byte{255, 0, 1}}, {"empty", []byte{}}}) ||
			len(entry.Chunks) != 1 || entry.Chunks[0].CZ == nil || *entry.Chunks[0].CZ != z || entry.Chunks[0].After["owner"] != "alice" {
			t.Fatalf("change %d: %+v, %v", i, entry, err)
		}
	}
}
