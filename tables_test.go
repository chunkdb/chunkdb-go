package chunkdb

import (
	"errors"
	"net"
	"slices"
	"sync/atomic"
	"testing"
)

func TestURITable(t *testing.T) {
	for path, want := range map[string]string{"/": "", "": "", "/terrain": "terrain"} {
		got, err := URI{Path: path}.Table()
		if err != nil || got != want {
			t.Fatalf("Table(%q) = %q, %v; want %q", path, got, err, want)
		}
	}
	if _, err := TableFromPath("/a/b"); !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v, want a connection error for a two-segment path", err)
	}
	if _, err := NewClient(Options{URI: "chunk://h:1/a/b"}); err == nil {
		t.Fatal("NewClient accepted a two-segment path")
	}
}

func TestTableStatementTarget(t *testing.T) {
	cases := map[string]string{
		"CREATE TABLE land (id u8) CHUNK 4 x 4":                "land",
		"create table land(id u8) CHUNK 4 x 4":                 "land",
		"ALTER TABLE world DROP COLUMN d":                      "world",
		"DROP TABLE world":                                     "world",
		"DROP TABLE IF EXISTS world":                           "world",
		"drop table if exists world":                           "world",
		"CREATE TABLE IF NOT EXISTS land (id u8) CHUNK 4 x 4":  "land",
		"create table if not exists land(id u8)":               "land",
		"MIGRATE 'm1' DROP TABLE IF EXISTS world":              "world",
		"MIGRATE 'm2' CREATE TABLE IF NOT EXISTS land (id u8)": "land",
		"ALTER TABLE world ADD COLUMN IF NOT EXISTS d u8":      "world",
		"DROP TABLE IF world":                                  "",
		"CREATE TABLE IF EXISTS land (id u8)":                  "",
		"DROP TABLE IF NOT world":                              "",
		"CREATE TABLE IF EXISTS x land (id u8)":                "",
		"DROP TABLE IF EXISTS":                                 "",
		"DESCRIBE world":                                       "",
		"DROP COLUMN x y":                                      "",
	}
	for statement, want := range cases {
		var targets []string
		if want != "" {
			targets = []string{want}
		}
		if got := tableStatementTargets(statement); !slices.Equal(got, targets) {
			t.Fatalf("%q: got %q, want %q", statement, got, targets)
		}
	}
}

func TestDoInvalidatesEveryAffectedTableSchema(t *testing.T) {
	restored := func(table string) string {
		return respMap("table", respBulk(table), "epoch", respBulk(replacementWatchEpoch),
			"parent_epoch", respBulk(watchEpoch), "fork_revision", respInt(10), "files", respInt(2), "bytes", respInt(4096))
	}
	for _, tc := range []struct {
		statement string
		reply     string
		forgotten []string
	}{
		{"ALTER TABLE world RENAME TO land", "+OK\r\n", []string{"world", "land"}},
		{"SWAP TABLES world,land", "+OK\r\n", []string{"world", "land"}},
		{"RESTORE TABLE world FROM 'backup AS unused''; path' AS land", restored("land"), []string{"land"}},
		{"RESTORE TABLE world FROM 'backup AS land'", restored("world"), []string{"world"}},
		{"RECOVER TABLE world", "+OK\r\n", []string{"world"}},
		{"MIGRATE 'two_steps' GRANT WRITE ON world TO bob; ALTER TABLE world ADD COLUMN note text(64) DEFAULT 'a; DROP TABLE unused'", "+applied\r\n", []string{"world"}},
	} {
		t.Run(tc.statement, func(t *testing.T) {
			server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, statement string) {
				if statement == tc.statement {
					writeRaw(conn, tc.reply)
					return
				}
				genericHandler(s, conn, statement)
			}))
			c := newTestClient(t, server, nil)
			tables := []string{"world", "land", "unused"}
			for _, table := range tables {
				if _, err := c.Schema(t.Context(), table); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := c.Do(t.Context(), tc.statement); err != nil {
				t.Fatal(err)
			}
			for _, table := range tables {
				if got, want := c.cachedSchema(table) == nil, slices.Contains(tc.forgotten, table); got != want {
					t.Errorf("schema for %q forgotten = %t, want %t", table, got, want)
				}
			}
		})
	}
}

func TestSwapCannotBeUndoneByALateDescribe(t *testing.T) {
	for _, staleMissing := range []bool{false, true} {
		name := "old schema"
		if staleMissing {
			name = "old NO_TABLE"
		}
		t.Run(name, func(t *testing.T) {
			var swapped atomic.Bool
			server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, command string) {
				switch command {
				case "DESCRIBE world":
					switch {
					case swapped.Load():
						writeRaw(conn, epochDescription(replacementWatchEpoch, 1, "new"))
					case staleMissing:
						writeServerError(conn, "ERR NO_TABLE reason=no_table table does not exist")
					default:
						writeRaw(conn, epochDescription(watchEpoch, 1, "old"))
					}
				case "SWAP TABLES world, land":
					swapped.Store(true)
					writeSimple(conn, "OK")
				}
			}))
			c := newTestClient(t, server, func(opts *Options) { opts.PipelineDepth = 2 })
			ctx := t.Context()
			generation := c.beginSchemaFetch("world")
			reply, err := c.call(ctx, "DESCRIBE world", nil)
			// Let SWAP and a new DESCRIBE finish before publishing the old response.
			if _, swapErr := c.Do(ctx, "SWAP TABLES world, land"); swapErr != nil {
				t.Fatal(swapErr)
			}
			fresh, freshErr := c.Schema(ctx, "world")
			if freshErr != nil || fresh.Epoch != replacementWatchEpoch {
				t.Fatalf("fresh schema: %+v, %v", fresh, freshErr)
			}
			stale, staleErr := c.keepSchema("world", generation, reply, err)
			if staleMissing {
				if !IsCode(staleErr, CodeNoTable) {
					t.Fatal(staleErr)
				}
			} else if staleErr != nil || stale.Epoch != watchEpoch {
				t.Fatalf("old reply: %+v, %v", stale, staleErr)
			}
			if schema := c.cachedSchema("world"); schema == nil || schema.Epoch != replacementWatchEpoch {
				t.Fatalf("late DESCRIBE changed the current cache: %+v", schema)
			}
		})
	}
}
