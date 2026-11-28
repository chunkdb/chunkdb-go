package chunkdb

import (
	"errors"
	"net"
	"slices"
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
	for _, tc := range []struct {
		statement string
		forgotten []string
	}{
		{"ALTER TABLE world RENAME TO land;", []string{"world", "land"}},
		{"SWAP TABLES world,land", []string{"world", "land"}},
		{"RESTORE TABLE world FROM 'backup AS unused''; path' AS land;", []string{"land"}},
		{"RESTORE TABLE world FROM 'backup AS land'", []string{"world"}},
		{"RECOVER TABLE world", []string{"world"}},
		{"MIGRATE 'two_steps' GRANT WRITE ON world TO bob; ALTER TABLE world ADD COLUMN name text(64) DEFAULT 'a; DROP TABLE unused'", []string{"world"}},
	} {
		t.Run(tc.statement, func(t *testing.T) {
			server := newFakeServer(t, withHello(func(s *fakeServer, conn net.Conn, statement string) {
				if statement == tc.statement {
					writeSimple(conn, "OK")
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
