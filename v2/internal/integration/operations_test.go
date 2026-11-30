package integration_test

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestIntegrationDurabilityAndMetrics(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	client := testclient.Connect(t, server, nil)
	ctx := t.Context()

	if err := client.FlushWAL(ctx); err != nil {
		t.Fatalf("FlushWAL: %v", err)
	}
	metrics, err := client.Metrics(ctx)
	if err != nil {
		t.Fatalf("Metrics: %v", err)
	}
	if !strings.Contains(metrics, "chunkdb_") {
		t.Fatalf("got metrics without any chunkdb_ series:\n%s", metrics)
	}
}

func TestIntegrationTableAdminStatements(t *testing.T) {
	backups, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Args: []string{"--backup-dir", backups}})
	c := testclient.Connect(t, server, nil)
	ctx := t.Context()
	if _, err := c.Migrate(ctx, []chunkdb.Migration{{Name: "admin_first", Statement: "CREATE TABLE first (n u8) CHUNK 2 x 2"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Do(ctx, "CREATE TABLE second (m u8) CHUNK 2 x 2"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetBlock(ctx, "first", 0, 0, chunkdb.Record{"n": 1}); err != nil {
		t.Fatal(err)
	}
	deleted, err := c.DeleteBlock(ctx, "first", 0, 0)
	if err != nil {
		t.Fatal(err)
	}

	stats, err := c.TableStats(ctx, "first")
	if err != nil || stats.Dims != 2 || stats.Revision == nil || *stats.Revision < deleted || !epochPattern.MatchString(stats.Epoch) {
		t.Fatalf("%+v %v", stats, err)
	}
	floor, err := c.CompactTombstones(ctx, "first", deleted+1)
	if err != nil || floor > deleted {
		t.Fatalf("floor %d, %v", floor, err)
	}
	if stats, err = c.TableStats(ctx, "first"); err != nil || stats.Tombstones != 0 || stats.RetainedDeletionFloor != floor {
		t.Fatalf("%+v %v", stats, err)
	}

	migrations, err := c.Migrations(ctx)
	if err != nil || len(migrations) != 1 || migrations[0].Name != "admin_first" || migrations[0].User != integration.Admin || migrations[0].AppliedMS == 0 {
		t.Fatalf("%+v %v", migrations, err)
	}

	backup, err := c.Backup(ctx, "snapshot")
	if err != nil || backup.Tables != 2 || len(backup.Cuts) != 2 || backup.Files == 0 {
		t.Fatalf("%+v %v", backup, err)
	}
	_, err = c.RestoreTable(ctx, "missing", "first", chunkdb.RestoreOptions{As: "first_copy"})
	var missing *chunkdb.Error
	if !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) || !errors.As(err, &missing) || missing.Metadata.Reason != "invalid_argument" {
		t.Fatalf("missing backup: got %v, want INVALID_ARGUMENT reason=invalid_argument", err)
	}
	restored, err := c.RestoreTable(ctx, "snapshot", "first", chunkdb.RestoreOptions{As: "first_copy"})
	if err != nil || restored.Table != "first_copy" || restored.Parent.Epoch != stats.Epoch || restored.Epoch == stats.Epoch {
		t.Fatalf("%+v %v", restored, err)
	}

	if err := c.SwapTables(ctx, "first", "second"); err != nil {
		t.Fatal(err)
	}
	schema, err := c.Describe(ctx, "first")
	if err != nil || len(schema.Columns) != 1 || schema.Columns[0].Name != "m" {
		t.Fatalf("%+v %v", schema, err)
	}
	if err := c.RecoverTable(ctx, "first"); !chunkdb.IsCode(err, "INVALID_ARGUMENT") {
		t.Fatal(err)
	}
	if err := c.ReloadTLS(ctx); !chunkdb.IsCode(err, "INVALID_ARGUMENT") {
		t.Fatal(err)
	}
}

func TestIntegrationMigrationUnitAtomicity(t *testing.T) {
	c := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{}), nil)
	ctx := t.Context()
	createTable(t, c, "upgrades", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	add := "ALTER TABLE upgrades ADD COLUMN staged u8"
	if _, err := c.MigrateUnit(ctx, "refused", add, "ALTER TABLE upgrades ADD COLUMN n u8"); err == nil {
		t.Fatal("duplicate column migration succeeded")
	}
	schema, err := c.Describe(ctx, "upgrades")
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := schema.Column("staged"); exists {
		t.Fatal("the first step leaked from a refused unit")
	}
	unit := []string{add, "ALTER TABLE upgrades RENAME COLUMN staged TO live"}
	for _, status := range []string{"applied", "skipped"} {
		result, err := c.MigrateUnit(ctx, "accepted", unit...)
		if err != nil || result.Status != status {
			t.Fatal(result, err)
		}
	}
	records, err := c.Migrations(ctx)
	if err != nil || len(records) != 1 || records[0].Name != "accepted" || records[0].Statement != unit[0]+"; "+unit[1] {
		t.Fatal(records, err)
	}
}

func TestIntegrationFollowerApply(t *testing.T) {
	c := testclient.Connect(t, integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{AuthNone: true}), nil)
	ctx := t.Context()
	createTable(t, c, "replica", chunkdb.TableSpec{
		Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2, FollowerEpoch: testfixture.WatchEpoch,
	})
	schema, err := c.Describe(ctx, "replica")
	if err != nil || !schema.Follower || schema.Epoch != testfixture.WatchEpoch {
		t.Fatal(schema, err)
	}
	if _, err := c.SetBlock(ctx, "replica", 0, 0, chunkdb.Record{"n": 9}); !chunkdb.IsCode(err, chunkdb.CodeInvalidArgument) {
		t.Fatal(err)
	}
	if result, err := c.ApplyProgress(ctx, chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 32}); err != nil || result != chunkdb.ApplyApplied {
		t.Fatal(result, err)
	}
	rows := testfixture.RespArray(testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespArray(testfixture.RespBulk("\x07\x00\x00\x00\x00\x00\x00\x00")))), testfixture.RespNull)
	chunks := testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(33), testfixture.RespBulk("rows"), rows))
	frame := []byte(testfixture.Push(testfixture.RespBulk("replication"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(33), testfixture.RespInt(10000), testfixture.RespBulk("primary"),
		testfixture.RespInt(int64(schema.Version)), chunks, testfixture.RespNull, testfixture.RespNull, testfixture.RespNull))
	for _, want := range []chunkdb.ApplyResult{chunkdb.ApplyApplied, chunkdb.ApplySkipped} {
		if got, err := c.Apply(ctx, frame); err != nil || got != want {
			t.Fatal(got, err)
		}
	}
	chunk, err := c.GetChunk(ctx, "replica", 0, 0)
	if err != nil || chunk == nil || chunk.Version != 33 || chunk.CommitTimeMS != 10000 || chunk.Block(0, 0)["n"] != uint64(7) {
		t.Fatal(chunk, err)
	}
}

func TestIntegrationApplyRequiresReplication(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	admin := testclient.Connect(t, server, nil)
	ctx := t.Context()
	if err := admin.CreateUser(ctx, "replicator", "replicator-password", chunkdb.CreateUserOptions{}); err != nil {
		t.Fatal(err)
	}
	connect := func() *chunkdb.Client {
		return testclient.Connect(t, server, func(o *chunkdb.Options) {
			o.URI = server.URIAs("replicator", "replicator-password")
		})
	}
	position := chunkdb.Position{Epoch: testfixture.WatchEpoch, Revision: 1}
	frame := []byte(testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(position.Epoch), testfixture.RespInt(1)))
	check := func(c *chunkdb.Client, want string) {
		t.Helper()
		if _, err := c.Apply(ctx, frame); !chunkdb.IsCode(err, want) {
			t.Fatalf("Apply: %v, want %s", err, want)
		}
		if _, err := c.ApplyProgress(ctx, position); !chunkdb.IsCode(err, want) {
			t.Fatalf("ApplyProgress: %v, want %s", err, want)
		}
	}
	c := connect()
	check(c, chunkdb.CodePermissionDenied)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := admin.Grant(ctx, chunkdb.RightReplication, chunkdb.AllTables, "replicator"); err != nil {
		t.Fatal(err)
	}
	// Authorization now succeeds and both requests reach the epoch lookup.
	check(connect(), chunkdb.CodeNoTable)
}

func TestIntegrationBackupStream(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: true})
	c := testclient.Connect(t, server, func(opts *chunkdb.Options) { opts.CA = server.CAPEM })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	createTable(t, c, "streamed", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})
	version, err := c.SetBlock(ctx, "streamed", 0, 0, chunkdb.Record{"n": 7})
	if err != nil {
		t.Fatal(err)
	}
	var dst bytes.Buffer
	result, err := c.BackupStream(ctx, &dst)
	if err != nil || result.Tables != 1 || result.Files == 0 || result.Bytes == 0 || !bytes.HasPrefix(dst.Bytes(), []byte("CKST")) ||
		len(result.Cuts) != 1 || result.Cuts[0].Table != "streamed" || result.Cuts[0].Position.Revision < version ||
		!epochPattern.MatchString(result.Cuts[0].Position.Epoch) {
		t.Fatal(result, dst.Len(), err)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationBackup(t *testing.T) {
	for _, secure := range []bool{false, true} {
		name := "plain"
		if secure {
			name = "TLS"
		}
		t.Run(name, func(t *testing.T) {
			backups, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: secure, Args: []string{"--backup-dir", backups}})
			client := testclient.Connect(t, server, func(opts *chunkdb.Options) {
				if secure {
					opts.CA = server.CAPEM
				}
			})
			ctx := t.Context()
			if _, err := client.Do(ctx, "CREATE TABLE world (n u8) CHUNK 2 x 2"); err != nil {
				t.Fatal(err)
			}
			written, err := client.Do(ctx, "SET BLOCK 0 0 IN world n = 7")
			version, ok := written.Uint64()
			if err != nil || !ok || version == 0 {
				t.Fatalf("write: %+v, %v", written, err)
			}
			targetName := "it's-backup"
			statement := "BACKUP TO '" + strings.ReplaceAll(targetName, "'", "''") + "'"
			reply, err := client.Do(ctx, statement)
			if err != nil || reply.Kind != chunkdb.ReplyMap {
				t.Fatalf("backup: %+v, %v", reply, err)
			}
			count := func(key string) uint64 {
				value, present := reply.Lookup(key)
				n, valid := value.Uint64()
				if !present || !valid || n == 0 {
					t.Fatalf("backup %s: %+v", key, reply)
				}
				return n
			}
			tables := count("tables")
			count("files")
			count("bytes")
			cuts, present := reply.Lookup("cuts")
			if !present || cuts.Kind != chunkdb.ReplyArray || uint64(len(cuts.Array)) != tables {
				t.Fatalf("backup cuts: %+v", reply)
			}
			found := false
			for _, cut := range cuts.Array {
				table, _ := cut.Lookup("table")
				if cut.Kind != chunkdb.ReplyMap || table.Kind != chunkdb.ReplyBulk {
					t.Fatalf("invalid cut: %+v", cut)
				}
				if string(table.Bulk) == "world" {
					epoch, _ := cut.Lookup("epoch")
					revision, _ := cut.Lookup("revision")
					n, valid := revision.Uint64()
					if found || epoch.Kind != chunkdb.ReplyBulk || len(epoch.Bulk) != 32 || !valid || n < version {
						t.Fatalf("world cut: %+v, write version %d", cut, version)
					}
					found = true
				}
			}
			if !found {
				t.Fatalf("missing world cut: %+v", cuts)
			}
			target := filepath.Join(backups, targetName)
			for _, path := range []string{"chunkdb.backup", "chunkdb.manifest", "chunkdb.users", "tables/world/table.manifest"} {
				info, err := os.Stat(filepath.Join(target, filepath.FromSlash(path)))
				if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
					t.Fatalf("snapshot %s: %v, %v", path, info, err)
				}
			}
			dataFiles := 0
			if err := filepath.WalkDir(filepath.Join(target, "tables", "world"), func(path string, entry fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if entry.IsDir() || (!strings.HasSuffix(path, ".chk") && !strings.HasSuffix(path, ".wal")) {
					return nil
				}
				info, err := entry.Info()
				if err != nil {
					return err
				}
				if !info.Mode().IsRegular() || info.Size() == 0 {
					t.Fatalf("empty snapshot data file %s", path)
				}
				dataFiles++
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if dataFiles == 0 {
				t.Fatal("snapshot contains no world chunk data")
			}
			if _, err := client.Do(ctx, statement); err == nil {
				t.Fatal("backup reused a nonempty target")
			}
			if err := client.Ping(ctx); err != nil {
				t.Fatalf("Ping after rejected backup: %v", err)
			}
		})
	}
}

func TestIntegrationMigrationsConcurrentAndConflict(t *testing.T) {
	for _, secure := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "tls"}[secure], func(t *testing.T) {
			s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: secure, Workers: 4})
			configure := func(o *chunkdb.Options) {
				if secure {
					o.CA = s.CAPEM
				}
			}
			c := testclient.Connect(t, s, configure)
			opts := chunkdb.Options{URI: s.URI, CommandTimeout: 10 * time.Second}
			configure(&opts)
			p, err := chunkdb.ConnectPool(t.Context(), chunkdb.PoolOptions{Options: opts, MinConnections: 1, MaxConnections: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			steps := []chunkdb.Migration{{Name: "create_world", Statement: "CREATE TABLE world (v u8) CHUNK 2 x 2"}, {Name: "add_label", Statement: "ALTER TABLE world ADD COLUMN label text(16) NULL"}}
			type outcome struct {
				results []chunkdb.MigrationResult
				err     error
			}
			out := make(chan outcome, 2)
			start := make(chan struct{})
			var ready sync.WaitGroup
			ready.Add(2)
			for _, migrate := range []func(context.Context, []chunkdb.Migration) ([]chunkdb.MigrationResult, error){c.Migrate, p.Migrate} {
				go func() {
					ready.Done()
					<-start
					results, err := migrate(t.Context(), steps)
					out <- outcome{results, err}
				}()
			}
			ready.Wait()
			close(start)
			applied := make([]int, len(steps))
			skipped := make([]int, len(steps))
			for range 2 {
				result := <-out
				if result.err != nil || len(result.results) != len(steps) {
					t.Fatal(result)
				}
				for i, step := range result.results {
					if step.Name != steps[i].Name {
						t.Fatal(result.results)
					}
					switch step.Status {
					case "applied":
						applied[i]++
					case "skipped":
						skipped[i]++
					default:
						t.Fatal(step)
					}
				}
			}
			if !reflect.DeepEqual(applied, []int{1, 1}) || !reflect.DeepEqual(skipped, []int{1, 1}) {
				t.Fatal(applied, skipped)
			}
			schema, err := c.Schema(t.Context(), "world")
			if err != nil || len(schema.Columns) != 2 || schema.Columns[1].Name != "label" {
				t.Fatal(schema, err)
			}
			records, err := c.Do(t.Context(), "SHOW MIGRATIONS")
			if err != nil || records.Kind != chunkdb.ReplyArray || len(records.Array) != 2 {
				t.Fatal(records, err)
			}
			for i, record := range records.Array {
				name, _ := record.Lookup("name")
				statement, _ := record.Lookup("statement")
				user, _ := record.Lookup("user")
				if name.Kind != chunkdb.ReplyBulk || string(name.Bulk) != steps[i].Name || statement.Kind != chunkdb.ReplyBulk || string(statement.Bulk) != steps[i].Statement || user.Kind != chunkdb.ReplyBulk || string(user.Bulk) != integration.Admin {
					t.Fatal(record)
				}
			}
			conflicting := []chunkdb.Migration{steps[0], {Name: "add_label", Statement: "ALTER  TABLE world ADD COLUMN label text(16) NULL"}, {Name: "later", Statement: "CREATE TABLE later (v u8) CHUNK 2 x 2"}}
			got, err := p.Migrate(t.Context(), conflicting)
			var failed *chunkdb.MigrationError
			var mismatch *chunkdb.Error
			if !reflect.DeepEqual(got, []chunkdb.MigrationResult{{Name: "create_world", Status: "skipped"}}) || !chunkdb.IsCode(err, chunkdb.CodeMigrationMismatch) || errors.Is(err, chunkdb.ErrConflict) || !errors.As(err, &mismatch) || mismatch.RetryClass != chunkdb.RetryFatal || !errors.As(err, &failed) || failed.Name != "add_label" || failed.Index != 1 {
				t.Fatal(got, err)
			}
			if _, err := c.Describe(t.Context(), "later"); !chunkdb.IsCode(err, chunkdb.CodeNoTable) {
				t.Fatal("step after migration mismatch was run", err)
			}
			if got, err := c.Migrate(t.Context(), steps); err != nil || !reflect.DeepEqual(got, []chunkdb.MigrationResult{{Name: "create_world", Status: "skipped"}, {Name: "add_label", Status: "skipped"}}) {
				t.Fatal(got, err)
			}
		})
	}
}

func TestIntegrationStatusStatsAndSlotFields(t *testing.T) {
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{})
	c := testclient.Connect(t, server, nil)
	ctx := t.Context()
	createTable(t, c, "fields", chunkdb.TableSpec{ChunkWidth: 2, ChunkHeight: 2, Columns: []chunkdb.ColumnDef{
		{Name: "n", Type: chunkdb.TypeUint(8)}, {Name: "maybe", Type: chunkdb.TypeUint(8), Null: true},
	}})
	for _, x := range []int64{0, 4} {
		if _, err := c.SetBlock(ctx, "fields", x, 0, chunkdb.Record{"n": 0, "maybe": nil}); err != nil {
			t.Fatal(err)
		}
	}

	status, err := c.Status(ctx)
	if err != nil || status.Version == "" || status.Version != c.ServerInfo().ServerVersion || status.ReadOnly || len(status.Fenced) != 0 {
		t.Fatalf("%+v %v", status, err)
	}
	found := false
	for _, table := range status.Tables {
		if table.Name == "fields" {
			found = table.State == "ok" && table.Reason == nil
		}
	}
	if !found {
		t.Fatalf("table state missing: %+v", status.Tables)
	}

	stats, err := c.TableStats(ctx, "fields")
	if err != nil || stats.Chunks != 2 || stats.PresentBlocks != 2 || stats.Files == 0 || stats.DiskBytes == 0 || stats.Slots != 0 || stats.Watches != 0 {
		t.Fatalf("%+v %v", stats, err)
	}
	if _, err := c.Transaction(ctx, func(tx *chunkdb.Tx) error {
		return tx.SetBlock(ctx, "fields", 1, 0, chunkdb.Record{"n": 1})
	}); err != nil {
		t.Fatal(err)
	}
	if stats, err = c.TableStats(ctx, "fields"); err != nil || stats.Chunks != 2 || stats.PresentBlocks != 3 {
		t.Fatalf("after inserting a block into a populated chunk: %+v %v", stats, err)
	}

	for _, name := range []string{"app_one", "app_two", "other"} {
		if err := c.CreateSlot(ctx, "fields", name); err != nil {
			t.Fatal(err)
		}
	}
	slots, err := c.SlotsWithPrefix(ctx, "fields", "app_")
	if err != nil || len(slots) != 2 {
		t.Fatalf("%+v %v", slots, err)
	}
	for _, slot := range slots {
		if !strings.HasPrefix(slot.Name, "app_") || slot.Attached {
			t.Fatalf("%+v", slot)
		}
	}
	if stats, err := c.TableStats(ctx, "fields"); err != nil || stats.Slots != 3 {
		t.Fatalf("%+v %v", stats, err)
	}
	if _, err := c.SlotsWithPrefix(ctx, "fields", "bad'name"); err == nil {
		t.Fatal("sent an invalid prefix")
	}
}
