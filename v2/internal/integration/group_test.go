package integration_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

// skipUnsupported skips a test whose statement this server does not have yet.
func skipUnsupported(t *testing.T, err error) {
	t.Helper()
	if chunkdb.IsCode(err, chunkdb.CodeSyntax) || chunkdb.IsReason(err, "feature_unavailable") || chunkdb.IsReason(err, "replication_fenced") {
		t.Skip("the server cannot do this in a group yet:", err)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// A table in a cluster of one group has one range. The parts of this test that
// need a second group skip until the server can add one.
func TestIntegrationShardedTable(t *testing.T) {
	if !integration.Accepts(t, integration.RepositoryRoot, "--replication-create") {
		t.Skip("the server creates no replication group")
	}
	dir := t.TempDir()
	secret := filepath.Join(dir, "peer-secret")
	if err := os.WriteFile(secret, []byte("a secret for the members of one group\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	port := integration.FreePort(t)
	server := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: true, TLSDir: dir, Port: port, Workers: 4,
		Args: []string{"--replication-create", "--replication-member", "a", "--replication-peer-secret-file", secret,
			"--replication-endpoint", "chunks://127.0.0.1:" + strconv.Itoa(port) + "/"}})
	connect := func() *chunkdb.Client {
		return testclient.Connect(t, server, func(opts *chunkdb.Options) {
			opts.CA = server.CAPEM
			opts.Group = &chunkdb.GroupOptions{}
		})
	}
	setup := connect()
	if !setup.ServerInfo().Supports("range_maps") {
		t.Skip("the server has no range maps")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	skipUnsupported(t, setup.EnableFeature(ctx, "range_parts"))
	for _, statement := range []string{
		"CREATE CLUSTER GROUP 'first'",
		"CREATE RANGE MAP land DIMENSIONS 2",
		"CREATE TABLE world (n u8) CHUNK 2 2 IN MAP land",
	} {
		_, err := setup.Do(ctx, statement)
		skipUnsupported(t, err)
	}
	client := connect()
	cluster := client.ServerInfo().Cluster
	if cluster == nil || cluster.Group != cluster.MapGroup || cluster.Version == nil || len(cluster.Endpoints) != 1 {
		t.Fatalf("cluster %+v", cluster)
	}
	schema, err := client.Describe(ctx, "world")
	if err != nil || schema.Map != "land" || schema.ID == "" || schema.DefinitionKey == "" || schema.Epoch != "" {
		t.Fatalf("schema %+v, %v", schema, err)
	}
	ranges, err := client.RangeMap(ctx, "world")
	if err != nil || len(ranges.Ranges) == 0 || ranges.Cluster != cluster.ID {
		t.Fatalf("map %+v, %v", ranges, err)
	}
	for _, at := range [][2]int64{{-1, -1}, {0, 0}, {3, -2}} {
		if _, err := client.SetBlock(ctx, "world", at[0], at[1], chunkdb.Record{"n": 7}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.Transaction(ctx, func(tx *chunkdb.Tx) error {
		block, err := tx.GetBlock(ctx, "world", 0, 0)
		if err != nil {
			return err
		}
		return tx.SetBlock(ctx, "world", 1, 1, chunkdb.Record{"n": block["n"].(uint64) + 1})
	}); err != nil {
		t.Fatal(err)
	}
	if chunks, err := client.GetAreaAround(ctx, "world", 0, 0, 2); err != nil || len(chunks) != 3 {
		t.Fatal(chunks, err)
	}
	if result, err := client.Aggregate(ctx, "world", chunkdb.ChunkSelector{Area: &chunkdb.Area{CX0: -1, CY0: -1, CX1: 1, CY1: 1}},
		chunkdb.CountOf("n"), chunkdb.SumOf("n")); err != nil || result.Values[0] != int64(4) || result.Values[1] != int64(29) {
		t.Fatal(result, err)
	}
	page, err := client.ScanChunksWithOptions(ctx, "world", chunkdb.ScanOptions{Limit: 2})
	if err != nil || len(page.Chunks) != 2 || !page.More || len(page.Ranges) == 0 || page.Epoch != "" {
		t.Fatal(page, err)
	}
	since := uint64(0)
	if page, err = client.ScanChunksWithOptions(ctx, "world", chunkdb.ScanOptions{Range: ranges.Ranges[0].ID, Since: &since, Epoch: page.Ranges[0].Epoch}); err != nil || page.Position == nil {
		t.Fatal(page, err)
	}
	rows, err := client.GetBlocksWhere(ctx, "world", chunkdb.Where("n = 8"), chunkdb.BlockLookupOptions{AllowScan: true}, "n")
	if err != nil || len(rows.Rows) != 1 {
		t.Fatal(rows, err)
	}

	t.Run("two groups", func(t *testing.T) {
		if len(ranges.Groups) < 2 {
			t.Skip("the cluster has one group")
		}
		chunks, err := client.GetArea(ctx, "world", -1, -1, 1, 0)
		if err != nil || len(chunks) != 3 {
			t.Fatal(chunks, err)
		}
	})
}

// A group of one member elects itself. It takes every statement of a group and
// comes back as the leader of a new term after a restart.
func TestIntegrationReplicationGroup(t *testing.T) {
	if !integration.Accepts(t, integration.RepositoryRoot, "--replication-create") {
		t.Skip("the server creates no replication group")
	}
	dir := t.TempDir()
	secret := filepath.Join(dir, "peer-secret")
	if err := os.WriteFile(secret, []byte("a secret for the members of one group\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	port := integration.FreePort(t)
	data := filepath.Join(dir, "data")
	if err := os.Mkdir(data, 0o700); err != nil {
		t.Fatal(err)
	}
	start := func() *integration.Server {
		return integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: true, TLSDir: dir, Port: port, DataDir: data, Workers: 4,
			Args: []string{"--replication-create", "--replication-member", "a", "--replication-peer-secret-file", secret,
				"--replication-endpoint", "chunks://127.0.0.1:" + strconv.Itoa(port) + "/"}})
	}
	server := start()
	client := testclient.Connect(t, server, func(opts *chunkdb.Options) {
		opts.CA = server.CAPEM
		opts.Group = &chunkdb.GroupOptions{}
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	group, err := client.LeaderReplicationGroup(ctx)
	if err != nil || group.State != "bootstrapped" || group.MemberID != "a" || len(group.Voters) != 1 ||
		group.FailuresTolerated == nil || *group.FailuresTolerated != 0 {
		t.Fatal(group, err)
	}
	createTable(t, client, "world", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "n", Type: chunkdb.TypeUint(8)}}, ChunkWidth: 2, ChunkHeight: 2})

	t.Run("members", func(t *testing.T) {
		later := chunkdb.AtConfiguration(group.ConfigurationIndex + 1)
		if err := client.RemoveReplicationGroupMember(ctx, "a", later); !chunkdb.IsReason(err, chunkdb.ReasonConfigurationChanged) {
			skipUnsupported(t, err)
			t.Fatal("a change of other members was accepted")
		}
		for reason, err := range map[string]error{
			chunkdb.ReasonInvalidMembership: client.RemoveReplicationGroupMember(ctx, "a", chunkdb.AtConfiguration(group.ConfigurationIndex)),
			chunkdb.ReasonUnknownMember:     client.AddReplicationGroupMember(ctx, "b"),
			chunkdb.ReasonMemberAlive:       client.ReplaceReplicationGroupMember(ctx, "a", ""),
		} {
			if !chunkdb.IsReason(err, reason) {
				t.Fatal(reason, err)
			}
		}
	})
	t.Run("transfer to the present leader", func(t *testing.T) {
		transfer, err := client.TransferReplicationLeadership(ctx, "a")
		skipUnsupported(t, err)
		if transfer.LeaderID != "a" || transfer.Term == 0 {
			t.Fatal(transfer)
		}
	})
	t.Run("backup", func(t *testing.T) {
		var backup bytes.Buffer
		result, err := client.BackupStreamWithOptions(ctx, &backup, chunkdb.BackupStreamOptions{StagingDir: t.TempDir()})
		if err != nil || result.Replication == nil || result.Replication.GroupID != group.GroupID || result.Replication.MemberID != "a" ||
			result.Replication.Position.Index == 0 || backup.Len() == 0 {
			t.Fatal(result, err)
		}
	})
	t.Run("slot", func(t *testing.T) {
		skipUnsupported(t, client.CreateSlot(ctx, "world", "consumer"))
		watch, err := client.Watch(ctx, "world", chunkdb.WatchOptions{Slot: "consumer"})
		if err != nil {
			t.Fatal(err)
		}
		defer watch.Close()
		resumed := false
		change := func(want uint64) {
			t.Helper()
			for {
				event, err := watch.Next(ctx)
				if err != nil {
					t.Fatal(err)
				}
				switch event := event.(type) {
				case *chunkdb.ProgressEvent, *chunkdb.SchemaEvent:
				case *chunkdb.ResumedEvent:
					resumed = true
				case *chunkdb.ChangeEvent:
					if event.Position.Revision != want {
						t.Fatalf("got change %d, want %d", event.Position.Revision, want)
					}
					return
				default:
					t.Fatalf("%#v", event)
				}
			}
		}
		write := func(n uint64) uint64 {
			t.Helper()
			revision, err := client.SetBlock(ctx, "world", 0, 0, chunkdb.Record{"n": n})
			if err != nil {
				t.Fatal(err)
			}
			return revision
		}
		first := write(1)
		change(first)
		if err := watch.Ack(ctx, first); err != nil {
			t.Fatal(err)
		}
		for saved := uint64(0); saved < first; {
			slots, err := client.Slots(ctx, "world")
			if err != nil || len(slots) != 1 {
				t.Fatal(slots, err)
			}
			saved = slots[0].Acked
		}
		second := write(2)
		change(second)
		server.Stop()
		start()
		// The second change was not acknowledged, so it comes again.
		change(second)
		if !resumed {
			t.Fatal("the watch did not report its move")
		}
		if err := errors.Join(watch.Ack(ctx, second), watch.Close(), client.DropSlot(ctx, "world", "consumer")); err != nil {
			t.Fatal(err)
		}
	})
}
