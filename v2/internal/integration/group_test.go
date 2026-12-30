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
