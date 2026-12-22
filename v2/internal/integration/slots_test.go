package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/integration"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
)

func TestIntegrationSlotsResume(t *testing.T) {
	for _, secure := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "tls"}[secure], func(t *testing.T) {
			s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{TLS: secure, Workers: 4, Args: []string{"--checkpoint-updates", "1"}})
			c := testclient.Connect(t, s, func(o *chunkdb.Options) {
				if secure {
					o.CA = s.CAPEM
				}
			})
			createTable(t, c, "slotted", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeUint(64)}}, ChunkWidth: 2, ChunkHeight: 2})
			if err := c.CreateSlot(t.Context(), "slotted", "consumer"); err != nil {
				t.Fatal(err)
			}
			listed, err := c.Slots(t.Context(), "slotted")
			if err != nil || len(listed) != 1 || listed[0].Name != "consumer" || listed[0].Lost {
				t.Fatal(listed, err)
			}
			w, err := c.Watch(t.Context(), "slotted", chunkdb.WatchOptions{Slot: "consumer"})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if w.Start() != (chunkdb.Position{Epoch: listed[0].Epoch, Revision: listed[0].Acked}) {
				t.Fatal(w.Start(), listed)
			}
			if _, err := c.Watch(t.Context(), "slotted", chunkdb.WatchOptions{Slot: "consumer"}); !chunkdb.IsCode(err, chunkdb.CodeSlotBusy) {
				t.Fatal(err)
			}
			first, err := c.SetBlock(t.Context(), "slotted", 0, 0, chunkdb.Record{"v": 1})
			if err != nil {
				t.Fatal(err)
			}
			e := testclient.NextExpected(t, w, "change", first, 1).(*chunkdb.ChangeEvent)
			if e.Position.Revision != first || e.Blocks[0].After["v"] != uint64(1) {
				t.Fatal(e)
			}
			if err := w.Ack(t.Context(), first); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			listed, err = c.Slots(t.Context(), "slotted")
			if err != nil || listed[0].Acked != first {
				t.Fatal(listed, err)
			}
			second, err := c.SetBlock(t.Context(), "slotted", 0, 0, chunkdb.Record{"v": 2})
			if err != nil {
				t.Fatal(err)
			}
			if err := c.AddColumn(t.Context(), "slotted", chunkdb.ColumnDef{Name: "label", Type: chunkdb.TypeText(16), Null: true}); err != nil {
				t.Fatal(err)
			}
			third, err := c.SetBlock(t.Context(), "slotted", 0, 0, chunkdb.Record{"v": 3, "label": "new"})
			if err != nil {
				t.Fatal(err)
			}
			// A new client starts with the current schema, but the slot archive describes
			// old layouts before its historical rows. All watchers were closed meanwhile.
			resumedClient := testclient.Connect(t, s, func(o *chunkdb.Options) {
				if secure {
					o.CA = s.CAPEM
				}
			})
			resumed, err := resumedClient.Watch(t.Context(), "slotted", chunkdb.WatchOptions{Slot: "consumer"})
			if err != nil {
				t.Fatal(err)
			}
			defer resumed.Close()
			e = testclient.NextExpected(t, resumed, "change", second, 1).(*chunkdb.ChangeEvent)
			if e.Position.Revision != second || e.SchemaVersion != 1 || len(e.Blocks[0].Before) != 1 || e.Blocks[0].Before["v"] != uint64(1) || e.Blocks[0].After["v"] != uint64(2) {
				t.Fatal(e)
			}
			saved := e.Position
			e = testclient.NextExpected(t, resumed, "change", third, 2, saved).(*chunkdb.ChangeEvent)
			if e.Position.Revision != third || e.SchemaVersion != 2 || e.Blocks[0].After["label"] != "new" {
				t.Fatal(e)
			}
			if err := resumed.Close(); err != nil {
				t.Fatal(err)
			} // no ACK: still stored at first
			after, err := resumedClient.Watch(t.Context(), "slotted", chunkdb.WatchOptions{Slot: "consumer", After: &saved})
			if err != nil {
				t.Fatal(err)
			}
			defer after.Close()
			if after.Start() != saved {
				t.Fatal(after.Start(), saved)
			}
			e = testclient.NextExpected(t, after, "change", third, 2).(*chunkdb.ChangeEvent)
			if e.Position.Revision != third {
				t.Fatal(e)
			}
			listed, err = c.Slots(t.Context(), "slotted")
			if err != nil || listed[0].Acked != first {
				t.Fatal("AFTER acknowledged data", listed, err)
			}
			if err := after.Ack(t.Context(), third); err != nil {
				t.Fatal(err)
			}
			if err := after.Close(); err != nil {
				t.Fatal(err)
			}
			listed, err = c.Slots(t.Context(), "")
			if err != nil || len(listed) != 1 || listed[0].Acked != third {
				t.Fatal(listed, err)
			}
			if err := c.DropSlot(t.Context(), "slotted", "consumer"); err != nil {
				t.Fatal(err)
			}
			// The same name and epoch can now refer to a different slot
			// created after the consumer's last durable position.
			if err := c.CreateSlot(t.Context(), "slotted", "consumer"); err != nil {
				t.Fatal(err)
			}
			if stale, err := c.Watch(t.Context(), "slotted", chunkdb.WatchOptions{Slot: "consumer", After: &saved}); stale != nil || !errors.Is(err, chunkdb.ErrProtocol) {
				t.Fatalf("recreated slot accepted an old position: %v, %v", stale, err)
			}
			if err := c.DropSlot(t.Context(), "slotted", "consumer"); err != nil {
				t.Fatal(err)
			}
			listed, err = c.Slots(t.Context(), "slotted")
			if err != nil || len(listed) != 0 {
				t.Fatal(listed, err)
			}
		})
	}
}

func TestIntegrationSlotLost(t *testing.T) {
	s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4, Args: []string{"--slot-max-bytes", "1", "--checkpoint-updates", "1"}})
	c := testclient.Connect(t, s, nil)
	createTable(t, c, "slotted", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeUint(64)}}, ChunkWidth: 2, ChunkHeight: 2})
	if err := c.CreateSlot(t.Context(), "slotted", "consumer"); err != nil {
		t.Fatal(err)
	}
	w, err := c.Watch(t.Context(), "slotted", chunkdb.WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := c.SetBlock(t.Context(), "slotted", 0, 0, chunkdb.Record{"v": 1}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		_, err = w.Next(ctx)
		if err != nil {
			break
		}
	}
	if !chunkdb.IsCode(err, chunkdb.CodeSlotLost) {
		t.Fatal(err)
	}
	listed, err := c.Slots(t.Context(), "slotted")
	if err != nil || len(listed) != 1 || !listed[0].Lost {
		t.Fatal(listed, err)
	}
	if _, err := c.Watch(t.Context(), "slotted", chunkdb.WatchOptions{Slot: "consumer"}); !chunkdb.IsCode(err, chunkdb.CodeSlotLost) {
		t.Fatal(err)
	}
}

func TestIntegrationSlotOwners(t *testing.T) {
	s := integration.StartServer(t, integration.RepositoryRoot, integration.ServerConfig{Workers: 4})
	ctx := t.Context()
	admin := testclient.Connect(t, s, nil)
	createTable(t, admin, "owned", chunkdb.TableSpec{Columns: []chunkdb.ColumnDef{{Name: "v", Type: chunkdb.TypeUint(64)}}, ChunkWidth: 2, ChunkHeight: 2})
	for _, user := range []string{"reader", "other"} {
		if err := admin.CreateUser(ctx, user, "pw", chunkdb.CreateUserOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := admin.Grant(ctx, chunkdb.RightRead, "owned", user); err != nil {
			t.Fatal(err)
		}
	}
	if err := admin.CreateSlotWithOptions(ctx, "owned", "consumer", chunkdb.SlotOptions{Owner: "reader"}); err != nil {
		t.Fatal(err)
	}
	if err := admin.CreateSlot(ctx, "owned", "implicit"); err != nil {
		t.Fatal(err)
	}
	owners := func(c *chunkdb.Client) map[string]*string {
		t.Helper()
		slots, err := c.Slots(ctx, "owned")
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]*string{}
		for _, slot := range slots {
			got[slot.Name] = slot.Owner
		}
		return got
	}
	is := func(owner *string, want string) bool { return owner != nil && *owner == want }
	if got := owners(admin); !is(got["consumer"], "reader") || !is(got["implicit"], "admin") {
		t.Fatal(got)
	}
	reader := testclient.Connect(t, s, func(o *chunkdb.Options) { o.URI = s.URIAs("reader", "pw") })
	if got := owners(reader); !is(got["consumer"], "reader") || got["implicit"] != nil {
		t.Fatal(got)
	}
	other := testclient.Connect(t, s, func(o *chunkdb.Options) { o.URI = s.URIAs("other", "pw") })
	if got := owners(other); len(got) != 2 || got["consumer"] != nil || got["implicit"] != nil {
		t.Fatal(got)
	}
	if err := admin.CreateSlotWithOptions(ctx, "owned", "consumer", chunkdb.SlotOptions{IfNotExists: true, Owner: "reader"}); err != nil {
		t.Fatal(err)
	}
	var typed *chunkdb.Error
	err := admin.CreateSlotWithOptions(ctx, "owned", "consumer", chunkdb.SlotOptions{IfNotExists: true, Owner: "other"})
	if !errors.As(err, &typed) || typed.ServerCode != chunkdb.CodeInvalidArgument || typed.Metadata.Reason != "slot_filters" {
		t.Fatal(err)
	}
	if got := owners(admin); !is(got["consumer"], "reader") {
		t.Fatal(got)
	}
}
