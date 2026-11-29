package chunkdb

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func failoverProgress(epoch string, revision int64) string {
	return testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(epoch), testfixture.RespInt(revision))
}

func failoverGap(epoch, parent string, revision, fork int64) string {
	return testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(epoch), testfixture.RespInt(revision),
		testfixture.RespBulk(parent), testfixture.RespInt(fork))
}

func TestWatchFailoverResumesOrReportsServerGap(t *testing.T) {
	for _, gap := range []bool{false, true} {
		name := "continuous"
		if gap {
			name = "gap"
		}
		t.Run(name, func(t *testing.T) {
			var oldPrimary, newPrimary atomic.Bool
			oldPrimary.Store(true)
			oldEpoch := testfixture.WatchEpoch
			first := failoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
				if verbOf(command) == "WATCH" {
					writeRaw(conn, watchStartReply(oldEpoch, testfixture.RespInt(10))+failoverProgress(oldEpoch, 11))
					oldPrimary.Store(false)
					newPrimary.Store(true)
					if gap {
						writeServerError(conn, "ERR INTERNAL reason=watch_feed_failed watched table was promoted")
					}
					_ = conn.Close()
				}
			})
			second := failoverPeer(t, &newPrimary, promotedEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
				switch verbOf(command) {
				case "WATCH":
					switch command {
					case "WATCH world NO BEFORE AFTER " + promotedEpoch + " 16":
						writeRaw(conn, watchStartReply(promotedEpoch, testfixture.RespInt(16))+failoverProgress(promotedEpoch, 17))
						_ = conn.Close()
						return
					case "WATCH world NO BEFORE AFTER " + promotedEpoch + " 17":
						writeRaw(conn, watchStartReply(promotedEpoch, testfixture.RespInt(17))+failoverProgress(promotedEpoch, 18))
						return
					}
					push := failoverProgress(promotedEpoch, 15)
					if gap {
						push = failoverGap(promotedEpoch, oldEpoch, 15, 10) + failoverProgress(promotedEpoch, 16)
					}
					writeRaw(conn, watchStartReply(promotedEpoch, testfixture.RespInt(11))+push)
				case "UNWATCH":
					writeSimple(conn, "OK")
				}
			})
			c := connectFailover(t, first, second, 1)
			w, err := c.Watch(t.Context(), "", WatchOptions{NoBefore: true})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if got := nextWatch(t, w).GetPosition(); got != (Position{oldEpoch, 11}) {
				t.Fatal(got)
			}
			event := nextWatch(t, w)
			if got := event.GetPosition(); got != (Position{promotedEpoch, 15}) {
				t.Fatal(got)
			}
			if gap {
				resync, ok := event.(*ResyncEvent)
				if !ok || resync.ParentEpoch == nil || *resync.ParentEpoch != oldEpoch ||
					resync.ForkRevision == nil || *resync.ForkRevision != 10 {
					t.Fatal(event)
				}
			} else if _, ok := event.(*ProgressEvent); !ok {
				t.Fatal(event)
			}
			if got := second.lastCommand(t); got != "WATCH world NO BEFORE AFTER "+oldEpoch+" 11" {
				t.Fatal(got)
			}
			if w.Start() != (Position{oldEpoch, 10}) {
				t.Fatal(w.Start())
			}
			if gap {
				applied := nextWatch(t, w).GetPosition()
				if applied != (Position{promotedEpoch, 16}) {
					t.Fatal(applied)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				rebuilt, err := c.Watch(t.Context(), "", WatchOptions{NoBefore: true, After: &applied})
				if err != nil {
					t.Fatal(err)
				}
				defer rebuilt.Close()
				for _, revision := range []uint64{17, 18} {
					if got := nextWatch(t, rebuilt).GetPosition(); got != (Position{promotedEpoch, revision}) {
						t.Fatal(got)
					}
				}
			}
		})
	}
}

func TestReplicationWatchFailoverDoesNotSkipUndeliveredCommit(t *testing.T) {
	oldEpoch := testfixture.WatchEpoch
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	first := failoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
		if verbOf(command) == "WATCH" {
			writeRaw(conn, watchStartReply(oldEpoch, testfixture.RespInt(10)))
			oldPrimary.Store(false)
			newPrimary.Store(true)
			_ = conn.Close()
		}
	}, "replication_watch")
	second := failoverPeer(t, &newPrimary, promotedEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
		switch verbOf(command) {
		case "WATCH":
			commit := (&ReplicationEvent{Position: Position{promotedEpoch, 12}, CommitTimeMs: 123, SchemaVersion: 1}).ApplyBytes()
			writeRaw(conn, watchStartReply(promotedEpoch, testfixture.RespInt(9))+string(commit))
		case "UNWATCH":
			writeSimple(conn, "OK")
		}
	}, "replication_watch")
	c := connectFailover(t, first, second, 1)
	w, err := c.WatchReplication(t.Context(), "", &Position{oldEpoch, 9})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	commit, ok := nextWatch(t, w).(*ReplicationEvent)
	if !ok || commit.Position != (Position{promotedEpoch, 12}) ||
		second.lastCommand(t) != "WATCH world REPLICATION AFTER "+oldEpoch+" 9" {
		t.Fatal(commit, second.commands())
	}
}

func TestCatalogWatchFailoverKeepsSnapshotAndReportsGap(t *testing.T) {
	oldEpoch := testfixture.WatchEpoch
	var oldPrimary, newPrimary atomic.Bool
	oldPrimary.Store(true)
	snapshot := func(epoch string, revision int64) string {
		return testfixture.Push(testfixture.RespBulk("catalog"), testfixture.RespBulk(epoch),
			testfixture.RespInt(revision), testfixture.RespInt(0), testfixture.RespNull, testfixture.RespArray(),
			testfixture.RespNull, testfixture.RespBool(true))
	}
	first := failoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
		if verbOf(command) == "WATCH" {
			writeRaw(conn, watchStartReply(oldEpoch, testfixture.RespInt(10))+snapshot(oldEpoch, 10))
			oldPrimary.Store(false)
			newPrimary.Store(true)
			_ = conn.Close()
		}
	}, "watch_catalog")
	second := failoverPeer(t, &newPrimary, promotedEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
		switch verbOf(command) {
		case "WATCH":
			gap := testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(promotedEpoch), testfixture.RespInt(12),
				testfixture.RespNull, testfixture.RespNull)
			writeRaw(conn, watchStartReply(promotedEpoch, testfixture.RespInt(12))+gap+snapshot(promotedEpoch, 12))
		case "UNWATCH":
			writeSimple(conn, "OK")
		}
	}, "watch_catalog")
	c := connectFailover(t, first, second, 1)
	w, err := c.WatchCatalog(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if snap := nextWatch(t, w).(*CatalogEvent); !snap.Whole || snap.Position.Epoch != oldEpoch {
		t.Fatal(snap)
	}
	if gap := nextWatch(t, w).(*ResyncEvent); gap.Position.Epoch != promotedEpoch || gap.ParentEpoch != nil {
		t.Fatal(gap)
	}
	if snap := nextWatch(t, w).(*CatalogEvent); !snap.Whole || snap.Position != (Position{promotedEpoch, 12}) {
		t.Fatal(snap)
	}
	if second.lastCommand(t) != "WATCH CATALOG AFTER "+oldEpoch+" 10" {
		t.Fatal(second.commands())
	}
}

func TestSlotWatchFailoverRejectsMissingOrAdvancedSlot(t *testing.T) {
	for _, recreated := range []bool{false, true} {
		name := "missing"
		if recreated {
			name = "recreated ahead of consumer"
		}
		t.Run(name, func(t *testing.T) {
			oldEpoch := testfixture.WatchEpoch
			var oldPrimary, newPrimary atomic.Bool
			oldPrimary.Store(true)
			first := failoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
				if verbOf(command) == "WATCH" {
					schema := testfixture.WatchSchemaPush(oldEpoch, 101, 1, testfixture.FakeColumn(1, "id", "u8", false, true, testfixture.RespNull))
					writeRaw(conn, watchStartReply(oldEpoch, testfixture.RespInt(10))+failoverProgress(oldEpoch, 100)+schema)
					oldPrimary.Store(false)
					newPrimary.Store(true)
					writeServerError(conn, "ERR INTERNAL reason=slot_watch_failed watched table needs recovery")
					_ = conn.Close()
				}
			})
			second := failoverPeer(t, &newPrimary, promotedEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
				if verbOf(command) == "WATCH" {
					if recreated {
						// The server translates the parent position at the fork (100),
						// then advances to the recreated slot's saved position (120).
						writeRaw(conn, watchStartReply(promotedEpoch, testfixture.RespInt(120))+failoverProgress(promotedEpoch, 121))
					} else {
						writeServerError(conn, "ERR INVALID_ARGUMENT unknown feed slot: consumer")
					}
				}
			})
			c := connectFailover(t, first, second, 1)
			w, err := c.Watch(t.Context(), "", WatchOptions{Slot: "consumer", Takeover: true})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if first.lastCommand(t) != "WATCH world SLOT 'consumer' TAKEOVER" {
				t.Fatal(first.commands())
			}
			if got := nextWatch(t, w).GetPosition(); got != (Position{oldEpoch, 100}) {
				t.Fatal(got)
			}
			if got := nextWatch(t, w).GetPosition(); got != (Position{oldEpoch, 101}) {
				t.Fatal(got)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			event, err := w.Next(ctx)
			if recreated {
				if event != nil || !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "ahead of requested") ||
					!strings.Contains(err.Error(), "rebuild state") {
					t.Fatal(event, err)
				}
				if event, err := w.Next(ctx); event != nil || !errors.Is(err, ErrProtocol) {
					t.Fatal("recreated slot exposed a push after the gap:", event, err)
				}
			} else if !IsCode(err, CodeInvalidArgument) || !strings.Contains(err.Error(), "unknown feed slot") {
				t.Fatal(err)
			}
			if second.lastCommand(t) != "WATCH world SLOT 'consumer' AFTER "+oldEpoch+" 100" {
				t.Fatal(second.commands())
			}
		})
	}
}

func TestWatchConnectsForItsNamedTable(t *testing.T) {
	makePeer := func(primaryTable, epoch string) *fakeServer {
		return newFakeServer(t, func(server *fakeServer, conn net.Conn, command string) {
			switch verbOf(command) {
			case "HELLO":
				writeRaw(conn, failoverHello("mixed", false))
			case "DESCRIBE":
				table := strings.TrimPrefix(command, "DESCRIBE ")
				schema := failoverSchema(epoch, "u8", table != primaryTable, false)
				writeRaw(conn, strings.Replace(schema, testfixture.RespBulk("world"), testfixture.RespBulk(table), 1))
			case "WATCH":
				writeRaw(conn, watchStartReply(epoch, testfixture.RespInt(10)))
			case "UNWATCH":
				writeSimple(conn, "OK")
			default:
				genericHandler(server, conn, command)
			}
		})
	}
	first := makePeer("world", testfixture.WatchEpoch)
	second := makePeer("maps", promotedEpoch)
	client := connectFailover(t, first, second, 1)
	if _, err := client.SetBlock(t.Context(), "maps", 0, 0, Record{"id": 1}); !errors.Is(err, ErrProtocol) {
		t.Fatal("typed write used a different table", err)
	}
	w, err := client.Watch(t.Context(), "maps", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if first.lastCommand(t) != "DESCRIBE maps" || second.lastCommand(t) != "WATCH maps" ||
		w.Start().Epoch != promotedEpoch || client.ServerInfo().Address != first.addr() {
		t.Fatal(first.commands(), second.commands(), w.Start())
	}
}

func TestWatchFailoverKeepsReplacementAreaAndItsCut(t *testing.T) {
	for _, delivered := range []bool{false, true} {
		name := "unconfirmed"
		if delivered {
			name = "delivered"
		}
		t.Run(name, func(t *testing.T) {
			oldEpoch := testfixture.WatchEpoch
			var oldPrimary, newPrimary atomic.Bool
			oldPrimary.Store(true)
			first := failoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
				switch command {
				case "WATCH world":
					writeRaw(conn, watchStartReply(oldEpoch, testfixture.RespInt(10)))
				case "WATCH AREA 2 2 TO 3 3":
					reply := watchStartReply(oldEpoch, testfixture.RespInt(13))
					if delivered {
						reply += failoverProgress(oldEpoch, 13)
					}
					writeRaw(conn, reply)
					oldPrimary.Store(false)
					newPrimary.Store(true)
					_ = conn.Close()
				}
			}, "watch_area_replace")
			second := failoverPeer(t, &newPrimary, promotedEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
				switch verbOf(command) {
				case "WATCH":
					writeRaw(conn, watchStartReply(promotedEpoch, testfixture.RespInt(13))+failoverProgress(promotedEpoch, 15))
				case "UNWATCH":
					writeSimple(conn, "OK")
				}
			}, "watch_area_replace")
			c := connectFailover(t, first, second, 1)
			w, err := c.Watch(t.Context(), "", WatchOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if p, err := w.ReplaceAreas(t.Context(), Area{2, 2, 3, 3}); err != nil || p != (Position{oldEpoch, 13}) {
				t.Fatal(p, err)
			}
			if !delivered {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				if _, err := w.Next(ctx); !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "before reaching its area change") {
					t.Fatal(err)
				}
				if second.acceptedConns() != 2 {
					t.Fatal("watch reattached after an unconfirmed area cut", second.commands())
				}
				return
			}
			if got := nextWatch(t, w).GetPosition(); got != (Position{oldEpoch, 13}) {
				t.Fatal(got)
			}
			if got := nextWatch(t, w).GetPosition(); got != (Position{promotedEpoch, 15}) {
				t.Fatal(got)
			}
			if second.lastCommand(t) != "WATCH world AREA 2 2 TO 3 3 AFTER "+oldEpoch+" 13" {
				t.Fatal(second.commands())
			}
		})
	}
}

func TestWatchCloseInterruptsPrimaryDiscovery(t *testing.T) {
	epoch := testfixture.WatchEpoch
	var selected atomic.Bool
	resumeAttempt := make(chan struct{}, 1)
	first := newFakeServer(t, func(_ *fakeServer, conn net.Conn, command string) {
		switch verbOf(command) {
		case "HELLO":
			if selected.Load() {
				select {
				case resumeAttempt <- struct{}{}:
				default:
				}
				return // Leave the new HELLO in flight until Close cancels it.
			}
			writeRaw(conn, failoverHello("primary", false))
		case "DESCRIBE":
			writeRaw(conn, failoverSchema(epoch, "u8", false, false))
		case "WATCH":
			selected.Store(true)
			writeRaw(conn, watchStartReply(epoch, testfixture.RespInt(10)))
			_ = conn.Close()
		}
	})
	second := failoverPeer(t, &atomic.Bool{}, promotedEpoch, "u8", genericHandler)
	c := connectFailover(t, first, second, 1)
	w, err := c.Watch(t.Context(), "", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	nextErr := make(chan error, 1)
	go func() {
		_, err := w.Next(ctx)
		nextErr <- err
	}()
	select {
	case <-resumeAttempt:
	case <-ctx.Done():
		t.Fatal("watch did not start discovery")
	}
	_ = w.Close()
	if err := <-nextErr; !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestReplicationWatchRequiresDiscoveryGrantWithSeveralAddresses(t *testing.T) {
	epoch := testfixture.WatchEpoch
	makePeer := func(role string) *fakeServer {
		login := &fakeLogin{
			user: "mirror", password: "password",
			hello: func(signature string) string {
				return failoverHelloWithSignature(signature, role, false, "replication_watch")
			},
		}
		return newFakeServer(t, login.handler(func(_ *fakeServer, conn net.Conn, line string) {
			switch line {
			case "DESCRIBE world":
				writeServerError(conn, "ERR NO_TABLE table 'world' does not exist")
			case "SHOW STATUS":
				writeServerError(conn, "ERR PERMISSION_DENIED right=MONITOR%20or%20ADMIN table=* access denied")
			case "WATCH world REPLICATION":
				writeRaw(conn, watchStartReply(epoch, testfixture.RespInt(100)))
			case "UNWATCH":
				writeSimple(conn, "OK")
			}
		}))
	}
	first, second := makePeer("primary"), makePeer("follower")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	multi, err := NewClient(Options{Addresses: []string{first.addr(), second.addr()},
		Table: "world", User: "mirror", Password: "password"})
	if err != nil {
		t.Fatal(err)
	}
	defer multi.Close()
	var permission *PermissionDeniedError
	if _, err := multi.WatchReplication(ctx, "", nil); !errors.Is(err, ErrPermissionDenied) ||
		!strings.Contains(err.Error(), "primary discovery for table world requires READ on the table or MONITOR or ADMIN on *") ||
		!errors.As(err, &permission) || permission.Table != "*" {
		t.Fatal(err)
	}
	for _, line := range first.commands() {
		if verbOf(line) == "WATCH" {
			t.Fatal("replication watch started without primary discovery")
		}
	}

	direct, err := NewClient(Options{URI: first.uri("mirror:password"), Table: "world"})
	if err != nil {
		t.Fatal(err)
	}
	defer direct.Close()
	watch, err := direct.WatchReplication(ctx, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	if watch.Start() != (Position{epoch, 100}) || first.lastCommand(t) != "WATCH world REPLICATION" {
		t.Fatal(watch.Start(), first.commands())
	}
}

func TestProjectedWatchReconnectKeepsColumnIdentity(t *testing.T) {
	for _, tc := range []struct {
		name         string
		epoch        string
		changeOnOpen bool
		wantError    string
	}{
		{name: "renamed column", epoch: testfixture.WatchEpoch},
		{name: "different epoch", epoch: promotedEpoch, wantError: "projected columns cannot be verified"},
		{name: "schema changes during attach", epoch: testfixture.WatchEpoch, changeOnOpen: true, wantError: "schema changed while opening"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var oldPrimary, newPrimary atomic.Bool
			oldPrimary.Store(true)
			oldEpoch := testfixture.WatchEpoch
			publishSchema := make(chan struct{})
			renamed := testfixture.FakeColumn(1, "renamed", "u8", false, true, testfixture.RespNull)
			reused := testfixture.FakeColumn(2, "id", "u8", false, true, testfixture.RespNull)
			first := failoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeServer, conn net.Conn, command string) {
				if verbOf(command) == "WATCH" {
					writeRaw(conn, watchStartReply(oldEpoch, testfixture.RespInt(10)))
					select {
					case <-publishSchema:
					case <-ctx.Done():
						return
					}
					writeRaw(conn, testfixture.WatchSchemaPush(oldEpoch, 11, 2, renamed)+
						testfixture.WatchSchemaPush(oldEpoch, 12, 3, renamed))
					oldPrimary.Store(false)
					newPrimary.Store(true)
					_ = conn.Close()
				}
			})
			var attached atomic.Bool
			second := newFakeServer(t, func(_ *fakeServer, conn net.Conn, command string) {
				switch verbOf(command) {
				case "HELLO":
					role := "follower"
					if newPrimary.Load() {
						role = "primary"
					}
					writeRaw(conn, failoverHello(role, false))
				case "DESCRIBE":
					version := int64(3)
					if tc.changeOnOpen && attached.Load() {
						version++
					}
					writeRaw(conn, addFailoverFields(describeReply("world", version, []string{renamed, reused}),
						testfixture.RespMap("epoch", testfixture.RespBulk(tc.epoch), "revision", testfixture.RespInt(13))))
				case "WATCH":
					attached.Store(true)
					value := int64(93)
					if strings.Contains(command, " COLUMNS (renamed)") {
						value = 7
					}
					row := testfixture.RespArray(testfixture.RespInt(value))
					change := testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(tc.epoch),
						testfixture.RespInt(13), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(3),
						testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, row)),
						testfixture.RespNull, testfixture.RespNull, testfixture.RespArray())
					writeRaw(conn, watchStartReply(tc.epoch, testfixture.RespInt(12))+change)
				case "UNWATCH":
					writeSimple(conn, "OK")
				}
			})

			client := connectFailover(t, first, second, 1)
			w, err := client.Watch(ctx, "", WatchOptions{Columns: []string{"id"}})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			close(publishSchema)
			for _, version := range []uint64{2, 3} {
				event, ok := nextWatch(t, w).(*SchemaEvent)
				if !ok || event.Version != version || event.Columns[0].ID != 1 || event.Columns[0].Name != "renamed" {
					t.Fatal(event)
				}
			}
			event, err := w.Next(ctx)
			if tc.wantError != "" {
				if event != nil || !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatal(event, err)
				}
				if tc.epoch != oldEpoch && attached.Load() {
					t.Fatal("watch attached across an unverifiable epoch")
				}
				return
			}
			change, ok := event.(*ChangeEvent)
			if err != nil || !ok || len(change.Blocks) != 1 ||
				change.Blocks[0].After["renamed"] != uint64(7) || change.Blocks[0].After["id"] != nil {
				t.Fatal(event, err)
			}
			want := "WATCH world COLUMNS (renamed) AFTER " + oldEpoch + " 12"
			found := false
			for _, command := range second.commands() {
				if command == want {
					found = true
				}
			}
			if !found {
				t.Fatal(second.commands())
			}
		})
	}
}
