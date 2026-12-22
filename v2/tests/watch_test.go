package chunkdb_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/chunkdb/chunkdb-go/v2"
	"github.com/chunkdb/chunkdb-go/v2/internal/fakeserver"
	"github.com/chunkdb/chunkdb-go/v2/internal/testclient"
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
			first := fakeserver.FailoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
				if fakeserver.VerbOf(command) == "WATCH" {
					fakeserver.WriteRaw(conn, testfixture.WatchStartReply(oldEpoch, testfixture.RespInt(10))+failoverProgress(oldEpoch, 11))
					oldPrimary.Store(false)
					newPrimary.Store(true)
					if gap {
						fakeserver.WriteServerError(conn, "ERR INTERNAL reason=watch_feed_failed watched table was promoted")
					}
					_ = conn.Close()
				}
			})
			second := fakeserver.FailoverPeer(t, &newPrimary, promotedEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
				switch fakeserver.VerbOf(command) {
				case "WATCH":
					switch command {
					case "WATCH world NO BEFORE AFTER " + promotedEpoch + " 16":
						fakeserver.WriteRaw(conn, testfixture.WatchStartReply(promotedEpoch, testfixture.RespInt(16))+failoverProgress(promotedEpoch, 17))
						_ = conn.Close()
						return
					case "WATCH world NO BEFORE AFTER " + promotedEpoch + " 17":
						fakeserver.WriteRaw(conn, testfixture.WatchStartReply(promotedEpoch, testfixture.RespInt(17))+failoverProgress(promotedEpoch, 18))
						return
					}
					push := failoverProgress(promotedEpoch, 15)
					if gap {
						push = failoverGap(promotedEpoch, oldEpoch, 15, 10) + failoverProgress(promotedEpoch, 16)
					}
					fakeserver.WriteRaw(conn, testfixture.WatchStartReply(promotedEpoch, testfixture.RespInt(11))+push)
				case "UNWATCH":
					fakeserver.WriteSimple(conn, "OK")
				}
			})
			c := connectFailover(t, first, second, 1)
			w, err := c.Watch(t.Context(), "", WatchOptions{NoBefore: true})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if got := nextWatch(t, w).GetPosition(); got != (Position{Epoch: oldEpoch, Revision: 11}) {
				t.Fatal(got)
			}
			event := nextWatch(t, w)
			if got := event.GetPosition(); got != (Position{Epoch: promotedEpoch, Revision: 15}) {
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
			if got := second.LastCommand(t); got != "WATCH world NO BEFORE AFTER "+oldEpoch+" 11" {
				t.Fatal(got)
			}
			if w.Start() != (Position{Epoch: oldEpoch, Revision: 10}) {
				t.Fatal(w.Start())
			}
			if gap {
				applied := nextWatch(t, w).GetPosition()
				if applied != (Position{Epoch: promotedEpoch, Revision: 16}) {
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
					if got := nextWatch(t, rebuilt).GetPosition(); got != (Position{Epoch: promotedEpoch, Revision: revision}) {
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
	first := fakeserver.FailoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
		if fakeserver.VerbOf(command) == "WATCH" {
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(oldEpoch, testfixture.RespInt(10)))
			oldPrimary.Store(false)
			newPrimary.Store(true)
			_ = conn.Close()
		}
	}, "replication_watch")
	second := fakeserver.FailoverPeer(t, &newPrimary, promotedEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "WATCH":
			commit := (&ReplicationEvent{Position: Position{Epoch: promotedEpoch, Revision: 12}, CommitTimeMs: 123, SchemaVersion: 1}).ApplyBytes()
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(promotedEpoch, testfixture.RespInt(9))+string(commit))
		case "UNWATCH":
			fakeserver.WriteSimple(conn, "OK")
		}
	}, "replication_watch")
	c := connectFailover(t, first, second, 1)
	w, err := c.WatchReplication(t.Context(), "", &Position{Epoch: oldEpoch, Revision: 9})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	commit, ok := nextWatch(t, w).(*ReplicationEvent)
	if !ok || commit.Position != (Position{Epoch: promotedEpoch, Revision: 12}) ||
		second.LastCommand(t) != "WATCH world REPLICATION AFTER "+oldEpoch+" 9" {
		t.Fatal(commit, second.Commands())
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
	first := fakeserver.FailoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
		if fakeserver.VerbOf(command) == "WATCH" {
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(oldEpoch, testfixture.RespInt(10))+snapshot(oldEpoch, 10))
			oldPrimary.Store(false)
			newPrimary.Store(true)
			_ = conn.Close()
		}
	}, "watch_catalog")
	second := fakeserver.FailoverPeer(t, &newPrimary, promotedEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "WATCH":
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(promotedEpoch, testfixture.RespInt(12))+snapshot(promotedEpoch, 12))
		case "UNWATCH":
			fakeserver.WriteSimple(conn, "OK")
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
	if snap := nextWatch(t, w).(*CatalogEvent); !snap.Whole || snap.Position != (Position{Epoch: promotedEpoch, Revision: 12}) {
		t.Fatal(snap)
	}
	if second.LastCommand(t) != "WATCH CATALOG" {
		t.Fatal(second.Commands())
	}
}

func TestCatalogWatchRebuildsWithRetainedHistory(t *testing.T) {
	const epoch = testfixture.WatchEpoch
	snapshot := func(visible, whole bool) string {
		var entries []string
		if visible {
			entries = append(entries, testfixture.CatalogEntry("user", "create", "bot", testfixture.RespNull, testfixture.RespMap()))
		}
		marker := "snapshot"
		if !whole {
			marker = "incomplete"
		}
		return testfixture.Push(testfixture.RespBulk("catalog"), testfixture.RespBulk(epoch), testfixture.RespInt(10), testfixture.RespInt(0),
			testfixture.RespNull, testfixture.RespArray(entries...), testfixture.RespNull, testfixture.RespBool(whole), testfixture.RespBulk(marker))
	}
	for _, test := range []struct {
		name                      string
		before, after, incomplete bool
	}{
		{"permission gained", false, true, false}, {"permission lost", true, false, false}, {"overlap without a delta", false, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var firstPrimary, secondPrimary atomic.Bool
			firstPrimary.Store(true)
			start := testfixture.WatchStartReply(epoch, testfixture.RespInt(10))
			first := fakeserver.FailoverPeer(t, &firstPrimary, epoch, "u8", func(_ *fakeserver.Server, cn net.Conn, line string) {
				if line != "WATCH CATALOG" {
					t.Error(line)
					return
				}
				firstPrimary.Store(false)
				secondPrimary.Store(true)
				fakeserver.WriteRaw(cn, start+snapshot(test.before, !test.incomplete)+failoverProgress(epoch, 10))
				// An incomplete inventory can remain on an open connection forever.
				if !test.incomplete {
					_ = cn.Close()
				}
			}, "watch_catalog")
			second := fakeserver.FailoverPeer(t, &secondPrimary, epoch, "u8", func(_ *fakeserver.Server, cn net.Conn, line string) {
				switch line {
				case "WATCH CATALOG":
					fakeserver.WriteRaw(cn, start+snapshot(test.after, true))
				case "UNWATCH":
					fakeserver.WriteSimple(cn, "OK")
				default:
					t.Error(line)
					fakeserver.WriteServerError(cn, "ERR INVALID_ARGUMENT unexpected resume")
				}
			}, "watch_catalog")
			c := connectFailover(t, first, second, 1)
			w, err := c.WatchCatalog(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			before := nextWatch(t, w).(*CatalogEvent)
			if before.Whole == test.incomplete || (len(before.Events) > 0) != test.before {
				t.Fatal(before)
			}
			if !test.incomplete {
				if _, ok := nextWatch(t, w).(*ProgressEvent); !ok {
					t.Fatal("missing initial progress")
				}
			}
			if gap, ok := nextWatch(t, w).(*ResyncEvent); !ok || gap.Position != before.Position {
				t.Fatal(gap)
			}
			after := nextWatch(t, w).(*CatalogEvent)
			if !after.Whole || (len(after.Events) > 0) != test.after || second.LastCommand(t) != "WATCH CATALOG" {
				t.Fatal(after, second.Commands())
			}
		})
	}
}

func TestSlotWatchFailoverRejectsMissingOrAdvancedSlot(t *testing.T) {
	for _, test := range []struct {
		name, epoch string
		recreated   bool
	}{
		{"missing", promotedEpoch, false},
		{"recreated on the same table", testfixture.WatchEpoch, true},
		{"recreated after promotion", promotedEpoch, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			oldEpoch := testfixture.WatchEpoch
			var oldPrimary, newPrimary atomic.Bool
			oldPrimary.Store(true)
			first := fakeserver.FailoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
				if fakeserver.VerbOf(command) == "WATCH" {
					schema := testfixture.WatchSchemaPush(oldEpoch, 101, 1, testfixture.FakeColumn(1, "id", "u8", false, true, testfixture.RespNull))
					fakeserver.WriteRaw(conn, testfixture.WatchStartReply(oldEpoch, testfixture.RespInt(10))+failoverProgress(oldEpoch, 100)+schema)
					oldPrimary.Store(false)
					newPrimary.Store(true)
					fakeserver.WriteServerError(conn, "ERR INTERNAL reason=slot_watch_failed watched table needs recovery")
					_ = conn.Close()
				}
			})
			second := fakeserver.FailoverPeer(t, &newPrimary, test.epoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
				if fakeserver.VerbOf(command) == "WATCH" {
					if test.recreated {
						fakeserver.WriteRaw(conn, testfixture.WatchStartReply(test.epoch, testfixture.RespInt(120))+failoverProgress(test.epoch, 121))
					} else {
						fakeserver.WriteServerError(conn, "ERR INVALID_ARGUMENT unknown feed slot: consumer")
					}
				}
			})
			c := connectFailover(t, first, second, 1)
			w, err := c.Watch(t.Context(), "", WatchOptions{Slot: "consumer", Takeover: true})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if first.LastCommand(t) != "WATCH world SLOT 'consumer' TAKEOVER" {
				t.Fatal(first.Commands())
			}
			if got := nextWatch(t, w).GetPosition(); got != (Position{Epoch: oldEpoch, Revision: 100}) {
				t.Fatal(got)
			}
			if got := nextWatch(t, w).GetPosition(); got != (Position{Epoch: oldEpoch, Revision: 101}) {
				t.Fatal(got)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			event, err := w.Next(ctx)
			if test.recreated {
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
			if second.LastCommand(t) != "WATCH world SLOT 'consumer' AFTER "+oldEpoch+" 100" {
				t.Fatal(second.Commands())
			}
		})
	}
}

func TestWatchConnectsForItsNamedTable(t *testing.T) {
	makePeer := func(primaryTable, epoch string) *fakeserver.Server {
		return fakeserver.New(t, func(server *fakeserver.Server, conn net.Conn, command string) {
			switch fakeserver.VerbOf(command) {
			case "HELLO":
				fakeserver.WriteRaw(conn, fakeserver.FailoverHello("mixed", false))
			case "DESCRIBE":
				table := strings.TrimPrefix(command, "DESCRIBE ")
				schema := fakeserver.FailoverSchema(epoch, "u8", table != primaryTable, false)
				fakeserver.WriteRaw(conn, strings.Replace(schema, testfixture.RespBulk("world"), testfixture.RespBulk(table), 1))
			case "WATCH":
				fakeserver.WriteRaw(conn, testfixture.WatchStartReply(epoch, testfixture.RespInt(10)))
			case "UNWATCH":
				fakeserver.WriteSimple(conn, "OK")
			default:
				fakeserver.GenericHandler(server, conn, command)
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
	if first.LastCommand(t) != "DESCRIBE maps" || second.LastCommand(t) != "WATCH maps" ||
		w.Start().Epoch != promotedEpoch || client.ServerInfo().Address != first.Addr() {
		t.Fatal(first.Commands(), second.Commands(), w.Start())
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
			first := fakeserver.FailoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
				switch command {
				case "WATCH world":
					fakeserver.WriteRaw(conn, testfixture.WatchStartReply(oldEpoch, testfixture.RespInt(10)))
				case "WATCH AREA 2 2 TO 3 3":
					reply := testfixture.WatchStartReply(oldEpoch, testfixture.RespInt(13))
					if delivered {
						reply += failoverProgress(oldEpoch, 13)
					}
					fakeserver.WriteRaw(conn, reply)
					oldPrimary.Store(false)
					newPrimary.Store(true)
					_ = conn.Close()
				}
			}, "watch_area_replace")
			second := fakeserver.FailoverPeer(t, &newPrimary, promotedEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
				switch fakeserver.VerbOf(command) {
				case "WATCH":
					fakeserver.WriteRaw(conn, testfixture.WatchStartReply(promotedEpoch, testfixture.RespInt(13))+failoverProgress(promotedEpoch, 15))
				case "UNWATCH":
					fakeserver.WriteSimple(conn, "OK")
				}
			}, "watch_area_replace")
			c := connectFailover(t, first, second, 1)
			w, err := c.Watch(t.Context(), "", WatchOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if p, err := w.ReplaceAreas(t.Context(), Area{CX0: 2, CY0: 2, CX1: 3, CY1: 3}); err != nil || p != (Position{Epoch: oldEpoch, Revision: 13}) {
				t.Fatal(p, err)
			}
			if !delivered {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				if _, err := w.Next(ctx); !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "before reaching its area change") {
					t.Fatal(err)
				}
				if second.AcceptedConns() != 2 {
					t.Fatal("watch reattached after an unconfirmed area cut", second.Commands())
				}
				return
			}
			if got := nextWatch(t, w).GetPosition(); got != (Position{Epoch: oldEpoch, Revision: 13}) {
				t.Fatal(got)
			}
			if got := nextWatch(t, w).GetPosition(); got != (Position{Epoch: promotedEpoch, Revision: 15}) {
				t.Fatal(got)
			}
			if second.LastCommand(t) != "WATCH world AREA 2 2 TO 3 3 AFTER "+oldEpoch+" 13" {
				t.Fatal(second.Commands())
			}
		})
	}
}

func TestWatchCloseInterruptsPrimaryDiscovery(t *testing.T) {
	epoch := testfixture.WatchEpoch
	var selected atomic.Bool
	resumeAttempt := make(chan struct{}, 1)
	first := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "HELLO":
			if selected.Load() {
				select {
				case resumeAttempt <- struct{}{}:
				default:
				}
				return // Leave the new HELLO in flight until Close cancels it.
			}
			fakeserver.WriteRaw(conn, fakeserver.FailoverHello("primary", false))
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, fakeserver.FailoverSchema(epoch, "u8", false, false))
		case "WATCH":
			selected.Store(true)
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(epoch, testfixture.RespInt(10)))
			_ = conn.Close()
		}
	})
	second := fakeserver.FailoverPeer(t, &atomic.Bool{}, promotedEpoch, "u8", fakeserver.GenericHandler)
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
	makePeer := func(role string) *fakeserver.Server {
		login := &fakeserver.Login{
			User: "mirror", Password: "password",
			Hello: func(signature string) string {
				return fakeserver.FailoverHelloWithSignature(signature, role, false, "replication_watch")
			},
		}
		return fakeserver.New(t, login.Handler(func(_ *fakeserver.Server, conn net.Conn, line string) {
			switch line {
			case "DESCRIBE world":
				fakeserver.WriteServerError(conn, "ERR NO_TABLE table 'world' does not exist")
			case "SHOW STATUS":
				fakeserver.WriteServerError(conn, "ERR PERMISSION_DENIED right=MONITOR%20or%20ADMIN table=* access denied")
			case "WATCH world REPLICATION":
				fakeserver.WriteRaw(conn, testfixture.WatchStartReply(epoch, testfixture.RespInt(100)))
			case "UNWATCH":
				fakeserver.WriteSimple(conn, "OK")
			}
		}))
	}
	first, second := makePeer("primary"), makePeer("follower")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	multi, err := NewClient(Options{Addresses: []string{first.Addr(), second.Addr()},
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
	for _, line := range first.Commands() {
		if fakeserver.VerbOf(line) == "WATCH" {
			t.Fatal("replication watch started without primary discovery")
		}
	}

	direct, err := NewClient(Options{URI: first.URI("mirror:password"), Table: "world"})
	if err != nil {
		t.Fatal(err)
	}
	defer direct.Close()
	watch, err := direct.WatchReplication(ctx, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	if watch.Start() != (Position{Epoch: epoch, Revision: 100}) || first.LastCommand(t) != "WATCH world REPLICATION" {
		t.Fatal(watch.Start(), first.Commands())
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
			first := fakeserver.FailoverPeer(t, &oldPrimary, oldEpoch, "u8", func(_ *fakeserver.Server, conn net.Conn, command string) {
				if fakeserver.VerbOf(command) == "WATCH" {
					fakeserver.WriteRaw(conn, testfixture.WatchStartReply(oldEpoch, testfixture.RespInt(10)))
					select {
					case <-publishSchema:
					case <-ctx.Done():
						return
					}
					fakeserver.WriteRaw(conn, testfixture.WatchSchemaPush(oldEpoch, 11, 2, renamed)+
						testfixture.WatchSchemaPush(oldEpoch, 12, 3, renamed))
					oldPrimary.Store(false)
					newPrimary.Store(true)
					_ = conn.Close()
				}
			})
			var attached atomic.Bool
			second := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, command string) {
				switch fakeserver.VerbOf(command) {
				case "HELLO":
					role := "follower"
					if newPrimary.Load() {
						role = "primary"
					}
					fakeserver.WriteRaw(conn, fakeserver.FailoverHello(role, false))
				case "DESCRIBE":
					version := int64(3)
					if tc.changeOnOpen && attached.Load() {
						version++
					}
					fakeserver.WriteRaw(conn, fakeserver.AppendMapFields(fakeserver.DescribeReply("world", version, []string{renamed, reused}),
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
					fakeserver.WriteRaw(conn, testfixture.WatchStartReply(tc.epoch, testfixture.RespInt(12))+change)
				case "UNWATCH":
					fakeserver.WriteSimple(conn, "OK")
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
			for _, command := range second.Commands() {
				if command == want {
					found = true
				}
			}
			if !found {
				t.Fatal(second.Commands())
			}
		})
	}
}

func fakeWatch(t *testing.T, frames string, columns []string) (*Client, *Watch) {
	t.Helper()
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "DESCRIBE":
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, columns))
		case "WATCH":
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+frames)
		case "UNWATCH":
			fakeserver.WriteSimple(cn, "OK")
		case "PING":
			fakeserver.WriteSimple(cn, "PONG")
		}
	}))
	c := newTestClient(t, server, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return c, w
}

func nextWatch(t *testing.T, w *Watch) Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	e, err := w.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestWatchTypedPushes(t *testing.T) {
	row := testfixture.RespArray(testfixture.RespInt(7), testfixture.RespInt(-2), testfixture.RespBool(true), ",1.25\r\n", ",2.5\r\n", testfixture.RespBulk("\x05"), testfixture.RespBulk("hello"), testfixture.RespBulk("\x00\xff"))
	frames := testfixture.ChangePush(1, testfixture.RespNull, row) + testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespNull, testfixture.RespNull)
	c, w := fakeWatch(t, frames, fakeserver.WorldColumns)
	if w.Start() != (Position{Epoch: testfixture.WatchEpoch, Revision: 10}) {
		t.Fatal(w.Start())
	}
	e := nextWatch(t, w).(*ChangeEvent)
	if e.Position.Revision != 11 || e.CommitTimeMs != 123 || *e.User != "writer" || e.SchemaVersion != 1 {
		t.Fatal(e)
	}
	b := e.Blocks[0]
	if b.X != int64(-1) || b.Y != (ChunkOffset{Chunk: math.MaxInt64, Offset: 3}) || b.Before != nil {
		t.Fatal(b)
	}
	want := Record{"id": uint64(7), "temp": int64(-2), "solid": true, "h": float32(1.25), "d": float64(2.5), "mask": Bits{N: 3, Bytes: []byte{5}}, "name": "hello", "blob": []byte{0, 255}}
	if !reflect.DeepEqual(b.After, want) {
		t.Fatalf("%#v != %#v", b.After, want)
	}
	if nextWatch(t, w).(*ResyncEvent).Position.Revision != 12 {
		t.Fatal("resync")
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestWatchSchemaCacheAndCloseDrain(t *testing.T) {
	old := []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}
	changed := []string{testfixture.FakeColumn(1, "v", "text(16)", false, false, testfixture.RespNull)}
	frames := testfixture.ChangePush(1, testfixture.RespArray(testfixture.RespInt(1)), testfixture.RespArray(testfixture.RespInt(2))) + testfixture.WatchSchemaPush(testfixture.WatchEpoch, 12, 2, changed...) + testfixture.ChangePush(2, testfixture.RespArray(testfixture.RespBulk("a")), testfixture.RespArray(testfixture.RespBulk("b")))
	_, w := fakeWatch(t, frames, old)
	if nextWatch(t, w).(*ChangeEvent).Blocks[0].After["v"] != uint64(2) {
		t.Fatal("old schema")
	}
	schema := nextWatch(t, w).(*SchemaEvent)
	schema.Columns[0].Name = "wrong"
	e := nextWatch(t, w).(*ChangeEvent)
	if e.Blocks[0].Before["v"] != "a" || e.Blocks[0].After["v"] != "b" {
		t.Fatal(e)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// Close must consume pushes even if the consumer never calls Next.
	_, w2 := fakeWatch(t, frames+frames, old)
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWatchUnknownSchemaFetch(t *testing.T) {
	col := []string{testfixture.FakeColumn(1, "v", "i8", false, false, testfixture.RespNull)}
	var mu sync.Mutex
	describes := 0
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "DESCRIBE":
			mu.Lock()
			describes++
			n := describes
			mu.Unlock()
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", int64(n), col))
		case "WATCH":
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+testfixture.ChangePush(2, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(-4))))
		case "UNWATCH":
			fakeserver.WriteSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if nextWatch(t, w).(*ChangeEvent).Blocks[0].After["v"] != int64(-4) {
		t.Fatal("schema lookup")
	}
	mu.Lock()
	defer mu.Unlock()
	if describes != 2 {
		t.Fatal(describes)
	}
}

func TestWatchErrors(t *testing.T) {
	for _, code := range []string{CodeNoTable, CodeBusy, CodeProtocol} {
		t.Run(code, func(t *testing.T) {
			s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
				if fakeserver.VerbOf(command) == "DESCRIBE" {
					fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
				} else {
					fakeserver.WriteServerError(cn, "ERR "+code+" refused")
				}
			}))
			c := newTestClient(t, s, nil)
			_, err := c.Watch(t.Context(), "world", WatchOptions{})
			var typed *Error
			if !errors.As(err, &typed) || typed.ServerCode != code {
				t.Fatalf("%v", err)
			}
		})
	}
	for _, frames := range []string{">3\r\n" + testfixture.RespBulk("resync") + testfixture.RespBulk("bad") + testfixture.RespInt(1), testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(1)))} {
		_, w := fakeWatch(t, frames, fakeserver.WorldColumns)
		_, err := w.Next(t.Context())
		if !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
}

func TestWatchCancellationAndConcurrentClose(t *testing.T) {
	_, w := fakeWatch(t, "", fakeserver.WorldColumns)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := w.Next(ctx); !errors.Is(err, ErrTimeout) {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { _, err := w.Next(t.Context()); result <- err }()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if err := <-result; !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestWatchLostConnection(t *testing.T) {
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		if fakeserver.VerbOf(command) == "DESCRIBE" {
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		} else if fakeserver.VerbOf(command) == "WATCH" {
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10)))
			cn.Close()
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Next(t.Context()); !errors.Is(err, ErrConnection) {
		t.Fatal(err)
	}
}

func TestWatchOptionsAndStartValidation(t *testing.T) {
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		if fakeserver.VerbOf(command) == "DESCRIBE" {
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		} else {
			fakeserver.WriteRaw(cn, "+OK bad 1\r\n")
		}
	}))
	c := newTestClient(t, s, nil)
	for _, opts := range []WatchOptions{
		{Area: &Area{CX0: 1, CY0: 0, CX1: 0, CY1: 0}},
		{After: &Position{Epoch: "bad", Revision: 1}},
	} {
		if _, err := c.Watch(t.Context(), "world", opts); !errors.Is(err, ErrProtocol) {
			t.Fatal(err)
		}
	}
	if _, err := c.Watch(t.Context(), "world", WatchOptions{
		Area:  &Area{CX0: -1, CY0: -2, CX1: 3, CY1: 4},
		After: &Position{Epoch: testfixture.WatchEpoch, Revision: math.MaxUint64},
	}); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if got := s.LastCommand(t); got != "WATCH world AREA -1 -2 TO 3 4 AFTER "+testfixture.WatchEpoch+" 18446744073709551615" {
		t.Fatal(got)
	}
}

func TestWatchHistoricalSchemaUnavailable(t *testing.T) {
	col := []string{testfixture.FakeColumn(1, "v", "i8", false, false, testfixture.RespNull)}
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		if fakeserver.VerbOf(command) == "DESCRIBE" {
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 2, col))
		} else if fakeserver.VerbOf(command) == "WATCH" {
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(1))))
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Next(t.Context()); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "schema version 1 unavailable") {
		t.Fatal(err)
	}
	if _, err := w.Next(t.Context()); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestPushOutsideWatchRejected(t *testing.T) {
	s := fakeserver.New(t, fakeserver.RespondWith(testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespNull, testfixture.RespNull)))
	c := newTestClient(t, s, nil)
	if err := c.Ping(t.Context()); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestWatchInvalidSchemaColumns(t *testing.T) {
	for name, columns := range map[string][]string{
		"empty":          {},
		"duplicate_name": {testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(2, "v", "u8", false, false, testfixture.RespNull)},
		"duplicate_id":   {testfixture.FakeColumn(1, "a", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(1, "b", "u8", false, false, testfixture.RespNull)},
	} {
		t.Run(name, func(t *testing.T) {
			_, w := fakeWatch(t, testfixture.WatchSchemaPush(testfixture.WatchEpoch, 11, 2, columns...), fakeserver.WorldColumns)
			if _, err := w.Next(t.Context()); !errors.Is(err, ErrProtocol) {
				t.Fatal(err)
			}
		})
	}
}

func TestWatchRejectsNestedPush(t *testing.T) {
	_, w := fakeWatch(t, testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.Push(testfixture.RespInt(11))), fakeserver.WorldColumns)
	if _, err := w.Next(t.Context()); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestWatchCloseCancelsSchemaHandshake(t *testing.T) {
	var mu sync.Mutex
	described := false
	stalled := make(chan struct{}, 1)
	server := fakeserver.New(t, func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "HELLO":
			mu.Lock()
			stop := described
			mu.Unlock()
			if stop {
				stalled <- struct{}{}
			} else {
				fakeserver.AnswerHello(cn, command)
			}
		case "DESCRIBE":
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		case "WATCH":
			mu.Lock()
			described = true
			mu.Unlock()
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+testfixture.ChangePush(2, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(1))))
		case "UNWATCH":
			fakeserver.WriteSimple(cn, "OK")
		}
	})
	c := newTestClient(t, server, func(o *Options) { o.ConnectTimeout = -1; o.CommandTimeout = -1 })
	w, err := c.Watch(t.Context(), "world", WatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pending := make(chan error, 1)
	go func() { _, err := w.Next(t.Context()); pending <- err }()
	select {
	case <-stalled:
	case <-time.After(3 * time.Second):
		t.Fatal("schema handshake did not start")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-pending:
		if !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close left Next blocked in HELLO")
	}
}

// catalogHello is a HELLO reply that advertises watch_catalog.
var catalogHello = fakeserver.HelloReplyWith(testfixture.RespNull, "watch_catalog")

func fakeCatalogServer(t *testing.T, hello string, frames string) *fakeserver.Server {
	t.Helper()
	return fakeserver.New(t, func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "HELLO":
			fakeserver.WriteRaw(cn, hello)
		case "WATCH":
			fakeserver.WriteRaw(cn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(5))+frames)
		case "UNWATCH":
			fakeserver.WriteSimple(cn, "OK")
		default:
			fakeserver.WriteServerError(cn, "ERR INVALID_ARGUMENT reason=invalid_argument unexpected "+command)
		}
	})
}

func TestWatchCatalogDecodesEvents(t *testing.T) {
	user := testfixture.RespMap("name", testfixture.RespBulk("bot"), "manages_users", testfixture.RespBool(false), "grants", testfixture.RespMap("world", testfixture.RespBulk("READ")),
		"server_rights", testfixture.RespArray(testfixture.RespBulk("MONITOR")), "verifiers", testfixture.RespInt(1))
	area := testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespInt(1), testfixture.RespInt(1))
	filters := testfixture.RespMap("area", area, "areas", testfixture.RespArray(area), "column_ids", testfixture.RespNull, "columns", testfixture.RespNull,
		"no_before", testfixture.RespBool(true), "chunks", testfixture.RespBool(false), "channels", testfixture.RespArray(testfixture.RespBulk("world.changes")))
	slot := testfixture.RespMap("filters", filters, "owner", testfixture.RespBulk("bot"))
	whole := testfixture.Push(testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(6), testfixture.RespInt(1000), testfixture.RespNull, testfixture.RespArray(
		testfixture.CatalogEntry("table", "create", "world", testfixture.RespNull, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns)),
		testfixture.CatalogEntry("user", "create", "bot", testfixture.RespNull, user),
		testfixture.CatalogEntry("slot", "create", "consumer", testfixture.RespBulk("world"), slot),
	), testfixture.RespNull, testfixture.RespBool(true))
	dropped := testfixture.Push(testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(7), testfixture.RespInt(1001), testfixture.RespBulk("admin"), testfixture.RespArray(
		testfixture.CatalogEntry("table", "drop", "world", testfixture.RespNull, testfixture.RespNull),
		testfixture.CatalogEntry("user", "alter", "bot", testfixture.RespNull, testfixture.RespMap(
			"name", testfixture.RespBulk("bot"), "manages_users", testfixture.RespBool(false),
			"requires_channel_binding", testfixture.RespBool(false), "verifiers", testfixture.RespInt(1),
			"grants", testfixture.RespMap(), "server_rights", testfixture.RespArray(testfixture.RespBulk("MONITOR")),
		)),
	), testfixture.RespNull, testfixture.RespBool(false))
	progress := testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(8))
	resync := testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(9), testfixture.RespNull, testfixture.RespNull)
	tableChange := testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespNull)
	server := fakeCatalogServer(t, fakeserver.HelloReplyWith(testfixture.RespNull, "watch_catalog", "watch_channel"), whole+dropped+progress+resync+tableChange)
	client := newTestClient(t, server, nil)
	watch, err := client.WatchCatalog(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	if watch.Start() != (Position{Epoch: testfixture.WatchEpoch, Revision: 5}) {
		t.Fatal(watch.Start())
	}

	event := nextWatch(t, watch).(*CatalogEvent)
	if event.Position.Revision != 6 || event.CommitTimeMs != 1000 || event.User != nil || event.Txn != nil || len(event.Events) != 3 || !event.Whole {
		t.Fatalf("%+v", event)
	}
	table, err := event.Events[0].TableSchema()
	if err != nil || table.Table != "world" || len(table.Columns) != len(fakeserver.WorldColumns) {
		t.Fatalf("%+v %v", table, err)
	}
	if _, err := event.Events[0].UserData(); err == nil {
		t.Fatal("a table entry decoded as a user")
	}
	bot, err := event.Events[1].UserData()
	if err != nil || bot.Name != "bot" || bot.Grants["world"] != RightRead || !slices.Equal(bot.ServerRights, []Right{RightMonitor}) || bot.Verifiers != 1 {
		t.Fatalf("%+v %v", bot, err)
	}
	consumer, err := event.Events[2].SlotData()
	if err != nil || *event.Events[2].Table != "world" || *consumer.Owner != "bot" || !consumer.Filters.NoBefore ||
		!slices.Equal(consumer.Filters.Area, []int64{0, 0, 1, 1}) || !slices.Equal(consumer.Filters.Channels, []string{"world.changes"}) {
		t.Fatalf("%+v %v", consumer, err)
	}

	event = nextWatch(t, watch).(*CatalogEvent)
	if *event.User != "admin" || *event.Events[0].Action != "drop" || event.Whole || len(event.Events) != 2 {
		t.Fatalf("%+v", event)
	}
	if table, err := event.Events[0].TableSchema(); table != nil || err != nil {
		t.Fatalf("a drop decoded as %+v %v", table, err)
	}
	bot, err = event.Events[1].UserData()
	if err != nil || bot.Name != "bot" || len(bot.Grants) != 0 || *event.Events[1].Action != "alter" {
		t.Fatalf("drop grant update: %+v %v", bot, err)
	}
	if nextWatch(t, watch).(*ProgressEvent).Position.Revision != 8 {
		t.Fatal("progress")
	}
	if resync := nextWatch(t, watch).(*ResyncEvent); resync.Position.Revision != 9 || resync.ParentEpoch != nil {
		t.Fatalf("%+v", resync)
	}
	if err := watch.Ack(t.Context(), 8); err == nil {
		t.Fatal("a catalog watch accepted ACK")
	}
	// A table change has no place in a catalog stream.
	if _, err := watch.Next(t.Context()); !errors.Is(err, ErrProtocol) {
		t.Fatalf("got %v, want ErrProtocol", err)
	}
}

func TestWatchCatalogNeedsTheFeature(t *testing.T) {
	server := fakeCatalogServer(t, fakeserver.HelloReply, "")
	client := newTestClient(t, server, nil)
	if _, err := client.WatchCatalog(t.Context()); !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), "watch_catalog") {
		t.Fatalf("got %v, want a watch_catalog error", err)
	}
	if slices.Contains(server.Commands(), "WATCH CATALOG") {
		t.Fatal("WATCH CATALOG was sent to a server without the feature")
	}
}

func TestWatchCatalogClosesWithUnwatch(t *testing.T) {
	server := fakeCatalogServer(t, catalogHello, "")
	client := newTestClient(t, server, nil)
	watch, err := client.WatchCatalog(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := watch.Close(); err != nil {
		t.Fatal(err)
	}
	if commands := server.Commands(); !slices.Contains(commands, "UNWATCH") {
		t.Fatalf("got statements %q", commands)
	}
}

const replacementWatchEpoch = "fedcba9876543210fedcba9876543210"

func TestWatchProjectionFallbackAfterRename(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var describes atomic.Int32
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "DESCRIBE":
			version, name := int64(1), "old"
			if describes.Add(1) > 2 {
				version, name = 2, "renamed"
			}
			columns := []string{testfixture.FakeColumn(1, name, "u8", false, false, testfixture.RespNull),
				testfixture.FakeColumn(2, "ignored", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(3, "text", "text(16)", false, false, testfixture.RespNull)}
			description := strings.Replace(fakeserver.DescribeReply("world", version, columns), "%6\r\n", "%10\r\n", 1) +
				testfixture.RespBulk("epoch") + testfixture.RespBulk(testfixture.WatchEpoch) + testfixture.RespBulk("revision") + testfixture.RespInt(10) +
				testfixture.RespBulk("dims") + testfixture.RespInt(2) + testfixture.RespBulk("chunk_columns") + testfixture.RespArray(testfixture.FakeColumn(4, "owner", "u8", false, false, testfixture.RespNull))
			fakeserver.WriteRaw(cn, description)
		case "WATCH":
			// The new schema is available only through DESCRIBE. Its column
			// name changed while the projection's stable IDs and order did not.
			fakeserver.WriteRaw(cn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(10))+
				testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(2),
					testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, testfixture.RespArray(testfixture.RespBulk("selected"), testfixture.RespInt(7)))),
					testfixture.RespNull, testfixture.RespNull, testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(9))))))
		case "UNWATCH":
			fakeserver.WriteSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, server, nil)
	w, err := c.Watch(ctx, "world", WatchOptions{Columns: []string{"text", "old"}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	event, err := w.Next(ctx)
	change, ok := event.(*ChangeEvent)
	if err != nil || !ok || len(change.Blocks) != 1 || len(change.ChunkChanges) != 1 ||
		!reflect.DeepEqual(change.Blocks[0].After, Record{"text": "selected", "renamed": uint64(7)}) ||
		!reflect.DeepEqual(change.ChunkChanges[0].After, Record{"owner": uint64(9)}) || describes.Load() != 3 {
		t.Fatal("renamed projection fallback", event, err, describes.Load())
	}
}

func TestWatchProjectionEpochBinding(t *testing.T) {
	for _, mode := range []string{"start_race", "resync", "schema_then_rename", "unprojected_schema_add"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			announced := strings.Contains(mode, "schema")
			projected := mode != "unprojected_schema_add"
			var describes atomic.Int32
			newEpoch := replacementWatchEpoch
			if !projected {
				newEpoch = testfixture.WatchEpoch
			}
			version := int64(1)
			if announced {
				version = 2
			}
			server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
				switch fakeserver.VerbOf(command) {
				case "DESCRIBE":
					epoch, schemaVersion := testfixture.WatchEpoch, int64(1)
					columns := []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespNull)}
					n := describes.Add(1)
					if n > 2 || n > 1 && (!projected || mode == "start_race") {
						epoch, schemaVersion = newEpoch, version
						name := "id"
						if announced {
							name = "renamed"
						}
						columns = []string{testfixture.FakeColumn(1, "unused", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(2, name, "u8", false, false, testfixture.RespNull)}
						if !projected {
							columns = []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespNull), testfixture.FakeColumn(2, "added", "u8", false, false, testfixture.RespNull)}
						}
					}
					description := strings.Replace(fakeserver.DescribeReply("world", schemaVersion, columns), "%6\r\n", "%10\r\n", 1) +
						testfixture.RespBulk("epoch") + testfixture.RespBulk(epoch) + testfixture.RespBulk("revision") + testfixture.RespInt(10) +
						testfixture.RespBulk("dims") + testfixture.RespInt(2) + testfixture.RespBulk("chunk_columns") + testfixture.RespArray()
					fakeserver.WriteRaw(cn, description)
				case "WATCH":
					startEpoch := newEpoch
					if mode == "resync" || mode == "schema_then_rename" {
						startEpoch = testfixture.WatchEpoch
					}
					frames := testfixture.RespMap("epoch", testfixture.RespBulk(startEpoch), "revision", testfixture.RespInt(10))
					if mode == "resync" {
						frames += testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(newEpoch), testfixture.RespInt(10), testfixture.RespNull, testfixture.RespNull)
					}
					if announced {
						id := int64(2)
						if !projected {
							id = 1
						}
						frames += testfixture.WatchSchemaPush(newEpoch, 10, 1, testfixture.FakeColumn(id, "id", "u8", false, false, testfixture.RespNull))
					}
					row := testfixture.RespArray(testfixture.RespInt(7))
					if !projected {
						row = testfixture.RespArray(testfixture.RespInt(7), testfixture.RespInt(9))
					}
					frames += testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(newEpoch), testfixture.RespInt(11), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(version),
						testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, row)), testfixture.RespNull, testfixture.RespNull, testfixture.RespArray())
					fakeserver.WriteRaw(cn, frames)
				case "UNWATCH":
					fakeserver.WriteSimple(cn, "OK")
				}
			}))
			c := newTestClient(t, server, nil)
			var names []string
			if projected {
				names = []string{"id"}
			}
			w, err := c.Watch(ctx, "world", WatchOptions{Columns: names})
			if mode == "start_race" {
				if !errors.Is(err, ErrProtocol) || w != nil {
					t.Fatal("accepted a replacement during setup", w, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if projected {
				names[0] = "unused"
			}
			if mode == "resync" || announced {
				event, err := w.Next(ctx)
				if err != nil || event.GetPosition().Epoch != newEpoch {
					t.Fatal("new epoch announcement", event, err)
				}
				if announced {
					schema, ok := event.(*SchemaEvent)
					if !ok || len(schema.Columns) != 1 {
						t.Fatal("projected schema", event)
					}
					schema.Columns[0].ID = 99
					schema.Columns[0].Name = "caller mutation"
				} else if _, ok := event.(*ResyncEvent); !ok {
					t.Fatal("resync", event)
				}
			}
			event, err := w.Next(ctx)
			change, ok := event.(*ChangeEvent)
			want := Record{"id": uint64(7)}
			if announced && projected {
				want = Record{"renamed": uint64(7)}
			} else if !projected {
				want["added"] = uint64(9)
			}
			wantDescribes := int32(2)
			if projected {
				wantDescribes++
			}
			if err != nil || !ok || len(change.Blocks) != 1 || !reflect.DeepEqual(change.Blocks[0].After, want) || describes.Load() != wantDescribes {
				t.Fatal("epoch-owned projection", event, err, describes.Load())
			}
		})
	}
}

func TestProjectedWatchResumesAcrossReplacedTable(t *testing.T) {
	saved := Position{Epoch: testfixture.WatchEpoch, Revision: 10}
	resync := func(epoch string) string {
		return testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(epoch), testfixture.RespInt(20), testfixture.RespNull, testfixture.RespNull)
	}
	change := func(epoch string) string {
		return testfixture.Push(testfixture.RespBulk("change"), testfixture.RespBulk(epoch), testfixture.RespInt(21), testfixture.RespInt(123), testfixture.RespNull, testfixture.RespInt(1),
			testfixture.RespArray(testfixture.RespArray(testfixture.RespInt(0), testfixture.RespInt(0), testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(7)))), testfixture.RespNull, testfixture.RespNull, testfixture.RespArray())
	}
	for _, tc := range []struct {
		name          string
		startRevision int64
		changed       bool // The table changes between the two DESCRIBEs.
		pushes        string
		opens, reads  bool
	}{
		{"resync first", 10, false, resync(replacementWatchEpoch) + change(replacementWatchEpoch), true, true},
		{"data without resync", 10, false, change(replacementWatchEpoch), true, false},
		{"data of another table", 10, false, change(testfixture.WatchEpoch), true, false},
		{"resync to another table", 10, false, resync(testfixture.WatchEpoch), true, false},
		{"start is not the request", 11, false, "", false, false},
		{"layout changed", 10, true, "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var attached atomic.Bool
			server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
				switch fakeserver.VerbOf(command) {
				case "DESCRIBE":
					version := int64(1)
					if tc.changed && attached.Load() {
						version = 2
					}
					fakeserver.WriteRaw(cn, fakeserver.AppendMapFields(
						fakeserver.DescribeReply("world", version, []string{testfixture.FakeColumn(1, "id", "u8", false, false, testfixture.RespNull)}),
						testfixture.RespMap("epoch", testfixture.RespBulk(replacementWatchEpoch), "revision", testfixture.RespInt(20))))
				case "WATCH":
					attached.Store(true)
					fakeserver.WriteRaw(cn, testfixture.WatchStartReply(saved.Epoch, testfixture.RespInt(tc.startRevision))+tc.pushes)
				case "UNWATCH":
					fakeserver.WriteSimple(cn, "OK")
				}
			}))
			c := newTestClient(t, server, nil)
			w, err := c.Watch(ctx, "world", WatchOptions{Columns: []string{"id"}, After: &saved})
			if !tc.opens {
				if w != nil || !errors.Is(err, ErrProtocol) || !attached.Load() {
					t.Fatal(w, err)
				}
				return
			}
			if err != nil || w.Start() != saved {
				t.Fatal(w, err)
			}
			defer w.Close()
			event, err := w.Next(ctx)
			if !tc.reads {
				if event != nil || !errors.Is(err, ErrProtocol) {
					t.Fatal("accepted an unconfirmed epoch", event, err)
				}
				return
			}
			if _, ok := event.(*ResyncEvent); err != nil || !ok || event.GetPosition().Epoch != replacementWatchEpoch {
				t.Fatal(event, err)
			}
			event, err = w.Next(ctx)
			row, ok := event.(*ChangeEvent)
			if err != nil || !ok || len(row.Blocks) != 1 || !reflect.DeepEqual(row.Blocks[0].After, Record{"id": uint64(7)}) {
				t.Fatal(event, err)
			}
		})
	}
}

func TestDirectProjectionRefusesUnverifiedIDs(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{true: "missing epoch", false: "two renames"}[legacy], func(t *testing.T) {
			var attached atomic.Bool
			s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
				switch fakeserver.VerbOf(line) {
				case "DESCRIBE":
					version, first, second := int64(1), "a", "b"
					if attached.Load() && !legacy {
						version, first, second = 3, "c", "a"
					}
					desc := fakeserver.DescribeReply("world", version, []string{
						testfixture.FakeColumn(1, first, "u8", false, false, testfixture.RespNull),
						testfixture.FakeColumn(2, second, "u8", false, false, testfixture.RespNull),
					})
					if !legacy {
						desc = fakeserver.AppendMapFields(desc, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", ":10\r\n"))
					}
					fakeserver.WriteRaw(conn, desc)
				case "WATCH":
					// WATCH binds the reused name to column 2. No schema push
					// precedes the first projected change.
					attached.Store(true)
					fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, ":10\r\n")+
						testfixture.ChangePush(3, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(7))))
				}
			}))
			c := newTestClient(t, s, nil)
			w, err := c.Watch(t.Context(), "world", WatchOptions{Columns: []string{"a"}})
			if w != nil || !errors.Is(err, ErrProtocol) || !attached.Load() {
				t.Fatal(w, err, s.Commands())
			}
		})
	}
}

func slotReply(acked, retained string) string {
	return testfixture.RespMap("table", testfixture.RespBulk("world"), "name", testfixture.RespBulk("consumer"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch), "acked", acked, "retained_bytes", retained, "lost", testfixture.RespBool(true))
}

func TestSlotsStatementsAndTypes(t *testing.T) {
	const maxUnsigned = "(18446744073709551615\r\n"
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		if strings.HasPrefix(command, "SHOW SLOTS") {
			fakeserver.WriteRaw(cn, testfixture.RespArray(slotReply(maxUnsigned, maxUnsigned)))
		} else {
			fakeserver.WriteSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, func(o *Options) { o.Table = "world" })
	if err := c.CreateSlot(t.Context(), "", "consumer"); err != nil {
		t.Fatal(err)
	}
	if s.LastCommand(t) != "CREATE SLOT 'consumer' ON world" {
		t.Fatal(s.Commands())
	}
	if err := c.DropSlot(t.Context(), "world", "consumer"); err != nil {
		t.Fatal(err)
	}
	if s.LastCommand(t) != "DROP SLOT 'consumer' ON world" {
		t.Fatal(s.Commands())
	}
	for _, table := range []string{"", "world"} {
		got, err := c.Slots(t.Context(), table)
		if len(got) == 1 {
			if len(got[0].Fields) != 6 {
				t.Fatal("missing raw slot fields")
			}
			got[0].Fields = nil
		}
		if err != nil || !reflect.DeepEqual(got, []Slot{{Table: "world", Name: "consumer", Epoch: testfixture.WatchEpoch, Acked: math.MaxUint64, RetainedBytes: math.MaxUint64, Lost: true}}) {
			t.Fatal(got, err)
		}
		want := "SHOW SLOTS"
		if table != "" {
			want += " ON world"
		}
		if s.LastCommand(t) != want {
			t.Fatal(s.Commands())
		}
	}
	p, err := NewPool(PoolOptions{Options: Options{URI: s.URI("")}, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.CreateSlot(t.Context(), "world", "consumer"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Slots(t.Context(), "world"); err != nil {
		t.Fatal(err)
	}
	if err := p.DropSlot(t.Context(), "world", "consumer"); err != nil {
		t.Fatal(err)
	}
}

func TestSlotsInvalidInputAndReplies(t *testing.T) {
	for _, name := range []string{"", "bad'name", "Upper", strings.Repeat("a", 64)} {
		c, _ := NewClient(Options{})
		if err := c.CreateSlot(t.Context(), "world", name); !errors.Is(err, ErrProtocol) {
			t.Fatal(name, err)
		}
		if err := c.DropSlot(t.Context(), "world", name); !errors.Is(err, ErrProtocol) {
			t.Fatal(name, err)
		}
		if name != "" {
			if _, err := c.Watch(t.Context(), "world", WatchOptions{Slot: name}); !errors.Is(err, ErrProtocol) {
				t.Fatal(name, err)
			}
		}
	}
	for _, frame := range []string{testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(1)), testfixture.RespArray(testfixture.RespMap()), testfixture.RespArray(slotReply(testfixture.RespInt(-1), testfixture.RespInt(1))), testfixture.RespArray(slotReply(testfixture.RespBulk("1"), testfixture.RespInt(1))), testfixture.RespArray(slotReply(testfixture.RespInt(1), testfixture.RespInt(-1))), testfixture.RespArray(testfixture.RespMap("table", testfixture.RespBulk("world"), "table", testfixture.RespBulk("world")))} {
		t.Run(frame, func(t *testing.T) {
			s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, _ string) { fakeserver.WriteRaw(cn, frame) }))
			c := newTestClient(t, s, nil)
			if _, err := c.Slots(t.Context(), ""); !errors.Is(err, ErrProtocol) {
				t.Fatal(err)
			}
		})
	}
}

func TestSlotWatchAckNoReplyAndRecoverableError(t *testing.T) {
	commands := make(chan string, 8)
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "DESCRIBE":
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}))
		case "WATCH":
			commands <- command
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(2))))
		case "ACK":
			commands <- command
			if command == "ACK 11" {
				fakeserver.WriteServerError(cn, "ERR INVALID_ARGUMENT rejected")
				fakeserver.WriteRaw(cn, testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespNull, testfixture.RespNull))
			}
		case "UNWATCH":
			commands <- command
			fakeserver.WriteSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{
		Slot:  "consumer",
		Area:  &Area{CX0: 0, CY0: 0, CX1: 1, CY1: 1},
		After: &Position{Epoch: testfixture.WatchEpoch, Revision: 10},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if got := <-commands; got != "WATCH world SLOT 'consumer' AREA 0 0 TO 1 1 AFTER "+testfixture.WatchEpoch+" 10" {
		t.Fatal(got)
	}
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if err := w.Ack(t.Context(), 10); err != nil {
		t.Fatal(err)
	} // no reply; must return
	if got := <-commands; got != "ACK 10" {
		t.Fatal(got)
	}
	nextWatch(t, w)
	if err := w.Ack(t.Context(), 11); err != nil {
		t.Fatal(err)
	}
	if got := <-commands; got != "ACK 11" {
		t.Fatal(got)
	}
	if _, err := w.Next(t.Context()); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	}
	if nextWatch(t, w).GetPosition().Revision != 12 {
		t.Fatal("stream ended after ACK rejection")
	}
	if err := w.Ack(t.Context(), 10); err != nil {
		t.Fatal("lower ACK after rejection:", err)
	}
	if got := <-commands; got != "ACK 10" {
		t.Fatal(got)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := <-commands; got != "UNWATCH" {
		t.Fatal(got)
	}
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	_, ordinary := fakeWatch(t, "", fakeserver.WorldColumns)
	if err := ordinary.Ack(t.Context(), 10); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestSlotAckBoundOnlyAdvancesOnChanges(t *testing.T) {
	commands := make(chan string, 8)
	columns := []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}
	frames := testfixture.WatchSchemaPush(testfixture.WatchEpoch, 11, 1, columns...) +
		testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(2))) +
		testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespNull, testfixture.RespNull) +
		testfixture.WatchSchemaPush(testfixture.WatchEpoch, 13, 2, columns...)
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "DESCRIBE":
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, columns))
		case "WATCH":
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10))+frames)
		case "ACK":
			commands <- command
		case "UNWATCH":
			fakeserver.WriteSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, ok := nextWatch(t, w).(*SchemaEvent); !ok {
		t.Fatal("expected historical schema")
	}
	if err := w.Ack(t.Context(), 11); !errors.Is(err, ErrProtocol) {
		t.Fatal("historical schema advanced ACK bound:", err)
	}
	if err := w.Ack(t.Context(), 10); err != nil {
		t.Fatal("start position ACK:", err)
	}
	if _, ok := nextWatch(t, w).(*ChangeEvent); !ok {
		t.Fatal("expected change")
	}
	if err := w.Ack(t.Context(), 11); err != nil {
		t.Fatal("returned change ACK:", err)
	}
	if _, ok := nextWatch(t, w).(*ResyncEvent); !ok {
		t.Fatal("expected resync")
	}
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrProtocol) {
		t.Fatal("resync advanced ACK bound:", err)
	}
	if _, ok := nextWatch(t, w).(*SchemaEvent); !ok {
		t.Fatal("expected live schema")
	}
	if err := w.Ack(t.Context(), 13); !errors.Is(err, ErrProtocol) {
		t.Fatal("live schema advanced ACK bound:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"ACK 10", "ACK 11"} {
		select {
		case got := <-commands:
			if got != want {
				t.Fatal(got, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("missing", want)
		}
	}
	select {
	case got := <-commands:
		t.Fatal("unexpected ACK:", got)
	default:
	}
}

func TestSlotCloseDiscardsAckRejections(t *testing.T) {
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "DESCRIBE":
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		case "WATCH":
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10)))
		case "UNWATCH":
			fakeserver.WriteRaw(cn, "-ERR INVALID_ARGUMENT rejected ACK\r\n+OK\r\n")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Ack(t.Context(), 10); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("closing must discard recoverable ACK rejection:", err)
	}
	if _, err := w.Next(t.Context()); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestSlotWatchStartupInvalidArgument(t *testing.T) {
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		if fakeserver.VerbOf(command) == "DESCRIBE" {
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		} else {
			fakeserver.WriteServerError(cn, "ERR INVALID_ARGUMENT denied")
		}
	}))
	c := newTestClient(t, s, nil)
	if _, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"}); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	}
}

func TestSlotWatchTakeoverPendingWire(t *testing.T) {
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		if fakeserver.VerbOf(command) == "DESCRIBE" {
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		} else {
			fakeserver.WriteServerError(cn, "ERR SLOT_BUSY reason=takeover_pending feed slot ownership handoff is pending")
		}
	}))
	c := newTestClient(t, s, nil)
	_, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer", Takeover: true})
	var typed *Error
	if !IsCode(err, CodeSlotBusy) || !errors.As(err, &typed) || typed.Metadata.Reason != "takeover_pending" {
		t.Fatalf("got %v, want SLOT_BUSY reason=takeover_pending", err)
	}
}

func TestSlotAckUint64AndConcurrentControls(t *testing.T) {
	received := make(chan string, 16)
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, command string) {
		switch fakeserver.VerbOf(command) {
		case "DESCRIBE":
			fakeserver.WriteRaw(cn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		case "WATCH":
			fakeserver.WriteRaw(cn, testfixture.WatchStartReply(testfixture.WatchEpoch, "(18446744073709551615\r\n"))
		case "ACK":
			received <- command
		case "UNWATCH":
			received <- command
			fakeserver.WriteSimple(cn, "OK")
		}
	}))
	c := newTestClient(t, s, nil)
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.Ack(canceled, math.MaxUint64); !errors.Is(err, ErrTimeout) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.Ack(t.Context(), math.MaxUint64); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	for range 8 {
		if got := <-received; got != "ACK 18446744073709551615" {
			t.Fatal(got)
		}
	}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := <-received; got != "UNWATCH" {
		t.Fatal(got)
	}
}

func TestSlotOwner(t *testing.T) {
	s := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, cn net.Conn, _ string) { fakeserver.WriteSimple(cn, "OK") }))
	c := newTestClient(t, s, nil)
	if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", SlotOptions{Columns: []string{"id"}, IfNotExists: true, Owner: "reader"}); err != nil {
		t.Fatal(err)
	}
	if got := s.LastCommand(t); got != "CREATE SLOT IF NOT EXISTS 'consumer' ON world COLUMNS (id) OWNER reader" {
		t.Fatal(got)
	}
	if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", SlotOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := s.LastCommand(t); got != "CREATE SLOT 'consumer' ON world" {
		t.Fatal(got)
	}
	sent := len(s.Commands())
	for _, owner := range []string{"Reader", "bad name", "x'", "1st"} {
		if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", SlotOptions{Owner: owner}); !errors.Is(err, ErrProtocol) {
			t.Fatal(owner, err)
		}
	}
	if len(s.Commands()) != sent {
		t.Fatal("invalid owner reached the server", s.Commands())
	}

	reader := "reader"
	withOwner := func(owner string) string {
		return testfixture.RespArray(testfixture.RespMap("table", testfixture.RespBulk("world"), "name", testfixture.RespBulk("consumer"), "epoch", testfixture.RespBulk(testfixture.WatchEpoch), "acked", testfixture.RespInt(1), "retained_bytes", testfixture.RespInt(0), "lost", testfixture.RespBool(false), "owner", owner))
	}
	for frame, want := range map[string]*string{withOwner(testfixture.RespBulk("reader")): &reader, withOwner(testfixture.RespNull): nil, testfixture.RespArray(slotReply(testfixture.RespInt(1), testfixture.RespInt(0))): nil} {
		server := fakeserver.New(t, fakeserver.RespondWith(frame))
		slots, err := newTestClient(t, server, nil).Slots(t.Context(), "")
		if err != nil || len(slots) != 1 || !reflect.DeepEqual(slots[0].Owner, want) {
			t.Fatal(frame, slots, err)
		}
	}
	for _, invalid := range []string{testfixture.RespBulk("Reader"), testfixture.RespBulk(""), testfixture.RespInt(1), testfixture.RespArray()} {
		server := fakeserver.New(t, fakeserver.RespondWith(withOwner(invalid)))
		if _, err := newTestClient(t, server, nil).Slots(t.Context(), ""); !errors.Is(err, ErrProtocol) {
			t.Fatal(invalid, err)
		}
	}
}

func TestSlotWatchContinuesAfterAdmissionRefusals(t *testing.T) {
	server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch fakeserver.VerbOf(line) {
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
		case "WATCH":
			fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10)))
		case "ACK":
			if line == "ACK 11" {
				fakeserver.WriteRaw(conn, "-ERR BUSY reason=user_admission_memory insufficient memory\r\n"+failoverProgress(testfixture.WatchEpoch, 12))
				return
			}
			fakeserver.WriteRaw(conn, "-ERR RATE_LIMITED reason=statements_per_sec retry_after_ms=25 statement quota reached\r\n"+
				testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11)))
		case "UNWATCH":
			fakeserver.WriteSimple(conn, "OK")
		}
	}))
	c := newTestClient(t, server, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	w, err := c.Watch(ctx, "world", WatchOptions{Slot: "consumer"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Ack(ctx, 10); err != nil {
		t.Fatal(err)
	}
	event, err := w.Next(ctx)
	var refused *Error
	if event != nil || !errors.As(err, &refused) || !IsCode(err, CodeRateLimited) || refused.Command != "ACK" ||
		refused.RetryClass != RetryBackoff || refused.Metadata.RetryAfterMS == nil || *refused.Metadata.RetryAfterMS != 25 {
		t.Fatalf("ACK refusal: %v, %v", event, err)
	}
	event, err = w.Next(ctx)
	progress, ok := event.(*ProgressEvent)
	if err != nil || !ok || progress.Position != (Position{Epoch: testfixture.WatchEpoch, Revision: 11}) {
		t.Fatalf("progress after ACK refusal: %v, %v", event, err)
	}
	if err := w.Ack(ctx, 11); err != nil {
		t.Fatal(err)
	}
	event, err = w.Next(ctx)
	if event != nil || !errors.As(err, &refused) || !IsCode(err, CodeBusy) || refused.Command != "ACK" || refused.Metadata.Reason != "user_admission_memory" {
		t.Fatal(event, err)
	}
	if progress := nextWatch(t, w).(*ProgressEvent); progress.Position.Revision != 12 {
		t.Fatal(progress)
	}
	if err := w.Close(); err != nil || server.LastCommand(t) != "UNWATCH" {
		t.Fatalf("failed to unwatch on the original socket: %v", err)
	}
}

func TestWatchCloseReturnsAdmissionRefusal(t *testing.T) {
	for _, test := range []struct{ code, reply string }{
		{CodeRateLimited, "-ERR RATE_LIMITED reason=statements_per_sec retry_after_ms=25 statement quota reached\r\n"},
		{CodeBusy, "-ERR BUSY reason=user_admission_memory insufficient memory\r\n"},
	} {
		t.Run(test.code, func(t *testing.T) {
			server := fakeserver.New(t, fakeserver.WithHello(func(_ *fakeserver.Server, conn net.Conn, line string) {
				switch fakeserver.VerbOf(line) {
				case "DESCRIBE":
					fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", 1, fakeserver.WorldColumns))
				case "WATCH":
					fakeserver.WriteRaw(conn, testfixture.WatchStartReply(testfixture.WatchEpoch, testfixture.RespInt(10)))
				case "UNWATCH":
					fakeserver.WriteRaw(conn, test.reply)
				}
			}))
			c := newTestClient(t, server, nil)
			w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer"})
			if err != nil {
				t.Fatal(err)
			}
			err = w.Close()
			var refused *Error
			if !errors.As(err, &refused) || !IsCode(err, test.code) || refused.Command != "UNWATCH" ||
				(test.code == CodeRateLimited && (refused.Metadata.RetryAfterMS == nil || *refused.Metadata.RetryAfterMS != 25)) {
				t.Fatalf("UNWATCH refusal: %+v", err)
			}
		})
	}
}

func TestFoundationProgressDeliveryAckAndFilters(t *testing.T) {
	acked := make(chan string, 4)
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, statement string) {
		switch fakeserver.VerbOf(statement) {
		case "HELLO":
			fakeserver.WriteRaw(conn, testfixture.FoundationHelloReply())
		case "DESCRIBE":
			fakeserver.WriteRaw(conn, fakeserver.EpochDescription(testfixture.WatchEpoch, 1, "id"))
		case "CREATE":
			if statement != "CREATE SLOT IF NOT EXISTS 'consumer' ON world AREA -1 -2 TO 3 4 COLUMNS (id) NO BEFORE CHUNKS" {
				t.Errorf("slot: %s", statement)
			}
			fakeserver.WriteSimple(conn, "OK")
		case "WATCH":
			if statement != "WATCH world SLOT 'consumer' COLUMNS (id) NO BEFORE CHUNKS TAKEOVER ACK TIMEOUT 1000" {
				t.Errorf("watch: %s", statement)
			}
			fakeserver.WriteRaw(conn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(10), "extra", testfixture.RespNull)+testfixture.Push(testfixture.RespBulk("future"), testfixture.RespArray("(18446744073709551616\r\n"))+testfixture.FoundationSchemaPush(2)+testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespNull)+testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(13), testfixture.RespNull, testfixture.RespNull, testfixture.RespNull))
		case "ACK":
			acked <- statement
		case "UNWATCH":
			fakeserver.WriteSimple(conn, "OK")
		}
	})
	c := newTestClient(t, server, nil)
	if err := c.CreateSlotWithOptions(t.Context(), "world", "consumer", SlotOptions{
		Area: &Area{CX0: -1, CY0: -2, CX1: 3, CY1: 4}, Columns: []string{"id"},
		NoBefore: true, Chunks: true, IfNotExists: true,
	}); err != nil {
		t.Fatal(err)
	}
	w, err := c.Watch(t.Context(), "world", WatchOptions{Slot: "consumer", Columns: []string{"id"}, NoBefore: true, Chunks: true, Takeover: true, AckTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Ack(t.Context(), 12); !errors.Is(err, ErrProtocol) {
		t.Fatal("undelivered progress advanced ACK", err)
	}
	if _, ok := nextWatch(t, w).(*SchemaEvent); !ok {
		t.Fatal("schema")
	}
	if err := w.Ack(t.Context(), 11); !errors.Is(err, ErrProtocol) {
		t.Fatal("schema advanced ACK", err)
	}
	if nextWatch(t, w).(*ProgressEvent).Position.Revision != 12 {
		t.Fatal("progress")
	}
	if err := w.Ack(t.Context(), 12); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-acked:
		if got != "ACK 12" {
			t.Fatal(got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ACK did not reach server")
	}
	if _, ok := nextWatch(t, w).(*ResyncEvent); !ok {
		t.Fatal("resync")
	}
	if err := w.Ack(t.Context(), 13); !errors.Is(err, ErrProtocol) {
		t.Fatal("resync advanced ACK", err)
	}
	for _, opts := range []WatchOptions{{Takeover: true}, {AckTimeout: time.Second}, {Slot: "consumer", AckTimeout: -1}, {Slot: "consumer", AckTimeout: time.Nanosecond}, {Columns: []string{}}, {Columns: []string{"id", "id"}}} {
		if _, err := c.Watch(t.Context(), "world", opts); !errors.Is(err, ErrProtocol) {
			t.Fatal(opts, err)
		}
	}
}

func TestWatchAreaReplacementDrainsOldPushAndKeepsRecoverableError(t *testing.T) {
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "watch_area_replace"))
		case "DESCRIBE world":
			fakeserver.WriteRaw(conn, fakeserver.DescribeReply("world", 1, []string{testfixture.FakeColumn(1, "n", "u8", false, false, testfixture.RespNull)}))
		case "WATCH world AREA 0 0 TO 0 0":
			fakeserver.WriteRaw(conn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(10)))
		case "WATCH AREA 1 0 0 TO 1 0 0":
			fakeserver.WriteRaw(conn, "-ERR INVALID_ARGUMENT reason=invalid_argument wrong dimensions\r\n")
		case "WATCH AREA 1 0 TO 1 0, AREA 2 0 TO 2 0":
			fakeserver.WriteRaw(conn, testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(11))+
				testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", testfixture.RespInt(11))+
				testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12)))
		case "UNWATCH":
			fakeserver.WriteSimple(conn, "OK")
		default:
			fakeserver.WriteRaw(conn, "-ERR SYNTAX reason=syntax unexpected statement\r\n")
		}
	})
	c := newTestClient(t, server, nil)
	ctx := t.Context()
	w, err := c.Watch(ctx, "world", WatchOptions{Area: &Area{CX0: 0, CY0: 0, CX1: 0, CY1: 0}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.ReplaceAreas3D(ctx, Area3D{CX0: 1, CY0: 0, CZ0: 0, CX1: 1, CY1: 0, CZ1: 0}); !IsCode(err, CodeInvalidArgument) {
		t.Fatal(err)
	}
	type positionResult struct {
		position Position
		err      error
	}
	result := make(chan positionResult, 1)
	go func() {
		position, err := w.ReplaceAreas(ctx,
			Area{CX0: 1, CY0: 0, CX1: 1, CY1: 0},
			Area{CX0: 2, CY0: 0, CX1: 2, CY1: 0},
		)
		result <- positionResult{position, err}
	}()
	if old := nextWatch(t, w).GetPosition(); old.Revision != 11 {
		t.Fatal(old)
	}
	replaced := <-result
	if replaced.err != nil || replaced.position != (Position{Epoch: testfixture.WatchEpoch, Revision: 11}) {
		t.Fatal(replaced)
	}
	if newer := nextWatch(t, w).GetPosition(); newer.Revision != 12 {
		t.Fatal(newer)
	}
}

func TestCatalogAfterWire(t *testing.T) {
	server := fakeserver.New(t, func(_ *fakeserver.Server, conn net.Conn, line string) {
		switch line {
		case "HELLO 3":
			fakeserver.WriteRaw(conn, fakeserver.HelloReplyWith(testfixture.RespNull, "watch_catalog"))
		case "UNWATCH":
			fakeserver.WriteSimple(conn, "OK")
		default:
			fakeserver.WriteRaw(conn, testfixture.RespMap("epoch", testfixture.RespBulk(testfixture.WatchEpoch), "revision", "(18446744073709551615\r\n"))
		}
	})
	c := newTestClient(t, server, nil)
	position := Position{Epoch: testfixture.WatchEpoch, Revision: math.MaxUint64}
	w, err := c.WatchCatalogAfter(t.Context(), position)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.Start() != position || server.LastCommand(t) != "WATCH CATALOG AFTER "+testfixture.WatchEpoch+" 18446744073709551615" {
		t.Fatalf("start=%+v, command=%q", w.Start(), server.LastCommand(t))
	}
}

func TestWatchWaitInterleavedProgress(t *testing.T) {
	columns := []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}
	progress := testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(10))
	schema := testfixture.WatchSchemaPush(testfixture.WatchEpoch, 11, 1, columns...)
	for _, frames := range []string{progress + schema + progress, schema + progress} {
		_, w := fakeWatch(t, frames+testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(7))), columns)
		event := testclient.NextExpected(t, w, "change", 11, 1)
		change := event.(*ChangeEvent)
		if len(change.Blocks) != 1 || change.Blocks[0].After["v"] != uint64(7) {
			t.Fatal(change)
		}
	}
}

func TestWatchWaitRejectsUnexpectedEvents(t *testing.T) {
	for _, event := range []Event{
		&ProgressEvent{Position: Position{Epoch: testfixture.WatchEpoch, Revision: 9}},
		&ProgressEvent{Position: Position{Epoch: testfixture.WatchEpoch, Revision: 11}},
		&ProgressEvent{Position: Position{Epoch: strings.Repeat("f", 32), Revision: 10}},
		&SchemaEvent{Position: Position{Epoch: testfixture.WatchEpoch, Revision: 11}, Version: 2},
		&ResyncEvent{Position: Position{Epoch: testfixture.WatchEpoch, Revision: 11}},
		&CatalogEvent{Position: Position{Epoch: testfixture.WatchEpoch, Revision: 11}},
		&ChangeEvent{Position: Position{Epoch: testfixture.WatchEpoch, Revision: 12}, SchemaVersion: 1},
	} {
		t.Run(fmt.Sprintf("%T/%v", event, event.GetPosition()), func(t *testing.T) {
			_, err := testclient.WaitEvent(t.Context(), func(context.Context) (Event, error) { return event, nil }, Position{Epoch: testfixture.WatchEpoch, Revision: 10}, "change", 11, 1)
			if err == nil {
				t.Fatal("unexpected event was accepted", event)
			}
		})
	}
}

func TestWatchWaitContextBoundsProgress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	deadline, _ := ctx.Deadline()
	calls := 0
	_, err := testclient.WaitEvent(ctx, func(supplied context.Context) (Event, error) {
		calls++
		got, ok := supplied.Deadline()
		if supplied != ctx || !ok || got != deadline {
			t.Fatal("progress renewed the supplied context/deadline")
		}
		if calls == 2 {
			cancel() // An explicit signal, rather than waiting on a timer or sleeping.
		}
		return &ProgressEvent{Position: Position{Epoch: testfixture.WatchEpoch, Revision: 10}}, nil
	}, Position{Epoch: testfixture.WatchEpoch, Revision: 10}, "change", 11, 1)
	if calls != 2 || !errors.Is(err, ErrTimeout) || !errors.Is(err, context.Canceled) {
		t.Fatal(calls, err)
	}
	expired, stop := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer stop()
	_, err = testclient.WaitEvent(expired, func(context.Context) (Event, error) {
		t.Fatal("expired wait attempted another read")
		return nil, nil
	}, Position{Epoch: testfixture.WatchEpoch, Revision: 10}, "change", 11, 1)
	if !errors.Is(err, ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("expired wait lost the deadline error", err)
	}
	_, w := fakeWatch(t, "", []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)})
	if _, err := testclient.WaitEvent(ctx, w.Next, w.Start(), "change", 11, 1); !errors.Is(err, ErrTimeout) {
		t.Fatal("cancelled wait did not stop", err)
	}
}

func TestWatchWaitSchemaAndResync(t *testing.T) {
	columns := []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}
	progress := testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(10))
	schema := testfixture.WatchSchemaPush(testfixture.WatchEpoch, 11, 1, columns...)
	_, w := fakeWatch(t, progress+schema+progress+testfixture.ChangePush(1, testfixture.RespNull, testfixture.RespArray(testfixture.RespInt(7))), columns)
	if e := testclient.NextExpected(t, w, "schema", 11, 1).(*SchemaEvent); e.Version != 1 {
		t.Fatal(e)
	}
	// Schema at 11 did not deliver a mutation: progress 10 is still valid.
	if e := testclient.NextExpected(t, w, "change", 11, 1).(*ChangeEvent); e.Blocks[0].After["v"] != uint64(7) {
		t.Fatal(e)
	}
	_, resumed := fakeWatch(t, progress+testfixture.Push(testfixture.RespBulk("resync"), testfixture.RespBulk(testfixture.WatchEpoch), testfixture.RespInt(12), testfixture.RespNull, testfixture.RespNull), columns)
	if e := testclient.NextExpected(t, resumed, "resync", 12, 1).(*ResyncEvent); e.Position.Revision != 12 {
		t.Fatal(e)
	}
}

func TestWatchWaitMalformedProgress(t *testing.T) {
	columns := []string{testfixture.FakeColumn(1, "v", "u8", false, false, testfixture.RespNull)}
	for _, revision := range []string{testfixture.RespBulk("10"), "(18446744073709551616\r\n"} {
		_, w := fakeWatch(t, testfixture.Push(testfixture.RespBulk("progress"), testfixture.RespBulk(testfixture.WatchEpoch), revision), columns)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		_, err := testclient.WaitEvent(ctx, w.Next, w.Start(), "change", 11, 1)
		cancel()
		if !errors.Is(err, ErrProtocol) {
			t.Fatal("malformed progress did not fail decoding", err)
		}
	}
}

func catalogSnapshotFields() []string {
	// A version-one committed DESCRIBE descriptor needs no schema histories.
	// The catalog feed omits the table's revision.
	descriptor := fakeserver.DescribeReply("world", 1, []string{
		testfixture.FakeColumn(1, "v", "u8", false, false, "_\r\n"),
		testfixture.FakeColumn(2, "n", "bytes(8)", false, false, testfixture.RespBulk("\x00\r\n\xff")),
	})
	descriptor = strings.Replace(descriptor, "%6\r\n", "%9\r\n", 1) +
		testfixture.RespBulk("epoch") + testfixture.RespBulk(strings.Repeat("b", 32)) +
		testfixture.RespBulk("dims") + ":2\r\n" +
		testfixture.RespBulk("chunk_columns") + "*0\r\n"
	return []string{testfixture.RespBulk("catalog"), testfixture.RespBulk(testfixture.WatchEpoch), ":6\r\n",
		":1000\r\n", "_\r\n", testfixture.RespArray(testfixture.CatalogEntry("table", "create", "world", "_\r\n", descriptor)), "_\r\n"}
}

func TestCatalogReplayMarkerAndFrames(t *testing.T) {
	fields := catalogSnapshotFields()
	snapshot := testfixture.Push(append(slices.Clone(fields), "#t\r\n", testfixture.RespBulk("snapshot"))...)
	withExtra := testfixture.Push(append(slices.Clone(fields), "#t\r\n", testfixture.RespBulk("snapshot"), ":0\r\n")...)
	delta := testfixture.Push(append(slices.Clone(fields), "#f\r\n", testfixture.RespBulk("delta"))...)
	incomplete := testfixture.Push(append(slices.Clone(fields), "#f\r\n", testfixture.RespBulk("incomplete"))...)
	legacy := testfixture.Push(append(slices.Clone(fields), "#t\r\n")...)
	future := testfixture.Push(append(slices.Clone(fields), "#t\r\n", testfixture.RespBulk("future"))...)
	s := fakeCatalogServer(t, catalogHello, withExtra+delta+incomplete+legacy+future)
	c := newTestClient(t, s, nil)
	watch, err := c.WatchCatalog(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	for _, want := range []struct {
		marker string
		whole  bool
		frame  string
	}{
		{"snapshot", true, snapshot}, {"delta", false, delta}, {"incomplete", false, ""}, {"", true, ""}, {"future", true, ""},
	} {
		event := nextWatch(t, watch).(*CatalogEvent)
		if event.Marker != want.marker || event.Whole != want.whole || string(event.ApplyBytes()) != want.frame {
			t.Fatalf("marker %q, whole %t, replay frame %q", event.Marker, event.Whole, event.ApplyBytes())
		}
	}
}
