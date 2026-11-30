package chunkdb

import (
	"errors"
	"net"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestPromoteTableWireAndEpochCache(t *testing.T) {
	result := func(table, parent string) string {
		return testfixture.RespMap("table", testfixture.RespBulk(table), "epoch", testfixture.RespBulk(replacementWatchEpoch),
			"parent_epoch", testfixture.RespBulk(parent), "fork_revision", "(18446744073709551615\r\n", "future", testfixture.RespNull)
	}
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		switch line {
		case "DESCRIBE world":
			writeRaw(conn, describeReply("world", 1, worldColumns))
		case "PROMOTE TABLE world":
			writeRaw(conn, result("world", testfixture.WatchEpoch))
		case "PROMOTE TABLE malformed":
			writeRaw(conn, result("malformed", "not-an-epoch"))
		case "PROMOTE TABLE fenced":
			writeServerError(conn, "ERR OUTCOME_UNKNOWN stage=table_promotion table=fenced publication unconfirmed")
		default:
			t.Error("unexpected statement", line)
			writeServerError(conn, "ERR INVALID_ARGUMENT unexpected statement")
		}
	}))
	c := newTestClient(t, server, func(o *Options) { o.Table = "world" })
	ctx := t.Context()
	if _, err := c.Schema(ctx, ""); err != nil || c.cachedSchema("world") == nil {
		t.Fatal(err)
	}
	promoted, err := c.PromoteTable(ctx, "")
	want := PromotionResult{Table: "world", Epoch: replacementWatchEpoch, Parent: Position{testfixture.WatchEpoch, ^uint64(0)}}
	if err != nil || promoted != want || c.cachedSchema("world") != nil {
		t.Fatal(promoted, err)
	}
	if _, err := c.PromoteTable(ctx, "malformed"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := c.PromoteTable(ctx, "fenced"); !IsCode(err, CodeOutcomeUnknown) {
		t.Fatal(err)
	}
	if _, err := c.Schema(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Do(ctx, "PROMOTE TABLE world"); err != nil || c.cachedSchema("world") != nil {
		t.Fatal(err)
	}
}

func TestPromoteTableRejectsRoutedClient(t *testing.T) {
	opts := Options{URI: "chunk://127.0.0.1:1234,127.0.0.1:1235/world"}
	c, err := NewClient(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.PromoteTable(t.Context(), ""); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err := c.Do(t.Context(), "PROMOTE TABLE world"); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	p, err := NewPool(PoolOptions{Options: opts, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.PromoteTable(t.Context(), ""); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}
