package chunkdb

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/testfixture"
)

func TestGatheredPipelinedBlockReplies(t *testing.T) {
	const first = "GET BLOCK 0 0 FROM world COLUMNS id"
	const second = "GET BLOCK 1 0 FROM world COLUMNS id"
	queued := make(chan struct{})
	server := newFakeServer(t, withHello(func(_ *fakeServer, conn net.Conn, line string) {
		switch line {
		case first:
			close(queued)
		case second:
			writeRaw(conn, testfixture.RespArray(testfixture.RespInt(42))+testfixture.RespNull)
		case "PING":
			writeSimple(conn, "PONG")
		}
	}))
	c := newTestClient(t, server, func(o *Options) { o.PipelineDepth = 2 })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	firstResult := make(chan result, 1)
	go func() {
		reply, err := c.Do(ctx, first)
		firstResult <- result{reply: reply, err: err}
	}()
	select {
	case <-queued:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if reply, err := c.Do(ctx, second); err != nil || reply.Kind != ReplyNull {
		t.Fatal(reply, err)
	}
	got := <-firstResult
	if got.err != nil || got.reply.Kind != ReplyArray || len(got.reply.Array) != 1 {
		t.Fatal(got)
	}
	if n, ok := got.reply.Array[0].Uint64(); !ok || n != 42 {
		t.Fatal(got)
	}
	if err := c.Ping(ctx); err != nil || server.acceptedConns() != 1 {
		t.Fatal(err, server.acceptedConns())
	}
}
