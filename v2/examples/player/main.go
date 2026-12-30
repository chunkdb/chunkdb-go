// Run with CHUNKDB_URI=chunk://admin:password@127.0.0.1:4242/ go run ./examples/player.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
)

const (
	table = "world_player"
	side  = 16 // blocks on each side of a chunk
	view  = 1  // chunks that the player sees on each side of its own
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "player:", err)
		os.Exit(1)
	}
}

// around returns the chunks that a player at this block sees.
func around(x, y int64) chunkdb.Area {
	cx, cy := x>>4, y>>4 // 16 blocks on each side, also below zero
	return chunkdb.Area{CX0: cx - view, CY0: cy - view, CX1: cx + view, CY1: cy + view}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	uri := os.Getenv("CHUNKDB_URI")
	if uri == "" {
		return fmt.Errorf("set CHUNKDB_URI to your server URI, for example chunk://admin:password@127.0.0.1:4242/")
	}
	client, err := chunkdb.ConnectURI(ctx, uri)
	if err != nil {
		// The URI holds the password, so this program repeats nothing about it.
		return errors.New("cannot connect: check CHUNKDB_URI, the login and that the server runs")
	}
	defer client.Close()
	if _, err := client.Migrate(ctx, []chunkdb.Migration{{
		Name: "world_player_schema", Statement: "CREATE TABLE world_player (tile u8) CHUNK 16 x 16",
	}}); err != nil {
		return err
	}
	for cx := int64(0); cx < 5; cx++ {
		if _, err := client.SetBlock(ctx, table, cx*side, 0, chunkdb.Record{"tile": cx + 1}); err != nil {
			return err
		}
	}

	x, y := int64(24), int64(0)
	world, err := client.SubscribeArea(ctx, table, chunkdb.AreaOptions{Area: ptr(around(x, y))})
	if err != nil {
		return err
	}
	defer world.Close()
	fmt.Printf("player at %d %d sees %d chunks\n", x, y, world.Len())

	// Another player changes a visible block.
	if _, err := client.SetBlock(ctx, table, 32, 0, chunkdb.Record{"tile": 9}); err != nil {
		return err
	}
	// Move returns at once. Next reports what left and what came into view.
	for changed, moved := false, false; !changed || !moved || !world.Complete(); {
		event, err := world.Next(ctx)
		if err != nil {
			return err
		}
		switch e := event.(type) {
		case *chunkdb.AreaChangeEvent:
			for _, change := range e.Chunks {
				if change.Chunk == nil {
					fmt.Printf("chunk %d %d is empty\n", change.CX, change.CY)
					continue
				}
				chunk, err := change.Chunk.Decode()
				if err != nil {
					return err
				}
				fmt.Printf("chunk %d %d changed: tile %v\n", change.CX, change.CY, chunk.Columns["tile"][0])
			}
			changed = true
			x += side
			if err := world.Move(around(x, y)); err != nil {
				return err
			}
		case *chunkdb.AreaMoveEvent:
			moved = true
			for _, chunk := range e.Released {
				fmt.Printf("chunk %d %d left\n", chunk.CX, chunk.CY)
			}
		case *chunkdb.AreaLoadEvent:
			for _, chunk := range e.Chunks {
				fmt.Printf("chunk %d %d loaded\n", chunk.CX, chunk.CY)
			}
		case *chunkdb.AreaResetEvent:
			// The cache is empty. Load events fill it again.
			fmt.Printf("world reset: %s\n", e.Reason)
		}
	}
	fmt.Printf("player at %d %d sees %d chunks\n", x, y, world.Len())
	return world.Close()
}

func ptr[T any](value T) *T { return &value }
