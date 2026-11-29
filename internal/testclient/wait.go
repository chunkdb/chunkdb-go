package testclient

import (
	"context"
	"fmt"
	"testing"
	"time"

	chunkdb "github.com/chunkdb/chunkdb-go/v2"
)

// One context covers the entire wait, including periodic progress. Next has
// already decoded each event; only expected ancillary events may be skipped.
func WaitEvent(ctx context.Context, next func(context.Context) (chunkdb.Event, error), from chunkdb.Position, kind string, revision, schemaVersion uint64) (chunkdb.Event, error) {
	frontier := from.Revision
	for {
		if err := ctx.Err(); err != nil {
			return nil, &chunkdb.Error{Kind: chunkdb.KindTimeout, Phase: chunkdb.PhaseTimeout, Command: "WATCH wait",
				Message: fmt.Sprintf("waiting for %s at revision %d: %s", kind, revision, err), Err: err}
		}
		event, err := next(ctx)
		if err != nil {
			return nil, fmt.Errorf("waiting for %s at revision %d: %w", kind, revision, err)
		}
		position := event.GetPosition()
		if position.Epoch != from.Epoch {
			return nil, fmt.Errorf("waiting for %s: unexpected epoch in %#v", kind, event)
		}
		switch e := event.(type) {
		case *chunkdb.ProgressEvent:
			ceiling := revision
			if kind == "change" || kind == "chunks" {
				if revision == 0 {
					return nil, fmt.Errorf("mutation revision must be positive")
				}
				ceiling-- // Progress cannot pass a mutation that is still pending.
			}
			if position.Revision < frontier || position.Revision > ceiling {
				return nil, fmt.Errorf("waiting for %s: progress %d outside [%d,%d]", kind, position.Revision, frontier, ceiling)
			}
			frontier = position.Revision
			continue
		case *chunkdb.SchemaEvent:
			if e.Version != schemaVersion || position.Revision > revision {
				return nil, fmt.Errorf("waiting for %s: wrong schema %#v", kind, event)
			}
			if kind == "change" || kind == "chunks" {
				continue
			}
			if kind != "schema" {
				return nil, fmt.Errorf("waiting for %s: unexpected schema %#v", kind, event)
			}
		case *chunkdb.ChangeEvent:
			if kind != "change" || e.SchemaVersion != schemaVersion {
				return nil, fmt.Errorf("waiting for %s: unexpected change %#v", kind, event)
			}
		case *chunkdb.ChunksEvent:
			if kind != "chunks" || e.SchemaVersion != schemaVersion {
				return nil, fmt.Errorf("waiting for %s: unexpected chunks %#v", kind, event)
			}
		case *chunkdb.ResyncEvent:
			if kind != "resync" {
				return nil, fmt.Errorf("waiting for %s: rebuild after resync %#v", kind, event)
			}
		default:
			return nil, fmt.Errorf("waiting for %s: unexpected event %#v", kind, event)
		}
		if position.Revision != revision || position.Revision < frontier {
			return nil, fmt.Errorf("waiting for %s at revision %d: wrong position %#v", kind, revision, position)
		}
		return event, nil
	}
}

func NextExpected(t *testing.T, w *chunkdb.Watch, kind string, revision, schemaVersion uint64, after ...chunkdb.Position) chunkdb.Event {
	t.Helper()
	from := w.Start()
	if len(after) != 0 {
		from = after[0] // Ordinary AFTER may replay below the current producer frontier.
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	event, err := WaitEvent(ctx, w.Next, from, kind, revision, schemaVersion)
	if err != nil {
		t.Fatal(err)
	}
	return event
}
