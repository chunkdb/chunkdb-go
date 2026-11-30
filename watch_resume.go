package chunkdb

import (
	"context"
	"errors"
	"strconv"
	"strings"
)

// Each connection owns its push and retirement channels. Retiring an old
// connection cannot close the channels of a replacement subscription.
type watchSubscription struct {
	*Watch
	pushes chan Reply
	done   chan struct{}
}

type watchResume struct {
	// controlGate protects the current areas and their transition.
	prefix, areas, suffix string
	feature               string
	areaCut               Position

	// ackMu protects the resume position.
	position Position
	stopped  bool

	failure error // terminal resume validation error, under nextGate
}

func (c *Client) newWatch(table, slot, feature string) *Watch {
	client := c.copyOptions()
	if table != "" && len(client.opts.addresses) != 0 {
		client.opts.table = table
		client.opts.uri.Path = "/" + table
	}
	return newWatchOn(client, table, slot, feature)
}

func newWatchOn(client *Client, table, slot, feature string) *Watch {
	w := &Watch{
		client: client, table: table, slot: slot,
		catalog: feature == "watch_catalog", replication: feature == "replication_watch",
		closing: make(chan struct{}), nextGate: make(chan struct{}, 1), controlGate: make(chan struct{}, 1),
	}
	w.ackContext, w.ackCancel = context.WithCancel(context.Background())
	return w
}

func (w *Watch) attach(ctx context.Context, cn *conn, statement, feature string) (Position, *watchSubscription, error) {
	const command = "WATCH"
	if feature != "" && !cn.info.Supports(feature) {
		return Position{}, nil, requestErrorf(command, "the server does not support %s", feature)
	}
	if err := checkLimits(cn.info, command, statement, nil); err != nil {
		return Position{}, nil, err
	}
	subscription := &watchSubscription{Watch: w, pushes: make(chan Reply), done: make(chan struct{})}
	cn.mu.Lock()
	if cn.failed {
		err := cn.termErr
		cn.mu.Unlock()
		return Position{}, nil, err
	}
	cn.watch = subscription
	cn.watchStarted = false
	cn.mu.Unlock()
	reply, err := w.client.execOn(ctx, cn, command, statement, nil)
	if err != nil {
		return Position{}, nil, err
	}
	start, err := parsePositionMap(reply)
	if err != nil {
		return Position{}, nil, err
	}
	if w.member {
		w.assignment, err = parseSlotAssignment(reply)
	}
	return start, subscription, err
}

// Publish the accepted subscription only after validating its resume state.
func (w *Watch) useSubscription(cn *conn, subscription *watchSubscription) {
	w.conn, w.pushes, w.done = cn, subscription.pushes, subscription.done
}

func (w *Watch) describeOn(ctx context.Context, cn *conn) (*Schema, error) {
	const command = "DESCRIBE"
	statement := command + " " + w.table
	if err := checkLimits(cn.info, command, statement, nil); err != nil {
		return nil, err
	}
	reply, err := w.client.execOn(ctx, cn, command, statement, nil)
	if err != nil {
		return nil, err
	}
	return parseSchema(reply)
}

// resumeProjection resolves saved IDs in the epoch that assigned them. The
// server takes names in WATCH and has no epoch or schema guard for projections.
func (w *Watch) resumeProjection(ctx context.Context, cn *conn) (string, *Schema, error) {
	if w.columnNames == nil {
		return "", nil, nil
	}
	schema, err := w.describeOn(ctx, cn)
	if err != nil {
		return "", nil, err
	}
	if schema.Epoch == "" || schema.Epoch != w.columnEpoch {
		return "", nil, protocolErrorf("WATCH", "projected columns cannot be verified in table epoch %s; rebuild and reopen the watch", schema.Epoch)
	}
	projected, err := w.projectSchema(schema, schema.Epoch)
	if err != nil {
		return "", nil, err
	}
	names := make([]string, len(projected.Columns))
	for i, column := range projected.Columns {
		names[i] = column.Name
	}
	return " COLUMNS (" + strings.Join(names, ", ") + ")", projected, nil
}

// A schema change between resolving IDs and opening WATCH could bind a reused
// name to a different ID. Verify on the same endpoint before delivering pushes.
func (w *Watch) verifyProjection(ctx context.Context, cn *conn, before *Schema) error {
	after, err := w.describe(ctx, cn)
	if err != nil {
		return err
	}
	if before.Epoch != after.Epoch || before.Version != after.Version {
		return protocolErrorf("WATCH", "table schema changed while opening its projected watch; reopen the watch")
	}
	return nil
}

func checkSlotResumeStart(start, requested Position) error {
	if start.Revision > requested.Revision {
		return protocolErrorf("WATCH", "slot starts at %s revision %d, ahead of requested %s revision %d; rebuild state",
			start.Epoch, start.Revision, requested.Epoch, requested.Revision)
	}
	return nil
}

func watchAfter(statement string, after *Position) string {
	if after == nil || after.Epoch == "" {
		return statement
	}
	return statement + " AFTER " + after.Epoch + " " + strconv.FormatUint(after.Revision, 10)
}

func (w *Watch) enableResume(prefix, areas, suffix, feature string, after *Position) {
	if len(w.client.opts.addresses) == 0 {
		return
	}
	w.resume = &watchResume{prefix: prefix, areas: areas, suffix: suffix, feature: feature}
	if after != nil {
		w.resume.position = *after
	} else if !w.catalog && w.slot == "" {
		w.resume.position = w.start
	}
	// Catalog watches without AFTER still owe the consumer a snapshot.
	// Slots without AFTER may still owe the consumer a restore resync.
}

func (r *watchResume) advance(position Position) {
	if !r.stopped && (position.Epoch != r.position.Epoch || position.Revision > r.position.Revision) {
		r.position = position
	}
}

func (w *Watch) recordWatchPosition(event Event) {
	position := event.GetPosition()
	switch event.(type) {
	case *ChangeEvent, *ProgressEvent, *ChunksEvent:
		w.ackMu.Lock()
		if position.Epoch == w.delivered.Epoch && position.Revision > w.delivered.Revision {
			w.delivered = position
		}
		if w.resume != nil {
			w.resume.advance(position)
		}
		w.ackMu.Unlock()
	case *SchemaEvent, *CatalogEvent, *ReplicationSchemaEvent, *ReplicationEvent, *ReplicationCollectEvent, *ReplicationCompactEvent:
		// Slots can send schema metadata at the same position as a
		// still-undelivered commit.
		if w.resume != nil && w.slot == "" {
			w.ackMu.Lock()
			w.resume.advance(position)
			w.ackMu.Unlock()
		}
	case *ResyncEvent:
		if w.catalog && w.resume != nil {
			w.ackMu.Lock()
			w.resume.position = Position{}
			w.ackMu.Unlock()
		} else {
			w.stopResume()
		}
	}
}

func (w *Watch) stopResume() {
	if w.resume != nil {
		w.ackMu.Lock()
		w.resume.stopped = true
		w.ackMu.Unlock()
	}
}

func (w *Watch) canResume(err error) bool {
	if w.resume == nil || errors.Is(err, ErrClosed) {
		return false
	}
	w.ackMu.Lock()
	stopped := w.resume.stopped
	w.ackMu.Unlock()
	if stopped {
		return false
	}
	if isTransportFailure(err) {
		return true
	}
	var serverErr *Error
	if !errors.As(err, &serverErr) || serverErr.ServerCode != CodeInternal {
		return false
	}
	reason := serverErr.Metadata.Reason
	return reason == "watch_feed_failed" || (w.slot != "" && reason == "slot_watch_failed")
}

// Next holds nextGate here. controlGate keeps the socket swap ordered with
// ACK, WATCH AREA and Close, all of which use the current watch connection.
func (w *Watch) resumeWatch(ctx context.Context) error {
	resumeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(w.ackContext, cancel)
	defer stop()
	select {
	case w.controlGate <- struct{}{}:
	case <-w.closing:
		return closedError("WATCH")
	case <-ctx.Done():
		return timeoutErrorf("WATCH", ctx.Err(), "%s", ctx.Err())
	}
	defer func() { <-w.controlGate }()

	w.ackMu.Lock()
	position := w.resume.position
	w.ackMu.Unlock()
	// An area reply can precede a resync if the server dropped buffered
	// old-area pushes. Until a delivered event reaches the transition, we
	// cannot replay the missing interval with just the new filter.
	if cut := w.resume.areaCut; cut.Epoch != "" && (position.Epoch != cut.Epoch || position.Revision < cut.Revision) {
		w.stopResume()
		return connectionErrorf("WATCH", w.conn.terminalError(), "watch disconnected before reaching its area change at revision %d; resume or rebuild state", cut.Revision)
	}
	err := w.reattach(resumeCtx, position)
	if err == nil {
		w.resume.areaCut = Position{}
	}
	select {
	case <-w.closing:
		return closedError("WATCH")
	default:
		return err
	}
}

func (w *Watch) reattach(ctx context.Context, position Position) (err error) {
	cn, err := w.client.connection(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = cn.shutdown(err)
			if errors.Is(err, ErrProtocol) {
				w.resume.failure = err
			}
		}
	}()
	columns, projected, err := w.resumeProjection(ctx, cn)
	if err != nil {
		return err
	}
	statement := w.resume.prefix + w.resume.areas + columns + w.resume.suffix
	start, subscription, err := w.attach(ctx, cn, watchAfter(statement, &position), w.resume.feature)
	if err != nil {
		return err
	}
	if w.slot != "" {
		if position.Epoch == "" {
			// Reattach without AFTER so the server still reports a pending
			// slot restore resync. The original start bounds this attach.
			position = w.start
			if start.Epoch != position.Epoch {
				return protocolErrorf("WATCH", "slot epoch changed before a position was delivered; rebuild state")
			}
		}
		if err := checkSlotResumeStart(start, position); err != nil {
			return err
		}
	}
	if projected != nil {
		if err := w.verifyProjection(ctx, cn, projected); err != nil {
			return err
		}
		w.cacheSchema(projected)
	}
	w.useSubscription(cn, subscription)
	if w.slot != "" {
		w.ackMu.Lock()
		if start.Epoch != w.delivered.Epoch {
			w.delivered = Position{Epoch: start.Epoch}
		}
		w.ackMu.Unlock()
	}
	return nil
}
