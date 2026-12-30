package chunkdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/areastate"
)

const (
	subscribeAreaCommand   = "SUBSCRIBE AREA"
	defaultAreaCacheBytes  = 256 << 20
	defaultAreaPageSize    = 256
	maxAreaPageSize        = 1024
	defaultAreaAttempts    = 8
	defaultAreaDelay       = 50 * time.Millisecond
	defaultAreaMaxDelay    = 2 * time.Second
	areaReaderIdleDuration = 5 * time.Second
)

// ErrAreaCacheLimit matches an area subscription whose chunks take more
// memory than [AreaOptions.MaxCacheBytes]. The error is an [*AreaCacheError].
var ErrAreaCacheLimit = errors.New("chunkdb: area cache limit")

// AreaCacheError reports the bytes that an area needs at least.
type AreaCacheError struct{ Bytes, MaxCacheBytes int64 }

func (e *AreaCacheError) Error() string {
	return fmt.Sprintf("chunkdb: the area needs at least %d bytes, above MaxCacheBytes %d; subscribe to a smaller area or raise the limit", e.Bytes, e.MaxCacheBytes)
}

func (e *AreaCacheError) Unwrap() error { return ErrAreaCacheLimit }

// AreaOptions select the area of [Client.SubscribeArea] and its limits.
type AreaOptions struct {
	// Area, Area3D, Areas and Areas3D select the chunks as in
	// [WatchOptions]. At least one area is required, and at most 64 are allowed.
	Area    *Area
	Area3D  *Area3D
	Areas   []Area
	Areas3D []Area3D
	// Columns selects block columns in order. Chunk columns remain complete.
	Columns []string
	// MaxCacheBytes bounds the encoded cached chunks, plus 256 bytes for
	// each. Zero means 256 MiB.
	MaxCacheBytes int64
	// PageSize is the number of chunks per page while loading, from 1 to
	// 1024. Zero means 256.
	PageSize int
	// ReconnectAttempts bounds the attempts between two events. Zero means
	// 8, and a negative value disables reconnects.
	ReconnectAttempts int
	// ReconnectDelay is the delay before the first attempt and doubles up to
	// MaxReconnectDelay. Zero means 50 milliseconds and 2 seconds. A larger
	// retry hint of the server ends the attempts.
	ReconnectDelay, MaxReconnectDelay time.Duration
}

// AreaCoord identifies a chunk. CZ is nil for a two-dimensional table.
type AreaCoord struct {
	CX, CY int64
	CZ     *int64
}

// CachedChunk is a chunk of an area subscription at one version. Do not
// change Form.
type CachedChunk struct {
	CX, CY  int64
	CZ      *int64
	Version uint64
	Form    []byte
	schema  *Schema
	columns []string
}

// Decode returns the blocks and chunk columns. Each call decodes the form again.
func (c *CachedChunk) Decode() (*Chunk, error) {
	return decodeSectionedChunk(c.schema, c.Form, c.columns...)
}

// AreaLoadEvent has chunks that the area gained: after a move, or again after
// a reset. Complete is true when no chunk of the area remains to be loaded.
type AreaLoadEvent struct {
	Position Position
	Chunks   []*CachedChunk
	Complete bool
}

func (e *AreaLoadEvent) GetPosition() Position { return e.Position }

// AreaChange is a changed chunk. A nil Chunk means that the server has no
// data for it any more.
type AreaChange struct {
	CX, CY  int64
	CZ      *int64
	Version uint64
	Chunk   *CachedChunk
}

// AreaChangeEvent has the changes of one or more commits after the chunks were
// loaded. The fields of the commit are those of [ChunksEvent].
type AreaChangeEvent struct {
	Position     Position
	CommitTimeMs uint64
	User         *string
	Tag          []byte
	Txn          *uint64
	Chunks       []AreaChange
}

func (e *AreaChangeEvent) GetPosition() Position { return e.Position }

// AreaMoveEvent reports that the subscription covers Areas or Areas3D now. It
// dropped the Released chunks and loads the new ones next.
type AreaMoveEvent struct {
	Position Position
	Areas    []Area
	Areas3D  []Area3D
	Released []AreaCoord
}

func (e *AreaMoveEvent) GetPosition() Position { return e.Position }

// AreaResetReason tells why a subscription loads its area again.
type AreaResetReason string

const (
	// AreaResetResync: the server cannot send the missed changes.
	AreaResetResync AreaResetReason = "resync"
	// AreaResetEpoch: the table was replaced.
	AreaResetEpoch AreaResetReason = "epoch"
	// AreaResetSchema: the columns of the table changed.
	AreaResetSchema AreaResetReason = "schema"
	// AreaResetServer: the connection reached another server or group member.
	AreaResetServer AreaResetReason = "server"
)

// AreaResetEvent reports that the cache is empty and loads again.
type AreaResetEvent struct {
	Position Position
	Reason   AreaResetReason
}

func (e *AreaResetEvent) GetPosition() Position { return e.Position }

type areaTarget struct {
	areas   []Area
	areas3D []Area3D
	clause  string
	boxes   []areastate.Box
}

// areaSession is one attachment of the watch. Results of its tasks are
// ignored once another one replaced it.
type areaSession struct {
	ctx    context.Context
	cancel context.CancelFunc
	source string

	readerMu sync.Mutex
	reader   *Client
	idle     *time.Timer
}

// areaMessage has the result of a task and what to do with it. drop, if set,
// releases a result that nobody handles.
type areaMessage struct {
	session *areaSession
	handle  func() (Event, error)
	drop    func()
}

type areaPage struct {
	areastate.Page
	schema  *Schema
	columns []string
	ids     []uint32
}

// errAreaSource marks a page of another table epoch or another server than
// the watch.
var errAreaSource = errors.New("page and watch have different sources")

func areaSourceError(message string) error {
	err := protocolErrorf("SCAN CHUNKS", "%s", message)
	err.Err = errAreaSource
	return err
}

// AreaSubscription holds the chunks of an area and follows their changes. The
// cache has the state after the last event that Next returned. Call Next
// until it fails or the subscription is closed: the subscription works while
// Next waits. Other methods can run concurrently with it.
type AreaSubscription struct {
	base              *Client
	table             string
	dims              int
	columns           []string
	maxBytes          int64
	pageSize          int
	attemptLimit      int
	delay, maxDelay   time.Duration
	ctx               context.Context
	cancel            context.CancelFunc
	nextGate          chan struct{}
	inbox             chan areaMessage
	wake              chan struct{}
	tasks             sync.WaitGroup
	closeOnce         sync.Once
	released          chan struct{} // closed when the previous watch has ended
	mu                sync.Mutex    // guards the fields below
	failure           error
	session           *areaSession
	watch             *Watch
	attaching         bool
	receiving, moving bool
	// moving has the target that WATCH AREA sets. While it or attaching is
	// set, a new target is on its way to the server.
	heading *areaTarget
	// followUp makes the second event of the same step. It changes the cache
	// when Next returns it.
	followUp func() Event
	// page numbers the page being read, or is zero. A reset or an overflow
	// starts another one.
	page, pages uint64
	source      string
	epoch       string
	// schema and decoded are the layout and the projection of the cached forms.
	schema  *Schema
	decoded []string
	// names has the current names of the projected columns.
	names      []string
	projection *watchProjection
	state      *areastate.State
	// The caller holds chunks from this state, so a reset must be reported.
	exposed bool
	target  *areaTarget
	wanted  *areaTarget

	// restart is set after a loss that the feed cannot continue from.
	restart                       AreaResetReason
	loss                          error
	attempts, restarts, overflows int
}

// SubscribeArea loads the chunks of an area and follows their changes. It
// returns when the area is loaded: [AreaSubscription.Chunks] has the present
// chunks, and [AreaSubscription.Next] returns the later changes. No change is
// missing or repeated between the two. Changes during the load are part of the
// loaded chunks. [AreaSubscription.Move] moves the area. The context ends the
// call while the area is loading and has no effect later.
//
// The subscription uses dedicated connections with the client's options and
// needs READ on the table. In a managed group it opens on the leader and reads
// the chunks from the member that it watches. Close it separately.
func (c *Client) SubscribeArea(ctx context.Context, table string, opts AreaOptions) (*AreaSubscription, error) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, closedError(subscribeAreaCommand)
	}
	name, err := resolveTableName(subscribeAreaCommand, table, c.opts.table)
	if err != nil {
		return nil, err
	}
	target, dims, err := newAreaTarget(append(optionalArea(opts.Area), opts.Areas...), append(optionalArea(opts.Area3D), opts.Areas3D...))
	if err != nil {
		return nil, err
	}
	s := &AreaSubscription{
		base: c.copyOptions(), table: name, dims: dims, columns: slices.Clone(opts.Columns), target: target,
		maxBytes: opts.MaxCacheBytes, pageSize: opts.PageSize, attemptLimit: max(opts.ReconnectAttempts, 0),
		delay: opts.ReconnectDelay, maxDelay: opts.MaxReconnectDelay,
		nextGate: make(chan struct{}, 1), inbox: make(chan areaMessage), wake: make(chan struct{}, 1), released: make(chan struct{}),
		state: areastate.New(target.boxes, 0),
	}
	close(s.released)
	if s.maxBytes == 0 {
		s.maxBytes = defaultAreaCacheBytes
	}
	if s.pageSize == 0 {
		s.pageSize = defaultAreaPageSize
	}
	if opts.ReconnectAttempts == 0 {
		s.attemptLimit = defaultAreaAttempts
	}
	if s.delay == 0 {
		s.delay = defaultAreaDelay
	}
	if s.maxDelay == 0 {
		s.maxDelay = max(defaultAreaMaxDelay, s.delay)
	}
	if s.maxBytes < 0 || s.pageSize < 0 || s.pageSize > maxAreaPageSize || s.delay < 0 || s.maxDelay < s.delay {
		return nil, requestErrorf(subscribeAreaCommand, "use a positive MaxCacheBytes, a PageSize from 1 to %d and positive ordered delays", maxAreaPageSize)
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.newSession()
	if err := s.load(ctx); err != nil {
		// The call must not wait for the reply to UNWATCH.
		s.mu.Lock()
		if s.watch != nil {
			_ = s.watch.conn.shutdown(closedError(subscribeAreaCommand))
		}
		s.mu.Unlock()
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

// SubscribeArea opens dedicated connections without consuming a pool lease;
// see [Client.SubscribeArea].
func (p *Pool) SubscribeArea(ctx context.Context, table string, opts AreaOptions) (*AreaSubscription, error) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return nil, closedError(subscribeAreaCommand)
	}
	c, err := p.dedicatedClient()
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return c.SubscribeArea(ctx, table, opts)
}

func newAreaTarget(areas []Area, areas3D []Area3D) (*areaTarget, int, error) {
	clause, err := feedFilterClause(subscribeAreaCommand, areas, areas3D, nil, false, false, nil)
	if err != nil {
		return nil, 0, err
	}
	if clause == "" {
		return nil, 0, requestErrorf(subscribeAreaCommand, "a subscription needs an area")
	}
	dims := 2
	var boxes []areastate.Box
	for _, a := range areas {
		boxes = append(boxes, areastate.Box{First: areastate.Point{a.CX0, a.CY0}, Last: areastate.Point{a.CX1, a.CY1}})
	}
	for _, a := range areas3D {
		dims = 3
		boxes = append(boxes, areastate.Box{First: areastate.Point{a.CX0, a.CY0, a.CZ0}, Last: areastate.Point{a.CX1, a.CY1, a.CZ1}})
	}
	return &areaTarget{areas: slices.Clone(areas), areas3D: slices.Clone(areas3D), clause: clause, boxes: areastate.Disjoint(boxes)}, dims, nil
}

// load attaches the watch with the caller's context and reads the first area.
func (s *AreaSubscription) load(ctx context.Context) error {
	w, err := s.openWatch(ctx, s.target, nil, nil)
	if err != nil {
		return err
	}
	s.mu.Lock()
	_, err = s.attach(w, s.target, nil)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	for _, feature := range []string{"scan_area", "watch_area_replace", "feed_progress"} {
		if !w.conn.info.Supports(feature) {
			return requestErrorf(subscribeAreaCommand, "the server does not support %s", feature)
		}
	}
	for !s.Complete() {
		if _, _, err := s.step(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Next waits for an event: an [*AreaChangeEvent], [*AreaMoveEvent],
// [*AreaLoadEvent], [*AreaResetEvent] or [*ProgressEvent]. The cache changes
// when Next returns its event. Cancellation while waiting leaves the
// subscription open. Next calls are serialized. Any other error is final.
func (s *AreaSubscription) Next(ctx context.Context) (Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, timeoutErrorf(subscribeAreaCommand, err, "%s", err)
	}
	select {
	case s.nextGate <- struct{}{}:
	case <-ctx.Done():
		return nil, timeoutErrorf(subscribeAreaCommand, ctx.Err(), "%s", ctx.Err())
	case <-s.ctx.Done():
		return nil, closedError(subscribeAreaCommand)
	}
	defer func() { <-s.nextGate }()
	for {
		if s.ctx.Err() != nil {
			return nil, closedError(subscribeAreaCommand)
		}
		s.mu.Lock()
		failure := s.failure
		s.mu.Unlock()
		if failure != nil {
			return nil, failure
		}
		event, final, err := s.step(ctx)
		if final {
			s.mu.Lock()
			s.failure = err
			s.detach()
			s.mu.Unlock()
		}
		if err != nil {
			return nil, err
		}
		if event != nil {
			return event, nil
		}
	}
}

// Move moves the subscription to new two-dimensional areas and returns at once.
// Next then returns an [*AreaMoveEvent] with the chunks that left, and
// [*AreaLoadEvent] values with the new ones. Chunks inside both areas stay.
// Only the last of several calls counts, and a move to the current areas
// changes nothing.
func (s *AreaSubscription) Move(areas ...Area) error { return s.move(areas, nil) }

// Move3D is [AreaSubscription.Move] for a three-dimensional table.
func (s *AreaSubscription) Move3D(areas ...Area3D) error { return s.move(nil, areas) }

func (s *AreaSubscription) move(areas []Area, areas3D []Area3D) error {
	target, dims, err := newAreaTarget(areas, areas3D)
	if err != nil {
		return err
	}
	if dims != s.dims {
		return requestErrorf(subscribeAreaCommand, "this subscription takes areas of %d dimensions", s.dims)
	}
	if s.ctx.Err() != nil {
		return closedError(subscribeAreaCommand)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failure != nil {
		return s.failure
	}
	s.wanted = target
	if !s.moving && !s.attaching && target.clause == s.target.clause {
		// A call for the current areas only takes back an earlier one, unless
		// that one is on its way to the server.
		s.wanted = nil
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
	return nil
}

// Chunk returns the cached chunk. It reports false if the chunk has no data
// or is not loaded.
func (s *AreaSubscription) Chunk(cx, cy int64) (*CachedChunk, bool) {
	return s.chunkAt(areastate.Point{cx, cy}, 2)
}

// Chunk3D is [AreaSubscription.Chunk] for a three-dimensional table.
func (s *AreaSubscription) Chunk3D(cx, cy, cz int64) (*CachedChunk, bool) {
	return s.chunkAt(areastate.Point{cx, cy, cz}, 3)
}

func (s *AreaSubscription) chunkAt(point areastate.Point, dims int) (*CachedChunk, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	chunk, ok := s.state.Chunk(point)
	if !ok || dims != s.dims {
		return nil, false
	}
	return s.cached(chunk), true
}

// Chunks returns the cached chunks in ascending CX, then CY, then CZ.
func (s *AreaSubscription) Chunks() []*CachedChunk {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cachedAll(s.state.Chunks())
}

// Len returns the number of cached chunks.
func (s *AreaSubscription) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.Len()
}

// CacheBytes returns the bytes that count toward [AreaOptions.MaxCacheBytes].
func (s *AreaSubscription) CacheBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.Bytes() + s.state.WaitingBytes()
}

// Position returns the table epoch and the last revision that the feed passed.
func (s *AreaSubscription) Position() Position {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.position()
}

// Complete reports whether every chunk of the area is loaded.
func (s *AreaSubscription) Complete() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.watch != nil && s.state.Complete()
}

// Consistent reports whether the cached chunks equal the area on the server
// at Position. Loaded chunks can be newer than the feed. The result is then
// false until the feed passes them, which a [ProgressEvent] reports.
func (s *AreaSubscription) Consistent() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.consistent()
}

// Close ends the subscription and closes its connections. It interrupts a
// pending Next. The cached chunks stay readable. Close is idempotent.
func (s *AreaSubscription) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		s.nextGate <- struct{}{}
		s.mu.Lock()
		s.detach()
		s.mu.Unlock()
		<-s.nextGate
	})
	s.tasks.Wait()
	return nil
}

func (s *AreaSubscription) position() Position {
	return Position{Epoch: s.epoch, Revision: s.state.Revision()}
}

func (s *AreaSubscription) consistent() bool { return s.watch != nil && s.state.Consistent() }

// step starts what can run and handles one result, so that the caller sees
// every state between two events. A final error ends the subscription, and
// others only end the wait.
func (s *AreaSubscription) step(ctx context.Context) (event Event, final bool, err error) {
	s.mu.Lock()
	if followUp := s.followUp; followUp != nil {
		defer s.mu.Unlock()
		s.followUp = nil
		return followUp(), false, nil
	}
	err = s.start()
	s.mu.Unlock()
	if err != nil {
		return nil, true, err
	}
	select {
	case message := <-s.inbox:
		s.mu.Lock()
		defer s.mu.Unlock()
		if message.session != s.session {
			if message.drop != nil {
				message.drop()
			}
			return nil, false, nil
		}
		event, err = message.handle()
		return event, err != nil, err
	case <-s.wake:
		return nil, false, nil
	case <-ctx.Done():
		return nil, false, timeoutErrorf(subscribeAreaCommand, ctx.Err(), "%s", ctx.Err())
	case <-s.ctx.Done():
		return nil, false, closedError(subscribeAreaCommand)
	}
}

func (s *AreaSubscription) start() error {
	if s.watch == nil {
		return s.reattach()
	}
	s.receive()
	s.requestMove()
	s.readPage()
	return nil
}

func (s *AreaSubscription) newSession() {
	s.session = &areaSession{}
	s.session.ctx, s.session.cancel = context.WithCancel(s.ctx)
}

// run starts a task of the current session. The task returns what to do with
// its result while the subscription is locked.
func (s *AreaSubscription) run(task func(session *areaSession) func() (Event, error)) {
	s.runOwned(func(session *areaSession) (func() (Event, error), func()) { return task(session), nil })
}

// runOwned is run for a task whose result must be released if it is dropped.
func (s *AreaSubscription) runOwned(task func(session *areaSession) (handle func() (Event, error), drop func())) {
	session := s.session
	s.tasks.Go(func() {
		message := areaMessage{session: session}
		message.handle, message.drop = task(session)
		select {
		case s.inbox <- message:
		case <-session.ctx.Done():
			if message.drop != nil {
				message.drop()
			}
		}
	})
}

func (s *AreaSubscription) receive() {
	if s.receiving {
		return
	}
	s.receiving = true
	w := s.watch
	s.run(func(session *areaSession) func() (Event, error) {
		event, err := w.Next(session.ctx)
		return func() (Event, error) {
			if err != nil {
				return nil, s.lost(err)
			}
			s.receiving = false
			return s.handleEvent(event)
		}
	})
}

func (s *AreaSubscription) handleEvent(event Event) (Event, error) {
	s.attempts = 0
	switch e := event.(type) {
	case *areaCutEvent:
		// The move happens at its place in the stream. Every push before it is
		// of the old areas, and a push after it says nothing about chunks that left.
		s.moving = false
		return s.moved(s.heading), nil
	case *ResyncEvent:
		reason := AreaResetResync
		if e.Position.Epoch != s.epoch {
			reason = AreaResetEpoch
		}
		return s.reset(reason, e.Position), nil
	case *SchemaEvent:
		if s.names != nil {
			s.names = make([]string, len(e.Columns))
			for i, column := range e.Columns {
				s.names[i] = column.Name
			}
		}
		// A page can be ahead of the feed and already follow this version.
		if s.schema != nil && s.schema.Version == e.Version {
			return s.passed(e.Position.Revision), nil
		}
		return s.reset(AreaResetSchema, e.Position), nil
	case *ProgressEvent:
		moved := e.Position.Revision > s.state.Revision()
		progress := s.passed(e.Position.Revision)
		if progress == nil && moved {
			progress = &ProgressEvent{s.position()}
		}
		return progress, nil
	case *ChunksEvent:
		return s.handleChunks(e)
	}
	return nil, nil
}

func (s *AreaSubscription) handleChunks(event *ChunksEvent) (Event, error) {
	consistent := s.consistent()
	pushes := make([]areastate.Chunk, len(event.Chunks))
	for i, frame := range event.Chunks {
		pushes[i] = areastate.Chunk{Point: areastate.Point{frame.CX, frame.CY}, Version: frame.Version, Form: frame.Form}
		if frame.CZ != nil {
			pushes[i].Point[2] = *frame.CZ
		}
	}
	changed := s.state.Push(event.Position.Revision, pushes)
	changes := make([]AreaChange, len(changed))
	for i, chunk := range changed {
		at := s.coord(chunk.Point)
		changes[i] = AreaChange{CX: at.CX, CY: at.CY, CZ: at.CZ, Version: chunk.Version}
		if chunk.Form == nil {
			continue
		}
		if s.schema.Version != event.SchemaVersion {
			return nil, s.lost(protocolErrorf("WATCH", "a chunk follows schema version %d and the loaded area version %d", event.SchemaVersion, s.schema.Version))
		}
		changes[i].Chunk = s.cached(chunk)
	}
	if err := s.checkCache(); err != nil {
		return nil, err
	}
	if used := s.state.Bytes() + s.state.WaitingBytes(); used > s.maxBytes {
		// Too many changes arrived during this page. A new page includes them.
		s.overflows++
		if s.overflows > s.attemptLimit {
			return nil, &AreaCacheError{used, s.maxBytes}
		}
		s.state.Cancel()
		s.page = 0
	}
	if len(changes) == 0 {
		if !consistent && s.consistent() {
			return &ProgressEvent{s.position()}, nil
		}
		return nil, nil
	}
	return &AreaChangeEvent{Position: s.position(), CommitTimeMs: event.CommitTimeMs, User: event.User, Tag: event.Tag, Txn: event.Txn, Chunks: changes}, nil
}

func (s *AreaSubscription) passed(revision uint64) Event {
	consistent := s.consistent()
	s.state.Advance(revision)
	if !consistent && s.consistent() {
		return &ProgressEvent{s.position()}
	}
	return nil
}

// reset drops every chunk and loads the area again from the open watch.
func (s *AreaSubscription) reset(reason AreaResetReason, position Position) Event {
	if position.Epoch != s.epoch {
		s.names, s.projection = s.columns, nil
	}
	s.epoch = position.Epoch
	s.state = areastate.New(s.target.boxes, position.Revision)
	s.page, s.schema = 0, nil
	if !s.exposed {
		return nil
	}
	s.exposed = false
	return &AreaResetEvent{Position: s.position(), Reason: reason}
}

func (s *AreaSubscription) requestMove() {
	target := s.wanted
	if target == nil || s.moving {
		return
	}
	s.moving, s.heading = true, target
	w := s.watch
	s.run(func(session *areaSession) func() (Event, error) {
		err := s.retry(session.ctx, func() error {
			_, err := w.replaceAreas(session.ctx, target.areas, target.areas3D)
			return err
		}, func(error) bool { return false })
		return func() (Event, error) {
			if err != nil {
				return nil, s.lost(err)
			}
			return nil, nil
		}
	})
}

// The watch covers the new areas before any of their pages is read.
func (s *AreaSubscription) moved(target *areaTarget) Event {
	if s.wanted != nil && s.wanted.clause == target.clause {
		s.wanted = nil
	}
	s.target = target
	released := s.state.Move(target.boxes)
	coords := make([]AreaCoord, len(released))
	for i, point := range released {
		coords[i] = s.coord(point)
	}
	s.exposed = true
	return &AreaMoveEvent{Position: s.position(), Areas: slices.Clone(target.areas), Areas3D: slices.Clone(target.areas3D), Released: coords}
}

func (s *AreaSubscription) readPage() {
	if s.page != 0 {
		return
	}
	box, after, ok := s.state.Next()
	if !ok {
		return
	}
	s.pages++
	number := s.pages
	s.page = number
	epoch, floor := s.epoch, s.state.Revision()
	// The first page after a reset describes the table again.
	describe, columns := s.schema == nil, s.columns != nil
	w := s.watch
	s.run(func(session *areaSession) func() (Event, error) {
		var page *areaPage
		var reader *Client
		err := s.retry(session.ctx, func() (err error) {
			if reader, err = session.openReader(w); err != nil {
				return err
			}
			if describe {
				reader.forgetSchema(s.table)
			}
			page, err = s.scanPage(session.ctx, reader, box, after, epoch, floor)
			return err
		}, func(err error) bool {
			if errors.Is(err, errAreaSource) {
				return false
			}
			if isTransportFailure(err) {
				// Another page of this session may have replaced the reader.
				session.closeReader(reader)
				return canReattach(err, false) || errors.Is(err, ErrClosed)
			}
			if columns && (IsCode(err, CodeInvalidArgument) || IsCode(err, CodeSchemaMismatch)) {
				// A projected column was renamed. The schema event brings its new name.
				describe = true
				return true
			}
			// Tombstones were compacted after the page, or the schema changed
			// under it. Malformed replies come back and end the attempts.
			return IsCode(err, CodeResyncRequired) || errors.Is(err, ErrProtocol)
		})
		return func() (Event, error) {
			if number != s.page {
				return nil, nil
			}
			s.page = 0
			if errors.Is(err, errAreaSource) {
				return nil, s.lost(err)
			}
			if err != nil {
				return nil, err
			}
			return s.loaded(page)
		}
	})
}

func (s *AreaSubscription) loaded(page *areaPage) (Event, error) {
	s.attempts, s.overflows = 0, 0
	if s.schema != nil && s.schema.Version != page.schema.Version && s.state.Len() != 0 {
		// The table changed between two pages. Its schema event is on the way.
		return s.reset(AreaResetSchema, s.position()), nil
	}
	s.schema, s.decoded = page.schema, page.columns
	if s.projection == nil && page.columns != nil {
		s.projection = &watchProjection{epoch: page.schema.Epoch, ids: page.ids}
	}
	chunks := s.state.Finish(page.Page)
	if err := s.checkCache(); err != nil {
		return nil, err
	}
	complete := s.state.Complete()
	if complete {
		s.restarts = 0
		s.session.idleReader()
	} else if len(chunks) == 0 {
		return nil, nil
	}
	s.exposed = true
	return &AreaLoadEvent{Position: s.position(), Chunks: s.cachedAll(chunks), Complete: complete}, nil
}

type areaForm struct {
	chunk  areastate.Chunk
	schema *Schema
}

// scanPage reads one page and then what changed since its position. The second
// scan gives the versions of chunks that the page does not list because they
// are empty, so an older push cannot bring them back.
func (s *AreaSubscription) scanPage(ctx context.Context, reader *Client, box areastate.Box, after *areastate.Point, epoch string, floor uint64) (*areaPage, error) {
	s.mu.Lock()
	columns, projection := s.names, s.projection
	s.mu.Unlock()
	result, err := s.scan(ctx, reader, box, after, s.pageSize, nil, columns)
	if err != nil {
		return nil, err
	}
	if result.Position == nil {
		return nil, requestErrorf("SCAN CHUNKS", "a read-only server has no position for its pages; subscribe on the writer")
	}
	position := *result.Position
	if !strings.EqualFold(result.Epoch, epoch) || position < floor {
		return nil, areaSourceError("the page and the watch come from different tables or servers; connect to one server directly")
	}
	page := &areaPage{Page: areastate.Page{Position: position, Through: position, Changed: map[areastate.Point]uint64{}}, columns: columns}
	for _, entry := range result.Chunks {
		page.schema = entry.schema
		page.Chunks = append(page.Chunks, entry.chunk)
		page.Through = max(page.Through, entry.chunk.Version)
	}
	if page.schema == nil {
		if page.schema, _, err = reader.schemaOf(ctx, s.table); err != nil {
			return nil, err
		}
	}
	if result.More {
		page.Last = &page.Chunks[len(page.Chunks)-1].Point
	}
	// The columns of the watch by ID: a renamed column keeps its place.
	for i, name := range columns {
		column, ok := page.schema.Column(name)
		if !ok || (projection != nil && projection.epoch == page.schema.Epoch && projection.ids[i] != column.ID) {
			return nil, protocolErrorf("SCAN CHUNKS", "the projected columns were renamed")
		}
		page.ids = append(page.ids, column.ID)
	}
	for from := after; ; {
		later, err := s.scan(ctx, reader, box, from, maxAreaPageSize, &position, nil)
		if err != nil {
			return nil, err
		}
		if later.Epoch != result.Epoch {
			return nil, areaSourceError("the table was replaced while its area was loading")
		}
		for _, entry := range later.Chunks {
			from = &entry.chunk.Point
			if page.Last != nil && areastate.ComparePoints(*from, *page.Last) > 0 {
				return page, nil
			}
			page.Changed[*from] = entry.chunk.Version
			page.Through = max(page.Through, entry.chunk.Version)
		}
		if !later.More {
			return page, nil
		}
	}
}

func (s *AreaSubscription) scan(ctx context.Context, reader *Client, box areastate.Box, after *areastate.Point, limit int, since *uint64, columns []string) (scanPage[areaForm], error) {
	selector := &ChunkSelector{}
	if s.dims == 2 {
		selector.Area = &Area{CX0: box.First[0], CY0: box.First[1], CX1: box.Last[0], CY1: box.Last[1]}
	} else {
		selector.Area3D = &Area3D{CX0: box.First[0], CY0: box.First[1], CZ0: box.First[2], CX1: box.Last[0], CY1: box.Last[1], CZ1: box.Last[2]}
	}
	var cursor []int64
	if after != nil {
		cursor = after[:s.dims]
	}
	return scanChunksChecked(ctx, reader, scanRequest{table: s.table, dims: s.dims, after: cursor, limit: limit, since: since,
		data: since == nil, columns: columns, selector: selector}, encodedForm)
}

// encodedForm keeps a form without decoding it.
func encodedForm(schema *Schema, _ []string, chunk ScannedChunk3D, form []byte) (areaForm, error) {
	if form != nil {
		parsed, err := parseSectionedForm(form, math.MaxUint32, false)
		if err == nil && parsed.Header.Schema != schema.Version {
			err = protocolErrorf("SCAN CHUNKS", "chunk form schema version mismatch")
		}
		if err != nil {
			return areaForm{}, &staleSchemaError{err: err}
		}
		if parsed.Header.Version != chunk.Version {
			return areaForm{}, protocolErrorf("SCAN CHUNKS", "chunk form and scan version differ")
		}
	}
	return areaForm{areastate.Chunk{Point: areastate.Point{chunk.CX, chunk.CY, chunk.CZ}, Version: chunk.Version, Form: bytes.Clone(form)}, schema}, nil
}

// openReader connects to the server of the watch: positions of two servers do
// not compare. The client keeps this one connection and never dials again.
func (session *areaSession) openReader(w *Watch) (*Client, error) {
	session.readerMu.Lock()
	defer session.readerMu.Unlock()
	if session.idle != nil {
		session.idle.Stop()
		session.idle = nil
	}
	if err := session.ctx.Err(); err != nil {
		return nil, timeoutErrorf("SCAN CHUNKS", err, "%s", err)
	}
	if session.reader != nil {
		return session.reader, nil
	}
	reader := w.client.copyOptions()
	if reader.opts.tls && reader.opts.tlsServerName == "" {
		reader.opts.tlsServerName, _, _ = net.SplitHostPort(w.conn.address)
	}
	reader.opts.addresses, reader.opts.group = nil, nil
	reader.opts.uri.setAddresses([]string{w.conn.netConn.RemoteAddr().String()})
	cn, err := reader.connection(session.ctx)
	if err != nil {
		return nil, err
	}
	if watchSource(cn) != session.source {
		_ = reader.Close()
		return nil, areaSourceError("the server of the watch was replaced; its pages cannot be compared with the feed")
	}
	reader.mu.Lock()
	reader.lease = cn
	reader.mu.Unlock()
	session.reader = reader
	return reader, nil
}

// idleReader keeps the connection for the next move, but not for long.
func (session *areaSession) idleReader() {
	session.readerMu.Lock()
	defer session.readerMu.Unlock()
	if reader := session.reader; reader != nil && session.idle == nil {
		var timer *time.Timer
		timer = time.AfterFunc(areaReaderIdleDuration, func() {
			session.readerMu.Lock()
			defer session.readerMu.Unlock()
			if session.idle == timer {
				session.idle, session.reader = nil, nil
				_ = reader.Close()
			}
		})
		session.idle = timer
	}
}

// closeReader closes this reader, or with nil the current one.
func (session *areaSession) closeReader(reader *Client) {
	session.readerMu.Lock()
	defer session.readerMu.Unlock()
	if session.reader == nil || (reader != nil && reader != session.reader) {
		return
	}
	if session.idle != nil {
		session.idle.Stop()
		session.idle = nil
	}
	_ = session.reader.Close()
	session.reader = nil
}

// watchSource names the group member or the address that a connection reached.
func watchSource(cn *conn) string {
	if group := cn.info.ReplicationGroup; group != nil && group.Identity != "" {
		return group.Identity
	}
	return cn.netConn.RemoteAddr().String()
}

// refusedFor reports whether the server refused a statement for now, and how
// long it asks to wait.
func refusedFor(err error) (time.Duration, bool) {
	var typed *Error
	if !errors.As(err, &typed) || typed.ServerCode == "" || typed.RetryClass != RetryBackoff {
		return 0, false
	}
	if after := typed.Metadata.RetryAfterMS; after != nil {
		return time.Duration(min(*after, uint64(math.MaxInt64/time.Millisecond))) * time.Millisecond, true
	}
	return 0, true
}

// canReattach reports whether another connection can repair the error.
func canReattach(err error, attached bool) bool {
	var typed *Error
	if !errors.As(err, &typed) || errors.Is(err, ErrClosed) {
		return false
	}
	if isTransportFailure(err) {
		return typed.Phase != PhaseAuth
	}
	if attached {
		return typed.ServerCode == CodeInternal && typed.Metadata.Reason == "watch_feed_failed"
	}
	_, refused := refusedFor(err)
	return refused
}

// retry repeats a statement that the server refused for now, or that
// repeatable accepts, with the delays of a reconnect.
func (s *AreaSubscription) retry(ctx context.Context, run func() error, repeatable func(error) bool) error {
	delay := s.delay
	for attempt := 0; ; attempt++ {
		err := run()
		if err == nil || ctx.Err() != nil || attempt == s.attemptLimit {
			return err
		}
		pause, refused := refusedFor(err)
		pause = max(pause, delay)
		if pause > s.maxDelay || (!refused && !repeatable(err)) {
			return err
		}
		if !sleep(ctx, pause) {
			return err
		}
		delay = min(delay*2, s.maxDelay)
	}
}

func sleep(ctx context.Context, pause time.Duration) bool {
	timer := time.NewTimer(pause)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// lost ends the attachment. It returns an error that another one cannot repair.
func (s *AreaSubscription) lost(err error) error {
	if err := s.noteLoss(err, true); err != nil {
		return err
	}
	s.detach()
	return nil
}

func (s *AreaSubscription) noteLoss(err error, attached bool) error {
	var typed *Error
	if errors.Is(err, ErrProtocol) && errors.As(err, &typed) && typed.Phase == PhaseProtocol {
		// The stream or its pages cannot be continued. Attach without a position.
		if s.restarts == s.attemptLimit {
			return err
		}
		s.restarts++
		s.restart = AreaResetResync
	} else if !canReattach(err, attached) {
		return err
	}
	s.loss = err
	return nil
}

func (s *AreaSubscription) detach() {
	session, w := s.session, s.watch
	session.cancel()
	s.newSession()
	s.watch, s.page = nil, 0
	s.receiving, s.moving, s.attaching = false, false, false
	s.state.Cancel()
	released := make(chan struct{})
	s.released = released
	s.tasks.Go(func() {
		defer close(released)
		session.closeReader(nil)
		if w != nil {
			// Every result of the old stream is already ignored, its errors included.
			_ = w.Close()
		}
	})
}

func (s *AreaSubscription) reattach() error {
	if s.attaching {
		return nil
	}
	hint, _ := refusedFor(s.loss)
	if s.attempts == s.attemptLimit || hint > s.maxDelay {
		return s.loss
	}
	pause := s.delay
	for range s.attempts {
		pause = min(pause*2, s.maxDelay)
	}
	pause = max(pause, hint)
	s.attempts++
	s.attaching = true
	target := s.wanted
	if target == nil {
		target = s.target
	}
	var after *Position
	if s.restart == "" {
		position := s.position()
		after = &position
	}
	released, projection := s.released, s.projection
	s.runOwned(func(session *areaSession) (func() (Event, error), func()) {
		<-released
		if !sleep(session.ctx, pause) {
			return func() (Event, error) { return nil, nil }, nil // The session has ended.
		}
		w, err := s.openWatch(session.ctx, target, after, projection)
		handle := func() (Event, error) {
			s.attaching = false
			if err != nil {
				return nil, s.noteLoss(err, false)
			}
			return s.attach(w, target, after)
		}
		return handle, func() {
			if w != nil {
				_ = w.Close()
			}
		}
	})
	return nil
}

// openWatch opens a watch without its own reconnects: this subscription
// decides which state a new stream can continue.
func (s *AreaSubscription) openWatch(ctx context.Context, target *areaTarget, after *Position, projection *watchProjection) (*Watch, error) {
	w, err := s.base.openWatch(ctx, s.table, WatchOptions{Areas: target.areas, Areas3D: target.areas3D, Columns: s.columns, Chunks: true, After: after}, projection, true)
	if err != nil {
		return nil, err
	}
	w.resume = nil
	return w, nil
}

// attach continues the state when the new stream follows it without a gap:
// the same server, the same epoch and the position of the last event.
func (s *AreaSubscription) attach(w *Watch, target *areaTarget, after *Position) (Event, error) {
	s.watch = w
	source := watchSource(w.conn)
	previous := s.source
	s.source, s.session.source = source, source
	if after != nil && source != previous {
		// The position belongs to the previous server. Watch this one from its own.
		if s.restarts == s.attemptLimit {
			return nil, s.loss
		}
		s.restarts++
		s.attempts = 0
		s.restart = AreaResetServer
		s.detach()
		return nil, nil
	}
	restart := s.restart
	s.restart = ""
	names, projection := s.names, s.projection
	if s.columns != nil {
		names = slices.Clone(w.columnNames)
		projection = &watchProjection{epoch: w.columnEpoch, ids: slices.Clone(w.columnIDs)}
	}
	var moved Event
	if target.clause != s.target.clause {
		moved = s.moved(target)
	}
	if s.wanted != nil && s.wanted.clause == s.target.clause {
		s.wanted = nil
	}
	start := w.Start()
	if after != nil && start.Epoch == after.Epoch {
		s.names, s.projection = names, projection
		return moved, nil
	}
	reason := restart
	switch {
	case source != previous || restart == AreaResetServer:
		reason = AreaResetServer
	case start.Epoch != s.epoch:
		reason = AreaResetEpoch
	case reason == "":
		reason = AreaResetResync
	}
	reset := func() Event {
		event := s.reset(reason, start)
		s.names, s.projection = names, projection
		return event
	}
	if moved == nil {
		return reset(), nil
	}
	// The caller hears of the move first, with the chunks that left.
	s.followUp = reset
	return moved, nil
}

func (s *AreaSubscription) coord(point areastate.Point) AreaCoord {
	at := AreaCoord{CX: point[0], CY: point[1]}
	if s.dims == 3 {
		cz := point[2]
		at.CZ = &cz
	}
	return at
}

func (s *AreaSubscription) cached(chunk areastate.Chunk) *CachedChunk {
	at := s.coord(chunk.Point)
	return &CachedChunk{CX: at.CX, CY: at.CY, CZ: at.CZ, Version: chunk.Version, Form: chunk.Form, schema: s.schema, columns: s.decoded}
}

func (s *AreaSubscription) cachedAll(chunks []areastate.Chunk) []*CachedChunk {
	cached := make([]*CachedChunk, len(chunks))
	for i, chunk := range chunks {
		cached[i] = s.cached(chunk)
	}
	return cached
}

func (s *AreaSubscription) checkCache() error {
	if s.state.Bytes() > s.maxBytes {
		return &AreaCacheError{s.state.Bytes(), s.maxBytes}
	}
	return nil
}
