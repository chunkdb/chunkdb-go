package chunkdb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
)

const (
	featureReadPositions = "read_positions"
	positionsOption      = "positions"
	maxPositionBytes     = 1024
	maxPositionWait      = 60 * time.Second
	defaultPositionWait  = time.Second
	// behindPause is how long reads stay on the leader after another member
	// was too far behind. Otherwise each of them would wait there again.
	behindPause = 5 * time.Second
)

// ReadPosition is a place in the log of one replication group. A read that
// requires it sees everything up to that place, on any member. See
// [AfterPosition]. The zero value means that no position is known.
type ReadPosition struct {
	// Text names the place for the server. Pass it on as it is.
	Text string
	// Index orders positions with the same GroupID. It says nothing about
	// positions of different groups.
	Index   uint64
	GroupID string
}

// ReadPosition returns the highest position that the client has seen in a reply,
// which covers all writes that it has confirmed so far. Give its Text to
// [AfterPosition] in another client or process. The zero value means none:
// only the members of a replication group report positions, and only to a client
// with [Options.ReadOwnWrites] or the session option positions.
func (c *Client) ReadPosition() ReadPosition { return c.positions.position() }

// ReadPosition returns the highest position that any client of the pool has
// seen. See [Client.ReadPosition].
func (p *Pool) ReadPosition() ReadPosition { return p.positions.position() }

// ReadPositions returns the highest position of each replication group that the
// client has used, that of its own group first. With sharded tables give the
// Text of all of them to [AfterPosition].
func (c *Client) ReadPositions() []ReadPosition { return readPositions(c.positions, c.cluster) }

// ReadPositions returns the positions that the clients of the pool have seen.
// See [Client.ReadPositions].
func (p *Pool) ReadPositions() []ReadPosition { return readPositions(p.positions, p.cluster) }

func readPositions(own *positionState, cluster *clusterState) []ReadPosition {
	states := []*positionState{own}
	if cluster != nil {
		cluster.mu.Lock()
		for _, id := range slices.Sorted(maps.Keys(cluster.groups)) {
			states = append(states, cluster.groups[id].positions)
		}
		cluster.mu.Unlock()
	}
	var positions []ReadPosition
	for _, state := range states {
		if position := state.position(); position.Text != "" {
			positions = append(positions, position)
		}
	}
	return positions
}

type requirementKey struct{}

// routeKey holds the [ReadPreference] chosen for one read. The state of the
// client can change while the read runs.
type routeKey struct{}

func withRoute(ctx context.Context, route ReadPreference) context.Context {
	return context.WithValue(ctx, routeKey{}, route)
}

// readRequirement is what a member must have before it runs a statement.
type readRequirement struct {
	position string
	// positions holds what the caller asked for, at most one for each group.
	// [Client.requirement] chooses position from them.
	positions []string
	latest    bool
	// raw is an AFTER prefix that the caller wrote before the statement.
	raw string
	// session marks the position that the client keeps by itself.
	session bool
}

// AfterPosition makes the reads and transactions of ctx see everything up to
// position, the Text of a [ReadPosition]. A member that has not reached it
// waits for up to [Options.PositionWait]. An empty text requires nothing.
//
// The position replaces the one that a client with [Options.ReadOwnWrites]
// keeps. Writes ignore it, because the leader that runs them has every write
// of the group. The server must report read_positions.
//
// For sharded tables give one position for each group, as
// [Client.ReadPositions] returns them. A read in a group of the cluster without
// a position here runs as with [AfterLatest], because a chunk can have moved
// there since.
func AfterPosition(ctx context.Context, position string, others ...string) context.Context {
	positions := slices.DeleteFunc(append([]string{position}, others...), func(text string) bool { return text == "" })
	return context.WithValue(ctx, requirementKey{}, readRequirement{positions: positions})
}

// AfterLatest makes the reads and transactions of ctx see every write that was
// acknowledged before they arrived at the server. A managed client sends them
// to the leader, whatever its read preference. The leader first asks a quorum
// whether it still leads, so each of them takes one more round trip there.
func AfterLatest(ctx context.Context) context.Context {
	return context.WithValue(ctx, requirementKey{}, readRequirement{latest: true})
}

// positionState holds the position of a client. A pool and its clients share
// one, so a read sees the writes of every client of the pool.
type positionState struct {
	// carry is set with Options.ReadOwnWrites and never changes.
	carry bool

	mu   sync.Mutex
	last ReadPosition
	// lost counts the writes whose outcome is unknown, and settled those that
	// a later confirmation of the leader covers. The position of a lost write
	// is unknown, so until then a read needs the latest state.
	lost, settled uint64
	behindUntil   time.Time
}

func (p *positionState) position() ReadPosition {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.last
}

// observe keeps the highest position of the first group that the client saw.
func (p *positionState) observe(position ReadPosition) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.last.Text == "" || (p.last.GroupID == position.GroupID && position.Index > p.last.Index) {
		p.last = position
	}
}

func (p *positionState) requirement() readRequirement {
	if !p.carry {
		return readRequirement{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return readRequirement{position: p.last.Text, latest: p.lost > p.settled, session: true}
}

// mark returns the number of lost writes that a statement sent now can cover.
func (p *positionState) mark() uint64 {
	if !p.carry {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lost
}

func (p *positionState) lose() {
	if p.carry {
		p.mu.Lock()
		p.lost++
		p.mu.Unlock()
	}
}

func (p *positionState) settle(mark uint64) {
	if mark != 0 {
		p.mu.Lock()
		p.settled = max(p.settled, mark)
		p.mu.Unlock()
	}
}

func (p *positionState) fellBehind() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.behindUntil = time.Now().Add(behindPause)
}

func (p *positionState) avoidsFollowers() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return time.Now().Before(p.behindUntil)
}

func validPosition(text string) bool {
	if text == "" || len(text) > maxPositionBytes {
		return false
	}
	for i := range len(text) {
		if text[i] <= ' ' || text[i] > '~' {
			return false
		}
	}
	return true
}

// positionOf reads the attribute of a reply. Other names in it are ignored.
func positionOf(attribute []MapEntry) (ReadPosition, error) {
	fields := Reply{Kind: ReplyMap, Map: attribute}
	text, found := fields.Lookup("position")
	if !found {
		return ReadPosition{}, nil
	}
	number, _ := fields.Lookup("position_index")
	index, ok := number.Uint64()
	if !ok || text.Kind != ReplyBulk || !validPosition(string(text.Bulk)) {
		return ReadPosition{}, protocolErrorf("", "invalid position of a reply")
	}
	return ReadPosition{Text: string(text.Bulk), Index: index}, nil
}

// resolvePositionWait returns the longest wait for a position in milliseconds.
func resolvePositionWait(wait, commandTimeout time.Duration) (time.Duration, error) {
	if wait < 0 {
		return 0, nil
	}
	if wait == 0 {
		if commandTimeout > 0 {
			return min(defaultPositionWait, commandTimeout/2), nil
		}
		return defaultPositionWait, nil
	}
	if wait > maxPositionWait || (commandTimeout > 0 && wait >= commandTimeout) {
		return 0, connectionErrorf("", nil, "PositionWait must be below CommandTimeout and at most %s", maxPositionWait)
	}
	return wait, nil
}

// requirement returns what the reads of ctx need: what the caller asked for,
// or else the position that the client keeps.
func (c *Client) requirement(ctx context.Context) readRequirement {
	asked, _ := ctx.Value(requirementKey{}).(readRequirement)
	if len(asked.positions) != 0 {
		return c.requiredPosition(asked.positions)
	}
	if !asked.empty() {
		return asked
	}
	return c.positions.requirement()
}

func (r readRequirement) empty() bool {
	return r.position == "" && len(r.positions) == 0 && !r.latest && r.raw == ""
}

// requiredPosition returns the position of the client's group. The server
// refuses one of a foreign group.
func (c *Client) requiredPosition(positions []string) readRequirement {
	need := readRequirement{position: positions[0]}
	if c.opts.group == nil {
		return need
	}
	cluster := c.cluster
	if c.root != nil {
		cluster = c.root.cluster
	}
	own := c.opts.group.groupID()
	for _, position := range positions {
		if group := positionGroup(position); group != "" && group == own {
			return readRequirement{position: position}
		} else if group != "" && cluster != nil && own != "" && cluster.knows(group) {
			need = readRequirement{latest: true}
		}
	}
	return need
}

// positionGroup returns the group that a position names, or nothing if this
// client does not know its form.
func positionGroup(position string) string {
	fields := strings.Split(position, ":")
	if len(fields) < 2 || fields[0] != "1" || !validIdentity(fields[1]) {
		return ""
	}
	return fields[1]
}

// takesRequirement reports the statements that wait for a position. A probe of
// one server waits only if the caller asks for it.
func takesRequirement(command string, session bool) bool {
	switch command {
	case "BEGIN":
		return true
	case "PING", "SHOW COMMIT", "SHOW CONNECTIONS", "SHOW STATUS", "SHOW METRICS", showGroup:
		return !session
	}
	return groupRead(command)
}

// afterPrefix returns the AFTER clause to send before a statement on
// established, with a space at its end, or nothing.
func (c *Client) afterPrefix(ctx context.Context, established *conn, command string) (prefix string, latest bool, err error) {
	need := c.requirement(ctx)
	switch {
	case need.raw != "":
	case !need.latest && need.position == "", !takesRequirement(command, need.session):
		return "", false, nil
	case command == "SHOW CONNECTIONS":
		return "", false, requestErrorf(command, "a listing of connections takes no position")
	case !need.latest && !validPosition(need.position):
		return "", false, requestErrorf(command, "the text is no position; pass one as ReadPosition returned it")
	}
	if err := requireFeature(established.info, command, featureReadPositions); err != nil {
		return "", false, err
	}
	if need.raw != "" {
		return need.raw + " ", need.latest, nil
	}
	wait := c.opts.positionWait
	if deadline, ok := ctx.Deadline(); ok {
		// Leave time for the statement and for another member.
		wait = min(wait, max(0, time.Until(deadline)/2))
	}
	prefix = "AFTER LATEST"
	if !need.latest {
		prefix = "AFTER POSITION " + literal(need.position)
	}
	return prefix + " WITHIN " + strconv.FormatInt(wait.Milliseconds(), 10) + " ", need.latest, nil
}

// takeAfter moves the AFTER clause of a statement passed to Do into ctx, so
// that the rest is recognized as it would be alone.
func takeAfter(ctx context.Context, statement string) (context.Context, string, error) {
	prefix, latest, rest, ok := routing.CutAfter(statement)
	if !ok {
		return ctx, "", requestErrorf("AFTER", "expected AFTER POSITION '<position>' or AFTER LATEST, an optional WITHIN <ms> and a statement")
	}
	if prefix == "" {
		return ctx, statement, nil
	}
	return context.WithValue(ctx, requirementKey{}, readRequirement{raw: prefix, latest: latest}), rest, nil
}

// readRoute returns the preference for a read of ctx in a managed group.
func (c *Client) readRoute(ctx context.Context) ReadPreference {
	if route, chosen := ctx.Value(routeKey{}).(ReadPreference); chosen {
		return route
	}
	preference := c.opts.group.preference
	need := c.requirement(ctx)
	if need.latest || (preference != ReadFollower && need.position != "" && c.positions.avoidsFollowers()) {
		return ReadLeader
	}
	return preference
}

// notStarted reports a statement that was not sent, or whose AFTER the member
// could not serve. It did not run and the connection stays usable.
func notStarted(err error) bool {
	var typed *Error
	if !errors.As(err, &typed) {
		return false
	}
	if typed.Kind == KindProtocol && typed.Phase == PhaseRequest {
		return true
	}
	switch typed.Metadata.Reason {
	case ReasonPositionTimeout, ReasonReadWaitBudget, ReasonPositionVersion, ReasonPositionGroup, ReasonPositionUnknown, "position_invalid":
		return true
	}
	return false
}

// repeatRead runs a read of a managed client, and once more if a member
// refused it before it ran.
func repeatRead[T any](ctx context.Context, s session, fn func(context.Context) (T, error)) (T, error) {
	c, ok := s.(*Client)
	if !ok || c.opts.group == nil || schemaConnection(ctx, c) != nil {
		return fn(ctx)
	}
	route, routed := c.readRoute(ctx), ctx
	if !c.requirement(ctx).empty() {
		routed = withRoute(ctx, route)
	}
	value, err := fn(routed)
	if err == nil {
		return value, nil
	}
	c.mu.Lock()
	leased := c.lease != nil
	c.mu.Unlock()
	next, again := c.nextRoute(ctx, route, err)
	if leased || !again {
		return value, err
	}
	return fn(withRoute(ctx, next))
}

// nextRoute returns where to run a read again that the member behind route
// refused with err.
func (c *Client) nextRoute(ctx context.Context, route ReadPreference, err error) (ReadPreference, bool) {
	var server *Error
	if !errors.As(err, &server) || server.ServerCode == "" {
		return route, false
	}
	if applied, ok := server.ServerKeys["applied"]; ok && applied != "false" {
		return route, false
	}
	need := c.requirement(ctx)
	switch reason := server.Metadata.Reason; reason {
	case "not_leader", "stale_term", "no_quorum":
		if need.latest {
			route = ReadLeader
		}
		return route, server.ServerCode == CodeInvalidArgument
	case ReasonPositionTimeout, ReasonReadWaitBudget, ReasonPositionVersion, "replication_fenced":
		if reason == "replication_fenced" && need.latest {
			return ReadLeader, true
		}
		if (need.position == "" && need.raw == "") || route == ReadLeader || route == ReadFollower {
			return route, false
		}
		if reason == ReasonPositionTimeout {
			c.positions.fellBehind()
		}
		return ReadLeader, true
	}
	return route, false
}

// observe keeps the position of a reply that arrived on this connection.
func (cn *conn) observe(position ReadPosition) {
	if position.Text == "" {
		return
	}
	if cn.info != nil && cn.info.ReplicationGroup != nil {
		position.GroupID = cn.info.ReplicationGroup.GroupID
	}
	cn.client.positions.observe(position)
}

// checkPositions refuses a member that cannot keep the promise of
// Options.ReadOwnWrites, instead of serving reads that can be older.
func (c *Client) checkPositions(info *ServerInfo) error {
	if !c.positions.carry {
		return nil
	}
	if err := requireFeature(info, "HELLO", featureReadPositions); err != nil {
		return err
	}
	if reason, refused := info.NotApplied[positionsOption]; refused {
		return requestErrorf("HELLO", "the server did not apply the option positions: %s", reason)
	}
	return nil
}

func checkPositionsOption(value any) error {
	if _, ok := value.(bool); ok {
		return nil
	}
	if data, ok := value.([]byte); ok && len(data) == 1 && data[0] <= 1 {
		return nil
	}
	return requestErrorf("HELLO", "positions requires a Boolean")
}
