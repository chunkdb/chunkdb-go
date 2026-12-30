package chunkdb

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/rangemap"
)

const showRangeMap = "SHOW RANGE MAP"

// ClusterInfo is what a member of a cluster reports at login. The groups of a
// cluster share its sharded tables.
type ClusterInfo struct {
	ID string
	// Group is the replication group of this server.
	Group string
	// Version of the range maps on this server, or nil if another group has them.
	Version *uint64
	// MapGroup has the range maps, and Endpoints are its members.
	MapGroup  string
	Endpoints []string
}

// RangeMap says which replication group has which chunks of the sharded tables
// that use it. See [Client.RangeMap].
type RangeMap struct {
	Cluster string
	// Version counts the changes of the whole cluster.
	Version uint64
	Name    string
	// Dims is the number of axes that the map can divide, 2 or 3. A map over two
	// axes leaves the third one of a table undivided.
	Dims int
	// Tables that use the map and that the user may read.
	Tables []string
	Groups []RangeGroup
	// Ranges are disjoint and have every chunk.
	Ranges []TableRange
}

// RangeGroup is a replication group that has a range.
type RangeGroup struct {
	ID, Name  string
	Endpoints []string
}

// TableRange is one range of a [RangeMap]: the chunks from First to Last, both
// included. CZ goes from the lowest to the highest value if the map does not
// divide it. The box and the group of an ID never change. A split or a move
// gives new IDs.
type TableRange struct {
	ID          uint64
	Group       string
	First, Last ChunkCoord3D
}

// ScanRange has the numbers of one range of a scan page. Revisions of
// different ranges are not comparable.
type ScanRange struct {
	Range                 uint64
	Epoch                 string
	Position              *uint64
	RetainedDeletionFloor uint64
}

func rangeEndedf(command, format string, args ...any) error {
	err := requestErrorf(command, format, args...)
	err.Err = ErrRangeEnded
	return err
}

// CrossRangeError refuses a statement or a transaction whose chunks lie in more
// than one range of a sharded table. Nothing was written. A read is divided by
// the client and never returns this error outside a transaction. For a write
// over an area see [AreaWriteOptions.AllowSplit].
type CrossRangeError struct {
	Command, Table string
	// Ranges has the ranges that the client knows of. Range 0 stands for tables
	// that are not sharded.
	Ranges []uint64
	// Err is the refusal of the server, or nil if the client sent nothing.
	Err error
}

func (e *CrossRangeError) Error() string {
	text := "the chunks of one statement or transaction have to lie in one range"
	if e.Err != nil {
		text = e.Err.Error()
	} else if len(e.Ranges) != 0 {
		names := make([]string, len(e.Ranges))
		for i, id := range e.Ranges {
			names[i] = strconv.FormatUint(id, 10)
		}
		text += ", not in ranges " + strings.Join(names, " and ")
	}
	return fmt.Sprintf("chunkdb: %s: table %s: %s", e.Command, e.Table, text)
}

func (e *CrossRangeError) Unwrap() error { return e.Err }

// SplitWriteError ends a write that the caller allowed to be split, after at
// least one part has been committed. The result that comes with it describes
// these parts. Err is the error of the next part, whose outcome can be unknown.
type SplitWriteError struct {
	Command, Table string
	// Committed counts the parts that were confirmed.
	Committed int
	Err       error
}

func (e *SplitWriteError) Error() string {
	return fmt.Sprintf("chunkdb: %s: table %s: %d parts are committed, and the next one failed: %s", e.Command, e.Table, e.Committed, e.Err)
}

func (e *SplitWriteError) Unwrap() error { return e.Err }

// clusterState is what a client or a pool knows of a cluster. A client of a
// group that is in no cluster has an empty one and sends nothing for it.
type clusterState struct {
	home *groupState
	maps rangemap.Maps
	// loading lets one caller at a time read a map. The others wait and use it.
	loading chan struct{}

	mu sync.Mutex
	// greeted is set after the first login to the own group, and member if that
	// group or one of its tables turned out to be in a cluster.
	greeted, member bool
	// source is the group that has the maps.
	source rangemap.Group
	tables map[string]tableShape
	groups map[string]*rangeOwner
	// lagging is set after a read of a map that was not newer. The next one goes
	// to the leader of the map group.
	lagging bool
	// loads has the last read of each map.
	loads map[string]mapLoad
}

type mapLoad struct {
	started time.Time
	err     error
}

// rangeOwner is what the clients of a pool share for another group.
type rangeOwner struct {
	state     *groupState
	positions *positionState
}

// tableShape is what routing needs of a table. A table without a map is not
// sharded.
type tableShape struct {
	rangeMap string
	dims     int
	sides    rangemap.Point
}

func newClusterState(home *groupState) *clusterState {
	return &clusterState{home: home, loading: make(chan struct{}, 1),
		tables: make(map[string]tableShape), groups: make(map[string]*rangeOwner), loads: make(map[string]mapLoad)}
}

func parseClusterInfo(reply Reply) (*ClusterInfo, error) {
	bad := func(key string) (*ClusterInfo, error) { return nil, protocolErrorf("HELLO", "invalid cluster %s", key) }
	if reply.Kind != ReplyMap {
		return bad("map")
	}
	info := &ClusterInfo{}
	for key, target := range map[string]*string{"id": &info.ID, "group": &info.Group, "map_group": &info.MapGroup} {
		value, _ := reply.Lookup(key)
		if value.Kind != ReplyBulk || !validIdentity(string(value.Bulk)) {
			return bad(key)
		}
		*target = string(value.Bulk)
	}
	if version, _ := reply.Lookup("version"); version.Kind != ReplyNull {
		n, ok := version.Uint64()
		if !ok {
			return bad("version")
		}
		info.Version = &n
	}
	endpoints, _ := reply.Lookup("endpoints")
	if endpoints.Kind != ReplyArray {
		return bad("endpoints")
	}
	for _, endpoint := range endpoints.Array {
		if endpoint.Kind != ReplyBulk {
			return bad("endpoints")
		}
		info.Endpoints = append(info.Endpoints, string(endpoint.Bulk))
	}
	return info, nil
}

// greet takes what the own group reports at a login.
func (s *clusterState) greet(info *ServerInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.greeted = true
	if info.Cluster != nil {
		s.member = true
		s.source = rangemap.Group{ID: info.Cluster.MapGroup, Endpoints: info.Cluster.Endpoints}
	}
}

func (s *clusterState) shape(table string) (tableShape, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	shape, ok := s.tables[table]
	return shape, ok
}

// describe takes a DESCRIBE reply of the own group. Every group of a cluster
// answers it for a sharded table.
func (s *clusterState) describe(table string, schema *Schema) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.member && schema.Map == "" {
		return
	}
	s.member = true
	s.tables[table] = tableShape{schema.Map, schema.Dims,
		rangemap.Point{int64(schema.ChunkWidth), int64(schema.ChunkHeight), int64(schema.ChunkDepth)}}
}

func (s *clusterState) forget(table string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tables, table)
}

// known reports whether the own group has answered a login, and whether it is in
// a cluster.
func (s *clusterState) known() (greeted, member bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.greeted, s.member
}

// otherGroups returns the groups of all known maps but the own one.
func (s *clusterState) otherGroups() []rangemap.Group {
	var groups []rangemap.Group
	for _, m := range s.maps.All() {
		for _, part := range m.Parts() {
			if group, ok := m.Group(part.Group); ok && group.ID != s.home.groupID() &&
				!slices.ContainsFunc(groups, func(g rangemap.Group) bool { return g.ID == group.ID }) {
				groups = append(groups, group)
			}
		}
	}
	return groups
}

// knows reports whether a group has a range of a known map, or is the own one.
func (s *clusterState) knows(group string) bool {
	if group == s.home.groupID() {
		return true
	}
	for _, m := range s.maps.All() {
		if _, ok := m.Group(group); ok {
			return true
		}
	}
	return false
}

// addressesOf leaves out an endpoint that this client cannot read.
func addressesOf(group rangemap.Group) []string {
	var addresses []string
	for _, endpoint := range group.Endpoints {
		if address, err := groupAddress(endpoint); err == nil && !slices.Contains(addresses, address) {
			addresses = append(addresses, address)
		}
	}
	return addresses
}

// owner returns the state that the clients of a pool share for a group.
func (s *clusterState) owner(c *Client, group rangemap.Group) (*rangeOwner, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	owner := s.groups[group.ID]
	if owner == nil {
		state, err := newGroupState(GroupOptions{ID: group.ID, ReadPreference: s.home.preference}, c.opts)
		if err != nil {
			return nil, err
		}
		owner = &rangeOwner{state, &positionState{carry: c.positions.carry}}
		s.groups[group.ID] = owner
	}
	owner.state.setSeeds(addressesOf(group))
	return owner, nil
}

// adopt gives the groups the endpoints of a newer map.
func (s *clusterState) adopt(m *rangemap.Map, change rangemap.Change) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range change.Groups {
		if group, ok := m.Group(id); ok && s.groups[id] != nil {
			s.groups[id].state.setSeeds(addressesOf(group))
		}
	}
}

// load reads a map from the map group, unless another caller has a newer one
// than used by then, or has asked since. An error leaves the known maps as they
// are.
func (s *clusterState) load(ctx context.Context, c *Client, name string, used *rangemap.Map) (err error) {
	asked := time.Now()
	select {
	case s.loading <- struct{}{}:
	case <-ctx.Done():
		return timeoutErrorf(showRangeMap, ctx.Err(), "%s", ctx.Err())
	}
	defer func() { <-s.loading }()
	if s.maps.Named(name) != used {
		return nil
	}
	started := time.Now()
	s.mu.Lock()
	source, lagging, last := s.source, s.lagging, s.loads[name]
	s.mu.Unlock()
	if last.started.After(asked) {
		return last.err
	}
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.loads[name] = mapLoad{started, err}
	}()
	if source.ID == "" {
		// The own group joined the cluster after the login.
		source = rangemap.Group{ID: s.home.groupID()}
	}
	m, err := s.read(ctx, c, name, source, lagging)
	if IsReason(err, ReasonNotMapGroup) {
		var refusal *Error
		errors.As(err, &refusal)
		source = rangemap.Group{ID: refusal.ServerKeys["map_group"], Endpoints: strings.Split(refusal.ServerKeys["endpoints"], ",")}
		m, err = s.read(ctx, c, name, source, lagging)
	}
	if err != nil {
		return err
	}
	change, err := s.maps.Update(m)
	if err != nil {
		return protocolErrorf(showRangeMap, "%s", err)
	}
	s.mu.Lock()
	s.source, s.lagging = source, !change.Applied && !lagging
	s.mu.Unlock()
	s.adopt(m, change)
	return nil
}

// loadedSince returns whether the map was read in the last time, and whether
// that failed.
func (s *clusterState) loadedSince(name string, age time.Duration) (loaded, failed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	last := s.loads[name]
	loaded = time.Since(last.started) < age
	return loaded, loaded && last.err != nil
}

// read asks the map group on a connection of its own, because the others can be
// in a transaction. Any member answers, also without a quorum.
func (s *clusterState) read(ctx context.Context, c *Client, name string, source rangemap.Group, leader bool) (*rangemap.Map, error) {
	if !validIdentity(source.ID) {
		return nil, protocolErrorf(showRangeMap, "invalid map group")
	}
	state := s.home
	if source.ID != s.home.groupID() {
		owner, err := s.owner(c, source)
		if err != nil {
			return nil, err
		}
		state = owner.state
	}
	reader := c.groupClient(state)
	defer reader.Close()
	route := ReadAny
	if leader {
		route = ReadLeader
	}
	// The maps are not a part of the state that a read position names.
	ctx = context.WithValue(withRoute(ctx, route), requirementKey{}, readRequirement{})
	reply, err := reader.call(ctx, showRangeMap+" "+name, nil)
	if err != nil {
		return nil, err
	}
	m, err := rangemap.Decode(reply)
	if err != nil {
		return nil, protocolErrorf(showRangeMap, "%s", err)
	}
	if m.Name != name {
		return nil, protocolErrorf(showRangeMap, "the reply has another map")
	}
	return m, nil
}

// groupClient returns a client with the options of c for one group. It sends
// every statement there.
func (c *Client) groupClient(state *groupState) *Client {
	c.loginMu.Lock()
	opts := c.opts
	c.loginMu.Unlock()
	if state != opts.group {
		opts.addresses = state.addresses(nil)
	}
	opts.group = state
	return &Client{opts: opts, positions: &positionState{}, slots: make(chan struct{}, opts.pipelineDepth),
		dialGate: make(chan struct{}, 1), txGate: make(chan struct{}, 1), schemas: make(map[string]*Schema)}
}

// peer returns the client for a group of the cluster, which is c for its own.
// During [Pool.WithClient] it stays on one session, as c does.
func (c *Client) peer(ctx context.Context, group rangemap.Group) (*Client, error) {
	if group.ID == c.cluster.home.groupID() {
		return c, nil
	}
	return c.directPeer(ctx, group)
}

func (c *Client) directPeer(ctx context.Context, group rangemap.Group) (*Client, error) {
	state, positions := c.cluster.home, c.positions
	if group.ID != state.groupID() {
		owner, err := c.cluster.owner(c, group)
		if err != nil {
			return nil, err
		}
		state, positions = owner.state, owner.positions
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, closedError("")
	}
	peer := c.peers[group.ID]
	if peer == nil || peer.isClosed() {
		peer = c.groupClient(state)
		peer.positions, peer.root = positions, c
		if c.peers == nil {
			c.peers = make(map[string]*Client)
		}
		c.peers[group.ID] = peer
	}
	leased := c.lease != nil
	c.mu.Unlock()
	if !leased {
		return peer, nil
	}
	peer.mu.Lock()
	pinned := peer.lease != nil
	peer.mu.Unlock()
	if !pinned {
		cn, err := peer.connection(ctx)
		if err != nil {
			return nil, err
		}
		peer.mu.Lock()
		if peer.lease == nil {
			peer.lease = cn
		}
		peer.mu.Unlock()
	}
	return peer, nil
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// unlease ends the leases of a client and its peers.
func (c *Client) unlease() {
	c.mu.Lock()
	c.lease = nil
	peers := make([]*Client, 0, len(c.peers))
	for _, peer := range c.peers {
		peers = append(peers, peer)
	}
	c.mu.Unlock()
	for _, peer := range peers {
		peer.unlease()
	}
}

// RangeMap reads the range map of a sharded table ("" is the default table)
// from the map group. It returns nil for a table that is not sharded. The
// client needs [Options.Group].
//
// Statements on a table find their ranges by themselves. Use the map for work
// on each range, such as a scan with [ScanOptions.Range].
func (c *Client) RangeMap(ctx context.Context, table string) (*RangeMap, error) {
	name, err := c.tableName(showRangeMap, table)
	if err != nil {
		return nil, err
	}
	if c.cluster == nil {
		return nil, requestErrorf(showRangeMap, "range maps need a client with Options.Group")
	}
	if _, err := c.Describe(ctx, name); err != nil {
		return nil, err
	}
	r := &route{client: c, command: showRangeMap, table: name}
	if err := r.resolve(ctx); err != nil || r.known == nil {
		return nil, err
	}
	if r.loaded == nil {
		if err := c.cluster.load(ctx, c, r.known.Name, r.known); err != nil {
			return nil, err
		}
		if err := r.resolve(ctx); err != nil || r.known == nil {
			return nil, err
		}
	}
	m := r.known
	result := &RangeMap{Cluster: m.Cluster, Version: m.Version, Name: m.Name, Dims: m.Dims, Tables: m.Tables()}
	for _, part := range m.Parts() {
		result.Ranges = append(result.Ranges, TableRange{part.Range, part.Group, chunkCoord(part.Box.First), chunkCoord(part.Box.Last)})
		if !slices.ContainsFunc(result.Groups, func(g RangeGroup) bool { return g.ID == part.Group }) {
			group, _ := m.Group(part.Group)
			result.Groups = append(result.Groups, RangeGroup(group))
		}
	}
	return result, nil
}

func chunkCoord(point rangemap.Point) ChunkCoord3D { return ChunkCoord3D{point[0], point[1], point[2]} }

// RangeMap runs [Client.RangeMap] on a leased client.
func (p *Pool) RangeMap(ctx context.Context, table string) (*RangeMap, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (*RangeMap, error) { return c.RangeMap(ctx, table) })
}

// GroupClient returns a client for one replication group of the cluster, named
// by its ID in a [RangeMap]. It sends every statement to that group, whatever
// range it names, so use it for statements that belong to a group or to one
// range, for example CHECK TABLE world RANGE 7 with [Client.Do]. It has its own
// connection, belongs to c and closes with it.
func (c *Client) GroupClient(ctx context.Context, group string) (*Client, error) {
	if c.cluster == nil {
		return nil, requestErrorf("CONNECT", "a group of a cluster needs a client with Options.Group")
	}
	if group == c.cluster.home.groupID() {
		return c.directPeer(ctx, rangemap.Group{ID: group})
	}
	for _, m := range c.cluster.maps.All() {
		if known, ok := m.Group(group); ok {
			return c.directPeer(ctx, known)
		}
	}
	return nil, requestErrorf("CONNECT", "no range map that this client has read names group %q; read it with RangeMap", group)
}

const (
	// maxRangeRefusals bounds how often one operation follows the ranges, also if
	// each refusal brings a newer map.
	maxRangeRefusals = 24
	// rangePauses is how often it waits because nothing newer is known. A range
	// that is handed over answers again within seconds.
	rangePauses = 8
	// mapReload bounds a read of a newer map, which the operation can do without.
	mapReload = 2 * time.Second
	// mapReloadPause keeps the operations of a client from asking again for a map
	// that the map group just did not have or could not send.
	mapReloadPause = time.Second
)

// rangeRefusal returns the reason of a refusal that depends on the ranges.
// Nothing was read or written, so the statement can go to another group.
func rangeRefusal(err error) string {
	var server *Error
	if !errors.As(err, &server) {
		return ""
	}
	switch reason := server.Metadata.Reason; reason {
	case ReasonRangeMoved, ReasonRangeNotHere, ReasonCrossRange, ReasonRangeRequired:
		if server.ServerCode == CodeInvalidArgument || server.ServerCode == CodeConflict {
			return reason
		}
	case ReasonRangeFrozen:
		if server.ServerCode == CodeBusy || server.ServerCode == CodeConflict {
			return reason
		}
	}
	return ""
}

// parseMove reads the ranges that took the place of another one.
func parseMove(err error) (rangemap.Move, bool) {
	var server *Error
	if !errors.As(err, &server) {
		return rangemap.Move{}, false
	}
	keys := server.ServerKeys
	id, parseErr := strconv.ParseUint(keys["range"], 10, 64)
	if parseErr != nil {
		return rangemap.Move{}, false
	}
	move := rangemap.Move{Range: id}
	for _, text := range strings.Split(keys["next"], ",") {
		fields := strings.SplitN(text, "@", 3)
		next, parseErr := strconv.ParseUint(fields[0], 10, 64)
		if parseErr != nil || len(fields) != 3 {
			return rangemap.Move{}, false
		}
		move.Next = append(move.Next, rangemap.Successor{Range: next, Group: fields[1], Endpoint: fields[2]})
	}
	if len(move.Next) == 2 {
		if move.Axis, parseErr = strconv.Atoi(keys["axis"]); parseErr != nil {
			return rangemap.Move{}, false
		}
		if move.At, parseErr = strconv.ParseInt(keys["at"], 10, 64); parseErr != nil {
			return rangemap.Move{}, false
		}
	}
	return move, true
}

// route follows the ranges of one operation on one table.
type route struct {
	client         *Client
	command, table string
	write, strict  bool
	// The map of the last attempt, or nil for a table that is not sharded.
	known *rangemap.Map
	shape tableShape
	// graft is the map shared with a successor that a server named for a part of
	// this operation. The shared map cannot take it, because the client does not
	// know the box of the range that ended.
	shared, graft *rangemap.Map
	// named has the successors that the graft got.
	named map[uint64]bool
	// loaded is the map that this operation has read itself.
	loaded *rangemap.Map
	// suspect is set if the servers refuse the table as a sharded one.
	suspect          bool
	refusals, pauses int
}

// resolve finds the present map of the table.
func (r *route) resolve(ctx context.Context) error {
	s := r.client.cluster
	r.known = nil
	shape, ok := s.shape(r.table)
	if !ok {
		greeted, member := s.known()
		if !greeted {
			if _, err := r.client.connectionFor(ctx, !r.write); err != nil {
				return err
			}
			_, member = s.known()
		}
		if !member && !r.suspect {
			return nil
		}
		if _, err := r.client.fetchSchema(ctx, r.table); err != nil {
			var server *Error
			if errors.As(err, &server) && server.ServerCode != "" {
				return nil // The statement itself gets the better error.
			}
			return err
		}
		if shape, ok = s.shape(r.table); !ok {
			return nil
		}
	}
	if shape.rangeMap == "" {
		return nil
	}
	m := s.maps.Named(shape.rangeMap)
	if m == nil {
		if err := s.load(ctx, r.client, shape.rangeMap, nil); err != nil {
			return err
		}
		m = s.maps.Named(shape.rangeMap)
		r.loaded = m
	}
	if m != r.shared {
		r.shared, r.graft, r.named = m, nil, nil
	}
	r.known, r.shape = cmp.Or(r.graft, m), shape
	if m != nil {
		r.checkPositions(ctx)
	}
	return nil
}

// checkPositions loads the map again if the caller requires a position of a
// group that it does not name. The answer decides nothing here, because the
// server refuses a position of a foreign group.
func (r *route) checkPositions(ctx context.Context) {
	asked, _ := ctx.Value(requirementKey{}).(readRequirement)
	for _, position := range asked.positions {
		if group := positionGroup(position); r.loaded == nil && group != "" && !r.client.cluster.knows(group) && r.reload(ctx) {
			r.shared, r.graft, r.named = r.loaded, nil, nil
			r.known = r.shared
		}
	}
}

// reload reads the map again and reports whether a newer one than that of the
// last attempt is known now.
func (r *route) reload(ctx context.Context) bool {
	s := r.client.cluster
	if _, failed := s.loadedSince(r.known.Name, mapReloadPause); !failed {
		// Without the map group the client goes on with the map that it has.
		ctx, cancel := context.WithTimeout(ctx, mapReload)
		defer cancel()
		_ = s.load(ctx, r.client, r.known.Name, r.shared)
	}
	m := s.maps.Named(r.known.Name)
	r.loaded = m
	return m != r.shared
}

// refusal is the error of a statement and the range that it was sent to.
type refusal struct {
	err error
	rng uint64
}

// follow puts the successors that a refusal names into the map. The server
// names the last range that it had with these chunks. If the client knows only
// a larger one, the successors are right for this operation alone.
func (r *route) follow(ctx context.Context, refused refusal) bool {
	s := r.client.cluster
	move, ok := parseMove(refused.err)
	if !ok {
		return false
	}
	if change, err := s.maps.Moved(r.known.Name, move); err == nil && change.Applied {
		s.adopt(s.maps.Named(r.known.Name), change)
		return true
	}
	if loaded, _ := s.loadedSince(r.known.Name, mapReloadPause); !loaded {
		r.reload(ctx)
	}
	if s.maps.Named(r.known.Name) != r.shared {
		return true
	}
	// A group that forgot a part of its past can name the same range again.
	if !slices.ContainsFunc(move.Next, func(next rangemap.Successor) bool { return !r.named[next.Range] }) {
		return false
	}
	if r.graft == nil {
		r.graft = r.shared
	}
	// A range can end in the grafted map, too.
	next, err := r.graft.Replace(move)
	if err == nil && next == nil {
		move.Range = refused.rng
		next, err = r.graft.Replace(move)
	}
	if err != nil || next == nil {
		return false
	}
	r.graft = next
	if r.named == nil {
		r.named = make(map[uint64]bool)
	}
	for _, successor := range move.Next {
		r.named[successor.Range] = true
	}
	return true
}

func (r *route) pause(ctx context.Context) bool {
	if r.pauses == rangePauses {
		return false
	}
	r.pauses++
	return waitDiscovery(ctx, min(discoveryBackoff<<(r.pauses-1), maxGroupBackoff)) == nil
}

// learn takes the refusals of statements that were sent with the same map. It
// reports whether to divide them again and to send them again. Each refusal has
// to bring a newer map, or it costs one of the pauses, so two groups that name
// each other cannot keep a statement between them.
func (r *route) learn(ctx context.Context, refusals ...refusal) bool {
	for _, refused := range refusals {
		if rangeRefusal(refused.err) == "" {
			if IsCode(refused.err, CodeNoTable) {
				r.client.cluster.forget(r.table)
			}
			return false
		}
	}
	if len(refusals) == 0 || r.refusals == maxRangeRefusals || ctx.Err() != nil {
		return false
	}
	r.refusals++
	s := r.client.cluster
	if r.known == nil {
		// The table is sharded since this client last looked.
		s.forget(r.table)
		again := !r.suspect
		r.suspect = true
		return again
	}
	reload, followed := false, false
	for _, refused := range refusals {
		switch rangeRefusal(refused.err) {
		case ReasonRangeFrozen:
		case ReasonRangeMoved:
			if r.follow(ctx, refused) {
				followed = true
			} else {
				reload = true
			}
		default:
			// The chunk size decides the ranges of block coordinates.
			if r.loaded != nil {
				s.forget(r.table)
			}
			reload = true
		}
	}
	if followed || s.maps.Named(r.known.Name) != r.shared {
		return true
	}
	if reload && r.reload(ctx) {
		return true
	}
	if r.strict && rangeRefusal(refusals[0].err) == ReasonCrossRange {
		return false
	}
	return r.pause(ctx)
}

// selection is the part of a statement that one owner answers.
type selection[P any] struct {
	owner rangemap.Group
	// rng is 0 for a table that is not sharded and for a part without a chunk.
	rng  uint64
	part P
	// divided is set if the owner has only a part of the statement.
	divided bool
}

// question is a statement that can go to several owners.
type question[P any] struct {
	command, table string
	whole          P
	// route is that of the caller, who goes on with it, or nil.
	route *route
	// divided is set once the statement has several owners. An owner of the rest
	// of it has only a part then, too.
	divided bool
	write   bool
	// split allows more than one owner. Then width is the number of statements
	// at the same time.
	split bool
	width int
	// strict is set if other chunks count, too, so that the newest map cannot
	// tell that the statement fits one range.
	strict bool
	// areas returns the chunks of a part. An error means that the server has to
	// refuse the part itself.
	areas func(shape tableShape, part P) []rangemap.Area
	// clip returns what remains of a part in a piece of its areas.
	clip func(shape tableShape, part P, pieces []rangemap.Piece) P
}

// divide returns the parts of a selection for the owners in the present map, in
// the order of the map.
func divide[P any](q *question[P], r *route, part P) ([]selection[P], error) {
	if r.known == nil {
		return []selection[P]{{part: part}}, nil
	}
	first := r.known.Parts()[0]
	var pieces []rangemap.Piece
	for _, area := range q.areas(r.shape, part) {
		found, err := r.known.Cover(area)
		if err != nil {
			// Only a server refuses an invalid area.
			owner, _ := r.known.Group(first.Group)
			return []selection[P]{{owner: owner, part: part}}, nil
		}
		pieces = append(pieces, found...)
	}
	var order []uint64
	byRange := make(map[uint64][]rangemap.Piece)
	for _, piece := range pieces {
		if byRange[piece.Range] == nil {
			order = append(order, piece.Range)
		}
		byRange[piece.Range] = append(byRange[piece.Range], piece)
	}
	if len(order) == 0 {
		// Any owner answers for an area without a chunk.
		owner, _ := r.known.Group(first.Group)
		return []selection[P]{{owner: owner, part: part}}, nil
	}
	if len(order) > 1 && !q.split {
		return nil, &CrossRangeError{Command: q.command, Table: q.table, Ranges: order}
	}
	parts := make([]selection[P], len(order))
	for i, id := range order {
		owner, _ := r.known.Group(byRange[id][0].Group)
		parts[i] = selection[P]{owner: owner, rng: id, part: part}
		if len(order) > 1 {
			q.divided = true
			parts[i].part = q.clip(r.shape, part, byRange[id])
		}
	}
	return parts, nil
}

// routedClient returns the client that divides the statements of s, or nil if s
// sends everything to one server.
func routedClient(s session) *Client {
	c, ok := connectedSession(s).(*Client)
	if !ok || c.cluster == nil {
		return nil
	}
	return c
}

// onClient returns s for another client.
func onClient(s session, c *Client) session {
	if e, ok := s.(*explainSession); ok {
		return &explainSession{c, e.plan}
	}
	return c
}

// ownerKey holds the function that finds the owner of a write that is sent
// again with its ID. See [sendWrite].
type ownerKey struct{}

type ownerFunc func(ctx context.Context, refusal error) *Client

// ask sends the parts of a question to their owners. After a refusal it divides
// only the refused part again, so each chunk is answered exactly once. done
// gets each part with its answer and is never called twice at the same time.
func ask[P, T any](ctx context.Context, s session, q question[P], fn func(ctx context.Context, s session, part selection[P]) (T, error), done func(part selection[P], value T) error) error {
	single := func(s session, part selection[P]) error {
		value, err := fn(ctx, s, part)
		if err != nil {
			return err
		}
		return done(part, value)
	}
	if tx, ok := connectedSession(s).(*Tx); ok {
		return askInTransaction(ctx, tx, &q, func(part selection[P]) error { return single(s, part) })
	}
	c := routedClient(s)
	if c == nil {
		return single(s, selection[P]{part: q.whole})
	}
	name, err := c.tableName(q.command, q.table)
	if err != nil {
		return err
	}
	q.table = name
	r := q.route
	if r == nil {
		r = &route{client: c, command: q.command, table: name, write: q.write, strict: q.strict}
	}
	explaining := s != session(c)
	open := []P{q.whole}
	for len(open) != 0 {
		if err := r.resolve(ctx); err != nil {
			return annotate(q.command, err)
		}
		var parts []selection[P]
		for _, part := range open {
			divided, err := divide(&q, r, part)
			if err != nil {
				return err
			}
			parts = append(parts, divided...)
		}
		open = nil
		width := max(1, q.width)
		if explaining {
			width = 1
		}
		for i := range parts {
			parts[i].divided = q.divided
		}
		failures := make([]error, len(parts))
		asked := each(len(parts), width, func(i int, lock sync.Locker) error {
			part := parts[i]
			peer := c
			if r.known != nil {
				var err error
				if peer, err = c.peer(ctx, part.owner); err != nil {
					failures[i] = err
					return err
				}
			}
			ctx := ctx
			if q.write {
				present := part.rng
				ctx = context.WithValue(ctx, ownerKey{}, ownerFunc(func(ctx context.Context, err error) *Client {
					next, peer := nextOwner(ctx, &q, r, part.part, refusal{err, present})
					present = next
					return peer
				}))
			}
			value, err := fn(ctx, onClient(s, peer), part)
			lock.Lock()
			defer lock.Unlock()
			if err == nil {
				err = done(part, value)
			}
			failures[i] = err
			if err == nil || rangeRefusal(err) != "" && q.split && !q.write {
				return nil
			}
			return err
		})
		var refusals []refusal
		for i, err := range failures[:asked] {
			if err == nil {
				continue
			}
			if rangeRefusal(err) == "" {
				r.learn(ctx, refusal{err: err})
				return err
			}
			refusals = append(refusals, refusal{err, parts[i].rng})
			open = append(open, parts[i].part)
		}
		for _, part := range parts[asked:] {
			open = append(open, part.part)
		}
		if len(refusals) != 0 && !r.learn(ctx, refusals...) {
			return refused(&q, refusals[0].err)
		}
	}
	return nil
}

// refused is the error of a refusal that the client could not follow.
func refused[P any](q *question[P], err error) error {
	if rangeRefusal(err) == ReasonCrossRange {
		return &CrossRangeError{Command: q.command, Table: q.table, Err: err}
	}
	return err
}

// nextOwner returns the owner of a write whose outcome is unknown, for a repeat
// with the same ID. The results of a range go with it to the next group, and
// the old one still answers with them, so a repeat may go to either. It returns
// nil if no owner is known.
func nextOwner[P any](ctx context.Context, q *question[P], r *route, part P, refused refusal) (uint64, *Client) {
	if refused.err != nil && !r.learn(ctx, refused) {
		return refused.rng, nil
	}
	if err := r.resolve(ctx); err != nil {
		return refused.rng, nil
	}
	parts, err := divide(q, r, part)
	if err != nil || len(parts) != 1 {
		return refused.rng, nil
	}
	if r.known == nil {
		return 0, r.client
	}
	peer, err := r.client.peer(ctx, parts[0].owner)
	if err != nil {
		return refused.rng, nil
	}
	return parts[0].rng, peer
}

// each runs n tasks, width at the same time, and starts none after an error. It
// returns how many it started. Tasks in flight end first: to interrupt one
// would cost its connection.
func each(n, width int, run func(i int, lock sync.Locker) error) int {
	var lock, turn sync.Mutex
	started, failed := 0, false
	work := func() {
		for {
			turn.Lock()
			if failed || started == n {
				turn.Unlock()
				return
			}
			i := started
			started++
			turn.Unlock()
			if run(i, &lock) != nil {
				turn.Lock()
				failed = true
				turn.Unlock()
			}
		}
	}
	var group sync.WaitGroup
	for range min(n, width) - 1 {
		group.Add(1)
		go func() {
			defer group.Done()
			work()
		}()
	}
	work()
	group.Wait()
	return started
}

// onOwner runs a statement whose chunks all have to lie in one range.
func onOwner[T any](ctx context.Context, s session, command, table string, write bool, at target, fn func(ctx context.Context, s session) (T, error)) (T, error) {
	var result T
	if _, ok := connectedSession(s).(*Client); ok && routedClient(s) == nil {
		return fn(ctx, s)
	}
	q := question[target]{command: command, table: table, whole: at, write: write, areas: func(shape tableShape, at target) []rangemap.Area {
		return []rangemap.Area{at.area(shape)}
	}}
	err := ask(ctx, s, q, func(ctx context.Context, s session, _ selection[target]) (T, error) { return fn(ctx, s) },
		func(_ selection[target], value T) error {
			result = value
			return nil
		})
	return result, err
}

// target is one chunk, named by itself or by a block in it.
type target struct {
	dims  int
	point rangemap.Point
	block bool
}

func targetAt(block bool, x, y int64, z ...int64) target {
	at := target{2, rangemap.Point{x, y}, block}
	if len(z) != 0 {
		at.dims, at.point[2] = 3, z[0]
	}
	return at
}

func (t target) area(shape tableShape) rangemap.Area {
	point := t.point
	if t.block {
		point = chunkOf(shape, point)
	}
	if t.dims != shape.dims {
		return rangemap.Area{} // The server refuses it.
	}
	return rangemap.BoxArea(t.dims, point, point)
}

func chunkOf(shape tableShape, block rangemap.Point) rangemap.Point {
	for axis := range shape.dims {
		block[axis], _ = floorDivMod(block[axis], shape.sides[axis])
	}
	return block
}

// chunkArea returns the chunks of a request. That of a block selection holds
// every chunk with one of its blocks.
func (r areaPageRequest) chunkArea(shape tableShape) rangemap.Area {
	if r.dims != shape.dims {
		return rangemap.Area{}
	}
	box := rangemap.Box{First: r.first, Last: r.last}
	if r.blocks {
		box.First, box.Last = chunkOf(shape, box.First), chunkOf(shape, box.Last)
	}
	if r.radius == nil {
		return rangemap.Area{Dims: r.dims, Box: box}
	}
	if *r.radius > math.MaxInt64 {
		return rangemap.Area{}
	}
	return rangemap.Area{Dims: r.dims, Box: box, Round: true, Center: r.center, Radius: int64(*r.radius)}
}

// inPiece returns the part of the request in one piece of its chunks.
func (r areaPageRequest) inPiece(shape tableShape, piece rangemap.Area) areaPageRequest {
	if !r.blocks {
		r.first, r.last = piece.Box.First, piece.Box.Last
		r.within = piece.Clipped()
		return r
	}
	for axis := range r.dims {
		side := shape.sides[axis]
		// A chunk at the border of the coordinates can have blocks outside them.
		if low := piece.Box.First[axis]; low >= math.MinInt64/side {
			r.first[axis] = max(r.first[axis], low*side)
		}
		if high := piece.Box.Last[axis]; high < math.MaxInt64/side {
			r.last[axis] = min(r.last[axis], high*side+(side-1))
		}
	}
	return r
}

// request returns a selector as a request.
func (s ChunkSelector) request() areaPageRequest {
	box2D := func(x0, y0, x1, y1 int64) areaPageRequest { return areaPage2D(x0, y0, x1, y1, nil, AreaPageOptions{}) }
	box3D := func(x0, y0, z0, x1, y1, z1 int64) areaPageRequest {
		return areaPage3D(x0, y0, z0, x1, y1, z1, nil, AreaPageOptions3D{})
	}
	switch {
	case s.Chunk != nil:
		return box2D(s.Chunk.CX, s.Chunk.CY, s.Chunk.CX, s.Chunk.CY)
	case s.Chunk3D != nil:
		c := s.Chunk3D
		return box3D(c.CX, c.CY, c.CZ, c.CX, c.CY, c.CZ)
	case s.Area != nil:
		return box2D(s.Area.CX0, s.Area.CY0, s.Area.CX1, s.Area.CY1)
	case s.Area3D != nil:
		a := s.Area3D
		return box3D(a.CX0, a.CY0, a.CZ0, a.CX1, a.CY1, a.CZ1)
	case s.Around != nil:
		a := s.Around
		return areaPage2D(a.CX, a.CY, a.CX, a.CY, &a.Radius, AreaPageOptions{Within: a.Within})
	case s.Around3D != nil:
		a := s.Around3D
		return areaPage3D(a.CX, a.CY, a.CZ, a.CX, a.CY, a.CZ, &a.Radius, AreaPageOptions3D{Within: a.Within})
	case s.Blocks != nil:
		return blockPage2D(*s.Blocks, AreaPageOptions{})
	case s.Blocks3D != nil:
		return blockPage3D(*s.Blocks3D, AreaPageOptions3D{})
	}
	return areaPageRequest{}
}

func (s ChunkSelector) inPiece(shape tableShape, piece rangemap.Area) ChunkSelector {
	r := s.request().inPiece(shape, piece)
	first, last := r.first, r.last
	box := Area{first[0], first[1], last[0], last[1]}
	box3D := Area3D{first[0], first[1], first[2], last[0], last[1], last[2]}
	switch {
	case s.Area != nil:
		return ChunkSelector{Area: &box}
	case s.Area3D != nil:
		return ChunkSelector{Area3D: &box3D}
	case s.Around != nil:
		ball := *s.Around
		if ball.Within = nil; r.within {
			ball.Within = &box
		}
		return ChunkSelector{Around: &ball}
	case s.Around3D != nil:
		ball := *s.Around3D
		if ball.Within = nil; r.within {
			ball.Within = &box3D
		}
		return ChunkSelector{Around3D: &ball}
	case s.Blocks != nil:
		blocks := BlockRange{first[0], first[1], last[0], last[1]}
		return ChunkSelector{Blocks: &blocks}
	case s.Blocks3D != nil:
		blocks := BlockRange3D{first[0], first[1], first[2], last[0], last[1], last[2]}
		return ChunkSelector{Blocks3D: &blocks}
	}
	return s
}

// divideRequest makes a question of an area.
func divideRequest(command, table string, request areaPageRequest) question[areaPageRequest] {
	return question[areaPageRequest]{command: command, table: table, whole: request, split: true, width: readWidth,
		areas: func(shape tableShape, r areaPageRequest) []rangemap.Area { return []rangemap.Area{r.chunkArea(shape)} },
		clip: func(shape tableShape, r areaPageRequest, pieces []rangemap.Piece) areaPageRequest {
			return r.inPiece(shape, pieces[0].Area)
		}}
}

func divideSelector(command, table string, selector ChunkSelector) question[ChunkSelector] {
	return question[ChunkSelector]{command: command, table: table, whole: selector, split: true, width: readWidth,
		areas: func(shape tableShape, s ChunkSelector) []rangemap.Area {
			return []rangemap.Area{s.request().chunkArea(shape)}
		},
		clip: func(shape tableShape, s ChunkSelector, pieces []rangemap.Piece) ChunkSelector {
			return s.inPiece(shape, pieces[0].Area)
		}}
}

// readWidth is how many owners a read asks at the same time.
const readWidth = 8

// wholeTable selects every chunk.
func wholeTable(dims int) areaPageRequest {
	request := areaPageRequest{dims: dims}
	for axis := range dims {
		request.first[axis], request.last[axis] = math.MinInt64, math.MaxInt64
	}
	return request
}

// merged is one page over the pages of several owners.
type merged[T any] struct {
	command string
	r       *route
	s       session
	limits  rangemap.Limits
	after   *rangemap.Point
	// read asks one owner for the rows after the position of the page.
	read func(ctx context.Context, s session, piece rangemap.Piece) (rangemap.Page[T], error)
}

// owners returns the group of each piece. A later map can lack one of them.
func (r *route) owners(pieces []rangemap.Piece) []rangemap.Group {
	groups := make([]rangemap.Group, len(pieces))
	for i, piece := range pieces {
		groups[i], _ = r.known.Group(piece.Group)
	}
	return groups
}

func (m *merged[T]) page(ctx context.Context, pieces []rangemap.Piece) (rangemap.Page[T], error) {
	bad := func(err error) (rangemap.Page[T], error) {
		return rangemap.Page[T]{}, protocolErrorf(m.command, "%s", err)
	}
	areas := make([]rangemap.Area, len(pieces))
	for i, piece := range pieces {
		areas[i] = piece.Area
	}
	merge, err := rangemap.NewMerge[T](areas, m.after, m.limits)
	if err != nil {
		return bad(err)
	}
	owners := m.r.owners(pieces)
	for {
		// One after another: a page that ends early makes the later ones useless.
		i, ok := merge.Next()
		if !ok {
			break
		}
		peer, err := m.r.client.peer(ctx, owners[i])
		var page rangemap.Page[T]
		if err == nil {
			page, err = m.read(ctx, onClient(m.s, peer), pieces[i])
		}
		if m.r.learn(ctx, refusal{err, pieces[i].Range}) {
			if resolveErr := m.r.resolve(ctx); resolveErr != nil {
				return rangemap.Page[T]{}, resolveErr
			}
			if m.r.known == nil {
				return rangemap.Page[T]{}, err // The table was replaced.
			}
			divided, coverErr := m.r.known.Cover(pieces[i].Area)
			if coverErr != nil {
				return bad(coverErr)
			}
			parts := make([]rangemap.Area, len(divided))
			for j, piece := range divided {
				parts[j] = piece.Area
			}
			if err := merge.Divide(i, parts); err != nil {
				return bad(err)
			}
			pieces, owners = append(pieces, divided...), append(owners, m.r.owners(divided)...)
			continue
		}
		if err != nil {
			return rangemap.Page[T]{}, err
		}
		if err := merge.Add(i, page); err != nil {
			return bad(err)
		}
	}
	page, err := merge.Page()
	if err != nil {
		return bad(err)
	}
	return page, nil
}

// onRange runs a statement on the range that the caller names. The caller has
// the numbers of this range only, so the client does not go on with its
// successors.
func onRange[T any](ctx context.Context, s session, command, table string, id uint64, fn func(ctx context.Context, s session) (T, error)) (T, error) {
	var zero T
	if tx, ok := connectedSession(s).(*Tx); ok {
		return rangeInTransaction(ctx, tx, command, table, id, func() (T, error) { return fn(ctx, s) })
	}
	c := routedClient(s)
	if c == nil {
		return fn(ctx, s)
	}
	name, err := c.tableName(command, table)
	if err != nil {
		return zero, err
	}
	r := &route{client: c, command: command, table: name}
	part, err := r.part(ctx, id)
	if err != nil {
		return zero, annotate(command, err)
	}
	group, _ := r.known.Group(part.Group)
	peer, err := c.peer(ctx, group)
	if err != nil {
		return zero, err
	}
	value, err := fn(ctx, onClient(s, peer))
	if rangeRefusal(err) == ReasonRangeMoved {
		if move, ok := parseMove(err); ok {
			_, _ = c.cluster.maps.Moved(r.known.Name, move)
		}
	}
	return value, err
}

func (r *route) part(ctx context.Context, id uint64) (rangemap.Part, error) {
	if err := r.resolve(ctx); err != nil {
		return rangemap.Part{}, err
	}
	if r.known == nil {
		return rangemap.Part{}, requestErrorf(r.command, "table %s is not sharded, so it has no range %d", r.table, id)
	}
	for {
		parts := r.known.Parts()
		if i := slices.IndexFunc(parts, func(p rangemap.Part) bool { return p.Range == id }); i >= 0 {
			return parts[i], nil
		}
		if r.loaded != nil || !r.reload(ctx) {
			return rangemap.Part{}, rangeEndedf(r.command, "table %s has no range %d now; read its ranges with RangeMap", r.table, id)
		}
		r.shared = r.loaded
		r.known = r.shared
	}
}

// txScope binds a transaction to one range. It stays open to every range until
// the first statement with coordinates has run.
type txScope struct {
	r *route
	// bound is set once the server has bound the transaction, too.
	bound   bool
	binding rangemap.Transaction
	part    rangemap.Part
	areas   []rangemap.Statement
}

// bind checks that the areas lie in the range of the transaction. m is nil for
// a table that is not sharded.
func (t *txScope) bind(command, table string, m *rangemap.Map, areas []rangemap.Area) (rangemap.Transaction, rangemap.Part, []rangemap.Statement, error) {
	statements := []rangemap.Statement{{Table: table}}
	if m != nil {
		statements = statements[:0]
		for _, area := range areas {
			statements = append(statements, rangemap.Statement{Table: table, Map: m, Area: area})
		}
	}
	next := t.binding
	part, err := next.Add(statements...)
	var crossing *rangemap.CrossRangeError
	switch {
	case errors.As(err, &crossing):
		return next, part, nil, &CrossRangeError{Command: command, Table: table, Ranges: crossing.Ranges}
	case err != nil:
		// Only the server refuses an invalid area. It binds nothing.
		return t.binding, t.part, nil, nil
	}
	return next, part, statements, nil
}

// askInTransaction sends a statement of a transaction. The first one with
// coordinates decides where the transaction runs. Until then nothing depends on
// the group, so it can begin again elsewhere.
func askInTransaction[P any](ctx context.Context, tx *Tx, q *question[P], run func(part selection[P]) error) error {
	t := tx.scope
	if t == nil || tx.done || tx.conflict != nil {
		return run(selection[P]{part: q.whole})
	}
	name, err := tx.tableName(q.command, q.table)
	if err != nil {
		return err
	}
	if t.bound {
		// Without a known map the server decides.
		shape, ok := t.r.client.cluster.shape(name)
		var m *rangemap.Map
		if shape.rangeMap != "" {
			m = t.r.client.cluster.maps.Named(shape.rangeMap)
		}
		part := selection[P]{part: q.whole}
		if ok && (m != nil || shape.rangeMap == "") {
			next, found, _, err := t.bind(q.command, name, m, q.areas(shape, q.whole))
			if err != nil {
				return err
			}
			part.rng = found.Range
			defer func() { t.binding = next }()
		}
		return tx.moved(ctx, q.command, name, run(part))
	}
	if t.r == nil || t.r.table != name {
		t.r = &route{client: tx.home, command: q.command, table: name, write: !tx.options.readOnly, strict: q.strict, refusals: t.r.used(), pauses: t.r.waited()}
	}
	for {
		if _, known := tx.home.cluster.shape(name); !known {
			// The connection must be free to learn about the table.
			tx.leave(ctx)
		}
		held := context.WithValue(ctx, schemaSlotKey{tx.home}, false)
		if err := t.r.resolve(held); err != nil {
			return annotate(q.command, err)
		}
		var areas []rangemap.Area
		if t.r.known != nil {
			areas = q.areas(t.r.shape, q.whole)
		}
		next, part, statements, err := t.bind(q.command, name, t.r.known, areas)
		if err != nil {
			return err
		}
		owner := tx.home
		if t.r.known != nil {
			if part.Group == "" {
				part.Group = t.r.known.Parts()[0].Group
			}
			group, _ := t.r.known.Group(part.Group)
			if owner, err = tx.home.peer(ctx, group); err != nil {
				return err
			}
		}
		if tx.conn == nil || tx.client != owner {
			tx.leave(ctx)
			if err := tx.enter(ctx, owner); err != nil {
				return err
			}
		}
		err = run(selection[P]{rng: part.Range, part: q.whole})
		if rangeRefusal(err) == "" || tx.conflict != nil {
			if part.Range != 0 || t.r.known == nil {
				t.bound, t.binding, t.part, t.areas = true, next, part, statements
			}
			return err
		}
		tx.leave(ctx)
		if !t.r.learn(held, refusal{err, part.Range}) {
			return refused(q, err)
		}
	}
}

func (r *route) used() int {
	if r == nil {
		return 0
	}
	return r.refusals
}

func (r *route) waited() int {
	if r == nil {
		return 0
	}
	return r.pauses
}

// rangeInTransaction runs a statement that names its range.
func rangeInTransaction[T any](ctx context.Context, tx *Tx, command, table string, id uint64, fn func() (T, error)) (T, error) {
	var result T
	q := question[rangemap.Box]{command: command, table: table, areas: func(shape tableShape, box rangemap.Box) []rangemap.Area {
		return []rangemap.Area{{Dims: shape.dims, Box: flatBox(shape.dims, box)}}
	}}
	if t := tx.scope; t != nil && !tx.done && tx.conflict == nil {
		name, err := tx.tableName(command, table)
		if err != nil {
			return result, err
		}
		if t.bound && t.part.Range == id {
			q.whole = t.part.Box
		} else if t.bound {
			return result, &CrossRangeError{Command: command, Table: name, Ranges: []uint64{t.part.Range, id}}
		} else {
			tx.leave(ctx)
			r := &route{client: tx.home, command: command, table: name}
			part, err := r.part(context.WithValue(ctx, schemaSlotKey{tx.home}, false), id)
			if err != nil {
				return result, annotate(command, err)
			}
			q.whole = part.Box
		}
	}
	err := askInTransaction(ctx, tx, &q, func(selection[rangemap.Box]) error {
		value, err := fn()
		result = value
		return err
	})
	return result, err
}

// flatBox drops the axis that a table with two axes does not have.
func flatBox(dims int, box rangemap.Box) rangemap.Box {
	if dims == 2 {
		box.First[2], box.Last[2] = 0, 0
	}
	return box
}

// enter begins the transaction in the group of c.
func (tx *Tx) enter(ctx context.Context, c *Client) error {
	release := func() {}
	if c != tx.home {
		var err error
		if release, err = c.holdConnection(ctx, "BEGIN"); err != nil {
			return err
		}
	}
	opening := ctx
	if !tx.options.readOnly {
		opening = withRoute(ctx, ReadLeader)
	}
	established, err := repeatRead(opening, c, func(ctx context.Context) (*conn, error) { return c.begin(ctx, tx.options) })
	if err != nil {
		release()
		return err
	}
	// Until COMMIT a lost reply leaves nothing applied: the server rolls the
	// transaction back when the connection closes.
	established.inTransaction.Store(true)
	tx.client, tx.conn, tx.release = c, established, release
	if tx.options.id != nil {
		tx.schemas = make(map[string]*Schema)
	}
	return nil
}

// leave rolls back a transaction that has done nothing yet.
func (tx *Tx) leave(ctx context.Context) {
	if tx.conn != nil {
		tx.rollback(ctx)
		tx.free()
	}
}

// free gives the connection back after the end of the transaction.
func (tx *Tx) free() {
	if tx.conn != nil {
		tx.conn.inTransaction.Store(false)
		tx.release()
		tx.conn, tx.release = nil, nil
	}
}

// ready begins the transaction in the own group for a statement that names no
// chunk.
func (tx *Tx) ready(ctx context.Context) error {
	if tx.scope == nil || tx.conn != nil || tx.done || tx.conflict != nil {
		return nil
	}
	return tx.enter(ctx, tx.home)
}

// moved ends a transaction whose range is no longer here. It ran only on this
// range, so it has to run again as a whole.
func (tx *Tx) moved(ctx context.Context, command, table string, err error) error {
	reason := rangeRefusal(err)
	var conflict *ConflictError
	if reason == "" || errors.As(err, &conflict) {
		return err
	}
	if reason == ReasonCrossRange || reason == ReasonRangeRequired {
		return &CrossRangeError{Command: command, Table: table, Err: err}
	}
	var refusal *Error
	errors.As(err, &refusal)
	tx.conflict = &ConflictError{Reason: reason, Err: refusal}
	return tx.conflict
}

// owner returns the client for the range of the transaction by the present map.
// It has the result of a COMMIT, also after a move.
func (tx *Tx) owner(ctx context.Context) *Client {
	if t := tx.scope; t != nil && t.part.Range != 0 {
		m := tx.home.cluster.maps.Named(t.r.known.Name)
		for _, statement := range t.areas {
			if m == nil {
				break
			}
			pieces, err := m.Cover(statement.Area)
			if err != nil || len(pieces) == 0 {
				continue
			}
			group, _ := m.Group(pieces[0].Group)
			if peer, err := tx.home.peer(ctx, group); err == nil {
				return peer
			}
		}
	}
	return tx.client
}

// rangeConflict waits or reads a newer map before a transaction runs again.
func (tx *Tx) rangeConflict(ctx context.Context, err error) {
	if t := tx.scope; t != nil && t.r != nil && rangeRefusal(err) != "" {
		t.r.learn(context.WithValue(ctx, schemaSlotKey{tx.home}, false), refusal{err, t.part.Range})
	}
}

// combineAggregates adds the results of one function over disjoint parts.
func combineAggregates(function AggregateFunction, a, b any) (any, error) {
	op := map[AggregateOp]rangemap.Op{AggregateCount: rangemap.Sum, AggregateSum: rangemap.Sum, AggregateMin: rangemap.Min, AggregateMax: rangemap.Max}[function.Op]
	value, err := rangemap.Combine(op, a, b)
	if err != nil {
		return nil, protocolErrorf("AGGREGATE", "%s of different ranges: %s", function.Name(), err)
	}
	return value, nil
}

func comparePoints(a, b ChunkCoord3D) int {
	return cmp.Or(cmp.Compare(a.CX, b.CX), cmp.Compare(a.CY, b.CY), cmp.Compare(a.CZ, b.CZ))
}

// lookupCursor is the position of a value lookup over all ranges: the range
// that is being read, its lowest chunk, and the cursor of its server.
type lookupCursor struct {
	rng   uint64
	first rangemap.Point
	after string
}

const lookupCursorVersion = "ckr1"

func (c lookupCursor) String() string {
	return fmt.Sprintf("%s.%d.%d.%d.%d.%s", lookupCursorVersion, c.rng, c.first[0], c.first[1], c.first[2], c.after)
}

func parseLookupCursor(text string) (lookupCursor, bool) {
	fields := strings.SplitN(text, ".", 6)
	if len(fields) != 6 || fields[0] != lookupCursorVersion {
		return lookupCursor{}, false
	}
	cursor := lookupCursor{after: fields[5]}
	var err error
	if cursor.rng, err = strconv.ParseUint(fields[1], 10, 64); err != nil {
		return lookupCursor{}, false
	}
	for axis := range cursor.first {
		if cursor.first[axis], err = strconv.ParseInt(fields[2+axis], 10, 64); err != nil {
			return lookupCursor{}, false
		}
	}
	return cursor, true
}

// rangeEpochs notices a sharded table that was dropped and created again during
// a scan: a range never gets a second epoch.
type rangeEpochs map[uint64]string

func (e rangeEpochs) check(ranges []ScanRange) error {
	for _, r := range ranges {
		if known, ok := e[r.Range]; ok && known != r.Epoch {
			return protocolErrorf("SCAN CHUNKS", "table epoch changed during scan")
		}
		e[r.Range] = r.Epoch
	}
	return nil
}
