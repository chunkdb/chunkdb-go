package chunkdb

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// GroupOptions enables discovery of a managed replication group. The seeds
// in [Options.Addresses] or [Options.URI] must use verified TLS and SCRAM.
type GroupOptions struct {
	// ID optionally selects an expected 32-digit lowercase hexadecimal
	// group ID. Otherwise the first authenticated member establishes it.
	ID string
	// ReadPreference defaults to [ReadLeader]. Follower reads can lag. Set
	// [Options.ReadOwnWrites] to see the client's own writes there.
	ReadPreference ReadPreference
}

// ReadPreference selects the source of ordinary reads and read-only transactions.
type ReadPreference string

const (
	// ReadLeader requires a serving leader.
	ReadLeader ReadPreference = "leader"
	// ReadFollower requires a follower or learner.
	ReadFollower ReadPreference = "follower"
	// ReadPreferFollower falls back to the leader if no follower or learner responds.
	ReadPreferFollower ReadPreference = "prefer_follower"
	// ReadAny accepts the first readable member: a leader, follower or learner.
	ReadAny ReadPreference = "any"
)

const maxGroupMembers = 64

func newGroupState(opts GroupOptions, resolved resolvedOptions) (*groupState, error) {
	if !resolved.tls || resolved.tlsInsecure || resolved.uri.User == "" {
		return nil, connectionErrorf("", nil, "managed group discovery requires verified TLS and a user login")
	}
	if opts.ID != "" && !validIdentity(opts.ID) {
		return nil, connectionErrorf("", nil, "invalid replication group ID")
	}
	preference := cmp.Or(opts.ReadPreference, ReadLeader)
	switch preference {
	case ReadLeader, ReadFollower, ReadPreferFollower, ReadAny:
	default:
		return nil, connectionErrorf("", nil, "invalid group read preference %q", preference)
	}
	return &groupState{id: opts.ID, preference: preference, generation: 1}, nil
}

// A login without MONITOR learns only the leader's address, without identity.
type groupMember struct {
	identity, address string
}

// Never copy credentials, a path or transport settings from a peer URI.
func groupAddress(uri string) (string, error) {
	host, secure := strings.CutPrefix(uri, "chunks://")
	if secure && len(uri) <= 255 {
		addresses, err := normalizeAddresses([]string{strings.TrimSuffix(host, "/")})
		if err == nil {
			return addresses[0], nil
		}
	}
	return "", protocolErrorf(showGroup, "invalid group member endpoint")
}

// groupMembers checks the lists of one SHOW reply and returns their members.
// A voter change can list a member twice. A replacement can share the ID and
// the endpoint of the voter whose vote it takes, so the identity is the key.
func groupMembers(info ReplicationGroup) ([]groupMember, error) {
	if len(info.Voters) == 0 {
		return nil, protocolErrorf(showGroup, "empty voter list")
	}
	var members []groupMember
	listed := false
	for i, list := range [][]ReplicationVoter{info.Voters, info.IncomingVoters, info.Learners} {
		var previous ReplicationVoter
		for _, entry := range list {
			address, err := groupAddress(entry.Endpoint)
			if err != nil {
				return nil, err
			}
			if cmp.Or(cmp.Compare(previous.MemberID, entry.MemberID), cmp.Compare(previous.Identity, entry.Identity)) >= 0 {
				return nil, protocolErrorf(showGroup, "unordered or duplicate group member")
			}
			previous = entry
			// A leader is always a committed or incoming voter.
			if entry.Identity == info.Identity && (info.Role != "leader" || i < 2) {
				listed = true
			}
			member := groupMember{entry.Identity, address}
			known := slices.IndexFunc(members, func(m groupMember) bool { return m.identity == member.identity })
			if known < 0 {
				members = append(members, member)
			} else if members[known] != member {
				return nil, protocolErrorf(showGroup, "conflicting endpoints of a group member")
			}
		}
	}
	if len(members) > maxGroupMembers {
		return nil, protocolErrorf(showGroup, "too many group members")
	}
	if !listed && info.Role != "removed" && info.Role != "fenced" {
		return nil, protocolErrorf(showGroup, "the local member is missing from the committed members")
	}
	return members, nil
}

// sameSession reports whether two replies describe the same member in the
// same role and term. Leader hints, the write fence and the members can change
// within a term. Without a role only SHOW reports the persisted term.
func (g *ReplicationGroup) sameSession(other *ReplicationGroup) bool {
	return g != nil && other != nil && g.State == other.State && g.GroupID == other.GroupID && g.Genesis == other.Genesis &&
		g.Identity == other.Identity && g.Role == other.Role && (g.Role == "" || g.Term == other.Term)
}

// The client, pool leases and their dedicated connections share this identity
// and term floor. No network operation runs under mu.
type groupState struct {
	preference  ReadPreference
	mu          sync.Mutex
	id, genesis string
	// known holds the members at the highest configuration index seen, or
	// only leader hints while listed is false.
	known            []groupMember
	configuration    uint64
	listed           bool
	term, generation uint64
	leader           string // identity
	serving          bool
	conflicted       bool
	retryAt          time.Time
	// accepted tells that a member has taken this login. refused holds when an
	// address refused it nevertheless.
	accepted bool
	refused  map[string]time.Time
}

// refusalMemory is how long discovery looks at the other members first after
// one of them refused the login. A server bans an address that fails too often.
const refusalMemory = 10 * time.Second

// loginRefused reports that this server does not take the user and password. A
// member that joins knows no users yet. Some builds of the server answer the
// same there as for a wrong password. A stale login is no verdict: the user
// changed during the login.
func loginRefused(err error) bool {
	return IsCode(err, CodeAuthFailed) && !IsReason(err, "stale_login") && !withoutUsers(err)
}

// withoutUsers reports that this server knows no users of the group and has not
// checked the password.
func withoutUsers(err error) bool {
	var server *Error
	return errors.As(err, &server) && server.ServerCode == CodeAuthFailed &&
		(server.Metadata.Reason == ReasonNoGroupUsers || server.Metadata.LoginReason == ReasonNoGroupUsers)
}

// noteAccepted remembers who refused a login that another member has taken.
func (g *groupState) noteAccepted(addresses map[string]bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.accepted = true
	if g.refused == nil {
		g.refused = make(map[string]time.Time)
	}
	for address := range addresses {
		g.refused[address] = time.Now()
	}
}

func (g *groupState) loginAccepted() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.accepted
}

func (g *groupState) refusedLately(address string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	at, ok := g.refused[address]
	return ok && time.Since(at) < refusalMemory
}

func (g *groupState) current(cn *conn) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	info := cn.info.ReplicationGroup
	return !g.conflicted && cn.groupGeneration == g.generation && info.Term == g.term &&
		(info.Role == "leader" || !g.serving || info.Identity != g.leader) && !g.leftLocked(info)
}

// leftLocked reports whether a newer member list no longer has this member.
func (g *groupState) leftLocked(info *ReplicationGroup) bool {
	return g.listed && info.ConfigurationIndex <= g.configuration &&
		!slices.ContainsFunc(g.known, func(m groupMember) bool { return m.identity == info.Identity })
}

// retire ends every session of the group before its next statement, because
// another member leads.
func (g *groupState) retire() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.generation++
}

func (g *groupState) invalidate(cn *conn) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if cn.groupGeneration == g.generation {
		g.generation++
		g.retryAt = time.Now().Add(discoveryBackoff)
	}
}

func (g *groupState) observe(address string, info ReplicationGroup) (uint64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if (g.id != "" && g.id != info.GroupID) || (g.genesis != "" && g.genesis != info.Genesis) {
		return 0, connectionErrorf("CONNECT", nil, "replication group identity mismatch at %s", address)
	}
	g.id, g.genesis = info.GroupID, info.Genesis
	if info.Term > g.term {
		g.term, g.leader, g.conflicted, g.serving = info.Term, "", false, false
		g.generation++
	}
	if info.Term == g.term && info.Role == "leader" {
		if g.leader != "" && g.leader != info.Identity {
			g.conflicted = true
			return 0, connectionErrorf("CONNECT", nil, "conflicting leaders for group term %d", info.Term)
		}
		g.leader = info.Identity
	}
	if info.Term == g.term && info.Identity == g.leader {
		// Quorum contact can expire before a new term is observed. Retire
		// existing leader sessions even if that member later regains contact.
		serving := info.Role == "leader" && !info.WritesFenced
		if g.serving && !serving {
			g.generation++
		}
		g.serving = serving
	}
	return g.generation, nil
}

// learn replaces the known members when the configuration index rises. A
// member that lags behind can still list members that have left the group.
func (g *groupState) learn(members []groupMember, configuration uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if configuration > g.configuration || (configuration == g.configuration && !g.listed) {
		g.known, g.configuration, g.listed = members, configuration, true
	}
}

// learnLeader keeps the leader's address from a login without MONITOR. It
// does not tell who has left, so the next change of the members drops it.
func (g *groupState) learnLeader(address string, info *ReplicationGroup) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if info.ConfigurationIndex > g.configuration {
		g.known, g.configuration, g.listed = nil, info.ConfigurationIndex, false
	}
	if info.Term == g.term && len(g.known) < maxGroupMembers &&
		!slices.ContainsFunc(g.known, func(m groupMember) bool { return m.address == address }) {
		g.known = append(g.known, groupMember{address: address})
	}
}

func (g *groupState) addresses(seeds []string) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	addresses := slices.Clone(seeds)
	for _, m := range g.known {
		if !slices.Contains(addresses, m.address) {
			addresses = append(addresses, m.address)
		}
	}
	return addresses
}

func (c *Client) probeGroup(ctx context.Context, cn *conn) error {
	g := c.opts.group
	hello := cn.info.ReplicationGroup
	if !cn.info.Supports("quorum_failover") || hello == nil {
		return connectionErrorf("CONNECT", nil, "expected a replication group member")
	}
	if hello.State != "bootstrapped" {
		// A server that looks for its group must not hide the members.
		return connectionErrorf("CONNECT", nil, "the server is in no replication group: state %s, reason %q", hello.State, hello.Reason)
	}
	generation, err := g.observe(cn.address, *hello)
	if err != nil {
		return err
	}
	if err := checkLimits(cn.info, showGroup, showGroup, nil); err != nil {
		return err
	}
	reply, err := c.execOn(ctx, cn, showGroup, showGroup, nil)
	switch {
	case errors.Is(err, ErrPermissionDenied):
		// Without MONITOR the authenticated hint can locate another
		// candidate. Its own HELLO must still prove identity and admission.
		if hello.LeaderEndpoint != "" {
			address, err := groupAddress(hello.LeaderEndpoint)
			if err != nil {
				return err
			}
			g.learnLeader(address, hello)
		}
	case err != nil:
		return err
	default:
		status, err := parseReplicationGroup(showGroup, reply)
		if err != nil {
			return err
		}
		if !status.sameSession(hello) || status.WritesFenced != hello.WritesFenced {
			if status.Identity == hello.Identity && status.Term >= hello.Term {
				if _, err := g.observe(cn.address, status); err != nil {
					return err
				}
			}
			return connectionErrorf("CONNECT", nil, "group state changed after login at %s", cn.address)
		}
		// A joining member does not have the log of the group yet.
		if status.Role != "joining" {
			members, err := groupMembers(status)
			if err != nil {
				return err
			}
			g.learn(members, status.ConfigurationIndex)
		}
	}
	cn.mu.Lock()
	cn.groupGeneration = generation
	err = cn.termErr
	cn.mu.Unlock()
	return err
}

func (g *ReplicationGroup) rank(preference ReadPreference) int {
	switch g.Role {
	case "leader":
		if !g.WritesFenced && preference != ReadFollower {
			return 1
		}
	case "follower", "learner":
		if preference != ReadLeader {
			if preference == ReadPreferFollower {
				return 2
			}
			return 1
		}
	}
	return 0
}

// A failed leader is replaced after one to two seconds without heartbeats.
// Once the short passes fail, keep looking only while a member of the group
// answers and can still take part in an election.
const (
	discoveryPasses = 3
	electionPasses  = 8
	maxGroupBackoff = 800 * time.Millisecond
)

func waitDiscovery(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return timeoutErrorf("CONNECT", ctx.Err(), "%s", ctx.Err())
	}
}

func (c *Client) discoverGroup(ctx context.Context, backup bool, preference ReadPreference) (*conn, error) {
	g := c.opts.group
	g.mu.Lock()
	delay := time.Until(g.retryAt)
	g.mu.Unlock()
	if delay > 0 {
		if err := waitDiscovery(ctx, delay); err != nil {
			return nil, err
		}
	}
	// Each address gets a login that it refused once. If every server that can
	// be reached refuses it, the user or the password is wrong. A login that
	// worked before can still work on a server that is away now.
	proven := g.loginAccepted()
	refused := make(map[string]bool)
	var refusal error
	var newcomers []error // The answers of servers that know no users yet.
	known := false        // Some server accepted the login.
	for pass := 0; ; pass++ {
		var selected *conn
		var failures []error
		electing, undecided := false, false
		tried := maps.Clone(refused)
		if refusal != nil {
			failures = append(failures, refusal)
		}
		failures = append(failures, newcomers...)
		for ctx.Err() == nil {
			// A login can replace the known members during the pass.
			addresses := g.addresses(c.opts.addresses)
			next := slices.IndexFunc(addresses, func(address string) bool { return !tried[address] })
			if next < 0 {
				break
			}
			address := addresses[next]
			tried[address] = true
			if pass == 0 && g.refusedLately(address) {
				undecided = true // The next pass asks it if the others do not do.
				continue
			}
			cn, err := c.dialAddress(ctx, backup, address)
			if err == nil {
				known = true
				err = c.probeGroup(ctx, cn)
				if err != nil {
					_ = cn.shutdown(err)
				}
			} else if withoutUsers(err) {
				refused[address] = true
				newcomers = append(newcomers, fmt.Errorf("%s: %w", address, err))
			} else if loginRefused(err) {
				refused[address] = true
				if refusal == nil {
					refusal = err
				}
			} else if proven && isTransportFailure(err) || !isTransportFailure(err) && !IsReason(err, "auth_ban") {
				undecided = true
			}
			if err != nil {
				failures = append(failures, fmt.Errorf("%s: %w", address, err))
				continue
			}
			info := cn.info.ReplicationGroup
			rank := info.rank(preference)
			switch info.Role {
			case "", "fenced", "removed", "joining":
			default:
				electing = true
			}
			if rank > 0 && g.current(cn) && (selected == nil || !g.current(selected) ||
				selected.terminalError() != nil || rank > selected.info.ReplicationGroup.rank(preference)) {
				cn, selected = selected, cn
			}
			if cn != nil {
				_ = cn.shutdown(closedError("CONNECT"))
			}
		}
		if known {
			g.noteAccepted(refused)
		}
		if selected != nil {
			if ctx.Err() == nil && g.current(selected) && selected.terminalError() == nil {
				return selected, nil
			}
			_ = selected.shutdown(closedError("CONNECT"))
		}
		if err := ctx.Err(); err != nil {
			return nil, timeoutErrorf("CONNECT", err, "%s", err)
		}
		if refusal != nil && !known && !undecided {
			return nil, refusal
		}
		if pass+1 >= electionPasses || (pass+1 >= discoveryPasses && !electing) {
			if refusal != nil && !known && !proven {
				return nil, refusal
			}
			cause := errors.Join(failures...)
			if cause != nil {
				return nil, connectionErrorf("CONNECT", cause, "no eligible group member for %s: %s", preference, cause)
			}
			return nil, connectionErrorf("CONNECT", nil, "no eligible group member for %s", preference)
		}
		if err := waitDiscovery(ctx, min(discoveryBackoff<<pass, maxGroupBackoff)); err != nil {
			return nil, err
		}
	}
}

// Unknown statements and mixed transactions use the leader. So do all changes
// of definitions, slots, users, features and members, like writes.
func groupRead(command string) bool {
	if command == "SHOW COMMIT" {
		// A follower can lag behind the commit being looked up.
		return false
	}
	verb, _, _ := strings.Cut(strings.TrimSuffix(command, ";"), " ")
	switch verb {
	case "GET", "SCAN", "AGGREGATE", "EXPLAIN", "DESCRIBE", "SHOW", "PING":
		return true
	}
	return false
}

func groupRefusal(reason string) bool {
	switch reason {
	case "not_leader", "stale_term", "no_quorum", "replication_fenced":
		return true
	}
	return false
}

// leaderRefusal reports that this member does not take a statement now and
// that it was not applied, so another member or a later session can.
func leaderRefusal(err error) bool {
	var server *Error
	if !errors.As(err, &server) || server.ServerCode != CodeInvalidArgument ||
		!groupRefusal(server.Metadata.Reason) || server.Metadata.Reason == "replication_fenced" {
		return false
	}
	applied, ok := server.ServerKeys["applied"]
	return !ok || applied == "false"
}

// Only a pre-admission refusal can repeat a standalone operation. A lost
// response, a general write fence, and a transaction never take this path.
func (c *Client) followLeader(ctx context.Context, run func() (Reply, error)) (Reply, error) {
	reply, err := run()
	if !leaderRefusal(err) {
		return reply, err
	}
	c.mu.Lock()
	leased := c.lease != nil
	c.mu.Unlock()
	if leased {
		return reply, err
	}
	return run()
}

// leaveLeader sends a transfer of the leadership that names no member. After a
// refusal it can go again to the same member, but never to the next leader,
// which would lose the leadership for no reason.
func (c *Client) leaveLeader(ctx context.Context, send func(*conn) (Reply, error)) (Reply, error) {
	var first string
	var refusal error
	return c.followLeader(ctx, func() (Reply, error) {
		cn, err := c.connectionFor(ctx, false)
		if err != nil {
			return Reply{}, err
		}
		identity := cn.info.ReplicationGroup.Identity
		if first != "" && first != identity {
			return Reply{}, refusal
		}
		first = identity
		reply, err := send(cn)
		refusal = err
		return reply, err
	})
}

// Repeat encoding as part of a leader change. The new member may use a

// different schema even if it reports the same numeric schema version.
func withWriteSchema(ctx context.Context, s session, table string, fn func(context.Context, *Schema) (Reply, error)) (Reply, error) {
	c, ok := s.(*Client)
	if !ok || c.opts.group == nil || schemaConnection(ctx, c) != nil {
		return withSchema(ctx, s, table, fn)
	}
	return c.followLeader(ctx, func() (Reply, error) {
		pinned, err := c.pinConnection(ctx, false)
		if err != nil {
			return Reply{}, err
		}
		return withSchema(pinned, s, table, fn)
	})
}
